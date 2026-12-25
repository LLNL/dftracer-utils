// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_AGG_CHUNK_COLUMNS_H
#define DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_AGG_CHUNK_COLUMNS_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <limits>

// The exact columns of the records of one (file, chunk) that the partials keep.
// Strings are indexes into a block-local table of the file's dictionary ids.
namespace dftracer::utils::trace::index::schemas::dft::agg {

enum class ColumnKind : std::uint8_t { Int64 = 0, Uint64 = 1, Double = 2 };

inline constexpr std::uint32_t NO_DICTIONARY_ID =
    std::numeric_limits<std::uint32_t>::max();

/// The rows of a block that hold an arg path, ascending, and their values.
/// `bits` holds the two's complement of an Int64, a Uint64 or the IEEE bits of
/// a Double, as `kind` names.
struct ChunkColumn {
    std::uint32_t path = 0;
    ColumnKind kind = ColumnKind::Double;
    dstd::Vector<std::uint64_t> rows;
    dstd::Vector<std::uint64_t> bits;

    std::int64_t int64_at(std::size_t k) const {
        return static_cast<std::int64_t>(bits[k]);
    }
    std::uint64_t uint64_at(std::size_t k) const { return bits[k]; }
    double double_at(std::size_t k) const { return dstd::bits_double(bits[k]); }
};

/// The column block of one chunk. Row r is the r-th record of the chunk the
/// partials keep, in file order. `cat[r]` and the other string columns index
/// `ids`. The file text is empty for a record without a file hash.
struct ChunkColumns {
    std::uint64_t chunk = 0;
    std::size_t rows = 0;
    /// The dictionary ids the block names, in the order it first used them.
    dstd::Vector<std::uint32_t> ids;
    /// The text of each id of `ids`, filled by the reader. Empty when the file
    /// holds none.
    dstd::Vector<dstd::String> texts;
    /// The category as the record spells it, not lower-cased like the partials.
    dstd::Vector<std::uint32_t> cat;
    dstd::Vector<std::uint32_t> name;
    dstd::Vector<std::uint32_t> host;
    dstd::Vector<std::uint32_t> file;
    dstd::Vector<std::uint64_t> ts;
    dstd::Vector<std::uint64_t> dur;
    /// 1 where the record carried a duration.
    dstd::Vector<std::uint8_t> has_dur;
    dstd::Vector<std::uint64_t> pid;
    dstd::Vector<std::uint64_t> tid;
    dstd::Vector<std::uint8_t> phase;
    /// A builder keeps unused slots past its live columns. Pass the live count
    /// to encode_chunk_columns.
    dstd::Vector<ChunkColumn> columns;

    /// Keeps the storage of the columns for reuse.
    void clear();
};

/// Accumulates one chunk's block event by event and keeps the storage of the
/// previous chunks. Call add_row once per record, then add_int64, add_uint64 or
/// add_double for each numeric arg of that record.
class ChunkColumnBuilder {
   public:
    void clear();
    /// Frees the storage clear() keeps.
    void release();

    void add_row(std::uint64_t ts, std::uint64_t dur, bool has_dur,
                 std::uint64_t pid, std::uint64_t tid, std::uint8_t phase,
                 std::uint32_t cat, std::uint32_t name, std::uint32_t host,
                 std::uint32_t file);
    /// Adds the value of `path` (a dictionary id) on the row added last. A row
    /// keeps the first value of a path, as the engine reads repeated keys.
    void add_int64(std::uint32_t path, std::int64_t v);
    void add_uint64(std::uint32_t path, std::uint64_t v);
    void add_double(std::uint32_t path, double v);

    bool empty() const { return block_.rows == 0; }
    /// At least the bytes encode_into() appends for the block now.
    std::uint64_t encode_bound() const noexcept;

    /// Returns false, appending nothing, when the block holds no row.
    bool encode_into(dstd::Vector<std::uint8_t>& out);

    /// Each id needs a dictionary entry in the file the block is written under.
    const dstd::Vector<std::uint32_t>& ids() const { return block_.ids; }

   private:
    std::uint32_t local_id(std::uint32_t id);
    std::uint32_t row_local_id(std::uint32_t id, std::uint32_t& last,
                               std::uint32_t& last_local);
    ChunkColumn& column_of(std::uint32_t path, ColumnKind kind);
    bool first_in_row(std::uint32_t path);

    ChunkColumns block_;
    dstd::HashMap<std::uint32_t, std::uint32_t> local_of_;
    dstd::HashMap<std::uint64_t, std::uint32_t> column_of_;
    std::uint32_t live_columns_ = 0;
    /// The values of the block, summed over its columns.
    std::uint64_t values_ = 0;
    dstd::Vector<std::size_t> path_row_;
    /// The ids of the row before, so a run of equal ids skips the hash lookup.
    std::uint32_t last_cat_ = NO_DICTIONARY_ID;
    std::uint32_t last_cat_local_ = 0;
    std::uint32_t last_name_ = NO_DICTIONARY_ID;
    std::uint32_t last_name_local_ = 0;
    std::uint32_t last_host_ = NO_DICTIONARY_ID;
    std::uint32_t last_host_local_ = 0;
    std::uint32_t last_file_ = NO_DICTIONARY_ID;
    std::uint32_t last_file_local_ = 0;
};

/// Appends the encoded block to `out`, using its first `column_count` columns.
void encode_chunk_columns(const ChunkColumns& block, std::size_t column_count,
                          dstd::Vector<std::uint8_t>& out);

/// Decodes the payload of one chunk's column record. `texts` stays empty and
/// `chunk` stays 0, since neither is in the bytes. Values round-trip exactly,
/// doubles bit for bit. An unknown format, a truncated body or a value out of
/// range is ErrorCode::Parse.
dstd::Result<ChunkColumns> decode_chunk_columns(
    dstd::Span<const std::uint8_t> bytes);

}  // namespace dftracer::utils::trace::index::schemas::dft::agg

#endif  // DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_AGG_CHUNK_COLUMNS_H
