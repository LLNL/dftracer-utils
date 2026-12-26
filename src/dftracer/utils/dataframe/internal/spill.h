// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_SPILL_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_SPILL_H

#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dataframe/agg.h>        // AggState, AggStatePtr
#include <dftracer/utils/dataframe/lazyframe.h>  // Cursor, Morsel
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_buffer.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>

// On-disk spill for bounded-memory pipeline breakers. Serializes FLAT columns
// to a temp file and reads them back through the same Cursor pull interface, so
// a spilled run and a live input are interchangeable. Same-machine, native
// endianness (temp files never move between hosts).
namespace dftracer::utils::dataframe::spill {

/// Append a Series to `out` (materialized FLAT first). Supports fixed-width,
/// String and Binary columns and list, large list, fixed-size list, map and
/// struct columns of those, and keeps a column's JSON flag, time unit, time
/// zone and name. An InvalidArgument error for a list child that cannot be
/// gathered.
dstd::Result<void> put_series(dstd::String& out, const Series& s);

/// Read one Series written by put_series, advancing `p` toward `end`. A Parse
/// error when the bytes end before the column does.
dstd::Result<Series> get_series(const std::uint8_t*& p,
                                const std::uint8_t* end);

/// Approximate in-memory bytes of FLAT columns.
std::size_t columns_bytes(dstd::Span<const Series> cols);
/// What making `c` FLAT allocates, at most: a dictionary, view or selection
/// writes one value a row, so a repeated long value counts once a row.
std::size_t flat_bytes(const Series& c);
/// The most `part` of the `rows` rows of `c` take made FLAT: 0 for no rows.
/// A fixed-width or constant value scales with the rows, a text dictionary or
/// view row counts its longest value, and other text, nested and selection
/// columns can hold all their bytes in a few rows, so all are counted.
std::size_t part_flat_bytes(const Series& c, std::size_t part,
                            std::size_t rows);
/// The most a take of `n` of the `rows` rows of `c` makes FLAT when the
/// indices can repeat: part_flat_bytes, or the largest row times `n` when
/// that is more. A nested column counts the sum of both and its children
/// joined whole, since a gather may join a chunked child first.
std::size_t take_bytes(const Series& c, std::size_t n, std::size_t rows);
/// The gather index a slice or take of a nested column builds for its child
/// values: 8 B for each value below it, at most.
std::size_t child_index_bytes(const Series& c);
/// Buffers for gathering consecutive rows of a decoded run column.
std::size_t range_gather_bytes(const Series& c, std::int64_t first,
                               std::int64_t count);
/// What making the rows [first, first + count) of the nested column `c`, which
/// is not chunked, FLAT allocates. A selection counts the rows that it picks,
/// in any order and as often as it picks them.
std::size_t nested_gather_bytes(const Series& c, std::int64_t first,
                                std::int64_t count);
/// Child indexes built for one missing row of a fixed-size list or struct.
std::size_t null_child_index_bytes(const dftu_series& h);
/// An upper bound on the encoded length of one row key.
std::size_t max_key_bytes(const dftu_series& h);
/// What a fold of `values` into `state` makes before it reads them: the
/// Float64 copy of each Decimal value read as a number, and the flat copy its
/// cast reads when the value is not FLAT.
std::size_t cast_bytes(const AggState& state,
                       dstd::Span<const Series* const> values);
/// The most a fresh state of the shape of `state` grows to when it folds
/// `rows` rows of `keys` and `values` with `dyn_names` dyn columns whose names
/// take `dyn_name_bytes`: the state's empty arrays, the name table it interns,
/// a new group a row, as its tables grow, a growing sketch at its full size,
/// and the key and kept value text the new groups copy, a dictionary or view
/// value once a row, and the Float64 copy of a Decimal value.
std::size_t fold_bytes(const AggState& state, std::int64_t rows,
                       dstd::Span<const Series* const> keys,
                       dstd::Span<const Series* const> values,
                       std::size_t dyn_names, std::size_t dyn_name_bytes);
/// Bytes of the buffers of `cols` not already in `seen`, which it records:
/// the memory a frame part adds when parts share buffers. The data buffers a
/// view column points into are not counted.
std::size_t new_buffer_bytes(dstd::Span<const Series> cols,
                             dstd::HashSet<const void*, dstd::PtrHash>& seen);

/// Opens the run file at `path`. Access::Read opens an existing file and
/// Access::Write makes a new file or empties the one there. Other modes are a
/// fatal error. The error of the open is a common::spill_error().
dstd::Result<dstd::File> open_run_file(dstd::PathView path,
                                       dstd::Access access);

/// Opens the run file at `path` to read the `written` bytes that went to it. An
/// Io error when the file holds fewer.
dstd::Result<dstd::File> open_whole_run(dstd::PathView path,
                                        std::uint64_t written);

/// Fills `out` from `offset` of `file`, open at `path`, and returns the bytes
/// read, fewer only at the end of the file. The error of a failed read.
dstd::Result<std::size_t> read_full(const dstd::File& file, dstd::PathView path,
                                    std::uint64_t offset,
                                    dstd::Span<std::uint8_t> out);

/// Give the private codes of a spill, or its views, the encoding and the shared
/// values of `original`.
void restore_shared(dftu_series& codes, const dftu_series& original);

/// One collect's spill file. The file is unlinked as soon as it is created, so
/// nothing stays in the spill directory; the open descriptor and the mappings
/// keep its data. Each spilled part is a page-aligned region mapped read-only.
class PartFile {
   public:
    /// The Io error of the spill directory or file when it cannot be made.
    static dstd::Result<dstd::UniquePtr<PartFile>> create();
    /// Use @ref create.
    explicit PartFile(dstd::UniquePtr<common::SpillFile> file);
    ~PartFile();
    PartFile(const PartFile&) = delete;
    PartFile& operator=(const PartFile&) = delete;
    /// Flat values, dictionary codes and the views of much repeated text are
    /// windows over a mapped region of the file; a region is unmapped when the
    /// last window is released. Constants, the values behind codes and views
    /// and nested columns stay shared in memory.
    /// A common::spill_error() on a write or mapping failure.
    dstd::Result<dstd::Vector<Series>> append(dstd::Span<const Series> cols);

   private:
    dstd::UniquePtr<common::SpillFile> file_;
};

/// A self-cleaning spill directory holding one query's spill runs.
class Dir {
   public:
    /// The Io error of the spill directory when it cannot be made.
    static dstd::Result<dstd::SharedPtr<Dir>> create();
    /// Use @ref create.
    explicit Dir(common::ScopedSpillSubdir dir);
    ~Dir();
    Dir(const Dir&) = delete;
    Dir& operator=(const Dir&) = delete;
    dstd::PathView path() const noexcept { return dir_.path().view(); }
    /// Path of run file `id` within this directory.
    dstd::Path run_path(int id) const;
    /// A run id no other caller of this directory has taken. Thread-safe.
    int next_run();
    common::SpillCharge& charge() const noexcept { return dir_.charge(); }
    /// Delete the file `path` in this directory and release its bytes from
    /// the charge.
    void remove_run(dstd::PathView path) const noexcept;

   private:
    common::ScopedSpillSubdir dir_;
    std::atomic<int> runs_{0};
};

/// Appends morsels (columns + row count) to one run file, charging the bytes
/// to the ScopedSpillSubdir that holds it.
class Writer {
   public:
    /// A common::spill_error() when `path` cannot be opened, as for the other
    /// calls when the file cannot be written.
    static dstd::Result<Writer> open(dstd::CStringView path);
    Writer(Writer&&) noexcept;
    Writer& operator=(Writer&&) noexcept;
    ~Writer();
    dstd::Result<void> write(dstd::Span<const Series> cols, std::int64_t rows);
    dstd::Result<void> close();
    std::size_t max_raw_bytes() const noexcept { return max_raw_; }
    std::size_t max_compressed_bytes() const noexcept {
        return max_compressed_;
    }
    /// Frees the write buffer when it holds more than `most` bytes.
    void drop_scratch(std::size_t most);
    /// The bytes written so far: where the next morsel starts.
    std::uint64_t bytes() const noexcept { return written_; }

   private:
    Writer(dstd::File file, dstd::Path path);
    dstd::File file_;
    dstd::Path path_;
    dstd::SharedPtr<common::SpillCharge> charge_;
    std::uint64_t written_ = 0;
    std::size_t max_raw_ = 0;
    std::size_t max_compressed_ = 0;
    dstd::String blob_;
    bool is_compressed_ = false;
};

/// What reading a morsel of `stored` compressed bytes holds until its columns
/// are made: those bytes and the decompressor.
std::size_t decompress_bytes(std::size_t stored);

/// The size of the largest morsel a run holds, in its bytes and in the child
/// index bytes a take of it builds.
struct RunSize {
    std::uint64_t bytes = 0;
    std::uint64_t child_index = 0;
};

/// The child index bytes a take of all of `cols` builds.
std::size_t columns_child_index_bytes(dstd::Span<const Series> cols);

/// Writes `cols` (`rows` rows each) to `w` in morsels of at most
/// `rows_per_morsel` rows (at least 1). Returns the size of the largest morsel
/// written, or the error of the write.
dstd::Result<RunSize> write_run(Writer& w, dstd::Span<const Series> cols,
                                std::int64_t rows,
                                std::int64_t rows_per_morsel);

/// The run files of a hash fan-out: `parts` files of one Dir, a Writer on each,
/// and the bytes and rows written to each, so the owner can split a partition
/// again that came out too big.
class HashPartitions {
   public:
    /// The error of a partition file that cannot be opened.
    static dstd::Result<HashPartitions> make(Dir& dir, std::size_t parts);
    std::size_t size() const noexcept { return paths_.size(); }
    /// Appends one morsel to partition `p`. A large morsel leaves no buffer
    /// behind, as each partition has its own.
    dstd::Result<void> write(std::size_t p, dstd::Span<const Series> cols,
                             std::int64_t rows);
    /// Flushes and closes every partition's file.
    dstd::Result<void> close();
    /// The file of partition `p`, once it is closed.
    common::RunFile file(std::size_t p) const {
        return {paths_[p], writers_[p].bytes()};
    }
    std::uint64_t bytes(std::size_t p) const { return bytes_[p]; }
    std::int64_t rows(std::size_t p) const { return rows_[p]; }

   private:
    explicit HashPartitions(std::size_t parts);
    dstd::Vector<dstd::Path> paths_;
    dstd::Vector<Writer> writers_;
    dstd::Vector<std::uint64_t> bytes_;
    dstd::Vector<std::int64_t> rows_;
};

/// Reads morsels back from a run file. The max_rows hint is ignored: chunks
/// come back exactly as written.
class Reader : public Cursor {
   public:
    /// An Io error when the file cannot be opened or holds fewer bytes than
    /// went to it. A writer may still add to it: the reader ends at run.bytes.
    static dstd::Result<dstd::UniquePtr<Reader>> open(
        const common::RunFile& run);
    /// Use @ref open.
    Reader(dstd::File file, common::RunFile run);
    ~Reader() override;
    /// The next morsel, no morsel at the end, or an Io error for a short read
    /// or a Parse one for a corrupt run.
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override;
    /// Moves to `pos`, the start of a morsel (a value of Writer::bytes()), so
    /// the next call of next() reads that morsel. An Io error when the file
    /// cannot seek.
    dstd::Result<void> seek(std::uint64_t pos);

   private:
    dstd::File file_;
    common::RunFile run_;
    std::uint64_t pos_ = 0;
    dstd::UniquePtr<char[]> raw_;
    std::size_t raw_cap_ = 0;
};

/// One aggregation run file: the groups of an AggState sorted by composite
/// key, each `agg_extract_group` + `agg_serialize` blob written with a u32
/// length prefix. Both spill drivers (the lazy group-by breaker and the
/// long-lived AggSpiller) read and write this one format, so it cannot drift
/// between them. A common::spill_error() if `path` cannot be opened or written
/// - a silently empty run loses the groups it was meant to hold.
dstd::Result<common::RunFile> write_agg_run(AggState& state, dstd::Path path);

/// Streams one run's single-group states back in key order.
class AggRunReader {
   public:
    /// Opens `run` and reads its first group. `group_fixed` is as for the
    /// constructor. An Io error when the file cannot be opened or holds fewer
    /// bytes than went to it, a Parse one for a corrupt run, and under the hard
    /// cap an OutOfMemory one when the pool has no room for a group's state.
    static dstd::Result<dstd::UniquePtr<AggRunReader>> open(
        const common::RunFile& run, std::size_t group_fixed);
    /// Use @ref open. `group_fixed` is the bytes a state of one group holds
    /// before its values, add_sat(agg_empty_bytes, agg_group_bytes) of its
    /// specs.
    AggRunReader(dstd::File file, common::RunFile run, std::size_t group_fixed);
    // in_ points at file_ and buffer_ of this object, so it never moves.
    AggRunReader(const AggRunReader&) = delete;
    AggRunReader& operator=(const AggRunReader&) = delete;
    AggRunReader(AggRunReader&&) = delete;
    AggRunReader& operator=(AggRunReader&&) = delete;
    bool valid() const { return valid_; }
    const AggState& state() const { return *cur_; }
    /// Reads the next group; the errors of @ref open.
    dstd::Result<void> advance();

    /// The read buffer each open reader holds, about one stdio buffer, since
    /// a merge holds a reader for each run.
    static constexpr std::size_t READ_BUFFER_BYTES = 4096;

   private:
    dstd::File file_;
    common::RunFile run_;
    std::size_t group_fixed_ = 0;
    std::uint8_t buffer_[READ_BUFFER_BYTES];
    dstd::FileReader in_;
    AggStatePtr cur_;
    bool valid_ = false;
};

/// Up to `max_files` run files that any number of spools write to in turn. The
/// spools hold at most `memory` bytes among them before they go to disk. They
/// share the handle and the buffers of each file, so only one task at a time
/// may use them, and the first reader ends the writes to its file.
class RunFiles {
   public:
    RunFiles(dstd::SharedPtr<Dir> dir, std::size_t max_files,
             std::uint64_t memory);
    ~RunFiles();
    RunFiles(const RunFiles&) = delete;
    RunFiles& operator=(const RunFiles&) = delete;

   private:
    friend class Spool;
    struct File {
        dstd::Path path;
        dstd::UniquePtr<Writer> writer;
        dstd::SharedPtr<Reader> reader;
    };
    // The file that the next spool writes to.
    dstd::Result<std::size_t> take();
    dstd::Result<dstd::SharedPtr<Reader>> reader(std::size_t file);

    dstd::SharedPtr<Dir> dir_;
    std::size_t max_files_;
    std::uint64_t memory_;
    std::uint64_t held_ = 0;
    std::size_t taken_ = 0;
    dstd::Vector<File> files_;
};

#if DFTRACER_UTILS_TEST_PROBES
inline std::atomic<std::int64_t> g_spool_row_limit{0};
inline std::atomic<std::uint64_t> g_spool_split_count{0};
#endif

/// A replayable copy of a morsel stream: keeps morsels in memory up to `budget`
/// bytes, spilling the overflow to a temp run. Lets a two-pass sink read its
/// upstream once (feed via add) and re-scan it (reader) with bounded memory,
/// regardless of how expensive the source is to reproduce.
class Spool {
   public:
    /// With `dir`, the run file lives in that shared directory under its own
    /// run id, so many spools can share one directory.
    explicit Spool(std::uint64_t budget, dstd::SharedPtr<Dir> dir = nullptr);
    /// The overflow goes to one of `files`.
    Spool(std::uint64_t budget, dstd::SharedPtr<RunFiles> files);
    ~Spool() { drop(); }
    Spool(const Spool&) = delete;
    Spool& operator=(const Spool&) = delete;
    /// Take ownership of one morsel (it may go to memory or disk). An error
    /// when the run file cannot be made or written. Adding after a reader is
    /// fatal.
    dstd::Result<void> add(dstd::Vector<Series> columns, std::int64_t rows);
    /// Replay the rows in order. A morsel can arrive in several pieces.
    /// Call after all adds, as often as needed. Returns an Io error if the
    /// run cannot be closed or opened.
    dstd::Result<dstd::UniquePtr<Cursor>> reader();
    enum class Reverse { Blocks, Pieces };
    /// Replay the last block first. By default the rows of each block stay
    /// in order. Use Reverse::Pieces to walk backwards through the rows of
    /// each piece. The same rules as reader().
    dstd::Result<dstd::UniquePtr<Cursor>> reverse_reader(
        Reverse order = Reverse::Blocks);
    /// Move the morsels held in memory to disk, and every later one with them,
    /// and return the bytes freed. Does nothing after a reader or on RunFiles.
    /// The errors of @ref add.
    dstd::Result<std::uint64_t> spill();
    /// Let every morsel and the run file go. No reader may be left, and no
    /// call may follow but this one.
    void drop() noexcept;
    std::uint64_t memory_bytes() const noexcept { return bytes_; }
    /// The bytes that @ref spill would free: none after a reader.
    std::uint64_t spillable_bytes() const noexcept {
        return read_ ? 0 : bytes_;
    }
    /// Whether the overflow went to disk.
    bool spilled() const noexcept { return spilling_; }
    /// The bytes of every morsel added, in memory or on disk.
    std::uint64_t total_bytes() const noexcept { return total_bytes_; }

   private:
    dstd::Result<void> write(Writer& writer, dstd::Span<const Series> columns,
                             std::int64_t rows);
    dstd::Result<void> open_run();
    dstd::Result<void> close_run();
    // Closes the run and opens a reader on it, or none when nothing spilled.
    dstd::Result<dstd::SharedPtr<Reader>> open_disk();

    std::uint64_t budget_;
    std::size_t bytes_ = 0;
    std::uint64_t total_bytes_ = 0;
    bool spilling_ = false;
    bool read_ = false;  // reader() ran: the spool no longer takes morsels
    dstd::Vector<Morsel> mem_;
    dstd::Vector<std::uint64_t> offsets_;  // where each spilled morsel starts
    dstd::Vector<dstd::Pair<std::size_t, std::size_t>> splits_;
    dstd::SharedPtr<Dir> dir_;
    common::RunFile run_;  // its bytes are set when it is closed
    dstd::UniquePtr<Writer> writer_;
    dstd::UniquePtr<Spool> prefix_;
    dstd::SharedPtr<RunFiles> files_;
    std::size_t file_ = 0;  // its place in `files_`
};

}  // namespace dftracer::utils::dataframe::spill

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_SPILL_H
