// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_JOIN_H
#define DFTRACER_UTILS_DATAFRAME_JOIN_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/pool.h>

#include <atomic>
#include <cstdint>
#include <memory>

namespace dftracer::utils::dataframe {

/// Whether `how` is one of the JoinHow enumerators (an int cast from C may
/// not be).
bool valid_join_how(JoinHow how) noexcept;

/// Which right columns a join emits, and under what names: every right column
/// except a key sharing its left key's name, suffixed where it collides with a
/// left name. Empty for Semi / Anti. Lookup keeps every right column but the
/// keys, unsuffixed; `fills` holds the left column each fills, or -1 when it
/// is appended. Nest keeps every right column, inside its one list column.
/// An InvalidArgument error on an uneven key list.
struct JoinRightLayout {
    dstd::Vector<std::size_t> keep;
    dstd::Vector<dstd::SharedString> names;
    dstd::Vector<std::int64_t> fills;
};
/// `LeftName` and `RightName` are dstd::String or dstd::SharedString.
template <class LeftName, class RightName>
dstd::Result<JoinRightLayout> join_right_layout(
    dstd::Span<const LeftName> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix);

/// Output column names of a join: `left_names`, then join_right_layout's.
/// A NotFound error if a key is absent from its side.
template <class RightName>
dstd::Result<dstd::Vector<dstd::String>> join_out_names(
    dstd::Span<const dstd::String> left_names,
    dstd::Span<const RightName> right_names,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix);

/// Output fields of a join: join_out_names zipped with the left / right column
/// types, every field nullable. The errors of @ref join_out_names.
dstd::Result<dstd::Vector<Field>> join_out_fields(
    dstd::Span<const Field> left, dstd::Span<const Field> right,
    dstd::Span<const dstd::String> left_on,
    dstd::Span<const dstd::String> right_on, JoinHow how,
    dstd::StringView suffix);

/// Where the probe of a left chunk goes on: the next left row, and the right
/// row its matches go on from, or -1 for all of them.
struct ProbePlace {
    std::int64_t left = 0;
    std::int64_t right = -1;
    /// What the probes of one chunk keep for the next one, so a new chunk
    /// starts from a new place: the pairs the last one gave, the left keys
    /// FLAT and the size of the left rows, each read once.
    struct Kept {
        std::int64_t gave = 0;
        DataFrame keys;
        dstd::Optional<std::size_t> mean;
        dstd::Optional<std::size_t> widest;
    } kept;
};

/// Where the flush of the unmatched right rows goes on: the next right row, and
/// the rows that the last piece gave.
struct FlushPlace {
    std::int64_t right = 0;
    std::int64_t gave = 0;
};

/// The probes that stopped before the end of their left chunk, since the
/// process started. For tests.
std::uint64_t join_probe_pauses();

#if DFTRACER_UTILS_TEST_PROBES
/// The pairs that all probes listed, and the most bytes the pair lists of one
/// probe held.
extern std::atomic<std::uint64_t> g_join_pairs_listed;
extern std::atomic<std::uint64_t> g_join_list_bytes;
#endif

/// An InvalidArgument error for a key type with no value for each row.
dstd::Result<void> check_join_key(TypeId type);

/// Room for `bytes` of rows under the hard cap the caller set, an empty
/// reservation when there is no such cap, or the OutOfMemory error. Release it
/// once the bytes are taken, or they count twice.
dstd::Result<memory::Reservation> join_room(std::size_t bytes);

/// Gives each column, and the columns inside it, the offset widths of the field
/// of its name. A column with no such field stays as it is, and so does a
/// difference in more than the offsets. An OutOfMemory error as
/// @ref join_room gives, and an InvalidArgument one for more text than 32-bit
/// offsets hold.
dstd::Result<void> match_offsets(DataFrame& frame,
                                 dstd::Span<const Field> fields);

/// The bytes the rows `picks` of `columns` take once gathered FLAT.
std::size_t gathered_bytes(dstd::Span<const Series> columns,
                           dstd::Span<const std::int64_t> picks);

/// The same for each of the `rows` rows of `columns`.
dstd::Vector<std::size_t> gathered_row_bytes(dstd::Span<const Series> columns,
                                             std::int64_t rows);

/// The size of the right rows a join gathers, once FLAT.
struct RowSpread {
    dstd::Vector<std::size_t> columns;
    std::size_t widest = 0;
    std::size_t mean = 0;
};

// Zero slots selects the hash map.
struct JoinIndex {
    std::uint64_t base = 0;
    std::size_t slots = 0;
};

std::size_t join_build_peak(dstd::Span<const DataFrame> parts,
                            std::size_t column_bytes,
                            dstd::Span<const Field> left_fields,
                            dstd::Span<const dstd::String> left_on,
                            dstd::Span<const dstd::String> right_on,
                            JoinHow how, bool nulls_equal, JoinIndex& index);

/// The build side of a hash join, probed by one or more left chunks. The
/// right frame is hashed once on `right_on`; each probe() joins one left chunk
/// against it and returns that chunk's output rows in left order. A
/// right-preserving join (Right / Outer) remembers which right rows matched
/// across probes and emits the rest from flush() once every left chunk has
/// been probed. The eager DataFrame join is one probe plus one flush.
class HashJoin {
   public:
    /// Validates `how`, the key arity and the right key columns; a left key is
    /// validated by the first probe. With `nulls_equal` a null key cell matches
    /// another null key cell (never a value); it is refused for a cross, lookup
    /// or nest join. A NotFound or InvalidArgument error naming the offending
    /// key.
    static dstd::Result<HashJoin> make(DataFrame right,
                                       dstd::Vector<dstd::String> left_on,
                                       dstd::Vector<dstd::String> right_on,
                                       JoinHow how, dstd::String suffix,
                                       bool nulls_equal = false,
                                       dstd::Optional<JoinIndex> index = {});

    /// join_out_names over this build side's column names.
    dstd::Result<dstd::Vector<dstd::String>> out_names(
        dstd::Span<const dstd::String> left_names) const;

    /// Join one left chunk. A NotFound error if a left key is absent; an
    /// InvalidArgument one if a key pair's types differ (not for Lookup or
    /// Nest), or for a Lookup key whose right rows differ or a filled left
    /// cell that holds a value.
    ///
    /// With `left_matched`, the probe of one block of a right side that is
    /// joined block by block: it sets `(*left_matched)[left_base + i]` for each
    /// left row i that matches, and leaves out the rows that depend on no block
    /// matching (the unmatched left rows of Left, Outer, Anti and Nest, and
    /// every Semi row), which the caller emits once all blocks are probed. Not
    /// for Lookup.
    dstd::Result<DataFrame> probe(
        const DataFrame& left,
        dstd::Vector<std::uint8_t>* left_matched = nullptr,
        std::int64_t left_base = 0);

    /// As @ref probe, from `at` on and for about `bytes` of gathered rows: the
    /// probe stops when they are full, and `at` moves past the pairs it gave.
    /// `at.left` is the row count of `left` at the end. The outputs, one after
    /// the other, are the rows of probe() in their order. One can hold no row.
    /// A pair, or the list of a Nest row, larger than `bytes` leaves alone.
    /// NO_SPILL_BUDGET sets no limit. An OutOfMemory error, with `at` not
    /// moved, when a hard cap the caller set has no room for one row.
    dstd::Result<DataFrame> probe_some(
        const DataFrame& left, ProbePlace& at, std::uint64_t bytes,
        dstd::Vector<std::uint8_t>* left_matched = nullptr,
        std::int64_t left_base = 0);

    /// Lookup over a right side that holds one row per key (the first right
    /// row of each key): `per_row[i]` is -1, or the value column in which some
    /// right row of the key of row i differs from row i, as a search
    /// over all the right rows would find. Call before the first probe.
    void set_lookup_conflicts(dstd::Vector<std::int64_t> per_row);

    /// The unmatched right rows of a Right / Outer join: a left column is
    /// null, except a key sharing its right key's name, which carries the
    /// right value. `left_templates` supplies one Series per left column,
    /// read only for its type (any length). Empty for every other `how`.
    dstd::Result<DataFrame> flush(
        dstd::Span<const dstd::SharedString> left_names,
        dstd::Span<const Series> left_templates);
    dstd::Result<DataFrame> flush(dstd::Span<const dstd::String> left_names,
                                  dstd::Span<const Series> left_templates);

    /// As @ref flush, from `at` on and for at most `bytes` of rows, one row at
    /// least; `at` moves past them. Empty once all rows have left.
    /// NO_SPILL_BUDGET sets no limit. An OutOfMemory error, with `at` not
    /// moved, when a hard cap the caller set has no room for one row.
    dstd::Result<DataFrame> flush_some(
        dstd::Span<const dstd::SharedString> left_names,
        dstd::Span<const Series> left_templates, FlushPlace& at,
        std::uint64_t bytes);

    JoinHow how() const noexcept { return how_; }
    const DataFrame& right() const noexcept { return right_; }

   private:
    HashJoin(DataFrame right, dstd::Vector<dstd::String> left_on,
             dstd::Vector<dstd::String> right_on, JoinHow how,
             dstd::String suffix, bool nulls_equal);
    /// Copies the right keys flat where needed and indexes the right rows.
    /// An OutOfMemory error when a hard cap the caller set has no room.
    dstd::Result<void> build_index(JoinIndex index);
    template <class Name>
    dstd::Result<dstd::Vector<std::int64_t>> left_key_indices(
        dstd::Span<const Name> left_names) const;
    /// Lookup and Nest: the probe, rows matched by value.
    dstd::Result<DataFrame> probe_values(
        const DataFrame& whole, dstd::Span<const std::int64_t> key_idx,
        ProbePlace& at, std::uint64_t bytes,
        dstd::Vector<std::uint8_t>* left_matched, std::int64_t left_base);
    const RowSpread& right_spread(
        dstd::Span<const dstd::SharedString> left_names);
    /// The left key columns FLAT, read once a chunk.
    dstd::Result<void> keep_keys(const DataFrame& left,
                                 dstd::Span<const std::int64_t> key_idx,
                                 ProbePlace& at) const;
    /// What a gather of right rows `idx` makes before it starts: it joins the
    /// chunks of some columns that it reads out of order. One row is always in
    /// order, so a high count cuts an output and refuses no row.
    template <class Idx>
    std::size_t joined_bytes(dstd::Span<const std::size_t> columns,
                             dstd::Span<const Idx> idx);
    /// How many of the first pairs leave in `limit` bytes, one at least.
    /// Under a hard cap the caller set their bytes are held in `room`, and
    /// fewer pairs are tried until they fit. A side that leaves whole and in
    /// order is shared, and a cut makes it a copy. With no `left_idx` pair k
    /// holds left row `at.left` + k, and the left rows leave as a slice.
    template <class Idx>
    dstd::Result<std::size_t> fit(const DataFrame& left, ProbePlace& at,
                                  dstd::Span<const Idx> left_idx,
                                  dstd::Span<const Idx> right_idx,
                                  std::size_t limit, memory::Reservation& room);
    /// The first right row of each group of equal keys, per left row, -1
    /// when none; by the typed index when it is there and every key pair
    /// shares an exact type, else by value keys.
    dstd::Vector<std::int64_t> heads(dstd::Span<const Series> left_keys,
                                     bool typed) const;
    /// Adds the rows of the group whose first row is `head` to `out`, when it
    /// is not null, and gives their count.
    std::size_t members(std::int64_t head, bool typed,
                        dstd::Vector<std::int64_t>* out) const;
    /// Frees the typed index first, unless left rows of the key types still
    /// need it. An OutOfMemory error when a hard cap the caller set has no
    /// room.
    dstd::Result<void> build_value_index();
    /// Lookup: sets `out`, per first row of a group of equal keys -1, or a
    /// value column in which some row of the group differs from the first.
    void find_conflicts(bool typed, dstd::Vector<std::int64_t>& out);
    // Gives the first right row of each key the conflict that `given` has for
    // any row of the key, where `out` has none.
    void add_conflicts(bool typed, dstd::Span<const std::int64_t> given,
                       dstd::Vector<std::int64_t>& out) const;
    /// The key position whose right key shares the name of left column `li`,
    /// or -1.
    template <class Name>
    std::int64_t shared_key_of(dstd::Span<const Name> left_names,
                               std::size_t li) const;

    DataFrame right_;
    dstd::Vector<dstd::String> left_on_;
    dstd::Vector<dstd::String> right_on_;
    JoinHow how_;
    dstd::String suffix_;
    bool nulls_equal_ = false;  // a null key matches a null key
    dstd::Vector<Series> right_keys_;
    // The 64-bit key hash of each right row to the first row with it; rows
    // sharing a hash chain through `next_` (ascending), and a probe compares
    // the key cells exactly along the chain, so a hash collision costs a
    // compare, never a wrong match.
    dstd::HashMap<std::uint64_t, std::int64_t> first_;
    // In place of `first_` for a single integer key over a dense range: the
    // first row of each key value, indexed by value - direct_base_.
    dstd::Vector<std::int64_t> direct_;
    std::uint64_t direct_base_ = 0;
    dstd::Vector<std::int64_t> next_;
    // Whether the index above is there: the one by value takes its place when
    // it holds every right row with a key.
    bool typed_index_ = true;
    // Lookup and Nest by value: the rows of each value key, in order.
    dstd::StringViewMap<dstd::Vector<std::int64_t>> by_value_;
    bool value_index_ = false;
    bool conflicts_given_ = false;
    dstd::Vector<std::int64_t> conflicts_;
    // Those of the groups by value, while the typed index stays beside them.
    dstd::Vector<std::int64_t> value_conflicts_;
    dstd::UniquePtr<std::atomic<std::uint8_t>[]> right_matched_;
    std::size_t right_matched_n_ = 0;
    dstd::Optional<RowSpread> spread_;
    /// The bytes that joining the chunks of a right column takes, for a gather
    /// of `from_rows` rows or more. Read once a column.
    struct ChunkJoin {
        std::size_t bytes = 0;
        std::int64_t from_rows = 0;
    };
    dstd::Vector<dstd::Optional<ChunkJoin>> chunk_joins_;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_JOIN_H
