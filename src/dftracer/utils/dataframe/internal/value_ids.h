// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_IDS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_IDS_H

#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <type_traits>

namespace dftracer::utils::dataframe {

/// Row ids: `resize` leaves the new ids unset.
using IdVector = dstd::NoFillVector<std::int32_t>;

/// The rows of a FLAT column, or of a SELECTION with no bitmap of its own
/// over a FLAT column: row `r` is `base` row `idx[r]` (a negative index is a
/// null row), or row `r` when `idx` is null. `base` is null for any other
/// column.
struct FlatRows {
    const dftu_series* base = nullptr;
    const std::int64_t* idx = nullptr;
};

FlatRows flat_rows(const dftu_series& h);

/// An integer key column whose present values span a short range: row ids
/// are a value less `lo` (the low bits of the lowest value), and a null row
/// takes the last id, `width - 1`.
struct KeyRange {
    FlatRows rows;
    TypeId type = TypeId::Unknown;
    std::uint64_t lo = 0;
    std::size_t width = 0;
};

/// Fills `out` when `h` is a long integer column that key_group_ids would
/// give raw range ids, the same ids, and the range with its null id is at
/// most `most_width` ids wide. False for any other column; a scan that meets
/// a wider range stops there.
bool key_range(const dftu_series& h, std::int64_t n, std::size_t most_width,
               KeyRange& out);

/// The id of each row of a KeyRange column of type T.
template <class T>
class RangeIds {
    using U = std::make_unsigned_t<T>;

   public:
    explicit RangeIds(const KeyRange& kr)
        : base_(reinterpret_cast<const T*>(kr.rows.base->data.data())),
          idx_(kr.rows.idx),
          m_(kr.rows.base->validity.block() ? kr.rows.base->validity.data()
                                            : nullptr),
          lo_(static_cast<U>(kr.lo)),
          null_(static_cast<std::int32_t>(kr.width - 1)) {}

    /// Whether every row is present and read in place: plain_id holds.
    bool plain() const { return !idx_ && !m_; }
    std::int32_t plain_id(std::int64_t r) const {
        return static_cast<std::int32_t>(
            static_cast<U>(static_cast<U>(base_[r]) - lo_));
    }
    std::int32_t operator()(std::int64_t r) const {
        const std::int64_t j = idx_ ? idx_[r] : r;
        if (j < 0 || (m_ && !((m_[j >> 3] >> (j & 7)) & 1))) return null_;
        return static_cast<std::int32_t>(
            static_cast<U>(static_cast<U>(base_[j]) - lo_));
    }

   private:
    const T* base_;
    const std::int64_t* idx_;
    const std::uint8_t* m_;
    U lo_;
    std::int32_t null_;
};

/// Distinct-value ids of a column: `ids[i]` is the id of row `i`, assigned in
/// first-seen row order, and `first[id]` is the first row holding it.
struct ValueIds {
    IdVector ids;
    dstd::Vector<std::int64_t> first;
    /// The id of the null rows, -1 when there are none.
    std::int32_t null_id = -1;
};

/// Fills `out` for a column in any layout, comparing rows as the dedupe keys
/// of append_cell do: a null is one value, byte-domain values compare by their
/// bytes, Bool by its bit, other fixed-width values by their raw bytes.
/// Returns false, leaving `out` untouched, for a type with no per-row value.
bool value_ids(const dftu_series& v, ValueIds& out);

/// The count of distinct values of a long FLAT or VIEW string column whose
/// values are all short, a null counted as one value, with no id per row.
/// False when the column is short, of another kind, or holds many values.
bool short_text_distinct(const dftu_series& h, std::size_t& count);

/// Whether every one of the first `n` cells of a FLAT or VIEW string column is
/// short (SHORT_TEXT_BYTES or less, `view_bytes` for views), found from the
/// offsets or the view lengths alone, on the pool. False for a long cell, a
/// null cell with a long span, or any other column. Routes that number short
/// text call it first, so a long cell shows before they spend a pass on the
/// rows ahead of it.
bool all_short_text(const dftu_series& h, std::int64_t n,
                    std::uint32_t view_bytes);

/// Ids of the pairs (`comb[i]`, `next[i]`) in first-seen order, replacing
/// `comb`; on entry `first` holds the first row of each id of `comb`, on
/// return the first row of each pair, ascending. With `ordered` false the
/// ids are dense but not in first-seen order, which saves a pass.
void combine_value_ids(IdVector& comb, dstd::Span<const std::int32_t> next,
                       dstd::Vector<std::int64_t>& first, bool ordered = true);

/// The first row of each id of `gid` (ids below `groups`) that occurs, in
/// ascending order: the groups in first-seen order.
dstd::Vector<std::int64_t> first_rows_of_ids(dstd::Span<const std::int32_t> gid,
                                             std::size_t groups);

/// Each of the `n` rows' group over the key columns `keys` into `gid`: rows
/// whose keys are equal as value_ids compares them share an id. Ids lie
/// below `groups` but need not be dense. When they are dense and
/// `first_seen` is given, it gets the first row of each id, as
/// first_rows_of_ids gives it; else it is left empty. False for a column with
/// no per-row value, and with `raw_only_selection` also for a SELECTION key
/// that only the row-by-row ids would take.
bool key_group_ids(dstd::Span<const dftu_series* const> keys, std::int64_t n,
                   IdVector& gid, std::size_t& groups,
                   dstd::Vector<std::int64_t>* first_seen = nullptr,
                   bool raw_only_selection = false);

/// Folds key column number `c` of `n` rows into the composite ids `comb` and
/// their first rows `first`. Returns true once every row has its own id, when
/// the remaining columns cannot tell rows apart.
bool add_value_ids_column(const dftu_series& col, std::size_t c, std::int64_t n,
                          IdVector& comb, dstd::Vector<std::int64_t>& first);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_IDS_H
