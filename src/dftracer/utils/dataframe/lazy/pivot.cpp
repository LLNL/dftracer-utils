// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// Long->wide pivot, matching DataFrame::pivot. Pass 1 spools (index, on,
// value) and collects the distinct `on` values (the output columns, ascending
// as in the eager op). The spooled rows then go through the spilling group-by
// on (index, on) and the spilling sort on index, and the sorted cells are
// widened a batch of index values at a time, so memory is the budget plus one
// batch of output rows, not the input or the output. Rows with a null index are
// dropped; a null `on` makes a row of nulls. Output columns are data-dependent,
// reported via out_names().
class PivotCursor : public EndingCursor {
   public:
    PivotCursor(dstd::UniquePtr<Cursor> in, std::uint64_t budget,
                dstd::Vector<dstd::String> sch, dstd::String index,
                dstd::String on, dstd::String values, dstd::String agg,
                dstd::Vector<Field> fields)
        : first_(std::move(in)),
          spool_(budget / share::SPOOL),
          budget_(budget),
          sch_(std::move(sch)),
          index_(std::move(index)),
          on_(std::move(on)),
          values_(std::move(values)),
          agg_(std::move(agg)),
          fields_(std::move(fields)) {}

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return produced_;
    }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        const std::int64_t C = static_cast<std::int64_t>(col_of_.size());
        // One output row costs C cells of up to 16 bytes (the source value and
        // its take index), so a batch holds at most a fraction of the budget.
        const std::int64_t cap =
            budget_ == 0
                ? std::int64_t{1} << 20
                : std::max<std::int64_t>(
                      1, static_cast<std::int64_t>(budget_ / share::CHUNK) /
                             std::max<std::int64_t>(1, C * 16));
        const std::int64_t batch = max_rows > 0 ? std::min(max_rows, cap) : cap;
        while (true) {
            // `m` is the next sorted morsel and `ahead_` the one after it, so
            // an index value that continues into the next morsel is held
            // back and every other one leaves with this batch.
            dstd::Optional<Morsel> m = std::move(ahead_);
            ahead_.reset();
            if (!m && !eof_) {
                auto task = sorted_->next(batch);
                m = co_await std::move(task).or_fail();
                if (!m) eof_ = true;
                // This was the first read of the sort, which read every
                // spooled row for it.
                spool_.drop();
                gov_.spilled(0);
            }
            if (m && !eof_) {
                auto task = sorted_->next(batch);
                ahead_ = co_await std::move(task).or_fail();
                if (!ahead_) eof_ = true;
            }
            if (!m && pending_rows_ == 0) {
                if (emitted_ || !index_out_.valid())
                    co_return MorselResult(dstd::nullopt);
                emitted_ = true;
                co_return empty_output();
            }
            dstd::Vector<Series> idx, on, val, bits;
            if (pending_rows_ > 0) {
                idx.push_back(pending_[0].share());
                on.push_back(pending_[1].share());
                val.push_back(pending_[2].share());
                if (index_bits_) bits.push_back(pending_[3].share());
            }
            if (m) {
                idx.push_back(m->columns[0].share());
                on.push_back(m->columns[1].share());
                val.push_back(m->columns[2].share());
                if (index_bits_) bits.push_back(m->columns[3].share());
            }
            // The joins and the tail cut copy each part at most twice.
            auto join_room = admit([&] {
                std::size_t bytes = 0;
                for (const auto* parts : {&idx, &on, &val, &bits})
                    for (const Series& c : *parts)
                        bytes =
                            dstd::bits::add_sat(bytes, spill::flat_bytes(c));
                return dstd::bits::mul_sat(bytes, std::size_t{2});
            });
            if (!join_room) co_return join_room.error();
            auto idx_joined = joined(idx);
            if (!idx_joined) co_return idx_joined.error();
            auto on_joined = joined(on);
            if (!on_joined) co_return on_joined.error();
            auto val_joined = joined(val);
            if (!val_joined) co_return val_joined.error();
            Series ic = std::move(*idx_joined);
            Series oc = std::move(*on_joined);
            Series vc = std::move(*val_joined);
            Series bc;
            if (index_bits_) {
                auto bits_joined = joined(bits);
                if (!bits_joined) co_return bits_joined.error();
                bc = std::move(*bits_joined);
            }
            const std::int64_t n = ic.length();
            std::int64_t done = n;
            if (ahead_) {
                KeyRefusal refusal;
                dstd::Vector<Series> one;
                one.push_back(ic.share());
                const dstd::String last = row_key(one, n - 1, refusal);
                dstd::Vector<Series> next_idx;
                next_idx.push_back(ahead_->columns[0].share());
                if (row_key(next_idx, 0, refusal) == last) {
                    done = n - 1;
                    while (done > 0 && !refusal.refused() &&
                           row_key(one, done - 1, refusal) == last)
                        --done;
                }
                if (refusal.refused()) co_return refusal.error();
            }
            const std::int64_t rest = n - done;
            pending_.clear();
            if (rest > 0) {
                dstd::Vector<std::int64_t> tail(static_cast<std::size_t>(rest));
                std::iota(tail.begin(), tail.end(), done);
                pending_.push_back(ic.take(tail));
                pending_.push_back(oc.take(tail));
                pending_.push_back(vc.take(tail));
                if (index_bits_) pending_.push_back(bc.take(tail));
            }
            pending_rows_ = rest;
            if (done == 0) continue;
            emitted_ = true;
            join_room->release();
            co_return widen(ic, index_bits_ ? bc : ic, oc, vc, done);
        }
    }

    void close() override {
        first_.reset();
        sorted_.reset();
        spool_.drop();
        ahead_.reset();
        pending_ = dstd::Vector<Series>();
        uniq_col_ = Series();
        col_of_ = decltype(col_of_)();
        gov_.spilled(0);
    }

   private:
    // Under the hard cap the room for a copy of `need()` bytes, asked before
    // it is made. With no cap an empty reservation, and `need` is not run.
    template <class Need>
    static dstd::Result<memory::Reservation> admit(Need need) {
        if (memory::explicit_hard_cap() == 0) return memory::Reservation{};
        const std::size_t bytes = need();
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(bytes);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"pivot: no memory for {} bytes of "
                                         "copies">(dstd::Condition::OutOfMemory,
                                                   bytes));
        return room;
    }

    // The cells of `parts` as one materialized column.
    static dstd::Result<Series> joined(dstd::Span<const Series> parts) {
        if (parts.size() == 1) return parts[0].materialize();
        auto whole = concat_columns(column_ptrs(parts));
        if (!whole) return whole.error();
        return whole->materialize();
    }

    int idx_of(dstd::StringView name) const {
        auto it = std::find(sch_.begin(), sch_.end(), name);
        return it == sch_.end() ? -1 : static_cast<int>(it - sch_.begin());
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
        auto index_at = require_col(sch_, index_, "pivot");
        if (!index_at) co_return index_at.error();
        auto on_at = require_col(sch_, on_, "pivot");
        if (!on_at) co_return on_at.error();
        auto values_at = require_col(sch_, values_, "pivot");
        if (!values_at) co_return values_at.error();
        const int ii = *index_at;
        const int ci = *on_at;
        const int vi = *values_at;

        dstd::HashSet<dstd::String> seen;
        dstd::Vector<Series> distinct;
        for (;;) {
            auto task = first_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const Series& ic = m->columns[static_cast<std::size_t>(ii)];
            const Series& oc = m->columns[static_cast<std::size_t>(ci)];
            const Series& vc = m->columns[static_cast<std::size_t>(vi)];
            if (!index_proto_.valid()) {
                const dstd::Vector<std::int64_t> null_row{-1};
                index_proto_ = ic.take(null_row);
                on_proto_ = oc.take(null_row);
                value_proto_ = vc.take(null_row);
            }
            // A new pivot value keeps its key and a copy of its cell.
            auto distinct_room = admit([&] {
                constexpr std::size_t KEY_COPIES = 2;
                return dstd::bits::add_sat(
                    dstd::bits::mul_sat(spill::flat_bytes(oc), KEY_COPIES),
                    dstd::bits::mul_sat(static_cast<std::size_t>(m->rows),
                                        sizeof(dstd::String)));
            });
            if (!distinct_room) co_return distinct_room.error();
            auto distinct_ok = distinct_into(oc, seen, distinct);
            if (!distinct_ok) co_return distinct_ok;
            // The heap counts the new keys now.
            distinct_room->release();
            const std::int64_t nulls = ic.null_count();
            if (nulls < 0 || nulls > m->rows)
                co_return dstd::Error::from_format<
                    "pivot: a null count of {} for {} index rows">(
                    dstd::Condition::Internal, nulls, m->rows);
            const auto kept = static_cast<std::size_t>(m->rows - nulls);
            dstd::Vector<std::int64_t> keep;
            dstd::Vector<Series> cols;
            memory::Reservation keep_room;
            if (static_cast<std::int64_t>(kept) != m->rows) {
                auto room = admit([&] {
                    std::size_t need =
                        dstd::bits::mul_sat(kept, sizeof(std::int64_t));
                    for (const Series* c : {&ic, &oc, &vc})
                        need = dstd::bits::add_sat(
                            need, dstd::bits::add_sat(
                                      spill::part_flat_bytes(
                                          *c, kept,
                                          static_cast<std::size_t>(m->rows)),
                                      spill::child_index_bytes(*c)));
                    return need;
                });
                if (!room) co_return room.error();
                keep_room = std::move(*room);
                keep.reserve(kept);
                for (std::int64_t i = 0; i < m->rows; ++i)
                    if (!ic.is_null(i)) keep.push_back(i);
                if (keep.size() != kept)
                    co_return dstd::Error::from_format<
                        "pivot: {} index values are not null, the null count "
                        "gives {}">(dstd::Condition::Internal, keep.size(),
                                    kept);
            }
            if (static_cast<std::int64_t>(kept) == m->rows) {
                cols.push_back(ic.share());
                cols.push_back(oc.share());
                cols.push_back(vc.share());
            } else {
                cols.push_back(ic.take(keep));
                cols.push_back(oc.take(keep));
                cols.push_back(vc.take(keep));
            }
            auto added =
                spool_.add(std::move(cols), static_cast<std::int64_t>(kept));
            if (!added) co_return added;
            if (has_cap(budget_) && gov_.check(spool_.memory_bytes()) != 0) {
                auto spilled = spool_.spill();
                if (!spilled) co_return spilled.error();
                gov_.spilled(spool_.memory_bytes());
            }
        }
        gov_.settle();
        first_.reset();
        if (!index_proto_.valid() && fields_.size() == 3) {
            // No row came in: take the types from the plan when it has them.
            auto index = null_column_of(fields_[0], 1, "pivot", "no row");
            if (!index) co_return index.error();
            auto on = null_column_of(fields_[1], 1, "pivot", "no row");
            if (!on) co_return on.error();
            // With no row there is no value column, so a value type that
            // cannot be rebuilt does not reach the output.
            auto value = null_column_of(fields_[2], 1, "pivot", "no row");
            index_proto_ = std::move(*index);
            on_proto_ = std::move(*on);
            value_proto_ =
                value ? std::move(*value) : Series::nulls(TypeId::Int64, 1);
        }

        // The join of the distinct keys, its copy without nulls, its unique
        // take and the copy made FLAT are alive at once. The key map, the
        // label set and the labels then hold three more. Each value also has
        // its string heads, a node in the map and in the set, the unique
        // sort's index and the text of a number label.
        memory::Reservation uniq_room;
        if (!distinct.empty()) {
            auto room = admit([&] {
                constexpr std::size_t DISTINCT_COPIES = 7;
                constexpr std::size_t MAP_NODE_BYTES = 32;
                constexpr std::size_t HASH_NODES = 2;
                constexpr std::size_t SORT_INDEX_BYTES =
                    2 * sizeof(std::int64_t);
                constexpr std::size_t NUMBER_LABEL_BYTES = 32;
                constexpr std::size_t LABEL_COPIES = 2;
                constexpr std::size_t PER_VALUE =
                    3 * sizeof(dstd::String) + HASH_NODES * MAP_NODE_BYTES +
                    SORT_INDEX_BYTES + LABEL_COPIES * NUMBER_LABEL_BYTES;
                std::size_t bytes = 0;
                std::size_t values = 0;
                for (const Series& d : distinct) {
                    bytes = dstd::bits::add_sat(bytes, spill::flat_bytes(d));
                    values = dstd::bits::add_sat(
                        values, static_cast<std::size_t>(d.length()));
                }
                return dstd::bits::add_sat(
                    dstd::bits::mul_sat(bytes, DISTINCT_COPIES),
                    dstd::bits::mul_sat(values, PER_VALUE));
            });
            if (!room) co_return room.error();
            uniq_room = std::move(*room);
        }
        if (!distinct.empty()) {
            auto all = concat_columns(column_ptrs(distinct));
            if (!all) co_return all.error();
            uniq_col_ = all->drop_nulls().unique().materialize();
        }
        // Every pivot value null: no value columns, as in the eager pivot.
        const std::int64_t C = uniq_col_.valid() ? uniq_col_.length() : 0;
        dstd::Vector<Series> one;
        one.push_back(uniq_col_.share());
        KeyRefusal refusal;
        for (std::int64_t c = 0; c < C; ++c)
            col_of_.emplace(row_key(one, c, refusal), c);
        if (refusal.refused()) co_return refusal.error();
        produced_.push_back(index_);
        dstd::HashSet<dstd::String> labels;
        for (std::int64_t c = 0; c < C; ++c) {
            dstd::String label = cell_to_string(uniq_col_, c);
            if (label == index_)
                co_return invalid_argument<
                    "pivot: the value '{}' of column '{}' clashes with the "
                    "index column of that name">(index_, on_);
            if (!labels.insert(label).second)
                co_return invalid_argument<
                    "pivot: two values of column '{}' give the same column "
                    "name '{}'">(on_, label);
            produced_.push_back(std::move(label));
        }
        // The heap counts the keys, the map and the labels now.
        uniq_room.release();
        if (index_proto_.valid()) {
            auto shaped = output_shape(C);
            if (!shaped) co_return shaped;
        }

        const dstd::String i_name = "__dftu_pivot_index__";
        const dstd::String o_name = "__dftu_pivot_on__";
        const dstd::String v_name = "__dftu_pivot_value__";
        auto reader = spool_.reader();
        if (!reader) co_return reader.error();
        // first and last take a cell's row as it is, null or not, as the
        // eager op does: the stable sort keeps each index value's rows in
        // input order and widen picks the row. A group-by first skips nulls.
        first_only_ = agg_ == "first";
        dstd::UniquePtr<Cursor> cells = std::move(*reader);
        dstd::Vector<dstd::String> cell_names{i_name, o_name, v_name};
        memory::detail::Scope scope{gov_.run()};
        if (!first_only_ && agg_ != "last") {
            auto agg = agg_from_string(agg_);
            if (!agg) co_return agg.error();
            // A float group key comes back canonical (0.0 for -0.0, one NaN);
            // the index's first row keeps the bits the eager op gives.
            auto grouped = make_group_by(
                std::move(cells),
                dstd::Vector<dstd::String>{i_name, o_name, v_name},
                dstd::Vector<dstd::String>{i_name, o_name},
                dstd::Vector<GroupAgg>{GroupAgg{*agg, v_name, "v"},
                                       GroupAgg{Agg::First, i_name, "i"}},
                budget_ / share::SPOOL);
            if (!grouped) co_return grouped.error();
            cells = std::move(*grouped);
            cell_names = {i_name, o_name, "v", "i"};
            index_bits_ = true;
        }
        auto sorted =
            make_sort_merge(std::move(cells), std::move(cell_names),
                            dstd::Vector<dstd::String>{i_name},
                            dstd::Vector<bool>{false}, budget_ / share::SPOOL);
        if (!sorted) co_return sorted.error();
        sorted_ = std::move(*sorted);
        co_return dstd::Result<void>{};
    }

    // `rows` leading rows of the three sorted cell columns hold whole index
    // values; each distinct index value becomes one output row.
    // `ib` holds the index values to emit; `ic` the ones that group the rows.
    MorselResult widen(const Series& ic, const Series& ib, const Series& oc,
                       const Series& vc, std::int64_t rows) const {
        KeyRefusal refusal;
        const std::int64_t C = static_cast<std::int64_t>(col_of_.size());
        dstd::Vector<Series> ione, cone;
        ione.push_back(ic.share());
        // The group-by may widen the key (Float32 comes back Float64), and
        // col_of_ keys the bytes of the pivot column's own type.
        cone.push_back(!uniq_col_.valid() || oc.type() == uniq_col_.type()
                           ? oc.share()
                           : oc.cast(uniq_col_.type()));
        // The cell table holds C sources a distinct index value, at most
        // one a row.
        auto table_room = admit([&] {
            const auto table = dstd::bits::mul_sat(
                static_cast<std::size_t>(std::max<std::int64_t>(rows, 0)),
                dstd::bits::add_sat(
                    static_cast<std::size_t>(C) * sizeof(std::int64_t),
                    sizeof(std::int64_t)));
            constexpr std::size_t STRING_GROWTH = 2;
            const auto index_key = spill::max_key_bytes(*ic.handle());
            const auto active = std::max(
                index_key, spill::max_key_bytes(*cone.front().handle()));
            return dstd::bits::add_sat(
                table,
                dstd::bits::mul_sat(STRING_GROWTH,
                                    dstd::bits::add_sat(index_key, active)));
        });
        if (!table_room) return table_room.error();
        dstd::Vector<std::int64_t> first_row;
        dstd::Vector<std::int64_t> cell_src;
        dstd::String prev;
        std::size_t occupied = 0;
        for (std::int64_t i = 0; i < rows; ++i) {
            {
                dstd::String key = row_key(ione, i, refusal);
                if (first_row.empty() || key != prev) {
                    first_row.push_back(i);
                    cell_src.resize(
                        cell_src.size() + static_cast<std::size_t>(C), -1);
                    prev = std::move(key);
                }
            }
            if (oc.is_null(i)) continue;
            auto it = col_of_.find(row_key(cone, i, refusal));
            if (it == col_of_.end()) continue;
            std::int64_t& slot =
                cell_src[(first_row.size() - 1) * static_cast<std::size_t>(C) +
                         static_cast<std::size_t>(it->second)];
            if (slot < 0) ++occupied;
            if (!first_only_ || slot < 0) slot = i;
        }
        if (refusal.refused()) return refusal.error();
        table_room->release();
        const std::size_t R = first_row.size();
        // The output: the index rows and, a value column at a time, its take
        // index, its cells and a cast of them. Each source row fills at most
        // one cell with text or nested bytes, but every cell, null or not,
        // holds a fixed-width value.
        auto out_room = admit([&] {
            constexpr std::size_t CELL_COPIES = 2;
            const auto n_rows =
                static_cast<std::size_t>(std::max<std::int64_t>(rows, 1));
            const std::size_t cells =
                dstd::bits::mul_sat(R, static_cast<std::size_t>(C));
            const TypeId vt = vc.type();
            const bool var = vt == TypeId::String ||
                             vt == TypeId::LargeString ||
                             vt == TypeId::Binary ||
                             vt == TypeId::LargeBinary || is_nested(vt);
            const std::size_t per_cell =
                dstd::bits::mul_sat(spill::flat_bytes(vc) / n_rows + 1, cells);
            // A struct or fixed-size list fills its children for a null cell
            // too, so it counts every cell like a fixed-width value.
            const bool fills_nulls =
                vt == TypeId::Struct || vt == TypeId::FixedSizeList;
            // A text or list cell, null or not, also holds an offset and a
            // validity bit, and a list take indexes each child value.
            constexpr std::size_t VAR_CELL_BYTES = sizeof(std::int64_t) + 1;
            const std::size_t var_cells = dstd::bits::add_sat(
                dstd::bits::mul_sat(cells, VAR_CELL_BYTES),
                dstd::bits::add_sat(
                    spill::child_index_bytes(vc),
                    dstd::bits::mul_sat(
                        cells - occupied,
                        spill::null_child_index_bytes(*vc.handle()))));
            const std::size_t cell_bytes =
                !var ? per_cell
                : fills_nulls
                    ? dstd::bits::add_sat(
                          std::max(spill::part_flat_bytes(vc, cells, n_rows),
                                   per_cell),
                          var_cells)
                    : dstd::bits::add_sat(
                          spill::part_flat_bytes(vc, cells, n_rows), var_cells);
            return dstd::bits::add_sat(
                dstd::bits::add_sat(
                    dstd::bits::mul_sat(spill::part_flat_bytes(ib, R, n_rows),
                                        CELL_COPIES),
                    dstd::bits::mul_sat(dstd::bits::add_sat(cells, R),
                                        sizeof(std::int64_t))),
                dstd::bits::mul_sat(cell_bytes, CELL_COPIES));
        });
        if (!out_room) return out_room.error();
        DataFrame out;
        out.names.push_back(dstd::SharedString{index_});
        Series index = take_as(ib, first_row, index_out_);
        if (!index.valid())
            return invalid_argument<
                "pivot: cannot give index column '{}' its "
                "eager type">(index_);
        out.columns.push_back(std::move(index));
        dstd::Vector<std::int64_t> ti(R);
        for (std::int64_t c = 0; c < C; ++c) {
            for (std::size_t r = 0; r < R; ++r)
                ti[r] = cell_src[r * static_cast<std::size_t>(C) +
                                 static_cast<std::size_t>(c)];
            out.names.push_back(
                dstd::SharedString{produced_[static_cast<std::size_t>(c) + 1]});
            Series cells = take_as(vc, ti, value_out_);
            if (!cells.valid())
                return invalid_argument<
                    "pivot: cannot give the cells of column "
                    "'{}' their eager type">(values_);
            out.columns.push_back(std::move(cells));
        }
        return MorselResult(morsel_of(std::move(out)));
    }

    // The rows `at` of `src`, cast to the type of `like` when it is known.
    static Series take_as(const Series& src, dstd::Span<const std::int64_t> at,
                          const Series& like) {
        Series out = src.take(at).materialize();
        if (like.valid() && out.type() != like.type())
            out = out.cast(like.type());
        return out;
    }

    // The eager pivot of one null-index row gives the output column types:
    // the group-by widens narrow keys and values, the eager op does not.
    dstd::Result<void> output_shape(std::int64_t C) {
        DataFrame probe;
        probe.names.push_back(dstd::SharedString{index_});
        probe.columns.push_back(index_proto_.share());
        probe.names.push_back(dstd::SharedString{index_ + "_on"});
        probe.columns.push_back(
            C > 0 ? uniq_col_.take(dstd::Vector<std::int64_t>{0})
                  : on_proto_.share());
        probe.names.push_back(dstd::SharedString{index_ + "_values"});
        probe.columns.push_back(value_proto_.share());
        auto shape =
            pivot(probe, index_, index_ + "_on", index_ + "_values", agg_);
        if (!shape) return shape.error();
        index_out_ = shape->columns[0].materialize();
        if (C > 0) value_out_ = shape->columns[1].materialize();
        return {};
    }

    // No index value survived: the index column and the value columns, empty.
    MorselResult empty_output() const {
        DataFrame out;
        for (std::size_t c = 0; c < produced_.size(); ++c) {
            out.names.push_back(dstd::SharedString{produced_[c]});
            out.columns.push_back(c == 0 ? index_out_.share()
                                         : value_out_.share());
        }
        return MorselResult(morsel_of(std::move(out)));
    }

    // Append the first-occurrence non-null cells of `col` to `chunks`.
    static dstd::Result<void> distinct_into(const Series& col,
                                            dstd::HashSet<dstd::String>& seen,
                                            dstd::Vector<Series>& chunks) {
        dstd::Vector<Series> one;
        one.push_back(col.share());
        dstd::Vector<std::int64_t> keep;
        KeyRefusal refusal;
        for (std::int64_t i = 0; i < col.length(); ++i)
            if (!col.is_null(i) && seen.insert(row_key(one, i, refusal)).second)
                keep.push_back(i);
        if (refusal.refused()) return refusal.error();
        if (!keep.empty()) chunks.push_back(col.take(keep));
        return {};
    }

    Governor gov_{"pivot"};
    dstd::UniquePtr<Cursor> first_, sorted_;
    spill::Spool spool_;
    std::uint64_t budget_;
    dstd::Vector<dstd::String> sch_;
    dstd::String index_, on_, values_, agg_;
    bool eof_ = false;
    dstd::Vector<Field> fields_;
    Series uniq_col_;
    // One null row of the index, on and value columns, and the empty
    // output columns of the eager pivot.
    Series index_proto_, on_proto_, value_proto_, index_out_, value_out_;
    bool emitted_ = false;
    bool first_only_ = false;
    // The sorted cells carry the index's first-row bits as a fourth column.
    bool index_bits_ = false;
    dstd::HashMap<dstd::String, std::int64_t> col_of_;
    dstd::Vector<Series> pending_;
    std::int64_t pending_rows_ = 0;
    dstd::Optional<Morsel> ahead_;
    dstd::Vector<dstd::String> produced_;
};

}  // namespace

namespace lazy_internal {

CursorResult make_pivot(dstd::UniquePtr<Cursor> in, std::uint64_t budget,
                        dstd::Vector<dstd::String> sch, dstd::String index,
                        dstd::String on, dstd::String values, dstd::String agg,
                        dstd::Vector<Field> fields) {
    return dstd::make_unique<PivotCursor>(
        std::move(in), budget, std::move(sch), std::move(index), std::move(on),
        std::move(values), std::move(agg), std::move(fields));
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
