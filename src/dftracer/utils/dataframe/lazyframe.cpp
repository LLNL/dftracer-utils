// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dataframe/agg.h>        // streaming group-by state
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/batch_ops.h>  // concat_columns, take, concat
#include <dftracer/utils/dataframe/field_stat.h>  // FieldStat (describe)
#include <dftracer/utils/dataframe/grace_join.h>  // GraceJoin (join cursor)
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>  // row_key, cell_to_string
#include <dftracer/utils/dataframe/internal/column_data.h>  // dftu_series (typed null templates)
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>  // dataframe_handle_wrap/take
#include <dftracer/utils/dataframe/internal/decimal.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>  // expr_handle_wrap/unwrap
#include <dftracer/utils/dataframe/internal/file_format_registry.h>
#include <dftracer/utils/dataframe/internal/fingerprint.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/join_names.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/internal/lazyframe_handle.h>
#include <dftracer/utils/dataframe/internal/morsel_frame.h>
#include <dftracer/utils/dataframe/internal/native_transform.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/internal/node_registry.h>  // find_node
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/rest_column.h>
#include <dftracer/utils/dataframe/internal/run_counters.h>
#include <dftracer/utils/dataframe/internal/schema_types.h>  // dftu_schema
#include <dftracer/utils/dataframe/internal/spill.h>  // external-merge spill
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/join.h>            // HashJoin (join cursor)
#include <dftracer/utils/dataframe/kernels/field_stat.h>  // field_stat_reduce (SIMD)
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazy/numeric.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/parallel.h>  // parallel_for (parallel sinks)
#include <dftracer/utils/dataframe/types.h>     // byte_width, buffer_bytes
#include <dftracer/utils/dataframe/udaf_registry.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash/hash.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>  // compute_memory_budget
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/allocator.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <atomic>
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <queue>
#include <stdexcept>
#include <string>
#include <typeindex>
#include <typeinfo>
#include <utility>
#include <variant>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

Cursor::~Cursor() = default;

namespace {

// Keeps rows where `pred` is true; pulls upstream until it has a non-empty
// morsel or the input ends.
// Drain a chunk generator to a single DataFrame.
coro::CoroTask<void> column_task(const dstd::Function<void(std::size_t)>* fn,
                                 std::size_t c) {
    (*fn)(c);
    co_return;
}

// Runs fn(c) for every column c, in parallel on the current executor if any.
coro::CoroTask<void> each_column(std::size_t n,
                                 dstd::Function<void(std::size_t)> fn) {
    if (n < 2 || coro::Executor::current() == nullptr) {
        for (std::size_t c = 0; c < n; ++c) fn(c);
        co_return;
    }
    auto columns_scope = [&fn, n](coro::Scope& scope) -> coro::CoroTask<void> {
        dstd::Vector<coro::SpawnFuture<void>> tasks;
        tasks.reserve(n);
        for (std::size_t c = 0; c < n; ++c)
            tasks.push_back(
                scope.spawn_future([&fn, c]() { return column_task(&fn, c); }));
        for (auto& task : tasks) co_await task;
        co_return;
    };
    co_await coro::with_scope(columns_scope);
}

// Collects parts of one result. Once the parts held in memory pass `budget`,
// every later part is written to one unlinked spill file and held as mapped
// columns.
class PartHolder {
   public:
    explicit PartHolder(std::uint64_t budget) : budget_(budget) {}

    dstd::Result<void> add(DataFrame&& df) {
        if (budget_ != memory::NO_SPILL_BUDGET) {
            if (held_ > budget_) {
                if (!file_) {
                    auto file = spill::PartFile::create();
                    if (!file) return file.error();
                    file_ = std::move(*file);
                }
                auto spilled = file_->append(df.columns);
                if (!spilled) return spilled.error();
                df.columns = std::move(*spilled);
            } else {
                held_ += spill::new_buffer_bytes(df.columns, seen_);
            }
        }
        parts_.push_back(std::move(df));
        return {};
    }
    dstd::Vector<DataFrame> take() { return std::move(parts_); }

   private:
    std::uint64_t budget_;
    dstd::Vector<DataFrame> parts_;
    dstd::UniquePtr<spill::PartFile> file_;
    std::uint64_t held_ = 0;
    dstd::HashSet<const void*, dstd::PtrHash> seen_;
};

// The parts reach ConcatPlan as they arrived and it aligns them to the output
// schema, so a part that needs a type conversion or a null fill is copied back
// in memory for that column only. At least two parts.
coro::CoroTask<dstd::Result<DataFrame>> join_parts(
    dstd::Vector<DataFrame> parts) {
    dstd::Vector<const DataFrame*> ptrs;
    ptrs.reserve(parts.size());
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    auto made = ConcatPlan::make(ptrs, concat_how_for(parts));
    if (!made) co_return made.error();
    const ConcatPlan& plan = *made;
    DataFrame out;
    out.names = plan.names();
    out.columns.resize(out.names.size());
    dstd::Vector<dstd::Optional<dstd::Error>> failed(out.columns.size());
    co_await each_column(out.columns.size(),
                         [&plan, &out, &failed](std::size_t c) {
                             auto column = chunked_column(plan.chunks(c));
                             if (column)
                                 out.columns[c] = std::move(*column);
                             else
                                 failed[c] = column.error();
                         });
    for (auto& f : failed)
        if (f) co_return *f;
    co_return out;
}

coro::CoroTask<dstd::Result<DataFrame>> drain_stream(
    coro::AsyncGenerator<dstd::Result<DataFrame>> gen,
    std::uint64_t budget = memory::NO_SPILL_BUDGET) {
    PartHolder holder(budget);
    for (;;) {
        auto df = co_await gen.next();
        if (!df) break;
        if (!*df) co_return df->error();
        auto added = holder.add(std::move(**df));
        if (!added) co_return added.error();
    }
    dstd::Vector<DataFrame> parts = holder.take();
    if (parts.empty()) co_return DataFrame{};
    // A single chunk needs no merge - concat cannot rejoin a nested
    // (List/Struct) column, which a single already-complete chunk (e.g. a
    // resident source's one morsel) may carry.
    if (parts.size() == 1) co_return std::move(parts[0]);
    co_return co_await join_parts(std::move(parts));
}

// Drain a Cursor to a single DataFrame: for a pipeline breaker (take, reverse,
// sort_by_multi) whose eager op has no incremental form and needs every row at
// once. An input with no morsel is typed from `fields`, the plan's schema at
// this point, matched by name.
coro::CoroTask<dstd::Result<DataFrame>> drain_cursor(
    Cursor& c, dstd::Vector<dstd::String> sch, dstd::Vector<Field> fields,
    std::int64_t max_rows, dstd::String who,
    std::uint64_t budget = memory::NO_SPILL_BUDGET) {
    PartHolder holder(budget);
    const dstd::Vector<dstd::SharedString> shared_sch =
        dstd::make_shared_strings(sch);
    for (;;) {
        auto next = c.next(max_rows);
        auto m = co_await std::move(next).or_fail();
        if (!m) break;
        DataFrame df;
        df.names = shared_sch;
        df.columns = std::move(m->columns);
        auto added = holder.add(std::move(df));
        if (!added) co_return added.error();
    }
    dstd::Vector<DataFrame> parts = holder.take();
    if (parts.empty()) {
        DataFrame e;
        e.columns.reserve(sch.size());
        for (const dstd::String& name : sch) {
            if (name == REST_COLUMN) {
                e.columns.push_back(
                    struct_of_length(dstd::Vector<dstd::String>{}, {}, 0));
                continue;
            }
            const auto f =
                std::find_if(fields.begin(), fields.end(),
                             [&](const Field& x) { return x.name == name; });
            auto empty = null_column_of(
                f != fields.end() ? *f
                                  : Field{name, scalar(TypeId::Unknown), true},
                0, who, "the input has no rows");
            if (!empty) co_return empty.error();
            e.columns.push_back(std::move(*empty));
        }
        e.names = dstd::make_shared_strings(sch);
        co_return e;
    }
    if (parts.size() == 1) co_return std::move(parts[0]);
    co_return co_await join_parts(std::move(parts));
}

dstd::Result<void> unpack_rest(DataFrame& f, NameCache& cache) {
    const int at = column_index_of(f.names, REST_COLUMN);
    if (at < 0) return {};
    const Series rest = std::move(f.columns[static_cast<std::size_t>(at)]);
    f.names.erase(f.names.begin() + at);
    f.columns.erase(f.columns.begin() + at);
    DataFrame fields = rest_fields(rest, &cache);
    for (std::size_t i = 0; i < fields.names.size(); ++i) {
        if (fields.names[i].view().find('\0') != dstd::StringView::npos)
            return invalid_argument<
                "a column the scan returned holds a NUL byte in its name, "
                "which a column name cannot hold">();
        if (column_index_of(f.names, fields.names[i]) >= 0)
            return invalid_argument<
                "column '{}' is both a plan column and a column the scan "
                "returned beyond the plan's schema; rename or drop one of "
                "them">(dstd::StringView{fields.names[i]});
        f.names.push_back(std::move(fields.names[i]));
        f.columns.push_back(std::move(fields.columns[i]));
    }
    return {};
}

// Build one standalone DataFrame from a morsel. Names come from the morsel's
// own schema (streaming, self-describing), else the cursor's data-dependent
// out_names(), else the static plan schema.
dstd::Result<DataFrame> frame_from_morsel(
    Morsel&& m, NameCache& cache, dstd::Span<const dstd::String> static_names,
    const dstd::Optional<dstd::Vector<dstd::String>>& out_names) {
    DataFrame out;
    out.columns = std::move(m.columns);
    if (!m.name_ids().empty()) {
        out.names.reserve(m.name_ids().size());
        for (std::uint32_t id : m.name_ids())
            out.names.push_back(cache.shared(m.dyn->intern->resolve(id)));
    } else {
        // A cursor that reports out_names() names columns from the data, so
        // that schema can change between morsels; the static one cannot.
        out.names =
            out_names ? cache.schema(*out_names) : cache.fixed(static_names);
    }
    auto unpacked = unpack_rest(out, cache);
    if (!unpacked) return unpacked.error();
    return out;
}

// The rows of `m` where `mask` is true. Dropping rows can only shrink the
// surviving set of an already-ordered column - it cannot move one kept row
// before another - so the ordering claim on the input survives unchanged.
MorselResult keep_masked_rows(Morsel&& m, const Series& mask) {
    // Under the hard cap the kept rows' copy made FLAT is asked first. The
    // heap counts it once it is made.
    memory::Reservation kept_room;
    if (memory::config().hard_cap != 0 && m.rows > 0) {
        dstd::Vector<std::uint8_t> bits(
            static_cast<std::size_t>((m.rows + 7) / 8), 0);
        mask_row_bits(*mask.handle(), 0, m.rows, bits.data());
        const std::size_t kept =
            dstd::bits::popcount_bytes(bits.data(), bits.size());
        const auto rows = static_cast<std::size_t>(m.rows);
        // The kept rows' index, then each column's copy and, for a nested
        // column, the index of its kept child values.
        std::size_t need = dstd::bits::mul_sat(kept, sizeof(std::int64_t));
        for (const Series& c : m.columns)
            need = dstd::bits::add_sat(
                need, dstd::bits::add_sat(spill::part_flat_bytes(c, kept, rows),
                                          spill::child_index_bytes(c)));
        kept_room = memory::detail::current_pool().try_reserve(need);
        if (!kept_room)
            return dstd::Unexpected(
                dstd::Error::from_format<"filter: no memory for {} bytes of "
                                         "kept rows">(
                    dstd::Condition::OutOfMemory, need));
    }
    DataFrame tmp;
    tmp.names.assign(m.columns.size(), dstd::SharedString());
    for (Series& c : m.columns) tmp.columns.push_back(c.share());
    DataFrame kept = tmp.filter(mask);
    Morsel out;
    out.columns.reserve(kept.columns.size());
    for (const Series& c : kept.columns) out.columns.push_back(c.materialize());
    out.rows = out.columns.empty() ? 0 : out.columns.front().length();
    if (out.rows == 0) return dstd::Optional<Morsel>{};
    out.ordering = m.ordering;
    out.ordered_column = m.ordered_column;
    out.ordered_descending = m.ordered_descending;
    return out;
}

class FilterCursor : public RowFilterCursor<FilterCursor> {
    friend class RowFilterCursor<FilterCursor>;

   public:
    FilterCursor(dstd::UniquePtr<Cursor> in, Expr pred)
        : RowFilterCursor<FilterCursor>(std::move(in)),
          pred_(std::move(pred)) {}

   private:
    // Dropping rows can only shrink the surviving set of an already-ordered
    // column - it cannot move one kept row before another - so a ByColumn
    // claim on the input survives filtering unchanged.
    MorselResult apply(Morsel&& m) {
        auto evaluated = eval(pred_, column_ptrs(m.columns));
        if (!evaluated) return evaluated.error();
        Series mask = std::move(*evaluated);
        return keep_masked_rows(std::move(m), mask);
    }

   public:
    // Same columns in and out, and dropping rows commutes with a row-wise
    // narrowing, so the predicate passes up unchanged.
    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        co_return co_await in_->narrow(predicate);
    }

   private:
    Expr pred_;
};

// Keeps rows where a precomputed mask is true. The mask is fixed against this
// op's own input stream, one flag per row in order, so each morsel consumes
// the matching slice as it goes by - streams like FilterCursor.
class FilterMaskCursor : public RowFilterCursor<FilterMaskCursor> {
    friend class RowFilterCursor<FilterMaskCursor>;

   public:
    FilterMaskCursor(dstd::UniquePtr<Cursor> in, Series mask)
        : RowFilterCursor<FilterMaskCursor>(std::move(in)),
          mask_(std::move(mask)) {}

   private:
    MorselResult apply(Morsel&& m) {
        const std::int64_t n = m.rows;
        if (off_ + n > mask_.length())
            return invalid_argument<"filter_mask: mask shorter than input">();
        // Series::slice only supports byte-per-element FLAT types, not the
        // bit-packed Bool layout, so the sub-mask is re-packed by hand
        // instead (same bit math as IsDupCursor's mask build). A null mask row
        // selects nothing, as flat_mask_to_indices decides it.
        const dftu_series* mk = mask_.handle();
        dstd::Vector<std::uint8_t> sub(static_cast<std::size_t>((n + 7) / 8),
                                       0);
        dftracer::utils::dataframe::mask_row_bits(*mk, off_, n, sub.data());
        off_ += n;
        Series sub_mask = Series::flat(TypeId::Bool, sub.data(), n);
        return keep_masked_rows(std::move(m), sub_mask);
    }

    Series mask_;
    std::int64_t off_ = 0;
};

// Projects columns by index (share, no copy).
class SelectCursor : public MapCursor<SelectCursor> {
    friend class MapCursor<SelectCursor>;

   public:
    SelectCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<int> idx)
        : MapCursor<SelectCursor>(std::move(in)), idx_(std::move(idx)) {}

    // Drop mode: the last selected column is the rest column, and its fields
    // survive except the named ones.
    SelectCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<int> idx,
                 dstd::HashSet<dstd::String> rest_drop)
        : MapCursor<SelectCursor>(std::move(in)),
          idx_(std::move(idx)),
          rest_drop_(std::move(rest_drop)) {}

   private:
    // Selection keeps rows and their order, but renumbers columns; a
    // ByColumn claim survives only if the ordered column is still present,
    // and must be remapped to its new position.
    Morsel apply(Morsel&& m) {
        Morsel out;
        out.rows = m.rows;
        out.batch_index = m.batch_index;
        out.ordering = m.ordering;
        out.ordered_descending = m.ordered_descending;
        if (m.ordering == Ordering::ByColumn) {
            auto it = std::find(idx_.begin(), idx_.end(), m.ordered_column);
            if (it != idx_.end())
                out.ordered_column =
                    static_cast<std::int32_t>(it - idx_.begin());
            else
                out.ordering = Ordering::Unordered;
        }
        out.columns.reserve(idx_.size());
        for (int i : idx_) out.columns.push_back(m.columns[i].share());
        if (rest_drop_) {
            DataFrame fields = rest_fields(out.columns.back(), &names_);
            dstd::Vector<dstd::SharedString> names;
            dstd::Vector<Series> kept;
            for (std::size_t i = 0; i < fields.names.size(); ++i) {
                if (rest_drop_->count(fields.names[i])) continue;
                names.push_back(std::move(fields.names[i]));
                kept.push_back(std::move(fields.columns[i]));
            }
            out.columns.back() = struct_of_length(
                std::move(names), std::move(kept), out.columns.back().length());
        }
        return out;
    }

   public:
    // Output column i is input column idx_[i]; a reference past the
    // selection has no input column and stops the forwarding.
    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        if (expr_max_col(predicate) >= static_cast<std::int32_t>(idx_.size()))
            co_return false;
        dstd::Vector<std::int32_t> map(idx_.begin(), idx_.end());
        co_return co_await in_->narrow(expr_remap_cols(predicate, map));
    }

   private:
    mutable NameCache names_;
    dstd::Vector<int> idx_;
    dstd::Optional<dstd::HashSet<dstd::String>> rest_drop_;
};

// Renames the fields of the rest column, the last one; the plan columns are
// renamed by the plan schema alone and pass through untouched.
class RenameRestCursor : public Cursor {
   public:
    RenameRestCursor(dstd::UniquePtr<Cursor> in,
                     dstd::HashMap<dstd::String, dstd::String> map,
                     dstd::HashSet<dstd::String> plan_out)
        : in_(std::move(in)),
          map_(std::move(map)),
          plan_out_(std::move(plan_out)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto task = in_->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) co_return dstd::nullopt;
        auto applied = apply(*m);
        if (!applied) co_return applied.error();
        co_return std::move(m);
    }

    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        if (!in_->try_next(max_rows, out)) return false;
        if (out && *out) {
            auto applied = apply(**out);
            if (!applied) out = applied.error();
        }
        return true;
    }

    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        co_return co_await in_->narrow(predicate);
    }

   private:
    dstd::Result<void> apply(Morsel& m) const {
        DataFrame fields = rest_fields(m.columns.back(), &names_);
        dstd::HashSet<dstd::String> seen;
        dstd::Vector<dstd::String> names = dstd::to_strings(fields.names);
        for (dstd::String& n : names) {
            auto it = map_.find(n);
            if (it != map_.end()) n = it->second;
            if (plan_out_.count(n) || !seen.insert(n).second)
                return invalid_argument<
                    "rename_columns: column name '{}' is used by two columns "
                    "after the rename">(n);
        }
        m.columns.back() = struct_of_length(names, std::move(fields.columns),
                                            m.columns.back().length());
        return {};
    }

    dstd::UniquePtr<Cursor> in_;
    mutable NameCache names_;
    dstd::HashMap<dstd::String, dstd::String> map_;
    dstd::HashSet<dstd::String> plan_out_;
};

// Lays a self-describing source morsel (name_ids set) out as the plan schema,
// by name, so every positional op above sees column i as schema column i. A
// column the morsel lacks is null of its declared type. With `rest`, the
// columns the schema does not declare follow as one rest column, a Struct of
// them in batch order (no fields for a morsel without any); without it they
// are dropped. A morsel without name_ids is already aligned.
class AlignCursor : public MapCursor<AlignCursor> {
    friend class MapCursor<AlignCursor>;

   public:
    AlignCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<Field> fields,
                bool rest)
        : MapCursor<AlignCursor>(std::move(in)),
          fields_(std::move(fields)),
          rest_(rest) {}

    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        co_return co_await in_->narrow(predicate);
    }

    coro::CoroTask<std::uint64_t> reclaim(std::uint64_t want) override {
        co_return co_await in_->reclaim(want);
    }

   private:
    Morsel apply(Morsel&& m) {
        if (m.name_ids().empty()) {
            if (rest_)
                m.columns.push_back(
                    struct_of_length(dstd::Vector<dstd::String>{}, {}, m.rows));
            return std::move(m);
        }
        Morsel out;
        out.rows = m.rows;
        out.batch_index = m.batch_index;
        out.ordering =
            m.ordering == Ordering::ByColumn ? Ordering::Unordered : m.ordering;
        const dstd::Vector<std::uint32_t>& ids = m.name_ids();
        out.columns.reserve(fields_.size() + (rest_ ? 1 : 0));
        dstd::Vector<char> used(ids.size(), 0);
        for (std::size_t f = 0; f < fields_.size(); ++f) {
            std::size_t at = ids.size();
            for (std::size_t c = 0; c < ids.size(); ++c)
                if (m.dyn->intern->resolve(ids[c]) == fields_[f].name) {
                    at = c;
                    break;
                }
            if (at < ids.size()) {
                if (m.ordering == Ordering::ByColumn &&
                    static_cast<std::int32_t>(at) == m.ordered_column) {
                    out.ordering = Ordering::ByColumn;
                    out.ordered_column = static_cast<std::int32_t>(f);
                    out.ordered_descending = m.ordered_descending;
                }
                used[at] = 1;
                out.columns.push_back(std::move(m.columns[at]));
                continue;
            }
            // A column of no known type and no values here: the concat of
            // the morsels gives it the type of those that have values.
            const TypeId t = fields_[f].type.id == TypeId::Unknown
                                 ? TypeId::Int64
                                 : fields_[f].type.id;
            out.columns.push_back(Series::nulls(t, m.rows));
        }
        if (rest_) {
            dstd::Vector<dstd::String> names;
            dstd::Vector<Series> extra;
            for (std::size_t c = 0; c < ids.size(); ++c) {
                if (used[c]) continue;
                names.emplace_back(m.dyn->intern->resolve(ids[c]));
                extra.push_back(m.columns[c].materialize());
            }
            out.columns.push_back(
                struct_of_length(std::move(names), std::move(extra), m.rows));
        }
        return out;
    }

    dstd::Vector<Field> fields_;
    bool rest_;
};

// Adds or replaces one column from an expr.
class WithColumnCursor : public MapCursor<WithColumnCursor> {
    friend class MapCursor<WithColumnCursor>;

   public:
    // With `rest`, the input's last column is the rest column and a new
    // column goes before it; `width` counts the columns before it.
    WithColumnCursor(dstd::UniquePtr<Cursor> in, Expr e, int replace,
                     std::size_t width, bool rest)
        : MapCursor<WithColumnCursor>(std::move(in)),
          expr_(std::move(e)),
          replace_(replace),
          width_(width),
          rest_(rest) {}

   private:
    // Adding a column, or replacing one other than the ordered column,
    // leaves row order and every other column's position untouched. Replacing
    // the ordered column itself invalidates the claim: the new values have no
    // known relation to it.
    MorselResult apply(Morsel&& m) {
        auto evaluated = eval(expr_, column_ptrs(m.columns));
        if (!evaluated) return evaluated.error();
        Series nc = std::move(*evaluated);
        Morsel out;
        out.rows = m.rows;
        out.batch_index = m.batch_index;
        out.ordering = m.ordering;
        out.ordered_column = m.ordered_column;
        out.ordered_descending = m.ordered_descending;
        if (m.ordering == Ordering::ByColumn && replace_ == m.ordered_column)
            out.ordering = Ordering::Unordered;
        out.columns = std::move(m.columns);
        out.dyn = std::move(m.dyn);
        if (replace_ >= 0)
            out.columns[static_cast<std::size_t>(replace_)] = std::move(nc);
        else if (rest_)
            out.columns.insert(out.columns.end() - 1, std::move(nc));
        else
            out.columns.push_back(std::move(nc));
        return out;
    }

   public:
    // Every input column keeps its position; only a predicate reading the
    // produced column (which the input does not carry, or carries with
    // other values) cannot go up.
    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        if (expr_max_col(predicate) >= static_cast<std::int32_t>(width_))
            co_return false;
        if (replace_ >= 0 && expr_references(predicate, replace_))
            co_return false;
        co_return co_await in_->narrow(predicate);
    }

   private:
    Expr expr_;
    int replace_;
    std::size_t width_;
    bool rest_;
};

// Emits the global row window [offset, offset+len); stops once len rows are out
// (so head() short-circuits the scan).
class SliceCursor : public Cursor {
   public:
    SliceCursor(dstd::UniquePtr<Cursor> in, std::int64_t offset,
                std::int64_t len)
        : in_(std::move(in)),
          offset_(offset),
          len_(len),
          end_(len > std::numeric_limits<std::int64_t>::max() - offset
                   ? std::numeric_limits<std::int64_t>::max()
                   : offset + len) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        while (emitted_ < len_) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return dstd::nullopt;
            MorselResult windowed = apply(*m);
            if (!windowed || *windowed) co_return windowed;
        }
        co_return dstd::nullopt;
    }

    // seen_/emitted_ track total rows consumed and rows emitted so far, both
    // of which advance identically whether a morsel arrived via try_next or
    // next(); a morsel entirely outside [offset_, offset_+len_) is skipped
    // (loop continues) with no output either way, exactly like FilterCursor.
    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        while (emitted_ < len_) {
            MorselResult m;
            if (!in_->try_next(max_rows, m)) return false;
            if (!m || !*m) {
                out = std::move(m);
                return true;
            }
            MorselResult windowed = apply(**m);
            if (!windowed || *windowed) {
                out = std::move(windowed);
                return true;
            }
        }
        out = dstd::Optional<Morsel>{};
        return true;
    }

   private:
    MorselResult apply(const Morsel& m) {
        const std::int64_t start = seen_;
        seen_ += m.rows;
        const std::int64_t w_start = std::max(offset_, start);
        const std::int64_t w_end = std::min(end_, seen_);
        if (w_end <= w_start) return dstd::Optional<Morsel>{};
        auto part = try_slice_morsel(m, w_start - start, w_end - w_start);
        if (!part) return part.error();
        emitted_ += w_end - w_start;
        // The window is full, so the input and any room it holds go now.
        if (emitted_ >= len_) in_.reset();
        return dstd::Optional<Morsel>(std::move(*part));
    }

    dstd::UniquePtr<Cursor> in_;
    std::int64_t offset_, len_, end_;
    std::int64_t seen_ = 0, emitted_ = 0;
};

// Keeps the last n rows: consumes the input streaming, holding at most n rows
// (plus one morsel) in a ring, then emits the tail once.
class TailCursor : public Cursor {
   public:
    TailCursor(dstd::UniquePtr<Cursor> in, std::int64_t n)
        : in_(std::move(in)), n_(n) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (done_) co_return dstd::nullopt;
        if (n_ <= 0) {
            done_ = true;
            co_return dstd::nullopt;
        }
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            accumulate(std::move(*m));
        }
        done_ = true;
        co_return finish();
    }

    // The ring-buffer fold below (accumulate) is a pure function of the
    // ORDERED sequence of upstream morsels: it does not care whether a given
    // morsel arrived via try_next or next(), only the order they arrived in.
    // buf_/total_ are members, so a partial synchronous drain here leaves
    // exactly the state next() would have reached pulling the same prefix via
    // co_await, and next() (or another try_next call) resumes the same fold
    // from there - never a re-drain, never a skipped morsel.
    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        if (done_) {
            out = dstd::Optional<Morsel>{};
            return true;
        }
        if (n_ <= 0) {
            done_ = true;
            out = dstd::Optional<Morsel>{};
            return true;
        }
        for (;;) {
            MorselResult m;
            if (!in_->try_next(max_rows, m)) return false;
            if (!m) {
                out = std::move(m);
                return true;
            }
            if (!*m) break;
            accumulate(std::move(**m));
        }
        done_ = true;
        out = finish();
        return true;
    }

   private:
    void accumulate(Morsel&& m) {
        total_ += m.rows;
        buf_.push_back(std::move(m));
        while (!buf_.empty() && total_ - buf_.front().rows >= n_) {
            total_ -= buf_.front().rows;
            buf_.pop_front();
        }
    }

    MorselResult finish() {
        if (buf_.empty()) return dstd::Optional<Morsel>{};
        const std::size_t ncols = buf_.front().columns.size();
        // Under the hard cap the join of the held rows is asked first: a
        // column not FLAT is made FLAT, then joined.
        memory::Reservation room;
        if (memory::config().hard_cap != 0) {
            constexpr std::size_t JOIN_COPIES = 2;
            std::size_t need = 0;
            for (const Morsel& m : buf_)
                for (const Series& c : m.columns)
                    need = dstd::bits::add_sat(
                        need,
                        dstd::bits::mul_sat(spill::flat_bytes(c), JOIN_COPIES));
            room = memory::detail::current_pool().try_reserve(need);
            if (!room)
                return dstd::Unexpected(
                    dstd::Error::from_format<"tail: no memory for {} bytes "
                                             "to join the last rows">(
                        dstd::Condition::OutOfMemory, need));
        }
        Morsel out;
        out.rows = total_;
        out.columns.reserve(ncols);
        for (std::size_t c = 0; c < ncols; ++c) {
            dstd::Vector<const Series*> parts;
            parts.reserve(buf_.size());
            for (Morsel& m : buf_) parts.push_back(&m.columns[c]);
            auto joined = concat_columns(parts);
            if (!joined) return joined.error();
            out.columns.push_back(std::move(*joined));
        }
        // The heap counts the joined rows now.
        room.release();
        if (total_ > n_) {
            auto tail = try_slice_morsel(out, total_ - n_, n_);
            if (!tail) return tail.error();
            return dstd::Optional<Morsel>(std::move(*tail));
        }
        return out;
    }

    dstd::UniquePtr<Cursor> in_;
    std::int64_t n_;
    bool done_ = false;
    dstd::Deque<Morsel> buf_;
    std::int64_t total_ = 0;
};

// Wrap a morsel's columns in a DataFrame (dummy names), apply `fn`, and return
// the result materialized FLAT.
template <class Fn>
Morsel map_frame(Morsel&& m, Fn&& fn) {
    DataFrame tmp;
    tmp.names.assign(m.columns.size(), dstd::SharedString());
    for (Series& c : m.columns) tmp.columns.push_back(std::move(c));
    DataFrame r = fn(std::move(tmp));
    Morsel out;
    out.columns.reserve(r.columns.size());
    for (const Series& c : r.columns) out.columns.push_back(c.materialize());
    out.rows = out.columns.empty() ? 0 : out.columns.front().length();
    return out;
}

// Drops rows null in any column, or with `nan` the rows holding a NaN in any
// float column; skips fully-dropped morsels. With `rest`, the fields of the
// last column count as columns.
class DropNullsCursor : public Cursor {
   public:
    DropNullsCursor(dstd::UniquePtr<Cursor> in, bool rest, bool nan)
        : in_(std::move(in)), rest_(rest), nan_(nan) {}
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            auto out = drop_morsel(std::move(*m));
            if (!out) co_return out.error();
            if (out->rows > 0) co_return std::move(*out);
        }
        co_return dstd::nullopt;
    }

    // A morsel dropped to zero rows contributes nothing, same argument as
    // FilterCursor::try_next.
    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        for (;;) {
            MorselResult m;
            if (!in_->try_next(max_rows, m)) return false;
            if (!m || !*m) {
                out = std::move(m);
                return true;
            }
            auto filtered = drop_morsel(std::move(**m));
            if (!filtered) {
                out = filtered.error();
                return true;
            }
            if (filtered->rows > 0) {
                out = std::move(*filtered);
                return true;
            }
        }
    }

    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        co_return co_await in_->narrow(predicate);
    }

   private:
    dstd::Result<Morsel> drop_morsel(Morsel&& m) {
        DataFrame tmp;
        tmp.names.assign(m.columns.size(), dstd::SharedString());
        for (Series& c : m.columns) tmp.columns.push_back(std::move(c));
        const std::size_t declared = tmp.columns.size();
        if (rest_) {
            DataFrame fields = rest_fields(tmp.columns.back(), &names_);
            for (std::size_t i = 0; i < fields.columns.size(); ++i) {
                tmp.names.push_back(std::move(fields.names[i]));
                tmp.columns.push_back(std::move(fields.columns[i]));
            }
        }
        dstd::Result<DataFrame> r =
            nan_ ? tmp.drop_nans() : dstd::Result<DataFrame>(tmp.drop_nulls());
        if (!r) return r.error();
        while (r->columns.size() > declared) {
            r->columns.pop_back();
            r->names.pop_back();
        }
        Morsel out;
        out.columns.reserve(r->columns.size());
        for (const Series& c : r->columns)
            out.columns.push_back(c.materialize());
        out.rows = out.columns.empty() ? 0 : out.columns.front().length();
        return out;
    }

    dstd::UniquePtr<Cursor> in_;
    mutable NameCache names_;
    bool rest_;
    bool nan_;
};

// Fills nulls per morsel, or with `nan` the NaN of the float columns; with
// `rest`, in the fields of the last column too.
class FillNullCursor : public MapCursor<FillNullCursor> {
    friend class MapCursor<FillNullCursor>;

   public:
    FillNullCursor(dstd::UniquePtr<Cursor> in, dftu_scalar value, bool rest,
                   bool nan)
        : MapCursor<FillNullCursor>(std::move(in)),
          value_(value),
          rest_(rest),
          nan_(nan) {}

   private:
    // Filling nulls keeps rows and columns in place, but nulls sort last
    // (cmp_cell); replacing them with a concrete value can move what was the
    // tail of the ordered column anywhere, so the claim only survives when
    // that column had no nulls to fill. A NaN is ordered among the numbers, so
    // filling a float ordered column never keeps the claim.
    DataFrame fill(DataFrame f) const {
        if (!nan_) return f.fill_null(value_);
        auto filled = f.fill_nan(value_);
        if (!filled)
            dstd::fatal("fill_nan cursor got a fill the plan refuses",
                        filled.error().message());
        return std::move(*filled);
    }

    Morsel apply(Morsel&& m) {
        const std::int64_t bi = m.batch_index;
        const Ordering ord = m.ordering;
        const std::int32_t ordered_column = m.ordered_column;
        const bool ordered_descending = m.ordered_descending;
        bool ordered_col_changes = false;
        if (ord == Ordering::ByColumn) {
            const Series& oc =
                m.columns[static_cast<std::size_t>(ordered_column)];
            ordered_col_changes = nan_ ? (oc.type() == TypeId::Float32 ||
                                          oc.type() == TypeId::Float64)
                                       : oc.null_count() > 0;
        }
        Morsel out = map_frame(std::move(m),
                               [&](DataFrame f) { return fill(std::move(f)); });
        if (rest_) {
            const std::int64_t rows = out.columns.back().length();
            DataFrame fields = fill(rest_fields(out.columns.back(), &names_));
            out.columns.back() = struct_of_length(
                std::move(fields.names), std::move(fields.columns), rows);
        }
        out.batch_index = bi;
        out.ordering = ordered_col_changes ? Ordering::Unordered : ord;
        out.ordered_column = ordered_column;
        out.ordered_descending = ordered_descending;
        return out;
    }

    mutable NameCache names_;
    dftu_scalar value_;
    bool rest_;
    bool nan_;
};

// Prepends a global Int64 row-index column.
class WithRowIndexCursor : public MapCursor<WithRowIndexCursor> {
    friend class MapCursor<WithRowIndexCursor>;

   public:
    explicit WithRowIndexCursor(dstd::UniquePtr<Cursor> in)
        : MapCursor<WithRowIndexCursor>(std::move(in)) {}

   private:
    // This cursor pulls upstream strictly sequentially (one next() at a
    // time, no fan-out), so the counter it prepends is genuinely
    // monotonically increasing across the whole output regardless of what
    // upstream claimed - always the stronger, always-true claim.
    Morsel apply(Morsel&& m) {
        dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(m.rows));
        for (std::int64_t i = 0; i < m.rows; ++i) idx[i] = pos_ + i;
        pos_ += m.rows;
        Morsel out;
        out.rows = m.rows;
        out.batch_index = m.batch_index;
        out.ordering = Ordering::ByColumn;
        out.ordered_column = 0;
        out.ordered_descending = false;
        out.columns.reserve(m.columns.size() + 1);
        out.columns.push_back(Series::flat_i64(idx.data(), m.rows));
        for (Series& c : m.columns) out.columns.push_back(std::move(c));
        return out;
    }

   public:
    // The index column is prepended, so input column i sits at i + 1; a
    // predicate on the index itself cannot go up (pruning renumbers it).
    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        if (expr_references(predicate, 0)) co_return false;
        const std::int32_t top = expr_max_col(predicate);
        if (top < 1) co_return co_await in_->narrow(predicate);
        dstd::Vector<std::int32_t> map(static_cast<std::size_t>(top) + 1, 0);
        for (std::int32_t i = 1; i <= top; ++i)
            map[static_cast<std::size_t>(i)] = i - 1;
        co_return co_await in_->narrow(expr_remap_cols(predicate, map));
    }

   private:
    std::int64_t pos_ = 0;
};

// Per-column null counts, accumulated streaming, emitted as one row.
class NullCountCursor : public Cursor {
   public:
    explicit NullCountCursor(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (done_) co_return MorselResult(dstd::nullopt);
        done_ = true;
        dstd::Vector<std::int64_t> counts;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task);
            if (!m) co_return m.error();
            if (!*m) break;
            if (counts.empty()) counts.assign((*m)->columns.size(), 0);
            for (std::size_t i = 0; i < (*m)->columns.size(); ++i)
                counts[i] += (*m)->columns[i].null_count();
        }
        if (counts.empty()) co_return MorselResult(dstd::nullopt);
        Morsel out;
        out.rows = 1;
        out.columns.reserve(counts.size());
        for (std::int64_t& c : counts)
            out.columns.push_back(Series::flat_i64(&c, 1));
        co_return out;
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    bool done_ = false;
};

// Wrap a morsel's columns in a DataFrame with real `names`, apply `fn`, return
// the result materialized FLAT.
template <class Fn>
MorselResult frame_op(Morsel&& m, dstd::Span<const dstd::SharedString> names,
                      Fn&& fn) {
    DataFrame tmp;
    tmp.names.assign(names.begin(), names.end());
    for (Series& c : m.columns) tmp.columns.push_back(std::move(c));
    auto r = fn(std::move(tmp));
    if (!r) return r.error();
    Morsel out;
    out.rows = r->num_rows();
    out.columns.reserve(r->columns.size());
    for (const Series& c : r->columns) out.columns.push_back(c.materialize());
    return out;
}

// Unnests a List column per morsel (streaming): DataFrame::unnest, with the
// flattened names reported for a plan whose schema could not say them.
class UnnestCursor : public MapCursor<UnnestCursor> {
    friend class MapCursor<UnnestCursor>;

   public:
    UnnestCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                 dstd::String column, bool keep_empty)
        : MapCursor<UnnestCursor>(std::move(in)),
          sch_(std::move(sch)),
          column_(std::move(column)),
          keep_empty_(keep_empty) {}
    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

   private:
    MorselResult apply(Morsel m) {
        DataFrame f = frame_of(std::move(m.columns), sch_names_);
        auto r = f.unnest(column_, keep_empty_);
        if (!r) return r.error();
        out_names_ = dstd::to_strings(r->names);
        return morsel_of(std::move(*r));
    }
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::SharedString> sch_names_ =
        dstd::make_shared_strings(sch_);
    dstd::String column_;
    bool keep_empty_;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
};

// A streaming wide/long reshape that takes as many input rows at a time as
// make the output share. `Derived::rows_to_take(max_rows)` counts them and
// `Derived::reshape(frame)` reshapes the taken rows.
template <class Derived>
class ReshapeCursor : public Cursor {
   public:
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto fill_task = feed_.fill(*in_, max_rows);
        const auto filled = co_await std::move(fill_task).or_fail();
        if (!filled) co_return dstd::nullopt;
        auto part =
            feed_.try_take(static_cast<Derived*>(this)->rows_to_take(max_rows));
        if (!part) co_return part.error();
        co_return frame_op(std::move(*part), sch_names_, [&](DataFrame f) {
            return static_cast<Derived*>(this)->reshape(std::move(f));
        });
    }

    // Without a budget a morsel is reshaped whole.
    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        if (has_cap(budget_) || feed_.remaining() > 0) return false;
        MorselResult m;
        if (!in_->try_next(max_rows, m)) return false;
        out = map_morsel(std::move(m), [&](Morsel&& x) {
            return frame_op(std::move(x), sch_names_, [&](DataFrame f) {
                return static_cast<Derived*>(this)->reshape(std::move(f));
            });
        });
        return true;
    }

   protected:
    ReshapeCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                  std::uint64_t budget)
        : in_(std::move(in)), sch_(std::move(sch)), budget_(budget) {}

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::SharedString> sch_names_ =
        dstd::make_shared_strings(sch_);
    std::uint64_t budget_;
    MorselFeed feed_;
};

// Explodes a List column per morsel (streaming), taking as many input rows at
// a time as make the output share.
class ExplodeCursor : public ReshapeCursor<ExplodeCursor> {
    friend class ReshapeCursor<ExplodeCursor>;

   public:
    ExplodeCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                  dstd::String column, std::uint64_t budget)
        : ReshapeCursor<ExplodeCursor>(std::move(in), std::move(sch), budget),
          column_(std::move(column)),
          ci_(column_index_of(sch_, column_)) {}

   private:
    dstd::Result<DataFrame> reshape(DataFrame f) { return f.explode(column_); }

    // The leading input rows whose lists make at most the output share: the
    // list lengths are the offsets, so the count is exact, and one row with a
    // longer list is still taken alone.
    std::int64_t rows_to_take(std::int64_t max_rows) const {
        const std::int64_t left = feed_.remaining();
        if (!has_cap(budget_)) return left;
        const Morsel& m = feed_.current();
        if (ci_ < 0) return left;
        const auto ci = static_cast<std::size_t>(ci_);
        const Series& lst = m.columns[ci];
        if (lst.type() != TypeId::List) return left;
        const std::int64_t at = feed_.position();
        // The pieces are made once per morsel, at its first take: a SELECTION
        // or DICTIONARY list is materialized for them.
        if (at == 0 || !pieces_) {
            auto made = nested_pieces(lst);
            if (!made) return left;
            pieces_ = std::move(*made);
        }
        const dstd::Optional<dstd::Vector<NestedPiece>>& pieces = pieces_;
        auto values_of_row = [&](std::int64_t row) {
            std::int64_t local = 0;
            const ValueRange r = piece_at(*pieces, row, local).values_of(local);
            return r.hi - r.lo;
        };
        std::int64_t all_values = 0;
        for (const NestedPiece& p : *pieces)
            if (p.length() > 0)
                all_values +=
                    p.values_of(p.length() - 1).hi - p.values_of(0).lo;
        // The list column is left out of the others, so its elements are
        // counted once, through the child.
        dstd::Vector<Series> child_only;
        for (const NestedPiece& p : *pieces)
            child_only.push_back(Series{new dftu_series(p.child(0))});
        dstd::Vector<Series> others_only;
        for (std::size_t c = 0; c < m.columns.size(); ++c)
            if (c != ci) others_only.push_back(m.columns[c].share());
        const std::uint64_t others =
            spill::columns_bytes(others_only) /
            static_cast<std::uint64_t>(std::max<std::int64_t>(m.rows, 1));
        const std::uint64_t elem =
            spill::columns_bytes(child_only) /
            static_cast<std::uint64_t>(std::max<std::int64_t>(all_values, 1));
        // The exploded rows are built as index vectors, then gathered.
        const std::uint64_t row_bytes = 2 * (others + elem) + 16;
        const std::int64_t cap =
            rows_within(output_share(budget_), row_bytes,
                        std::numeric_limits<std::int64_t>::max());
        // The leading rows whose values fit the cap, at least one and at most
        // max_rows; the scan stops at the first row past either.
        const std::int64_t most = std::min(left, max_rows);
        if (most <= 0) return most;
        std::int64_t k = 0;
        for (std::int64_t sum = 0; k < most; ++k) {
            sum += values_of_row(at + k);
            if (sum > cap) break;
        }
        return std::max<std::int64_t>(k, 1);
    }

    dstd::String column_;
    int ci_;  // the list column's place in sch_, or -1 for one only the data
              // names
    // The list column's pieces for the current morsel (see rows_to_take).
    mutable dstd::Optional<dstd::Vector<NestedPiece>> pieces_;
};

// Reshapes wide->long per morsel (streaming), taking as many input rows at a
// time as make the output share.
class UnpivotCursor : public ReshapeCursor<UnpivotCursor> {
    friend class ReshapeCursor<UnpivotCursor>;

   public:
    UnpivotCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                  dstd::Vector<dstd::String> id, dstd::Vector<dstd::String> val,
                  std::uint64_t budget)
        : ReshapeCursor<UnpivotCursor>(std::move(in), std::move(sch), budget),
          id_(std::move(id)),
          val_(std::move(val)) {}

   private:
    dstd::Result<DataFrame> reshape(DataFrame f) {
        return f.unpivot(id_, val_);
    }

    // Each input row makes one output row per value column, of the id columns,
    // the variable name and one value.
    std::int64_t rows_to_take(std::int64_t max_rows) const {
        const std::int64_t left = feed_.remaining();
        if (!has_cap(budget_)) return left;
        const Morsel& m = feed_.current();
        const std::size_t values =
            val_.empty() ? sch_.size() - std::min(sch_.size(), id_.size())
                         : val_.size();
        const std::uint64_t per_input =
            spill::columns_bytes(m.columns) /
            static_cast<std::uint64_t>(std::max<std::int64_t>(m.rows, 1));
        const std::uint64_t per_value =
            per_input / std::max<std::size_t>(sch_.size(), 1) + 16;
        const std::uint64_t row_bytes = 2 * (per_value * (id_.size() + 1)) + 16;
        const std::int64_t out_rows =
            rows_within(output_share(budget_), row_bytes,
                        std::numeric_limits<std::int64_t>::max());
        return std::clamp<std::int64_t>(
            out_rows /
                static_cast<std::int64_t>(std::max<std::size_t>(values, 1)),
            1, std::min(left, max_rows));
    }

    dstd::Vector<dstd::String> id_, val_;
};

// One held morsel, then the rest of `in`.
class ReplayCursor : public Cursor {
   public:
    ReplayCursor(Morsel first, dstd::UniquePtr<Cursor> in)
        : first_(std::move(first)), in_(std::move(in)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (first_) {
            dstd::Optional<Morsel> m = std::move(first_);
            first_.reset();
            co_return std::move(m);
        }
        co_return co_await in_->next(max_rows);
    }

   private:
    dstd::Optional<Morsel> first_;
    dstd::UniquePtr<Cursor> in_;
};

// The k rows with the largest/smallest `name`: keep a running best of <= k
// rows, re-topk after each morsel (bounded state), emit once. When k rows of
// the first morsel's width do not fit the budget, the input goes to a spilling
// sort instead and the first k rows of it leave: topk is the head of that
// sort, so the rows are the same.
class TopkCursor : public Cursor {
   public:
    TopkCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
               dstd::String name, std::int64_t k, bool largest,
               std::uint64_t budget)
        : in_(std::move(in)),
          sch_(std::move(sch)),
          name_(std::move(name)),
          k_(k),
          largest_(largest),
          budget_(budget) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (sorted_) co_return co_await sorted_->next(max_rows);
        if (done_) co_return dstd::nullopt;
        done_ = true;
        DataFrame best;
        bool has = false;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const std::uint64_t held =
                (has ? spill::columns_bytes(best.columns) : 0) +
                spill::columns_bytes(m->columns);
            const bool asked = has_cap(budget_) && gov_.check(held) != 0;
            if ((!has && outgrows(*m)) || asked) {
                // The k best so far go first, so the head of the sort is
                // still the top k of every row.
                Morsel first = std::move(*m);
                if (has) {
                    DataFrame cur =
                        frame_of(std::move(first.columns), sch_names_);
                    const DataFrame* const pair[] = {&best, &cur};
                    auto joined = concat(pair);
                    if (!joined) co_return joined.error();
                    first = morsel_of(std::move(*joined));
                    best = DataFrame{};
                }
                gov_.spilled(0);
                auto merged =
                    make_sort_merge(dstd::make_unique<ReplayCursor>(
                                        std::move(first), std::move(in_)),
                                    sch_, dstd::Vector<dstd::String>{name_},
                                    dstd::Vector<bool>{largest_}, budget_);
                if (!merged) co_return merged.error();
                sorted_ =
                    dstd::make_unique<SliceCursor>(std::move(*merged), 0, k_);
                auto sorted_next = sorted_->next(max_rows);
                co_return co_await std::move(sorted_next);
            }
            DataFrame cur;
            cur.names = sch_names_;
            for (Series& c : m->columns) cur.columns.push_back(std::move(c));
            if (!has) {
                auto top = cur.topk(name_, k_, largest_);
                if (!top) co_return top.error();
                best = std::move(*top);
                has = true;
            } else {
                const DataFrame* const pair[] = {&best, &cur};
                auto joined = concat(pair);
                if (!joined) co_return joined.error();
                auto top = joined->topk(name_, k_, largest_);
                if (!top) co_return top.error();
                best = std::move(*top);
            }
        }
        if (!has) co_return dstd::nullopt;
        Morsel out;
        out.rows = best.num_rows();
        out.columns.reserve(best.columns.size());
        for (const Series& c : best.columns)
            out.columns.push_back(c.materialize());
        co_return out;
    }

    std::uint64_t resident_bytes() const override {
        return sorted_ ? sorted_->resident_bytes() : gov_.reserved();
    }
    coro::CoroTask<std::uint64_t> reclaim(std::uint64_t want) override {
        co_return sorted_ ? co_await sorted_->reclaim(want) : 0;
    }

   private:
    // The row width is the first morsel's; a later morsel of much wider rows
    // is not measured.
    bool outgrows(const Morsel& m) const {
        if (!has_cap(budget_) || k_ <= 0 || m.rows <= 0) return false;
        const std::uint64_t row =
            std::max<std::uint64_t>(spill::columns_bytes(m.columns) /
                                        static_cast<std::uint64_t>(m.rows),
                                    1);
        return static_cast<std::uint64_t>(k_) >
               budget_ / share::SPILL_STATE / row;
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::SharedString> sch_names_ =
        dstd::make_shared_strings(sch_);
    dstd::String name_;
    std::int64_t k_;
    bool largest_;
    std::uint64_t budget_;
    Governor gov_{"topk"};
    dstd::UniquePtr<Cursor> sorted_;
    bool done_ = false;
};

// Streaming min-hash reservoir: keep the n rows with the smallest
// mix64(global_row_index + seed) keys, matching DataFrame::sample. Bounded to n
// rows (plus one morsel) regardless of input size; emits them in original row
// order.
class SampleCursor : public Cursor {
   public:
    SampleCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                 std::int64_t n, std::uint64_t seed)
        : in_(std::move(in)),
          sch_(std::move(sch)),
          n_(std::max<std::int64_t>(n, 0)),
          seed_(seed) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (done_) co_return dstd::nullopt;
        done_ = true;
        DataFrame best;                    // <= n_ rows
        dstd::Vector<std::uint64_t> keys;  // parallel to best's rows
        dstd::Vector<std::int64_t> idx;    // original global row indices
        std::int64_t off = 0;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const std::int64_t mrows = m->rows;
            DataFrame mf = frame_of(std::move(m->columns), sch_names_);
            DataFrame combined;
            if (best.num_rows() == 0) {
                combined = std::move(mf);
            } else {
                const DataFrame* const pair[] = {&best, &mf};
                auto joined = concat(pair, ConcatHow::Vertical);
                if (!joined) co_return joined.error();
                combined = std::move(*joined);
            }
            keys.reserve(keys.size() + static_cast<std::size_t>(mrows));
            idx.reserve(idx.size() + static_cast<std::size_t>(mrows));
            for (std::int64_t i = 0; i < mrows; ++i) {
                keys.push_back(dstd::hash::splitmix64(
                    static_cast<std::uint64_t>(off + i) + seed_));
                idx.push_back(off + i);
            }
            off += mrows;
            const std::int64_t total = combined.num_rows();
            const std::int64_t keep = std::min(n_, total);
            dstd::Vector<std::int64_t> sel(static_cast<std::size_t>(total));
            std::iota(sel.begin(), sel.end(), std::int64_t{0});
            if (keep < total)
                std::nth_element(sel.begin(), sel.begin() + keep, sel.end(),
                                 [&](std::int64_t a, std::int64_t b) {
                                     return keys[static_cast<std::size_t>(a)] <
                                            keys[static_cast<std::size_t>(b)];
                                 });
            sel.resize(static_cast<std::size_t>(keep));
            best = take(combined, sel);
            dstd::Vector<std::uint64_t> nk(static_cast<std::size_t>(keep));
            dstd::Vector<std::int64_t> ni(static_cast<std::size_t>(keep));
            for (std::int64_t j = 0; j < keep; ++j) {
                nk[static_cast<std::size_t>(j)] = keys[static_cast<std::size_t>(
                    sel[static_cast<std::size_t>(j)])];
                ni[static_cast<std::size_t>(j)] = idx[static_cast<std::size_t>(
                    sel[static_cast<std::size_t>(j)])];
            }
            keys = std::move(nk);
            idx = std::move(ni);
        }
        // DataFrame::sample returns survivors in original row order.
        dstd::Vector<std::int64_t> ord(
            static_cast<std::size_t>(best.num_rows()));
        std::iota(ord.begin(), ord.end(), std::int64_t{0});
        std::sort(ord.begin(), ord.end(), [&](std::int64_t a, std::int64_t b) {
            return idx[static_cast<std::size_t>(a)] <
                   idx[static_cast<std::size_t>(b)];
        });
        co_return morsel_of(take(best, ord));
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::SharedString> sch_names_ =
        dstd::make_shared_strings(sch_);
    std::int64_t n_;
    std::uint64_t seed_;
    bool done_ = false;
};

// A registered plan node (register_node): resolved at the .op() call, args
// copied by value (see LazyFrame::op's Doxygen for the pointer-operand borrow
// contract).
struct NodeOp {
    dstd::String name;
    dstd::SharedPtr<NodeImpl> impl;
    OpArgs args;
};

// Streaming per-column summary statistics, matching DataFrame::describe. One
// pass with O(numeric columns) state: count/null_count and running min/max plus
// Welford (mean, M2) for mean/sample-std. Output columns are data-dependent
// (one per numeric input column), reported via out_names().
class DescribeCursor : public Cursor {
   public:
    DescribeCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch)
        : in_(std::move(in)), sch_(std::move(sch)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (done_) co_return dstd::nullopt;
        done_ = true;
        // Per-morsel SIMD reduction into one mergeable FieldStat per numeric
        // column (the engine's shared aggregation atom), so the numeric work is
        // vectorized and bounded by the column count.
        dstd::Vector<int> num_idx;
        dstd::Vector<FieldStat> acc;
        std::int64_t total_rows = 0;
        bool first = true;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            if (first) {
                first = false;
                for (std::size_t c = 0; c < m->columns.size(); ++c)
                    if (is_numeric(m->columns[c].type()))
                        num_idx.push_back(static_cast<int>(c));
                acc.resize(num_idx.size());
            }
            total_rows += m->rows;
            for (std::size_t j = 0; j < num_idx.size(); ++j)
                acc[j].merge(field_stat_reduce(
                    m->columns[static_cast<std::size_t>(num_idx[j])]));
        }
        DataFrame out;
        out.names.push_back(dstd::SharedString{"statistic"});
        const dstd::String stat_names[] = {"count", "null_count", "mean",
                                           "std",   "min",        "max"};
        out.columns.push_back(Series::strings(stat_names));
        for (std::size_t j = 0; j < num_idx.size(); ++j) {
            const FieldStat& fs = acc[j];
            const double vals[6] = {
                static_cast<double>(fs.n),
                static_cast<double>(total_rows -
                                    static_cast<std::int64_t>(fs.n)),
                fs.mean(),
                fs.stddev(),
                fs.n ? fs.min : 0.0,
                fs.n ? fs.max : 0.0};
            out.columns.push_back(Series::flat_f64(vals, 6));
            out.names.push_back(dstd::SharedString{
                dstd::StringView{sch_[static_cast<std::size_t>(num_idx[j])]}});
        }
        produced_ = dstd::to_strings(out.names);
        co_return morsel_of(std::move(out));
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return produced_;
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    bool done_ = false;
    dstd::Vector<dstd::String> produced_;
};

// Drives a registered node as one stage of the pull chain: opens the node's
// output cursor over `in` at construction (eagerly, like a source's scan), then
// pulls it exactly like any built-in cursor. Verifies every produced frame's
// column count against the node's own declared schema, so a node that lies
// about what it produces is caught here rather than corrupting whatever the
// optimizer built on the declaration.
class NodeCursor final : public Cursor {
   public:
    NodeCursor(dstd::String name, Schema declared_out,
               dstd::UniquePtr<Cursor> out)
        : name_(std::move(name)),
          declared_(std::move(declared_out)),
          out_(std::move(out)) {}

    // Opens the node over `in`, or says why it did not.
    static dstd::Result<dstd::UniquePtr<Cursor>> make(
        const NodeOp& node, dstd::UniquePtr<Cursor> in,
        dstd::Span<const dstd::String> in_schema, Schema declared_out,
        std::uint64_t budget, dstd::SharedPtr<RunCounters> counters) {
        auto opened = node.impl->open(std::move(in), in_schema, node.args,
                                      budget, std::move(counters));
        if (!opened) return opened.error();
        return dstd::UniquePtr<Cursor>(dstd::make_unique<NodeCursor>(
            node.name, std::move(declared_out), std::move(*opened)));
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto reading = out_->next(max_rows);
        MorselResult read = co_await std::move(reading);
        if (!read || !*read) co_return std::move(read);
        if (!declared_.fields.empty() &&
            (*read)->columns.size() != declared_.fields.size())
            co_return common::make_error<
                "lazy op '{}': produced {} columns but output_schema "
                "declared {}">(common::ErrorCode::Internal, name_,
                               (*read)->columns.size(),
                               declared_.fields.size());
        co_return std::move(read);
    }

    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        auto narrowing = out_->narrow(predicate);
        const bool narrowed = co_await std::move(narrowing);
        co_return narrowed;
    }
    std::uint64_t resident_bytes() const override {
        return out_->resident_bytes();
    }
    coro::CoroTask<std::uint64_t> reclaim(std::uint64_t want) override {
        auto reclaiming = out_->reclaim(want);
        const std::uint64_t freed = co_await std::move(reclaiming);
        co_return freed;
    }

   private:
    dstd::String name_;
    Schema declared_;
    dstd::UniquePtr<Cursor> out_;
};

// The most the row keys of `m` take as text: a row's key holds its cells as
// text, and a struct cell also writes its marks and each field's length and
// name.
std::size_t row_key_bytes(const Morsel& m) {
    constexpr std::size_t CELL_TEXT = 24;
    constexpr std::size_t STRUCT_MARKS = 2;
    auto cell_bytes = [](auto& self, const Series& c) -> std::size_t {
        if (c.type() != TypeId::Struct) return CELL_TEXT;
        std::size_t bytes = STRUCT_MARKS;
        for (std::int64_t f = 0; f < c.num_children(); ++f)
            bytes += sizeof(std::int32_t) + c.field_name(f).size() +
                     self(self, c.child(f));
        return bytes;
    };
    std::size_t row = 2 * sizeof(dstd::String);
    for (const Series& c : m.columns)
        row = dstd::bits::add_sat(row, cell_bytes(cell_bytes, c));
    std::size_t text =
        dstd::bits::mul_sat(static_cast<std::size_t>(m.rows), row);
    for (const Series& c : m.columns)
        text = dstd::bits::add_sat(text, spill::flat_bytes(c));
    return text;
}

class RowKeyCursor : public Cursor {
   public:
    explicit RowKeyCursor(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (off_ == held_.rows) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return dstd::nullopt;
            if (m->rows == 0) {
                Morsel out;
                out.columns.push_back(
                    Series::strings(dstd::Span<const dstd::String>{}));
                co_return out;
            }
            held_ = std::move(*m);
            off_ = 0;
            key_bytes_ = UNKNOWN;
        }
        // Under the hard cap the keys, as a list, then joined, then a
        // column, are admitted first at the mean row size: a morsel the room
        // cannot take goes out in parts, and a part whose keys pass that size
        // ends early or asks for the rest.
        constexpr std::size_t KEY_COPIES = 3;
        const bool capped = memory::config().hard_cap != 0;
        if (capped && key_bytes_ == UNKNOWN) key_bytes_ = row_key_bytes(held_);
        std::int64_t n = held_.rows - off_;
        memory::Reservation room;
        while (capped) {
            const std::size_t need = dstd::bits::mul_sat(
                key_bytes_ / static_cast<std::size_t>(held_.rows) + 1,
                KEY_COPIES * static_cast<std::size_t>(n));
            room = memory::detail::current_pool().try_reserve(need);
            if (room) break;
            if (n == 1) co_return keys_out_of_memory(need);
            n /= 2;
        }
        dstd::Vector<dstd::String> keys;
        keys.reserve(static_cast<std::size_t>(n));
        KeyRefusal refusal;
        std::size_t text = 0;
        for (std::int64_t i = 0; i < n; ++i) {
            keys.push_back(row_key(held_.columns, off_ + i, refusal));
            text += keys.back().size();
            if (capped && dstd::bits::mul_sat(text, KEY_COPIES) > room.bytes())
                break;
        }
        if (refusal.refused()) co_return refusal.error();
        memory::Reservation more;
        if (capped && dstd::bits::mul_sat(text, KEY_COPIES) > room.bytes()) {
            const std::size_t rest =
                dstd::bits::mul_sat(text, KEY_COPIES) - room.bytes();
            more = memory::detail::current_pool().try_reserve(rest);
            if (!more) co_return keys_out_of_memory(rest);
        }
        n = static_cast<std::int64_t>(keys.size());
        Morsel out;
        out.rows = n;
        out.columns.push_back(Series::strings(keys));
        off_ += n;
        if (off_ == held_.rows) {
            held_ = Morsel{};
            off_ = 0;
        }
        co_return out;
    }

   private:
    static constexpr std::size_t UNKNOWN = static_cast<std::size_t>(-1);

    static dstd::Unexpected<dstd::Error> keys_out_of_memory(std::size_t bytes) {
        return dstd::Unexpected(
            dstd::Error::from_format<"is_duplicated: no memory for {} bytes "
                                     "of row keys">(
                dstd::Condition::OutOfMemory, bytes));
    }

    dstd::UniquePtr<Cursor> in_;
    // The morsel whose keys go out in parts, and the first row not out yet.
    Morsel held_;
    std::int64_t off_ = 0;
    // The most its keys take as text, read under the hard cap only.
    std::size_t key_bytes_ = UNKNOWN;
};

// Over rows sorted by (key, row_index) as (row_index, key), emits
// (row_index, flag) where the flag says whether the row's key occurs more than
// once (or exactly once, with `unique`). One row of lookahead is the only
// state, so a key repeated across the whole input costs nothing extra.
class RunFlagCursor : public Cursor {
   public:
    RunFlagCursor(dstd::UniquePtr<Cursor> in, bool unique)
        : in_(std::move(in)), unique_(unique) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        dstd::Vector<std::int64_t> idx;
        dstd::Vector<bool> dup;
        while (!eof_ && static_cast<std::int64_t>(idx.size()) < max_rows) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) {
                eof_ = true;
                if (has_prev_ && !prev_emitted_) {
                    idx.push_back(prev_idx_);
                    dup.push_back(false);
                }
                break;
            }
            const std::int64_t* ids = m->columns[0].data<std::int64_t>();
            for (std::int64_t i = 0; i < m->rows; ++i) {
                const dstd::StringView key = m->columns[1].string_at(i);
                if (has_prev_ && key == prev_key_) {
                    if (!prev_emitted_) {
                        idx.push_back(prev_idx_);
                        dup.push_back(true);
                    }
                    idx.push_back(ids[i]);
                    dup.push_back(true);
                    prev_emitted_ = true;
                } else {
                    if (has_prev_ && !prev_emitted_) {
                        idx.push_back(prev_idx_);
                        dup.push_back(false);
                    }
                    prev_key_.assign(key);
                    prev_emitted_ = false;
                }
                has_prev_ = true;
                prev_idx_ = ids[i];
            }
        }
        if (idx.empty()) co_return dstd::nullopt;
        const auto n = static_cast<std::int64_t>(idx.size());
        dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((n + 7) / 8),
                                        0);
        for (std::int64_t i = 0; i < n; ++i)
            if (dup[static_cast<std::size_t>(i)] != unique_)
                bits[static_cast<std::size_t>(i / 8)] |=
                    static_cast<std::uint8_t>(1u << (i % 8));
        Morsel out;
        out.rows = n;
        out.columns.push_back(Series::flat_i64(idx.data(), n));
        out.columns.push_back(Series::flat(TypeId::Bool, bits.data(), n));
        co_return out;
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    bool unique_;
    bool eof_ = false;
    bool has_prev_ = false;
    bool prev_emitted_ = false;
    std::int64_t prev_idx_ = 0;
    dstd::String prev_key_;
};

// Two-pass per-row mask: pass 1 counts each row key while spooling the input
// (RAM up to the budget, overflow to disk); pass 2 replays the spool in order,
// emitting count>1 (is_duplicated) or count==1 (is_unique) as one Bool column
// per morsel. Reads the upstream once; order-preserving; state is the count map
// plus the spool.
//
// Pass 1 is DISTINCT == GROUP BY all columns: it reuses the mergeable agg IR
// (AggOp::Count keyed by the row-key column) through the same bounded parallel
// sink as GroupByCursor - a batch of morsels, one partial AggState per morsel
// in parallel, merged serially - instead of a single hash map fed one row at a
// time. Pass 2's per-row lookup against the finalized (key, count) map is
// independent per row, so it fans out too; the output Bool column is bit-
// packed, so each parallel task owns whole bytes (8 rows) to avoid a shared-
// byte write race.
class IsDupCursor : public Cursor {
   public:
    IsDupCursor(dstd::UniquePtr<Cursor> in, std::uint64_t budget, bool unique)
        : first_(std::move(in)),
          spool_(budget / share::SPOOL),
          budget_(budget),
          unique_(unique) {}

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!counted_) {
            auto counting = count(max_rows);
            auto counted = co_await std::move(counting);
            if (!counted) co_return counted.error();
        }
        if (external_) co_return co_await external_->next(max_rows);
        for (;;) {
            auto task = pass2_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const std::int64_t n = m->rows;
            const std::int64_t nbytes = (n + 7) / 8;
            dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>(nbytes),
                                            0);
            const dstd::Vector<Series>& cols = m->columns;
            KeyRefusal refusal;
            std::mutex refusal_mutex;
            parallel_for(
                nbytes, std::int64_t{1} << 10,
                [&](std::int64_t bb, std::int64_t be) {
                    KeyRefusal local;
                    for (std::int64_t byte = bb; byte < be; ++byte) {
                        const std::int64_t base = byte * 8;
                        const std::int64_t lim = std::min(base + 8, n);
                        std::uint8_t v = 0;
                        for (std::int64_t i = base; i < lim; ++i) {
                            auto it = counts_.find(row_key(cols, i, local));
                            const std::int64_t c =
                                it != counts_.end() ? it->second : 0;
                            if (unique_ ? c == 1 : c > 1)
                                v |=
                                    static_cast<std::uint8_t>(1u << (i - base));
                        }
                        bits[static_cast<std::size_t>(byte)] = v;
                    }
                    if (local.refused()) {
                        std::lock_guard<std::mutex> lock(refusal_mutex);
                        refusal.merge(local);
                    }
                });
            if (refusal.refused()) co_return refusal.error();
            Morsel out;
            out.rows = n;
            out.columns.push_back(Series::flat(TypeId::Bool, bits.data(), n));
            co_return out;
        }
        co_return dstd::nullopt;
    }

   private:
    coro::CoroTask<dstd::Result<void>> count(std::int64_t max_rows) {
        dstd::Vector<AggSpec> specs(1);
        specs[0].op = AggOp::Count;
        specs[0].out = "count";
        AggStatePtr state = agg_new(specs);
        auto key_series = [](const Morsel& m) -> dstd::Result<Series> {
            dstd::Vector<dstd::String> keys(static_cast<std::size_t>(m.rows));
            KeyRefusal refusal;
            for (std::int64_t i = 0; i < m.rows; ++i)
                keys[static_cast<std::size_t>(i)] =
                    row_key(m.columns, i, refusal);
            if (refusal.refused()) return refusal.error();
            return Series::strings(keys);
        };
        std::uint64_t state_bytes = 0;
        std::uint64_t batch_bytes = 0;
        bool asked = false;
        auto accumulating = accumulate_batches(
            *first_, max_rows, budget_, state, [&] { return agg_new(specs); },
            [&](AggState& st, const Morsel& m,
                std::int64_t) -> dstd::Result<void> {
                auto keys = key_series(m);
                if (!keys) return keys.error();
                return agg_accumulate(st, *keys, {});
            },
            [&](dstd::Vector<Morsel>& batch,
                AggStatePtr& st) -> dstd::Result<void> {
                for (auto& m : batch) {
                    auto added = spool_.add(std::move(m.columns), m.rows);
                    if (!added) return added;
                }
                if (budget_ == 0) return {};
                std::uint64_t agg = st ? agg_approx_bytes(*st) : 0;
                asked = asked || (has_cap(budget_) &&
                                  gov_.check(agg + spool_.memory_bytes()) != 0);
                if (!spilled_ &&
                    (agg > budget_ / share::SPILL_STATE || asked)) {
                    spilled_ = true;
                    st.reset();
                    agg = 0;
                }
                if (asked) {
                    auto freed = spool_.spill();
                    if (!freed) return freed.error();
                    gov_.spilled(agg + spool_.memory_bytes());
                    asked = false;
                }
                state_bytes = agg;
                return {};
            },
            [&] { return !spilled_; },
            [&](dstd::Span<const Morsel> batch) {
                if (!has_cap(budget_)) return false;
                if (batch.size() == 1) batch_bytes = 0;
                batch_bytes += spill::columns_bytes(batch.back().columns);
                asked = gov_.check(state_bytes + spool_.memory_bytes() +
                                   batch_bytes) != 0;
                return asked;
            },
            // No room to fold or merge the counts: the flags come from a
            // sort of the spooled rows, and the spool goes to disk.
            [&](const AggState&) -> dstd::Result<bool> {
                spilled_ = true;
                asked = true;
                return true;
            },
            [](const AggState& st, const Morsel& m) {
                // A row's key is made in a list, then a column, then a
                // group's copy.
                constexpr std::size_t KEY_COPIES = 3;
                return dstd::bits::add_sat(
                    spill::fold_bytes(st, m.rows, {}, {}, 0, 0),
                    dstd::bits::mul_sat(row_key_bytes(m), KEY_COPIES));
            });
        auto accumulated = co_await std::move(accumulating);
        if (!accumulated) co_return accumulated.error();
        first_.reset();
        if (spilled_) {
            // The sorts hold their own copies of the rows, so the counts go
            // and the rows the spool kept in memory move to disk first.
            state.reset();
            auto freed = spool_.spill();
            if (!freed) co_return freed.error();
            gov_.spilled(spool_.memory_bytes());
            auto spooled = spool_.reader();
            if (!spooled) co_return spooled.error();
            auto keyed = dstd::make_unique<RowKeyCursor>(std::move(*spooled));
            auto numbered =
                dstd::make_unique<WithRowIndexCursor>(std::move(keyed));
            auto by_key =
                make_sort_merge(std::move(numbered),
                                dstd::Vector<dstd::String>{"row_index", "key"},
                                dstd::Vector<dstd::String>{"key", "row_index"},
                                dstd::Vector<bool>{false, false},
                                budget_ / share::CHAINED_SORT);
            if (!by_key) co_return by_key.error();
            auto flagged =
                dstd::make_unique<RunFlagCursor>(std::move(*by_key), unique_);
            auto by_row = make_sort_merge(
                std::move(flagged),
                dstd::Vector<dstd::String>{"row_index", "flag"},
                dstd::Vector<dstd::String>{"row_index"},
                dstd::Vector<bool>{false}, budget_ / share::CHAINED_SORT);
            if (!by_row) co_return by_row.error();
            external_ = dstd::make_unique<SelectCursor>(std::move(*by_row),
                                                        dstd::Vector<int>{1});
            counted_ = true;
            co_return dstd::Result<void>{};
        }
        DataFrame r = agg_finalize(*state, "key");
        const Series& kc = r.columns[0];
        const Series& cc = r.columns[1];
        const std::int64_t d = r.num_rows();
        // The map is reserved before it grows. Pass 2 needs every count and
        // reads the spool, so nothing here can spill and none is offered.
        if (has_cap(budget_))
            gov_.check(spool_.memory_bytes() +
                           static_cast<std::uint64_t>(d) * COUNT_ENTRY_BYTES,
                       0);
        // The aggregate's tables live on the C library and glibc keeps the
        // pages their rehashes freed. The map comes from the cursor's pool and
        // cannot reuse them, so give them back first.
#if defined(__GLIBC__)
        ::malloc_trim(0);
#endif
        counts_.reserve(static_cast<std::size_t>(d));
        for (std::int64_t i = 0; i < d; ++i)
            counts_.emplace(dstd::String(kc.string_at(i)),
                            cc.data<std::int64_t>()[i]);
        auto replay = spool_.reader();
        if (!replay) co_return replay.error();
        pass2_ = std::move(*replay);
        counted_ = true;
        co_return dstd::Result<void>{};
    }

    // The counts never leave the cursor, so they live in its Scratch pool. A
    // key past the short-string size keeps its bytes on the C library.
    using Counts = dstd::PoolHashMap<dstd::String, std::int64_t>;
    // An entry and its bucket.
    static constexpr std::uint64_t COUNT_ENTRY_BYTES =
        sizeof(Counts::value_type) + sizeof(Counts::bucket_type);

    memory::Pool& counts_pool() const {
        return gov_.pool() ? *gov_.pool() : memory::detail::current_pool();
    }

    // Declared first, so its pool closes after the counts free.
    Governor gov_{"is_duplicated"};
    dstd::UniquePtr<Cursor> first_, pass2_, external_;
    spill::Spool spool_;
    std::uint64_t budget_;
    bool unique_;
    bool spilled_ = false;
    bool counted_ = false;
    Counts counts_{Counts::allocator_type(counts_pool())};
};

// Two-pass one-hot encode. Pass 1 collects the distinct non-null values of
// `column` (bounded by cardinality); pass 2 re-scans, replacing that column in
// place with one Int8 column per distinct value (ascending, named
// "<column>_<value>"), matching DataFrame::to_dummies. Output columns are
// data-dependent, reported via out_names().
class ToDummiesCursor : public Cursor {
   public:
    ToDummiesCursor(dstd::UniquePtr<Cursor> in, std::uint64_t budget,
                    dstd::Vector<dstd::String> sch, dstd::String column)
        : first_(std::move(in)),
          spool_(budget / share::SPOOL),
          budget_(budget),
          sch_(std::move(sch)),
          column_(std::move(column)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!built_) {
            auto building = build(max_rows);
            auto built = co_await std::move(building);
            if (!built) co_return built.error();
        }
        auto fill_task = feed_.fill(*pass2_, max_rows);
        const auto filled = co_await std::move(fill_task).or_fail();
        if (!filled) co_return dstd::nullopt;
        // A morsel of dummy columns is as wide as the distinct values, so it
        // gets fewer rows the more there are: its bytes (built once, then
        // copied into the columns) stay within the output share.
        auto taken = feed_.try_take(rows_within(
            output_share(budget_),
            2 * std::max<std::size_t>(uniq_idx_.size(), 1), max_rows));
        if (!taken) co_return taken.error();
        auto m = dstd::Optional<Morsel>(std::move(*taken));
        const Series& col = m->columns[static_cast<std::size_t>(ci_)];
        const std::int64_t n = m->rows;
        dstd::Vector<Series> one;
        one.push_back(col.share());
        dstd::Vector<dstd::Vector<std::int8_t>> dummies(
            uniq_idx_.size(),
            dstd::Vector<std::int8_t>(static_cast<std::size_t>(n), 0));
        KeyRefusal refusal;
        for (std::int64_t i = 0; i < n; ++i) {
            if (col.is_null(i)) continue;
            auto it = uniq_idx_.find(row_key(one, i, refusal));
            if (it != uniq_idx_.end())
                dummies[static_cast<std::size_t>(it->second)]
                       [static_cast<std::size_t>(i)] = 1;
        }
        if (refusal.refused()) co_return refusal.error();
        Morsel out;
        out.rows = n;
        for (std::size_t k = 0; k < m->columns.size(); ++k) {
            if (static_cast<int>(k) != ci_) {
                out.columns.push_back(m->columns[k].share());
                continue;
            }
            for (auto& col_bits : dummies)
                out.columns.push_back(
                    Series::flat(TypeId::Int8, col_bits.data(), n));
        }
        co_return out;
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return produced_;
    }

   private:
    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) {
        auto at = require_col(sch_, column_, "to_dummies");
        if (!at) co_return at.error();
        ci_ = *at;

        dstd::HashSet<dstd::String> seen;
        dstd::Vector<Series> chunks;
        KeyRefusal refusal;
        for (;;) {
            auto task = first_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const Series& col = m->columns[static_cast<std::size_t>(ci_)];
            dstd::Vector<Series> one;
            one.push_back(col.share());
            dstd::Vector<std::int64_t> keep;
            for (std::int64_t i = 0; i < m->rows; ++i)
                if (!col.is_null(i) &&
                    seen.insert(row_key(one, i, refusal)).second)
                    keep.push_back(i);
            if (refusal.refused()) co_return refusal.error();
            if (!keep.empty()) chunks.push_back(col.take(keep));
            auto added = spool_.add(std::move(m->columns), m->rows);
            if (!added) co_return added.error();
        }
        first_.reset();
        // Distinct values, ascending (Series::unique sorts), matching eager.
        Series uniq;
        if (!chunks.empty()) {
            auto joined = concat_columns(column_ptrs(chunks));
            if (!joined) co_return joined.error();
            uniq = joined->drop_nulls().unique().materialize();
        }
        const std::int64_t d = uniq.length();
        dstd::Vector<Series> one;
        one.push_back(uniq.share());
        for (std::int64_t u = 0; u < d; ++u)
            uniq_idx_.emplace(row_key(one, u, refusal), static_cast<int>(u));
        if (refusal.refused()) co_return refusal.error();
        for (std::size_t k = 0; k < sch_.size(); ++k) {
            if (static_cast<int>(k) != ci_) {
                produced_.push_back(sch_[k]);
                continue;
            }
            for (std::int64_t u = 0; u < d; ++u)
                produced_.push_back(
                    dstd::fmt<"{}_{}">(column_, cell_to_string(uniq, u)));
        }
        auto replay = spool_.reader();
        if (!replay) co_return replay.error();
        pass2_ = std::move(*replay);
        built_ = true;
        co_return dstd::Result<void>{};
    }

    dstd::UniquePtr<Cursor> first_, pass2_;
    spill::Spool spool_;
    std::uint64_t budget_;
    MorselFeed feed_;
    dstd::Vector<dstd::String> sch_;
    dstd::String column_;
    bool built_ = false;
    int ci_ = 0;
    dstd::HashMap<dstd::String, int> uniq_idx_;
    dstd::Vector<dstd::String> produced_;
};

// Gathers the rows at `indices` in one pass: each input morsel yields the
// wanted rows it holds, and the pieces are put in index order at the end, so
// memory is the result (the size of `indices`), not the input.
class TakeCursor : public Cursor {
   public:
    TakeCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<std::int64_t> indices,
               std::uint64_t budget)
        : in_(std::move(in)), indices_(std::move(indices)), budget_(budget) {
        order_.resize(indices_.size());
        std::iota(order_.begin(), order_.end(), std::int64_t{0});
        dstd::stable_sort(order_.begin(), order_.end(),
                          [&](std::int64_t a, std::int64_t b) {
                              return indices_[a] < indices_[b];
                          });
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!done_) {
            done_ = true;
            auto gathering = gather(max_rows);
            auto result = co_await std::move(gathering);
            if (!result) co_return result.error();
            if (*result) chunks_.set(std::move(**result));
        }
        if (chunks_.empty()) co_return dstd::nullopt;
        co_return chunks_.next(max_rows, output_share(budget_));
    }

   private:
    // Every taken row, in the order of the indices, as one morsel.
    coro::CoroTask<MorselResult> gather(std::int64_t max_rows) {
        dstd::Vector<dstd::Vector<Series>> pieces;
        dstd::Vector<std::int64_t> where;
        std::size_t at = 0;
        std::int64_t base = 0;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            const std::int64_t end = base + m->rows;
            dstd::Vector<std::int64_t> local;
            dstd::Vector<std::int64_t> slots;
            for (; at < order_.size() && indices_[order_[at]] < end; ++at) {
                if (indices_[order_[at]] < base) continue;
                local.push_back(indices_[order_[at]] - base);
                slots.push_back(order_[at]);
            }
            base = end;
            if (local.empty()) continue;
            // Under the hard cap each piece's gather is asked first.
            memory::Reservation room;
            if (memory::config().hard_cap != 0) {
                std::size_t need =
                    dstd::bits::mul_sat(local.size(), sizeof(std::int64_t));
                for (const Series& c : m->columns)
                    need = dstd::bits::add_sat(
                        need,
                        spill::take_bytes(c, local.size(),
                                          static_cast<std::size_t>(m->rows)));
                room = memory::detail::current_pool().try_reserve(need);
                if (!room)
                    co_return dstd::Unexpected(
                        dstd::Error::from_format<"take: no memory for {} "
                                                 "bytes of rows">(
                            dstd::Condition::OutOfMemory, need));
            }
            dstd::Vector<Series> piece;
            piece.reserve(m->columns.size());
            for (const Series& c : m->columns) piece.push_back(c.take(local));
            pieces.push_back(std::move(piece));
            where.insert(where.end(), slots.begin(), slots.end());
        }
        in_.reset();
        if (where.size() != indices_.size())
            co_return invalid_argument<"take: index out of range">();
        if (pieces.empty()) co_return dstd::nullopt;
        dstd::Vector<std::int64_t> back(where.size());
        for (std::size_t j = 0; j < where.size(); ++j)
            back[static_cast<std::size_t>(where[j])] =
                static_cast<std::int64_t>(j);
        // Under the hard cap the gather into the indices' order is asked
        // first. It holds a piece not FLAT made FLAT, the join of the pieces,
        // its take with the index of a nested column's child values, and the
        // row index.
        memory::Reservation out_room;
        if (memory::config().hard_cap != 0) {
            constexpr std::size_t ORDER_COPIES = 3;
            std::size_t need =
                dstd::bits::mul_sat(back.size(), sizeof(std::int64_t));
            for (const dstd::Vector<Series>& piece : pieces)
                for (const Series& c : piece)
                    need = dstd::bits::add_sat(
                        need, dstd::bits::add_sat(
                                  dstd::bits::mul_sat(spill::flat_bytes(c),
                                                      ORDER_COPIES),
                                  spill::child_index_bytes(c)));
            out_room = memory::detail::current_pool().try_reserve(need);
            if (!out_room)
                co_return dstd::Unexpected(
                    dstd::Error::from_format<"take: no memory for {} bytes "
                                             "to order the rows">(
                        dstd::Condition::OutOfMemory, need));
        }
        Morsel out;
        out.rows = static_cast<std::int64_t>(back.size());
        for (std::size_t c = 0; c < pieces.front().size(); ++c) {
            auto col = gather_column(pieces, c, back);
            if (!col) co_return col.error();
            out.columns.push_back(std::move(*col));
        }
        co_return std::move(out);
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<std::int64_t> indices_;
    dstd::Vector<std::int64_t> order_;
    std::uint64_t budget_;
    ResultChunks chunks_;
    bool done_ = false;
};

// Hash join: collects the right plan on the first pull (the build side), then
// streams each left morsel through it. A Right / Outer join emits the
// unmatched right rows as one final morsel once the left is drained. A right
// side that outgrows the plan's memory budget is joined by GraceJoin instead,
// partition by partition, in no particular row order.
// Whether `lf` can return columns beyond its schema: its source can, or a
// plan it joins or concatenates can.
bool can_carry_rest(const LazyFrame& lf);

// The plan `other` as a cursor whose morsels end in a rest column when
// `rest`, and carry none when not.
CursorResult concat_side(const LazyFrame& other, bool rest);

// The right side's rest column while it passes through a join, apart from
// the left one's.
constexpr dstd::StringView RIGHT_REST_COLUMN = "__rest_right";

// A stream that gives `error` and ends.
coro::AsyncGenerator<dstd::Result<DataFrame>> failed_stream(dstd::Error error) {
    co_yield dstd::Result<DataFrame>(std::move(error));
}

// `cursor`'s morsels as frames named `names`.
coro::AsyncGenerator<dstd::Result<DataFrame>> named_frames(
    dstd::UniquePtr<Cursor> cursor, dstd::Vector<dstd::SharedString> names,
    std::int64_t rows) {
    for (;;) {
        auto task = cursor->next(rows);
        auto m = co_await std::move(task);
        if (!m) {
            co_yield dstd::Result<DataFrame>(m.error());
            break;
        }
        if (!*m) break;
        DataFrame f = frame_of(std::move((*m)->columns), names);
        co_yield dstd::Result<DataFrame>(std::move(f));
    }
}

// The right-side rows cross joins have spooled (see cross_join_spooled_rows).
std::atomic<std::uint64_t> g_cross_spooled_rows{0};

class JoinCursor : public Cursor {
   public:
    JoinCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
               dstd::Vector<Field> left_fields, LazyFrame other,
               dstd::Vector<dstd::String> left_on,
               dstd::Vector<dstd::String> right_on, JoinHow how,
               dstd::String suffix, std::uint64_t budget, bool nulls_equal,
               bool suffix_extras)
        : in_(std::move(in)),
          sch_(std::move(sch)),
          left_fields_(std::move(left_fields)),
          other_(std::move(other)),
          left_on_(std::move(left_on)),
          right_on_(std::move(right_on)),
          how_(how),
          suffix_(std::move(suffix)),
          nulls_equal_(nulls_equal),
          budget_(budget),
          gov_(output_share(budget)),
          right_rest_(has_rest(sch_) && how_ != JoinHow::Semi &&
                      how_ != JoinHow::Anti && how_ != JoinHow::Nest &&
                      can_carry_rest(other_)),
          suffix_extras_(suffix_extras) {}

    std::uint64_t resident_bytes() const override {
        return governor_.reserved();
    }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!join_ && !grace_ && !cross_) {
            auto building = build(max_rows);
            auto built = co_await std::move(building);
            if (!built) co_return built.error();
        }
        if (grace_) {
            auto spilled = next_spilled(max_rows);
            co_return co_await std::move(spilled);
        }
        if (cross_) {
            auto crossing = next_cross(max_rows);
            co_return co_await std::move(crossing);
        }
        // A left morsel can match many right rows, so the probe takes as many
        // left rows as the output share allows from what the last ones made.
        while (in_) {
            auto fill_task = feed_.fill(*in_, max_rows);
            const auto fill_ok = co_await std::move(fill_task).or_fail();
            if (!fill_ok) {
                in_.reset();
                break;
            }
            auto taken = feed_.try_take(gov_.rows(max_rows));
            if (!taken) co_return taken.error();
            Morsel part = std::move(*taken);
            DataFrame left = frame_of(std::move(part.columns), sch_names_);
            if (templates_.empty())
                for (const Series& c : left.columns)
                    templates_.push_back(c.share());
            auto probed = join_->probe(left);
            if (!probed) co_return probed.error();
            DataFrame out = std::move(*probed);
            gov_.observe(part.rows, out.num_rows(),
                         spill::columns_bytes(flat_columns(out)));
            if (out.num_rows() > 0) co_return finish_morsel(std::move(out));
        }
        if (!flushed_) {
            flushed_ = true;
            if (templates_.empty()) {
                auto made = null_templates();
                if (!made) co_return made.error();
                templates_ = std::move(*made);
            }
            DataFrame rest = join_->flush(sch_names_, templates_);
            if (rest.num_rows() > 0) {
                auto done = finish_morsel(std::move(rest));
                if (!done) co_return done.error();
                flush_.set(std::move(**done));
            }
        }
        if (flush_.empty()) co_return MorselResult(dstd::nullopt);
        co_return MorselResult(flush_.next(max_rows, output_share(budget_)));
    }

   private:
    // Reads the right plan into memory, or into a GraceJoin once its rows pass
    // the budget.
    // The right plan's frames. With a right rest column they keep it, as
    // RIGHT_REST_COLUMN, so every frame has the same columns.
    coro::AsyncGenerator<dstd::Result<DataFrame>> right_frames(
        std::int64_t max_rows) const {
        if (!right_rest_) return other_.stream(max_rows);
        dstd::Vector<dstd::String> names = other_.schema();
        names.emplace_back(RIGHT_REST_COLUMN);
        auto side = concat_side(other_, true);
        if (!side) return failed_stream(side.error());
        return named_frames(std::move(*side), dstd::make_shared_strings(names),
                            max_rows);
    }

    // A join output with the right rest fields moved into the rest column. A
    // right field gets the join suffix when the left can carry undeclared
    // columns (any batch may hold one of that name), else when a left plan
    // column has its name; a name that is still taken is an error.
    MorselResult finish_morsel(DataFrame f) const {
        auto done = finish(std::move(f));
        if (!done) return done.error();
        return MorselResult(morsel_of(std::move(*done)));
    }

    dstd::Result<DataFrame> finish(DataFrame f) const {
        if (!right_rest_) return rest_to_back(std::move(f));
        const int r = column_index_of(f.names, dstd::String(RIGHT_REST_COLUMN));
        if (r < 0) return rest_to_back(std::move(f));
        const DataFrame right =
            rest_fields(f.columns[static_cast<std::size_t>(r)], &names_);
        f.names.erase(f.names.begin() + r);
        f.columns.erase(f.columns.begin() + r);
        const auto l =
            static_cast<std::size_t>(column_index_of(f.names, REST_COLUMN));
        DataFrame fields = rest_fields(f.columns[l], &names_);
        const dstd::String sfx = suffix_.empty() ? "_right" : suffix_;
        auto taken = [&](dstd::StringView n) {
            return column_index_of(f.names, n) >= 0 ||
                   column_index_of(fields.names, n) >= 0;
        };
        for (std::size_t i = 0; i < right.names.size(); ++i) {
            dstd::String name{right.names[i].view()};
            if (suffix_extras_ ||
                std::find(sch_.begin(), sch_.end(), name) != sch_.end())
                name += sfx;
            if (taken(name))
                return invalid_argument<
                    "join: column '{}' is taken on the left; rename or drop "
                    "one of them">(name);
            fields.names.push_back(names_.shared(name));
            fields.columns.push_back(right.columns[i].share());
        }
        f.columns[l] =
            struct_of_length(std::move(fields.names), std::move(fields.columns),
                             f.columns[l].length());
        return rest_to_back(std::move(f));
    }

    // The right side held in memory as `parts`, or of no rows when there are
    // none.
    coro::CoroTask<dstd::Result<void>> start_from_parts(
        dstd::Vector<DataFrame> parts) {
        if (parts.empty()) {
            auto empty = empty_right();
            if (!empty) co_return empty.error();
            parts.push_back(std::move(*empty));
        }
        auto merged = merge_morsels(parts);
        if (!merged) co_return merged.error();
        auto starting = start_in_memory(std::move(*merged));
        co_return co_await std::move(starting);
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) {
        if (how_ == JoinHow::Cross && has_cap(budget_) && !right_rest_) {
            auto crossing = build_cross(max_rows);
            co_return co_await std::move(crossing);
        }
        if (!right_rest_ &&
            (budget_ == memory::NO_SPILL_BUDGET || how_ == JoinHow::Cross)) {
            auto collecting = other_.collect();
            DataFrame right = co_await std::move(collecting).or_fail();
            auto starting = start_in_memory(std::move(right));
            co_return co_await std::move(starting);
        }
        const bool spill =
            budget_ != memory::NO_SPILL_BUDGET && how_ != JoinHow::Cross;
        dstd::Vector<DataFrame> parts;
        std::uint64_t bytes = 0;
        auto gen = right_frames(max_rows);
        for (;;) {
            auto next_df = co_await gen.next();
            if (!next_df) break;
            if (!*next_df) co_return next_df->error();
            DataFrame* df = &**next_df;
            if (grace_) {
                auto added = grace_->add_right(*df);
                if (!added) co_return added;
                continue;
            }
            bytes += spill::columns_bytes(flat_columns(*df));
            parts.push_back(std::move(*df));
            if (!spill || (bytes <= budget_ && governor_.check(bytes) == 0))
                continue;
            auto made = GraceJoin::make(
                sch_, dstd::to_strings(parts.front().names), left_on_,
                right_on_, how_, suffix_, budget_, nulls_equal_);
            if (!made) co_return made.error();
            grace_ = std::move(*made);
            for (const DataFrame& p : parts) {
                auto added = grace_->add_right(p);
                if (!added) co_return added;
            }
            parts.clear();
            governor_.spilled(0);
        }
        if (grace_) co_return dstd::Result<void>{};
        auto starting = start_from_parts(std::move(parts));
        co_return co_await std::move(starting);
    }

    // The right side of no rows, typed from the right plan, for a right plan
    // that sent no frame to take the columns from.
    dstd::Result<DataFrame> empty_right() const {
        DataFrame f;
        for (const Field& field : other_.output_schema().fields) {
            f.names.push_back(dstd::SharedString{field.name});
            auto column = null_column_of(field, 0, "join",
                                         "the right side produced no rows");
            if (!column) return column.error();
            f.columns.push_back(std::move(*column));
        }
        if (right_rest_) {
            f.names.emplace_back(RIGHT_REST_COLUMN);
            f.columns.push_back(
                struct_of_length(dstd::Vector<dstd::String>{}, {}, 0));
        }
        return f;
    }

    static dstd::Vector<Series> flat_columns(const DataFrame& f) {
        dstd::Vector<Series> out;
        out.reserve(f.columns.size());
        for (const Series& c : f.columns)
            out.push_back(c.encoding() == Encoding::Flat ? c.share()
                                                         : c.materialize());
        return out;
    }

    // A cross join under a budget holds the right side in memory while it fits
    // a quarter of the budget. A larger one is spooled, and the left comes in
    // blocks of an eighth of the budget: each block meets the right side one
    // chunk at a time, in slices of the block that make an output share. The
    // spool is read once per block, so the rows of a block come out by right
    // chunk, not by left row.
    coro::CoroTask<dstd::Result<void>> build_cross(std::int64_t max_rows) {
        const std::uint64_t chunk_bytes =
            std::max<std::uint64_t>(budget_ / share::SPOOL, 1);
        dstd::Vector<DataFrame> parts;
        std::uint64_t bytes = 0;
        std::int64_t rows = 0;
        auto gen = other_.stream(max_rows);
        for (;;) {
            auto next_df = co_await gen.next();
            if (!next_df) break;
            if (!*next_df) co_return next_df->error();
            DataFrame* df = &**next_df;
            bytes += spill::columns_bytes(flat_columns(*df));
            rows += df->num_rows();
            if (!cross_) {
                parts.push_back(std::move(*df));
                if (bytes <= chunk_bytes) continue;
                cross_ = true;
                cross_chunk_bytes_ = chunk_bytes;
                cross_block_bytes_ =
                    std::max<std::uint64_t>(budget_ / share::SMALL, 1);
                cross_names_ = parts.front().names;
                cross_right_ = dstd::make_unique<spill::Spool>(chunk_bytes);
                for (DataFrame& p : parts) {
                    g_cross_spooled_rows.fetch_add(p.num_rows(),
                                                   std::memory_order_relaxed);
                    auto added =
                        cross_right_->add(flat_columns(p), p.num_rows());
                    if (!added) co_return added;
                }
                parts.clear();
                continue;
            }
            g_cross_spooled_rows.fetch_add(df->num_rows(),
                                           std::memory_order_relaxed);
            auto added = cross_right_->add(flat_columns(*df), df->num_rows());
            if (!added) co_return added;
        }
        if (!cross_) {
            auto starting = start_from_parts(std::move(parts));
            co_return co_await std::move(starting);
        }
        const std::uint64_t right_row =
            bytes / static_cast<std::uint64_t>(std::max<std::int64_t>(rows, 1));
        gov_.seed(static_cast<double>(std::max<std::uint64_t>(
                      chunk_bytes / std::max<std::uint64_t>(right_row, 1), 1)),
                  2 * right_row + 64);
        co_return dstd::Result<void>{};
    }

    // The next chunk of the spooled right side, or none past its end.
    coro::CoroTask<FrameResult> next_right_chunk(std::int64_t max_rows) {
        dstd::Vector<DataFrame> parts;
        std::uint64_t bytes = 0;
        while (bytes <= cross_chunk_bytes_) {
            auto task = right_reader_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            parts.push_back(frame_of(std::move(m->columns), cross_names_));
            bytes += spill::columns_bytes(flat_columns(parts.back()));
        }
        if (parts.empty()) co_return dstd::nullopt;
        auto merged = merge_morsels(parts);
        if (!merged) co_return merged.error();
        co_return dstd::Optional<DataFrame>(std::move(*merged));
    }

    // The next block of the left, or false at its end.
    coro::CoroTask<dstd::Result<bool>> next_left_block(std::int64_t max_rows) {
        dstd::Vector<DataFrame> parts;
        std::uint64_t bytes = 0;
        for (;;) {
            if (bytes >= cross_block_bytes_ || !in_) break;
            auto fill_task = feed_.fill(*in_, max_rows);
            const bool filled = co_await std::move(fill_task).or_fail();
            if (!filled) break;
            auto taken = feed_.try_take(feed_.remaining());
            if (!taken) co_return taken.error();
            Morsel part = std::move(*taken);
            parts.push_back(frame_of(std::move(part.columns), sch_names_));
            bytes += spill::columns_bytes(flat_columns(parts.back()));
        }
        if (parts.empty()) {
            in_.reset();
            co_return false;
        }
        auto merged = merge_morsels(parts);
        if (!merged) co_return merged.error();
        block_ = std::move(*merged);
        block_at_ = 0;
        co_return true;
    }

    coro::CoroTask<MorselResult> next_cross(std::int64_t max_rows) {
        while (true) {
            if (pair_ && block_at_ < block_->num_rows()) {
                const std::int64_t k = std::min(gov_.rows(max_rows),
                                                block_->num_rows() - block_at_);
                const DataFrame slice = block_->slice(block_at_, k);
                block_at_ += k;
                auto probed = pair_->probe(slice);
                if (!probed) co_return probed.error();
                DataFrame out = std::move(*probed);
                gov_.observe(k, out.num_rows(),
                             spill::columns_bytes(flat_columns(out)));
                if (out.num_rows() > 0) co_return finish_morsel(std::move(out));
                continue;
            }
            // The block is through with this chunk: the next chunk, or, past
            // the last one, the next block.
            if (block_ && right_reader_) {
                auto chunk_task = next_right_chunk(max_rows);
                dstd::Optional<DataFrame> chunk =
                    co_await std::move(chunk_task).or_fail();
                if (chunk) {
                    auto pair =
                        HashJoin::make(std::move(*chunk), left_on_, right_on_,
                                       how_, suffix_, nulls_equal_);
                    if (!pair) co_return pair.error();
                    pair_.emplace(std::move(*pair));
                    block_at_ = 0;
                    continue;
                }
            }
            pair_.reset();
            auto block_task = next_left_block(max_rows);
            const auto next_left_block_ok = co_await std::move(block_task);
            if (!next_left_block_ok.has_value())
                co_return next_left_block_ok.error();
            if (!next_left_block_ok.value()) co_return dstd::nullopt;
            auto reader = cross_right_->reader();
            if (!reader) co_return reader.error();
            right_reader_ = std::move(*reader);
        }
    }

    coro::CoroTask<dstd::Result<void>> start_in_memory(DataFrame right) {
        auto predicate = build_side_predicate(right);
        if (!predicate) co_return predicate.error();
        if (dstd::Optional<Expr> pred = std::move(*predicate)) {
            auto narrowing = in_->narrow(*pred);
            co_await std::move(narrowing);
        }
        if (how_ == JoinHow::Cross && has_cap(budget_) && right.num_rows() > 0)
            gov_.seed(static_cast<double>(right.num_rows()),
                      2 * (spill::columns_bytes(flat_columns(right)) /
                           static_cast<std::uint64_t>(right.num_rows())) +
                          64);
        auto made = HashJoin::make(std::move(right), left_on_, right_on_, how_,
                                   suffix_, nulls_equal_);
        if (!made) co_return made.error();
        join_.emplace(std::move(*made));
        co_return dstd::Result<void>{};
    }

    coro::CoroTask<MorselResult> next_spilled(std::int64_t max_rows) {
        while (in_) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) {
                in_.reset();
                break;
            }
            DataFrame left = frame_of(std::move(m->columns), sch_names_);
            if (templates_.empty())
                for (const Series& c : left.columns)
                    templates_.push_back(c.share());
            auto added = grace_->add_left(left);
            if (!added) co_return added.error();
        }
        if (!started_) {
            started_ = true;
            if (templates_.empty()) {
                auto made = null_templates();
                if (!made) co_return made.error();
                templates_ = std::move(*made);
            }
            dstd::Vector<Series> shared;
            for (const Series& t : templates_) shared.push_back(t.share());
            grace_->start(std::move(shared));
        }
        auto grace_task = grace_->next(max_rows);
        auto out = co_await std::move(grace_task).or_fail();
        if (!out) co_return MorselResult(dstd::nullopt);
        co_return finish_morsel(std::move(*out));
    }

    // A left row whose key is not on the build side is dropped by an Inner,
    // Right or Semi join, so the build keys narrow the left input: the set
    // itself when it is small, its range for a large numeric key, nothing
    // for a large key of another type. Positional against sch_, the join's
    // input; a key column absent from either side is left to probe(), which
    // names it in its error. Nothing is offered when null keys match: the
    // build keys leave out their nulls, and a left row with a null key must
    // still reach the probe.
    dstd::Result<dstd::Optional<Expr>> build_side_predicate(
        const DataFrame& right) const {
        if (nulls_equal_ || (how_ != JoinHow::Inner && how_ != JoinHow::Right &&
                             how_ != JoinHow::Semi))
            return dstd::Optional<Expr>(dstd::nullopt);
        dstd::Optional<Expr> pred;
        for (std::size_t i = 0; i < left_on_.size() && i < right_on_.size();
             ++i) {
            const auto l = std::find(sch_.begin(), sch_.end(), left_on_[i]);
            const auto r =
                std::find(right.names.begin(), right.names.end(), right_on_[i]);
            if (l == sch_.end() || r == right.names.end()) continue;
            const Series& keys =
                right
                    .columns[static_cast<std::size_t>(r - right.names.begin())];
            const Expr col =
                expr_col(static_cast<std::int32_t>(l - sch_.begin()));
            Series values = keys.drop_nulls().unique();
            dstd::Optional<Expr> one;
            if (values.length() <= NARROW_MAX_KEYS) {
                one = expr_is_in(col, std::move(values));
            } else if (is_numeric_dispatchable(keys.type())) {
                auto lo = values.min();
                if (!lo) return lo.error();
                auto hi = values.max();
                if (!hi) return hi.error();
                one =
                    expr_logical(LogicalOp::And, expr_cmp(CmpOp::Ge, col, *lo),
                                 expr_cmp(CmpOp::Le, col, *hi));
            } else {
                continue;
            }
            pred = pred ? expr_logical(LogicalOp::And, *pred, *one) : one;
        }
        return pred;
    }
    static constexpr std::int64_t NARROW_MAX_KEYS = 1 << 16;

    // A typed empty column per left field, for a flush with no left morsel to
    // borrow types from. Refuses a type it cannot rebuild rather than emit a
    // column that has silently lost its parameters.
    dstd::Result<dstd::Vector<Series>> null_templates() const {
        dstd::Vector<Series> out;
        out.reserve(left_fields_.size());
        for (const Field& f : left_fields_) {
            auto column =
                null_column_of(f, 1, "join", "the left side produced no rows");
            if (!column) return column.error();
            out.push_back(std::move(*column));
        }
        if (has_rest(sch_))
            out.push_back(
                struct_of_length(dstd::Vector<dstd::String>{}, {}, 1));
        return out;
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::SharedString> sch_names_ =
        dstd::make_shared_strings(sch_);
    mutable NameCache names_;
    dstd::Vector<Field> left_fields_;
    LazyFrame other_;
    dstd::Vector<dstd::String> left_on_;
    dstd::Vector<dstd::String> right_on_;
    JoinHow how_;
    dstd::String suffix_;
    bool nulls_equal_ = false;
    dstd::Optional<HashJoin> join_;
    dstd::UniquePtr<GraceJoin> grace_;
    std::uint64_t budget_;
    ExpansionGovernor gov_;
    Governor governor_{"join"};
    MorselFeed feed_;
    ResultChunks flush_;
    // A cross join whose right side is spooled.
    bool cross_ = false;
    dstd::UniquePtr<spill::Spool> cross_right_;
    dstd::UniquePtr<Cursor> right_reader_;
    dstd::Vector<dstd::SharedString> cross_names_;
    std::uint64_t cross_chunk_bytes_ = 0;
    std::uint64_t cross_block_bytes_ = 0;
    dstd::Optional<DataFrame> block_;
    std::int64_t block_at_ = 0;
    dstd::Optional<HashJoin> pair_;
    dstd::Vector<Series> templates_;
    bool flushed_ = false;
    bool started_ = false;
    bool right_rest_;
    bool suffix_extras_;
};

// Vertical concatenation: every morsel of the left plan, then every morsel
// of the right one, which is opened only when the left is drained. Both plans
// share a schema (checked when the op is built), so morsels pass through.
class ConcatCursor : public Cursor {
   public:
    ConcatCursor(dstd::UniquePtr<Cursor> in, LazyFrame other, bool rest)
        : in_(std::move(in)), other_(std::move(other)), rest_(rest) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (in_) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (m) {
                m->ordering = Ordering::Unordered;
                co_return MorselResult(std::move(m));
            }
            in_.reset();
            auto side = concat_side(other_, rest_);
            if (!side) co_return side.error();
            right_ = std::move(*side);
        }
        if (!right_) co_return MorselResult(dstd::nullopt);
        auto right_task = right_->next(max_rows);
        auto m = co_await std::move(right_task).or_fail();
        if (!m) {
            right_.reset();
            co_return MorselResult(dstd::nullopt);
        }
        m->ordering = Ordering::Unordered;
        co_return MorselResult(std::move(m));
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    LazyFrame other_;
    bool rest_;
    dstd::UniquePtr<Cursor> right_;
};

// Every morsel of `in`, unchanged, shown to a tap on the way; the tap's end
// runs once the input is drained.
class TapCursor : public Cursor {
   public:
    TapCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
              const dstd::SharedPtr<const detail::Tap>& tap)
        : in_(std::move(in)), sch_(std::move(sch)), run_(tap->open()) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!in_) co_return MorselResult(dstd::nullopt);
        auto task = in_->next(max_rows);
        auto m = co_await std::move(task).or_fail();
        if (!m) {
            in_.reset();
            if (run_.end) {
                auto ended = run_.end();
                if (!ended) co_return ended.error();
            }
            co_return MorselResult(dstd::nullopt);
        }
        if (run_.rows) {
            DataFrame f;
            if (m->name_ids().empty()) {
                f.names = sch_names_;
            } else {
                for (const std::uint32_t id : m->name_ids())
                    f.names.push_back(
                        cache_.shared(m->dyn->intern->resolve(id)));
            }
            for (const Series& c : m->columns) f.columns.push_back(c.share());
            auto unpacked = unpack_rest(f, cache_);
            if (!unpacked) co_return unpacked.error();
            auto shown = run_.rows(f);
            if (!shown) co_return shown.error();
        }
        co_return MorselResult(std::move(m));
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::SharedString> sch_names_ =
        dstd::make_shared_strings(sch_);
    NameCache cache_;
    detail::TapRun run_;
};

// Runs a registry frame op (dftu.frame.*) over the whole input: collects every
// morsel and each further frame operand's plan, runs the op once through
// dftu_op_run_frame and emits the result in morsels. A pipeline breaker; the
// output names come from the result.
class FrameOpCursor : public Cursor {
   public:
    FrameOpCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                  dstd::Vector<Field> in_fields, dstd::String name, OpDesc op,
                  dstd::SharedPtr<const OwnedFrameOpArgs> args,
                  std::uint64_t budget, bool per_morsel = false)
        : in_(std::move(in)),
          sch_(std::move(sch)),
          in_fields_(std::move(in_fields)),
          name_(std::move(name)),
          op_(std::move(op)),
          args_(std::move(args)),
          hold_(has_cap(budget) ? budget / share::SPOOL
                                : memory::NO_SPILL_BUDGET),
          per_morsel_(per_morsel) {}

    // The registry op takes its input as one frame. The parts of the input
    // past a quarter of the budget are mapped from a spill file, so the op
    // sees one frame the system can page out; the result is held whole.
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (per_morsel_) {
            // The op's rows depend only on their own row: one morsel in, one
            // morsel out, nothing held.
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) co_return MorselResult(dstd::nullopt);
            dstd::Vector<dstd::String> names = sch_;
            dstd::Vector<dstd::SharedString> shared = sch_names_;
            if (auto produced = in_->out_names();
                produced && !produced->empty()) {
                names = std::move(*produced);
                shared = cache_.schema(names);
            }
            DataFrame in = frame_of(std::move(m->columns), std::move(shared));
            auto running = run_frame_op(op_.get(), *args_, std::move(in), name_,
                                        std::move(names));
            DataFrame out = co_await std::move(running).or_fail();
            out_names_ = dstd::to_strings(out.names);
            co_return MorselResult(morsel_of(std::move(out)));
        }
        if (!done_) {
            done_ = true;
            auto draining =
                drain_cursor(*in_, sch_, in_fields_, max_rows, name_, hold_);
            DataFrame primary = co_await std::move(draining).or_fail();
            // A plan whose columns are only known once it runs has no static
            // schema; its cursor names them.
            dstd::Vector<dstd::String> names = sch_;
            if (auto produced = in_->out_names();
                produced && !produced->empty())
                names = std::move(*produced);
            in_.reset();
            primary.names = dstd::make_shared_strings(names);
            auto running = run_frame_op(op_.get(), *args_, std::move(primary),
                                        name_, std::move(names));
            DataFrame out = co_await std::move(running).or_fail();
            out_names_ = dstd::to_strings(out.names);
            chunks_.set(morsel_of(std::move(out)));
        }
        if (chunks_.empty()) co_return MorselResult(dstd::nullopt);
        co_return MorselResult(chunks_.next(max_rows, memory::NO_SPILL_BUDGET));
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::SharedString> sch_names_ =
        dstd::make_shared_strings(sch_);
    NameCache cache_;
    dstd::Vector<Field> in_fields_;
    dstd::String name_;
    OpDesc op_;
    dstd::SharedPtr<const OwnedFrameOpArgs> args_;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
    ResultChunks chunks_;
    std::uint64_t hold_;
    bool per_morsel_;
    bool done_ = false;
};

struct FilterOp {
    Expr pred;
};
struct SelectOp {
    dstd::Vector<dstd::String> names;
};
struct WithColumnOp {
    dstd::String name;
    Expr expr;
};
struct RenameOp {
    dstd::Vector<dstd::String> names;
};
struct DropOp {
    dstd::Vector<dstd::String> names;
};
struct RenameColumnsOp {
    dstd::Vector<dstd::String> from;
    dstd::Vector<dstd::String> to;
};
struct SliceOp {
    std::int64_t offset;
    std::int64_t len;
};
struct TailOp {
    std::int64_t n;
};
struct DropNullsOp {};
struct FillNullOp {
    dftu_scalar value;
};
struct DropNansOp {};
struct FillNanOp {
    dftu_scalar value;
};
struct WithRowIndexOp {
    dstd::String name;
};
struct NullCountOp {};
struct ExplodeOp {
    dstd::String column;
};
struct UnnestOp {
    dstd::String column;
    bool keep_empty;
    // The output names when the input's typed schema settles them (a known
    // List<Struct> flattens to its fields, any other List keeps the name);
    // empty when the column's type is unknown at build time.
    dstd::Vector<dstd::String> out_names;
};
struct FrameOp {
    dstd::String name;
    OpDesc op;
    dstd::SharedPtr<const OwnedFrameOpArgs> args;
    // The output names when the caller can say them from the op's contract
    // (a window keeps its input and appends its specs); empty means
    // data-dependent, known at collect.
    dstd::Vector<dstd::String> out_names;
    // The output types when the step knows them; else those of the input
    // columns with the same names.
    dstd::Vector<DataType> out_types;
    // The input's fields when the plan was built: an input with no rows is
    // typed from them.
    dstd::Vector<Field> in_fields;
};
struct UnpivotOp {
    dstd::Vector<dstd::String> id_vars;
    dstd::Vector<dstd::String> value_vars;
};
struct TopkOp {
    dstd::String name;
    std::int64_t k;
    bool largest;
};
struct GroupByOp {
    dstd::Vector<dstd::String> keys;
    dstd::Vector<GroupAgg> aggs;
    dstd::Vector<AggDynSpec> dyn;
    dstd::String dyn_prefix;
};
struct SortByOp {
    dstd::String name;
    bool descending;
    bool nulls_last = true;
};
struct UniqueOp {
    dstd::Vector<dstd::String> subset;
};
struct SampleOp {
    std::int64_t n;
    std::uint64_t seed;
};
struct HeadByOp {
    dstd::Vector<dstd::String> keys;
    std::int64_t n;
};
struct IsDupOp {
    bool unique;  // true = is_unique, false = is_duplicated
};
struct GroupByDynamicOp {
    dstd::String time_col;
    std::int64_t every;
    std::int64_t period;
    dstd::Vector<GroupAgg> aggs;
    std::int64_t origin;
    bool origin_min;
};
struct PivotOp {
    dstd::String index, on, values, agg;
    // The planned index, on and values fields, for typed output when no row
    // reaches the pivot; empty when one of them is not in the schema.
    dstd::Vector<Field> fields;
};
struct ToDummiesOp {
    dstd::String column;
};
struct DescribeOp {};
struct ReverseOp {};
struct TakeOp {
    dstd::Vector<std::int64_t> indices;
};
struct FilterMaskOp {
    Series mask;
};
struct SortByMultiOp {
    dstd::Vector<dstd::String> by;
    dstd::Vector<bool> descending;
    dstd::Vector<bool> nulls_last;
};
struct JoinOp {
    LazyFrame other;
    dstd::Vector<dstd::String> left_on;
    dstd::Vector<dstd::String> right_on;
    JoinHow how;
    dstd::String suffix;
    dstd::Vector<Field> left_fields;
    bool nulls_equal = false;
};
struct ConcatOp {
    LazyFrame other;
};
struct TapOp {
    dstd::SharedPtr<const detail::Tap> tap;
};

template <class... Ts>
struct Overloaded : Ts... {
    using Ts::operator()...;
};
template <class... Ts>
Overloaded(Ts...) -> Overloaded<Ts...>;

}  // namespace

std::uint64_t cross_join_spooled_rows() {
    return g_cross_spooled_rows.load(std::memory_order_relaxed);
}

AggOp to_agg_op(Agg a) {
    switch (a) {
#define DFTU_AGG_OP(id, code, name) \
    case Agg::id:                   \
        return AggOp::id;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    }
    return AggOp::Count;
}

Agg from_agg_op(AggOp a) {
    switch (a) {
#define DFTU_AGG_OP(id, code, name) \
    case AggOp::id:                 \
        return Agg::id;
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    }
    return Agg::Count;
}

// A plan node: exactly the data its op needs (no fat struct). Held by value in
// the LazyFrame plan.
class LazyOp {
   public:
    dstd::Variant<FilterOp, SelectOp, WithColumnOp, RenameOp, DropOp,
                  RenameColumnsOp, SliceOp, TailOp, DropNullsOp, FillNullOp,
                  WithRowIndexOp, NullCountOp, ExplodeOp, UnpivotOp, TopkOp,
                  GroupByOp, SortByOp, UniqueOp, SampleOp, HeadByOp, IsDupOp,
                  GroupByDynamicOp, PivotOp, ToDummiesOp, DescribeOp, ReverseOp,
                  TakeOp, FilterMaskOp, SortByMultiOp, JoinOp, ConcatOp,
                  UnnestOp, FrameOp, NodeOp, TapOp, DropNansOp, FillNanOp>
        node;
};

namespace detail {

// The row index a plan declared with with_index: `names` apply after the first
// `op_count` ops.
struct IndexDecl {
    dstd::Vector<dstd::String> names;
    std::size_t op_count = 0;
};

struct PlanAccess {
    static const dstd::SharedPtr<const IndexDecl>& index_decl(
        const LazyFrame& lf) {
        return lf.index_;
    }
    static const Source& source(const LazyFrame& lf) { return *lf.source_; }
    static const dstd::SharedPtr<const Source>& source_ptr(
        const LazyFrame& lf) {
        return lf.source_;
    }
    static const dstd::Vector<dstd::SharedPtr<const LazyOp>>& ops(
        const LazyFrame& lf) {
        return lf.ops_;
    }
    static std::uint64_t memory_budget(const LazyFrame& lf) {
        return lf.memory_budget_;
    }
    static const dstd::SharedPtr<RunCounters>& run_counters(
        const LazyFrame& lf) {
        return lf.run_counters_;
    }
    static LazyFrame with_run(LazyFrame lf,
                              dstd::SharedPtr<RunCounters> counters) {
        lf.run_counters_ = std::move(counters);
        return lf;
    }
    static LazyFrame make(dstd::SharedPtr<const Source> source,
                          dstd::Vector<dstd::SharedPtr<const LazyOp>> ops,
                          std::uint64_t memory_budget,
                          dstd::SharedPtr<const IndexDecl> index = nullptr) {
        return LazyFrame(std::move(source), std::move(ops), memory_budget,
                         nullptr, std::move(index));
    }
    static LazyFrame failed(const LazyFrame& lf, dstd::Error error) {
        return lf.failed(std::move(error));
    }
    static LazyFrame with_error_of(const LazyFrame& lf,
                                   const LazyFrame& other) {
        return lf.with_error_of(other);
    }
    static const dstd::SharedPtr<const dstd::Error>& error(
        const LazyFrame& lf) {
        return lf.error_;
    }
    static coro::CoroTask<dstd::Result<DataFrame>> run_in_memory(
        DataFrame df, dstd::Vector<dstd::SharedPtr<const LazyOp>> ops) {
        return LazyFrame::run_ops_in_memory(std::move(df), std::move(ops));
    }
};

}  // namespace detail

namespace {

// A key join whose right side is a resident frame: the whole-frame run can
// build it at once, with no build side to spill.
bool resident_join(const JoinOp& j) {
    const dstd::SharedPtr<const Source>& src =
        detail::PlanAccess::source_ptr(j.other);
    const DataFrame* right = src ? src->as_frame() : nullptr;
    return j.how != JoinHow::Cross && right != nullptr &&
           !has_rest(right->names);
}

}  // namespace

namespace {

// Runs a node's mandatory output_schema over `in`, returning exactly the
// Schema it declares.
dstd::Result<Schema> call_node_output_schema(const NodeOp& node,
                                             const Schema& in) {
    return node.impl->output_schema(in, node.args);
}

// Names-only callers (out_schema below, and lower_cursor_chain at drive time)
// have no typed input Schema to hand a node - only the column names already
// resolved for this point in the plan - so every input field reports Unknown.
// A node whose output_schema logic needs real input types should be driven
// through LazyFrame::output_schema() instead, which always calls it with the
// typed Schema.
dstd::Result<Schema> call_node_output_schema(
    const NodeOp& node, dstd::Span<const dstd::String> names) {
    Schema in;
    in.fields.reserve(names.size());
    for (const dstd::String& n : names)
        in.fields.push_back(Field{n, scalar(TypeId::Unknown), true});
    return call_node_output_schema(node, in);
}

// For the plan-time schema queries, which have no error channel: a failing
// node is logged and declares no columns. Driving the plan reports the same
// failure as an error.
template <class In>
Schema declared_or_empty(const NodeOp& node, const In& in) {
    auto declared = call_node_output_schema(node, in);
    if (declared) return std::move(*declared);
    DFTRACER_UTILS_LOG_ERROR("{}", declared.error().format());
    return Schema{};
}

const char* join_how_name(JoinHow how) {
    switch (how) {
        case JoinHow::Inner:
            return "inner";
        case JoinHow::Left:
            return "left";
        case JoinHow::Right:
            return "right";
        case JoinHow::Outer:
            return "outer";
        case JoinHow::Semi:
            return "semi";
        case JoinHow::Anti:
            return "anti";
        case JoinHow::Cross:
            return "cross";
        case JoinHow::Lookup:
            return "lookup";
        case JoinHow::Nest:
            return "nest";
    }
    return "?";
}

dstd::HashMap<dstd::String, dstd::String> rename_map(
    dstd::Span<const dstd::String> from, dstd::Span<const dstd::String> to) {
    dstd::HashMap<dstd::String, dstd::String> map;
    for (std::size_t i = 0; i < from.size(); ++i) map.emplace(from[i], to[i]);
    return map;
}

// The names after a by-name rename. Two columns left sharing a name is an
// error, not a silent overwrite.
dstd::Result<dstd::Vector<dstd::String>> renamed_names(
    dstd::Vector<dstd::String> in,
    const dstd::HashMap<dstd::String, dstd::String>& map) {
    dstd::HashSet<dstd::String> seen;
    for (dstd::String& n : in) {
        auto it = map.find(n);
        if (it != map.end()) n = it->second;
        if (!seen.insert(n).second)
            return invalid_argument<
                "rename_columns: column name '{}' is used by two columns "
                "after the rename">(n);
    }
    return in;
}

// The names after a rename for a schema, which keeps them when two columns
// would share one: the rename fails when it runs, and the builder has
// already refused it.
dstd::Vector<dstd::String> renamed_names_or_same(
    dstd::Vector<dstd::String> in,
    const dstd::HashMap<dstd::String, dstd::String>& map) {
    auto renamed = renamed_names(in, map);
    return renamed ? std::move(*renamed) : std::move(in);
}

dstd::Vector<dstd::String> dropped_names(dstd::Vector<dstd::String> in,
                                         dstd::Span<const dstd::String> drop) {
    in.erase(std::remove_if(in.begin(), in.end(),
                            [&](dstd::StringView n) {
                                return std::find(drop.begin(), drop.end(), n) !=
                                       drop.end();
                            }),
             in.end());
    return in;
}

dstd::Vector<dstd::String> without_rest(dstd::Vector<dstd::String> names) {
    names.erase(std::remove(names.begin(), names.end(), REST_COLUMN),
                names.end());
    return names;
}

// The ops that leave the frame's columns, its types and its index as they are.
// Each of the three visitors below answers them with its own input, so the
// seven are named here once instead of in every visitor.
template <class T>
concept FormPassthrough =
    std::is_same_v<T, FilterOp> || std::is_same_v<T, SliceOp> ||
    std::is_same_v<T, TailOp> || std::is_same_v<T, DropNullsOp> ||
    std::is_same_v<T, FillNullOp> || std::is_same_v<T, DropNansOp> ||
    std::is_same_v<T, FillNanOp>;

dstd::Vector<dstd::String> out_schema(const LazyOp& op,
                                      dstd::Vector<dstd::String> in) {
    return std::visit(
        Overloaded{
            [&](const FormPassthrough auto&) { return in; },
            [&](const SelectOp& o) { return without_rest(o.names); },
            [&](const RenameOp& o) { return o.names; },
            [&](const DropOp& o) {
                return dropped_names(std::move(in), o.names);
            },
            [&](const RenameColumnsOp& o) {
                return renamed_names_or_same(std::move(in),
                                             rename_map(o.from, o.to));
            },
            [&](const WithColumnOp& o) {
                if (std::find(in.begin(), in.end(), o.name) == in.end())
                    in.push_back(o.name);
                return in;
            },
            [&](const WithRowIndexOp& o) {
                in.insert(in.begin(), o.name);
                return in;
            },
            [&](const NullCountOp&) { return in; },
            [&](const ExplodeOp&) { return in; },
            [&](const TopkOp&) { return in; },
            [&](const UnpivotOp& o) {
                dstd::Vector<dstd::String> s = o.id_vars;
                s.push_back("variable");
                s.push_back("value");
                return s;
            },
            [&](const GroupByOp& o) {
                // Dyn column names are discovered at run time: data-dependent
                // schema, signalled empty like pivot (collect() relabels).
                if (!o.dyn.empty()) return dstd::Vector<dstd::String>{};
                dstd::Vector<dstd::String> s = o.keys;
                for (const GroupAgg& a : o.aggs) s.push_back(a.out);
                return s;
            },
            [&](const SortByOp&) { return in; },
            [&](const UniqueOp&) { return in; },
            [&](const SampleOp&) { return in; },
            [&](const HeadByOp&) { return in; },
            [&](const IsDupOp& o) {
                return dstd::Vector<dstd::String>{o.unique ? "is_unique"
                                                           : "is_duplicated"};
            },
            [&](const GroupByDynamicOp& o) {
                dstd::Vector<dstd::String> s{o.time_col};
                for (const GroupAgg& a : o.aggs) s.push_back(a.out);
                return s;
            },
            // Data-dependent schema: known only after running; collect()
            // relabels from the cursor's out_names().
            [&](const PivotOp&) { return dstd::Vector<dstd::String>{}; },
            [&](const ToDummiesOp&) { return dstd::Vector<dstd::String>{}; },
            [&](const DescribeOp&) { return dstd::Vector<dstd::String>{}; },
            [&](const ReverseOp&) { return in; },
            [&](const TakeOp&) { return in; },
            [&](const FilterMaskOp&) { return in; },
            [&](const SortByMultiOp&) { return in; },
            [&](const JoinOp& o) {
                auto joined = join_out_names<dstd::String>(
                    in, o.other.schema(), o.left_on, o.right_on, o.how,
                    o.suffix);
                return joined ? std::move(*joined) : in;
            },
            [&](const ConcatOp&) { return in; },
            [&](const TapOp&) { return in; },
            [&](const UnnestOp& o) { return o.out_names; },
            [&](const FrameOp& o) { return o.out_names; },
            [&](const NodeOp& o) {
                Schema s = declared_or_empty(o, in);
                dstd::Vector<dstd::String> names;
                names.reserve(s.fields.size());
                for (const Field& f : s.fields) names.push_back(f.name);
                return names;
            }},
        op.node);
}

using IndexList = dstd::Vector<dstd::String>;

IndexList index_present(IndexList index,
                        dstd::Span<const dstd::String> columns) {
    if (columns.empty()) return index;
    index.erase(std::remove_if(index.begin(), index.end(),
                               [&](dstd::StringView n) {
                                   return std::find(columns.begin(),
                                                    columns.end(),
                                                    n) == columns.end();
                               }),
                index.end());
    return index;
}

IndexList plan_index(const LazyFrame& lf);

// The index after `op` runs on a plan whose index is `index` and whose columns
// are `in`: the rules of frame_op_index_rules.def, as the eager ops apply
// them. `out` is the output columns (empty when only the run knows them).
IndexList index_through(const LazyOp& op, IndexList index,
                        dstd::Span<const dstd::String> in,
                        dstd::Span<const dstd::String> out) {
    const auto keys_only = [](dstd::Span<const dstd::String> keys) {
        return IndexList(keys.begin(), keys.end());
    };
    return std::visit(
        Overloaded{
            [&](const FormPassthrough auto&) { return index; },
            [&](const WithColumnOp&) { return index; },
            [&](const ExplodeOp&) { return index; },
            [&](const TopkOp&) { return index; },
            [&](const SortByOp&) { return index; },
            [&](const SortByMultiOp&) { return index; },
            [&](const UniqueOp&) { return index; },
            [&](const SampleOp&) { return index; },
            [&](const HeadByOp&) { return index; },
            [&](const ReverseOp&) { return index; },
            [&](const TakeOp&) { return index; },
            [&](const FilterMaskOp&) { return index; },
            [&](const TapOp&) { return index; },
            [&](const SelectOp& o) { return index_present(index, o.names); },
            [&](const DropOp& o) {
                return dropped_names(std::move(index), o.names);
            },
            [&](const ToDummiesOp& o) {
                return dropped_names(
                    std::move(index),
                    dstd::Span<const dstd::String>(&o.column, 1));
            },
            [&](const UnnestOp& o) {
                return dropped_names(
                    std::move(index),
                    dstd::Span<const dstd::String>(&o.column, 1));
            },
            [&](const RenameOp& o) {
                IndexList renamed;
                for (const dstd::String& n : index) {
                    const auto at = std::find(in.begin(), in.end(), n);
                    if (at != in.end() && static_cast<std::size_t>(
                                              at - in.begin()) < o.names.size())
                        renamed.push_back(
                            o.names[static_cast<std::size_t>(at - in.begin())]);
                }
                return renamed;
            },
            [&](const RenameColumnsOp& o) {
                for (dstd::String& n : index)
                    for (std::size_t i = 0; i < o.from.size(); ++i)
                        if (o.from[i] == n) {
                            n = o.to[i];
                            break;
                        }
                return index;
            },
            [&](const WithRowIndexOp&) { return IndexList{}; },
            [&](const NullCountOp&) { return IndexList{}; },
            [&](const IsDupOp&) { return IndexList{}; },
            [&](const DescribeOp&) { return IndexList{}; },
            [&](const UnpivotOp&) { return IndexList{}; },
            [&](const GroupByOp& o) { return keys_only(o.keys); },
            [&](const GroupByDynamicOp& o) {
                return keys_only(
                    dstd::Span<const dstd::String>(&o.time_col, 1));
            },
            [&](const PivotOp& o) {
                return keys_only(dstd::Span<const dstd::String>(&o.index, 1));
            },
            [&](const JoinOp& o) {
                const IndexList right = plan_index(o.other);
                return index_join_keeps<dstd::String, dstd::String>(
                           index, right, o.left_on, o.right_on)
                           ? keys_only(o.left_on)
                           : IndexList{};
            },
            [&](const ConcatOp& o) {
                const IndexList other = plan_index(o.other);
                return index_same<dstd::String, dstd::String>(index, other)
                           ? index
                           : IndexList{};
            },
            [&](const FrameOp& o) {
                const dstd::Optional<IndexRule> rule = index_rule_of(o.name);
                return rule && *rule == IndexRule::Keep
                           ? index_present(index, o.out_names)
                           : IndexList{};
            },
            [&](const NodeOp&) { return index_present(index, out); }},
        op.node);
}

// The index the result of `lf` carries: its source frame's index run through
// each op. An unindexed plan costs one check.
IndexList plan_index(const LazyFrame& lf) {
    using detail::PlanAccess;
    IndexList index;
    const Source& source = PlanAccess::source(lf);
    const dstd::SharedPtr<const detail::IndexDecl>& decl =
        PlanAccess::index_decl(lf);
    const dstd::Span<const dstd::SharedString> from_source =
        source.index_names();
    if (from_source.empty() && !decl) return index;
    for (const dstd::SharedString& n : from_source)
        index.emplace_back(dstd::StringView(n));
    dstd::Vector<dstd::String> names;
    for (const Field& f : source.schema().fields) names.push_back(f.name);
    const auto& ops = PlanAccess::ops(lf);
    if (decl && decl->op_count == 0) index = decl->names;
    for (std::size_t i = 0; i < ops.size(); ++i) {
        dstd::Vector<dstd::String> next = out_schema(*ops[i], names);
        index = index_through(*ops[i], std::move(index), names, next);
        names = std::move(next);
        if (decl && decl->op_count == i + 1) index = decl->names;
        if (index.empty() && (!decl || decl->op_count <= i + 1)) break;
    }
    return index;
}

// `lf` without the columns of its index, except those named in `keep`: the
// operand of an op whose rule drops the index, so no label column outlives it.
// A plan with no such column is returned as it is.
LazyFrame without_index_columns(const LazyFrame& lf,
                                dstd::Span<const dstd::String> keep) {
    const IndexList index = plan_index(lf);
    if (index.empty()) return lf;
    const dstd::Vector<dstd::String> all = lf.schema();
    dstd::Vector<dstd::String> names;
    for (const dstd::String& n : all) {
        bool is_label = false;
        for (const dstd::String& i : index)
            if (i == n) is_label = true;
        for (const dstd::String& k : keep)
            if (k == n) is_label = false;
        if (!is_label) names.push_back(n);
    }
    if (names.size() == all.size()) return lf;
    return lf.select(std::move(names));
}

// `lf` without the hidden default label columns of its index, and no index.
LazyFrame without_hidden_index_columns(const LazyFrame& lf) {
    const IndexList index = plan_index(lf);
    if (index.empty()) return lf;
    dstd::Vector<dstd::String> names;
    for (const dstd::String& n : lf.schema()) {
        bool is_hidden = false;
        for (const dstd::String& i : index)
            if (i == n && is_hidden_index_name(n)) is_hidden = true;
        if (!is_hidden) names.push_back(n);
    }
    auto bare = lf.select(std::move(names)).with_index({});
    if (!bare) return detail::PlanAccess::failed(lf, bare.error());
    return std::move(*bare);
}

const Field* find_field(const Schema& s, dstd::StringView name) {
    for (const Field& f : s.fields)
        if (f.name == name) return &f;
    return nullptr;
}

TypeId field_type_or_unknown(const Schema& s, dstd::StringView name) {
    const Field* f = find_field(s, name);
    return f ? f->type.id : TypeId::Unknown;
}

// Aggregate output types for one GroupByOp/GroupByDynamicOp: each spec's
// value column type feeds agg_output_type (shared with agg_finalize's own
// dispatch, so this can never disagree with collect()).
dstd::Vector<Field> group_agg_fields(const Schema& in,
                                     dstd::Span<const GroupAgg> aggs) {
    dstd::Vector<Field> out;
    out.reserve(aggs.size());
    for (const GroupAgg& a : aggs) {
        const Field* vf =
            a.op == Agg::Count ? nullptr : find_field(in, a.column);
        const DataType vtype = vf ? vf->type : scalar(TypeId::Unknown);
        const TypeId vt = vtype.id;
        if (a.op == Agg::Udaf) {
            dstd::Vector<DataType> types;
            if (!a.column.empty()) types.push_back(scalar(vt));
            for (const dstd::String& arg : a.args)
                types.push_back(scalar(field_type_or_unknown(in, arg)));
            out.push_back(
                Field{a.out,
                      udaf_result_type(a.fn, dstd::Span<const DataType>(
                                                 types.data(), types.size())),
                      true});
            continue;
        }
        DataType t = agg_output_type(to_agg_op(a.op), vtype, a.param);
        if (a.op == Agg::SetUnion && a.param != 0.0 &&
            (vt == TypeId::List || vt == TypeId::LargeList))
            t = list_of(set_union_element_type(
                find_field(in, a.column)->type.fields[0].type));
        out.push_back(Field{a.out, std::move(t), true});
    }
    return out;
}

// Mirrors dfops::unpivot's value-column type resolution (batch_ops.cpp):
// value_vars sharing one type keep it exactly (params included); otherwise,
// if every value_var is numeric, the common type is Int64 unless any is a
// float, else the plan is invalid and collect() will fail (report Unknown).
DataType unpivot_value_type(const Schema& in,
                            dstd::Span<const dstd::String> value_vars) {
    if (value_vars.empty()) return scalar(TypeId::Unknown);
    const Field* first = find_field(in, value_vars.front());
    if (!first) return scalar(TypeId::Unknown);
    bool all_same = true, any_float = false, all_numeric = true;
    for (const dstd::String& name : value_vars) {
        const Field* f = find_field(in, name);
        if (!f) return scalar(TypeId::Unknown);
        if (f->type != first->type) all_same = false;
        if (f->type.id == TypeId::Float32 || f->type.id == TypeId::Float64)
            any_float = true;
        if (!is_numeric_dispatchable(f->type.id)) all_numeric = false;
    }
    if (all_same) return first->type;
    if (all_numeric) return scalar(any_float ? TypeId::Float64 : TypeId::Int64);
    return scalar(TypeId::Unknown);
}

// The column a `dftu.frame.column_op` writes where the kernel changes its
// type, as the kernel types it: numpy's result type for floordiv, mod and pow,
// Float64 (or a Float32 or Float16 column's own type) for pct_change, the
// 64-bit type of the column's sign for a running sum or product (Int64 for a
// Bool one) and the column's difference type, or a Duration for a temporal
// one, for a diff.
static dstd::Optional<Field> column_op_field(const FrameOp& o,
                                             const Schema& in) {
    if (o.name != "dftu.frame.column_op" || !o.args ||
        o.args->strings_at(1).empty() || o.args->strings_at(2).empty())
        return dstd::nullopt;
    const dstd::String& op = o.args->strings_at(2).front();
    if (op == "dftu.series.pct_change") {
        const dstd::String& name = o.args->strings_at(1).front();
        const Field* f = find_field(in, name);
        const bool narrow = f && (f->type.id == TypeId::Float32 ||
                                  f->type.id == TypeId::Float16);
        return Field{name, scalar(narrow ? f->type.id : TypeId::Float64), true};
    }
    // A Bool column's running max or min stays Bool, so only its sum and
    // product are here.
    if (op == "dftu.series.cumsum" || op == "dftu.series.cum_prod") {
        const dstd::String& name = o.args->strings_at(1).front();
        const Field* f = find_field(in, name);
        if (!f) return dstd::nullopt;
        if (f->type.id == TypeId::Bool)
            return Field{name, scalar(TypeId::Int64), true};
        const TypeId to = running_type(f->type.id);
        if (to == f->type.id) return dstd::nullopt;
        return Field{name, scalar(to), true};
    }
    if (op == "dftu.series.diff") {
        const dstd::String& name = o.args->strings_at(1).front();
        const Field* f = find_field(in, name);
        if (!f) return dstd::nullopt;
        if (is_temporal_type(f->type.id))
            return Field{
                name,
                duration_of(date_diff_unit(f->type.id, f->type.time_unit())),
                true};
        const TypeId to = diff_type(f->type.id);
        if (to == f->type.id) return dstd::nullopt;
        return Field{name, scalar(to), true};
    }
    const bool binary = op == "dftu.series.floordiv" ||
                        op == "dftu.series.mod" || op == "dftu.series.pow";
    const bool with_scalar = op == "dftu.series.floordiv_scalar" ||
                             op == "dftu.series.mod_scalar" ||
                             op == "dftu.series.pow_scalar";
    if (!binary && !with_scalar) return dstd::nullopt;
    const dstd::String& name = o.args->strings_at(1).front();
    const Field* f = find_field(in, name);
    if (!f) return dstd::nullopt;
    const auto operand = [](TypeId t) {
        return t == TypeId::Bool || is_float_id(t) || is_signed_int_id(t) ||
               is_unsigned_int_id(t) || t == TypeId::Decimal128 ||
               t == TypeId::Decimal256;
    };
    const TypeId a = f->type.id;
    TypeId out = TypeId::Unknown;
    if (binary) {
        const dstd::Vector<dstd::String>& second = o.args->strings_at(3);
        const Field* g =
            second.empty() ? nullptr : find_field(in, second.front());
        if (g && operand(a) && operand(g->type.id)) {
            out = numpy_result_type(a, g->type.id);
            if (out == TypeId::Bool) out = TypeId::Int8;
        }
    } else if (const std::int32_t kind = o.args->scalar_at(4).kind;
               operand(a) &&
               (kind == DFTU_SCALAR_TAG_F64 || kind == DFTU_SCALAR_TAG_I64 ||
                kind == DFTU_SCALAR_TAG_U64)) {
        const TypeId col = numpy_result_type(a, a);
        out = kind == DFTU_SCALAR_TAG_F64
                  ? (is_float_id(col) ? col : TypeId::Float64)
              : col == TypeId::Bool ? TypeId::Int64
                                    : col;
    }
    if (out == TypeId::Unknown) return dstd::nullopt;
    return Field{name, scalar(out), true};
}

Schema out_types(const LazyOp& op, Schema in) {
    return std::visit(
        Overloaded{
            // None of these ops change a field's type. fill_null among them:
            // dftu_series_fillna runs only on a numeric-dispatchable column
            // (Int8-64/Uint8-64/Float32/64, none with nested parameters) and
            // leaves every other column untouched.
            [&](const FormPassthrough auto&) { return in; },
            [&](const SelectOp& o) {
                Schema out;
                out.fields.reserve(o.names.size());
                for (const dstd::String& name : without_rest(o.names)) {
                    const Field* f = find_field(in, name);
                    out.fields.push_back(
                        f ? *f : Field{name, scalar(TypeId::Unknown), true});
                }
                return out;
            },
            [&](const RenameOp& o) {
                Schema out;
                out.fields.reserve(o.names.size());
                for (std::size_t i = 0; i < o.names.size(); ++i) {
                    DataType t = i < in.fields.size() ? in.fields[i].type
                                                      : scalar(TypeId::Unknown);
                    out.fields.push_back(Field{o.names[i], t, true});
                }
                return out;
            },
            [&](const DropOp& o) {
                in.fields.erase(
                    std::remove_if(
                        in.fields.begin(), in.fields.end(),
                        [&](const Field& f) {
                            return std::find(o.names.begin(), o.names.end(),
                                             f.name) != o.names.end();
                        }),
                    in.fields.end());
                return in;
            },
            [&](const RenameColumnsOp& o) {
                dstd::Vector<dstd::String> names;
                names.reserve(in.fields.size());
                for (const Field& f : in.fields) names.push_back(f.name);
                names = renamed_names_or_same(std::move(names),
                                              rename_map(o.from, o.to));
                for (std::size_t i = 0; i < names.size(); ++i)
                    in.fields[i].name = std::move(names[i]);
                return in;
            },
            [&](const WithColumnOp& o) {
                dstd::Vector<DataType> types;
                types.reserve(in.fields.size());
                for (const Field& f : in.fields) types.push_back(f.type);
                auto inferred = infer_type(o.expr, types);
                DataType t =
                    inferred ? std::move(*inferred) : scalar(TypeId::Unknown);
                auto it = std::find_if(
                    in.fields.begin(), in.fields.end(),
                    [&](const Field& f) { return f.name == o.name; });
                if (it != in.fields.end())
                    it->type = t;
                else
                    in.fields.push_back(Field{o.name, t, true});
                return in;
            },
            [&](const WithRowIndexOp& o) {
                in.fields.insert(in.fields.begin(),
                                 Field{o.name, scalar(TypeId::Int64), true});
                return in;
            },
            [&](const NullCountOp&) {
                for (Field& f : in.fields) f.type = scalar(TypeId::Int64);
                return in;
            },
            [&](const ExplodeOp& o) {
                for (Field& f : in.fields) {
                    if (f.name != o.column) continue;
                    const bool is_list = f.type.id == TypeId::List ||
                                         f.type.id == TypeId::LargeList ||
                                         f.type.id == TypeId::FixedSizeList;
                    f.type = is_list && !f.type.fields.empty()
                                 ? f.type.fields.front().type
                                 : scalar(TypeId::Unknown);
                }
                return in;
            },
            [&](const TopkOp&) { return in; },
            [&](const UnpivotOp& o) {
                Schema out;
                for (const dstd::String& name : o.id_vars) {
                    const Field* f = find_field(in, name);
                    out.fields.push_back(
                        f ? *f : Field{name, scalar(TypeId::Unknown), true});
                }
                out.fields.push_back(
                    Field{"variable", scalar(TypeId::String), true});
                out.fields.push_back(
                    Field{"value", unpivot_value_type(in, o.value_vars), true});
                return out;
            },
            [&](const GroupByOp& o) {
                if (!o.dyn.empty()) return Schema{};
                Schema out;
                for (const dstd::String& key : o.keys) {
                    const Field* f = find_field(in, key);
                    out.fields.push_back(
                        f ? *f : Field{key, scalar(TypeId::Unknown), true});
                }
                dstd::Vector<Field> aggf = group_agg_fields(in, o.aggs);
                out.fields.insert(out.fields.end(), aggf.begin(), aggf.end());
                return out;
            },
            [&](const SortByOp&) { return in; },
            [&](const UniqueOp&) { return in; },
            [&](const SampleOp&) { return in; },
            [&](const HeadByOp&) { return in; },
            [&](const IsDupOp& o) {
                return Schema{{Field{o.unique ? "is_unique" : "is_duplicated",
                                     scalar(TypeId::Bool), true}}};
            },
            [&](const GroupByDynamicOp& o) {
                Schema out;
                const Field* tf = find_field(in, o.time_col);
                out.fields.push_back(
                    tf ? *tf
                       : Field{o.time_col, scalar(TypeId::Unknown), true});
                dstd::Vector<Field> aggf = group_agg_fields(in, o.aggs);
                out.fields.insert(out.fields.end(), aggf.begin(), aggf.end());
                return out;
            },
            [&](const PivotOp&) { return Schema{}; },
            [&](const ToDummiesOp&) { return Schema{}; },
            [&](const DescribeOp&) { return Schema{}; },
            [&](const ReverseOp&) { return in; },
            [&](const TakeOp&) { return in; },
            [&](const FilterMaskOp&) { return in; },
            [&](const SortByMultiOp&) { return in; },
            [&](const JoinOp& o) {
                Schema out;
                auto joined =
                    join_out_fields(in.fields, o.other.output_schema().fields,
                                    o.left_on, o.right_on, o.how, o.suffix);
                if (!joined) return in;
                out.fields = std::move(*joined);
                return out;
            },
            [&](const ConcatOp&) { return in; },
            [&](const TapOp&) { return in; },
            [&](const UnnestOp& o) {
                Schema out;
                for (const Field& f : in.fields) {
                    if (f.name != o.column) {
                        out.fields.push_back(f);
                        continue;
                    }
                    const bool is_list = f.type.id == TypeId::List ||
                                         f.type.id == TypeId::LargeList ||
                                         f.type.id == TypeId::FixedSizeList;
                    if (!is_list || f.type.fields.empty()) {
                        out.fields.push_back(
                            Field{f.name, scalar(TypeId::Unknown), true});
                        continue;
                    }
                    const DataType& elem = f.type.fields.front().type;
                    if (elem.id == TypeId::Struct) {
                        for (const Field& sf : elem.fields)
                            out.fields.push_back(Field{sf.name, sf.type, true});
                    } else {
                        out.fields.push_back(Field{f.name, elem, true});
                    }
                }
                return out;
            },
            [&](const FrameOp& o) {
                Schema out;
                const dstd::Optional<Field> arith = column_op_field(o, in);
                for (std::size_t i = 0; i < o.out_names.size(); ++i) {
                    const dstd::String& name = o.out_names[i];
                    if (i < o.out_types.size()) {
                        out.fields.push_back(Field{name, o.out_types[i], true});
                        continue;
                    }
                    if (arith && arith->name == name) {
                        out.fields.push_back(*arith);
                        continue;
                    }
                    const Field* f = find_field(in, name);
                    out.fields.push_back(
                        f ? *f : Field{name, scalar(TypeId::Unknown), true});
                }
                return out;
            },
            [&](const NodeOp& o) { return declared_or_empty(o, in); }},
        op.node);
}

dstd::String describe_op(const LazyOp& op) {
    return std::visit(
        Overloaded{
            [](const FilterOp&) { return dstd::String("filter"); },
            [](const SelectOp& o) {
                return dstd::fmt<"select [{}]">(join_names(o.names));
            },
            [](const DropOp& o) {
                return dstd::fmt<"drop [{}]">(join_names(o.names));
            },
            [](const RenameColumnsOp& o) {
                return dstd::fmt<"rename_columns [{}] -> [{}]">(
                    join_names(o.from), join_names(o.to));
            },
            [](const WithColumnOp& o) {
                return dstd::fmt<"with_column {}">(o.name);
            },
            [](const RenameOp& o) {
                return dstd::fmt<"rename [{}]">(join_names(o.names));
            },
            [](const SliceOp&) { return dstd::String("slice"); },
            [](const TailOp&) { return dstd::String("tail"); },
            [](const DropNullsOp&) { return dstd::String("drop_nulls"); },
            [](const FillNullOp&) { return dstd::String("fill_null"); },
            [](const DropNansOp&) { return dstd::String("drop_nans"); },
            [](const FillNanOp&) { return dstd::String("fill_nan"); },
            [](const WithRowIndexOp& o) {
                return dstd::fmt<"with_row_index {}">(o.name);
            },
            [](const NullCountOp&) { return dstd::String("null_count"); },
            [](const ExplodeOp& o) {
                return dstd::fmt<"explode {}">(o.column);
            },
            [](const UnpivotOp&) { return dstd::String("unpivot"); },
            [](const TopkOp& o) { return dstd::fmt<"topk {}">(o.name); },
            [](const GroupByOp& o) {
                return dstd::fmt<"group_by {}">(join_names(o.keys));
            },
            [](const SortByOp& o) { return dstd::fmt<"sort_by {}">(o.name); },
            [](const UniqueOp& o) {
                return o.subset.empty()
                           ? dstd::String("unique")
                           : dstd::fmt<"unique [{}]">(join_names(o.subset));
            },
            [](const SampleOp&) { return dstd::String("sample"); },
            [](const HeadByOp& o) {
                return dstd::fmt<"head_by [{}] {}">(join_names(o.keys), o.n);
            },
            [](const IsDupOp& o) {
                return dstd::String(o.unique ? "is_unique" : "is_duplicated");
            },
            [](const GroupByDynamicOp& o) {
                return dstd::fmt<"group_by_dynamic {}">(o.time_col);
            },
            [](const PivotOp& o) { return dstd::fmt<"pivot on {}">(o.on); },
            [](const ToDummiesOp& o) {
                return dstd::fmt<"to_dummies {}">(o.column);
            },
            [](const DescribeOp&) { return dstd::String("describe"); },
            [](const ReverseOp&) { return dstd::String("reverse"); },
            [](const TakeOp& o) {
                return dstd::fmt<"take [{}]">(o.indices.size());
            },
            [](const FilterMaskOp&) { return dstd::String("filter_mask"); },
            [](const SortByMultiOp& o) {
                return dstd::fmt<"sort_by_multi [{}]">(join_names(o.by));
            },
            [](const JoinOp& o) {
                return dstd::fmt<"join {} [{}] = [{}]{}">(
                    join_how_name(o.how), join_names(o.left_on),
                    join_names(o.right_on),
                    o.nulls_equal ? " nulls_equal" : "");
            },
            [](const ConcatOp&) { return dstd::String("concat"); },
            [](const TapOp&) { return dstd::String("tap"); },
            [](const UnnestOp& o) {
                return dstd::fmt<"unnest {}{}">(
                    o.column, o.keep_empty ? " keep_empty" : "");
            },
            [](const FrameOp& o) { return dstd::fmt<"frame_op {}">(o.name); },
            [](const NodeOp& o) { return dstd::fmt<"op {}">(o.name); }},
        op.node);
}

// What an op does with the rest column. Moves: it keeps the column with the
// rows it keeps, as any other column. Keys: Moves, and whole-row identity
// includes it. Omits: its output has none of its input columns but those it
// names, so the rest column is dropped before it. Every op has a rule, so a
// plan that carries the rest column always has an answer.
enum class RestRule : std::uint8_t { Moves, Keys, Omits };

RestRule rest_rule(const LazyOp& op, dstd::Span<const dstd::String> in) {
    return std::visit(
        Overloaded{[](const FilterOp&) { return RestRule::Moves; },
                   [](const SelectOp& o) {
                       return std::find(o.names.begin(), o.names.end(),
                                        REST_COLUMN) != o.names.end()
                                  ? RestRule::Moves
                                  : RestRule::Omits;
                   },
                   [](const WithColumnOp&) { return RestRule::Moves; },
                   [](const RenameOp&) { return RestRule::Moves; },
                   [](const DropOp&) { return RestRule::Moves; },
                   [](const RenameColumnsOp&) { return RestRule::Moves; },
                   [](const SliceOp&) { return RestRule::Moves; },
                   [](const TailOp&) { return RestRule::Moves; },
                   [](const DropNullsOp&) { return RestRule::Moves; },
                   [](const FillNullOp&) { return RestRule::Moves; },
                   [](const DropNansOp&) { return RestRule::Moves; },
                   [](const FillNanOp&) { return RestRule::Moves; },
                   [](const WithRowIndexOp&) { return RestRule::Moves; },
                   [](const NullCountOp&) { return RestRule::Omits; },
                   [](const ExplodeOp&) { return RestRule::Moves; },
                   [](const UnpivotOp&) { return RestRule::Omits; },
                   [](const TopkOp&) { return RestRule::Moves; },
                   [](const GroupByOp&) { return RestRule::Omits; },
                   [](const SortByOp&) { return RestRule::Moves; },
                   [](const UniqueOp& o) {
                       return o.subset.empty() ? RestRule::Keys
                                               : RestRule::Moves;
                   },
                   [](const SampleOp&) { return RestRule::Moves; },
                   [](const HeadByOp&) { return RestRule::Moves; },
                   [](const IsDupOp&) { return RestRule::Keys; },
                   [](const GroupByDynamicOp&) { return RestRule::Omits; },
                   [](const PivotOp&) { return RestRule::Omits; },
                   [](const ToDummiesOp&) { return RestRule::Omits; },
                   [](const DescribeOp&) { return RestRule::Omits; },
                   [](const ReverseOp&) { return RestRule::Moves; },
                   [](const TakeOp&) { return RestRule::Moves; },
                   [](const FilterMaskOp&) { return RestRule::Moves; },
                   [](const SortByMultiOp&) { return RestRule::Moves; },
                   [](const JoinOp&) { return RestRule::Moves; },
                   [](const ConcatOp&) { return RestRule::Moves; },
                   [](const UnnestOp&) { return RestRule::Moves; },
                   // A frame op that returns every input column keeps the rest
                   // column too; one that does not builds its output from what
                   // it names.
                   [&](const FrameOp& o) {
                       for (std::size_t i = 0; i + 1 < in.size(); ++i)
                           if (std::find(o.out_names.begin(), o.out_names.end(),
                                         in[i]) == o.out_names.end())
                               return RestRule::Omits;
                       return RestRule::Moves;
                   },
                   // A plugin node declares its output over the schema the plan
                   // hands it, which is exactly the columns a plan step names:
                   // the rest column is never part of that schema, so it is
                   // dropped before the node runs.
                   [](const NodeOp&) { return RestRule::Omits; },
                   [](const TapOp&) { return RestRule::Moves; }},
        op.node);
}

bool can_carry_rest(const LazyFrame& lf) {
    if (detail::PlanAccess::source(lf).undeclared_columns()) return true;
    for (const auto& op : detail::PlanAccess::ops(lf)) {
        if (const auto* j = std::get_if<JoinOp>(&op->node))
            if (can_carry_rest(j->other)) return true;
        if (const auto* c = std::get_if<ConcatOp>(&op->node))
            if (can_carry_rest(c->other)) return true;
    }
    return false;
}

// The plan whose rows `op` adds to its input's columns, when that plan can
// return columns beyond its schema: then the op's output carries a rest
// column even when its input has none.
const LazyFrame* rest_partner(const LazyOp& op) {
    if (const auto* j = std::get_if<JoinOp>(&op.node))
        return j->how != JoinHow::Semi && j->how != JoinHow::Anti &&
                       j->how != JoinHow::Nest && can_carry_rest(j->other)
                   ? &j->other
                   : nullptr;
    if (const auto* c = std::get_if<ConcatOp>(&op.node))
        return can_carry_rest(c->other) ? &c->other : nullptr;
    return nullptr;
}

// The names after `op` over `in`, which ends in the rest column: the op's
// own output, then the rest column unless the op outputs one column per row
// (is_duplicated) or names its output only when it runs.
dstd::Vector<dstd::String> rest_out_schema(const LazyOp& op,
                                           dstd::Span<const dstd::String> in) {
    dstd::Vector<dstd::String> out =
        out_schema(op, dstd::Vector<dstd::String>(in.begin(), in.end() - 1));
    if (!out.empty() && !std::holds_alternative<IsDupOp>(op.node))
        out.emplace_back(REST_COLUMN);
    return out;
}

int col_index(dstd::Span<const dstd::String> sch, dstd::StringView name) {
    return column_index_of(sch, name);
}

int col_index(dstd::Span<const dstd::SharedString> sch, dstd::StringView name) {
    return column_index_of(sch, name);
}

// Predicate pushdown: bubble each Filter left past any WithColumn whose output
// column it does not read, so the filter shrinks the with_column's input. Safe
// on column indices because WithColumn appends or replaces in place; filters do
// not cross other ops (Select/Rename reindex, Slice/Tail change row counts).
dstd::Vector<dstd::SharedPtr<const LazyOp>> pushdown_predicates(
    dstd::Span<const dstd::String> source_names,
    dstd::Span<const dstd::SharedPtr<const LazyOp>> ops) {
    struct Node {
        dstd::SharedPtr<const LazyOp> op;
        int write_idx;  // WithColumn output column index; -1 otherwise
    };
    dstd::Vector<Node> nodes;
    nodes.reserve(ops.size());
    dstd::Vector<dstd::String> sch(source_names.begin(), source_names.end());
    for (const auto& op : ops) {
        int w = -1;
        if (const auto* wc = std::get_if<WithColumnOp>(&op->node)) {
            w = col_index(sch, wc->name);
            if (w < 0) w = static_cast<int>(sch.size());
        }
        nodes.push_back({op, w});
        sch = out_schema(*op, std::move(sch));
    }

    // Hoist a filter past a preceding op that keeps its columns' positions and
    // rows: with_column (unless the predicate reads the written column),
    // sort_by, sort_by_multi, rename, reverse. A value-based filter selects
    // the same rows in the same relative order on either side of a reorder,
    // so sort_by_multi/reverse commute with it exactly as sort_by/rename do.
    // take and filter_mask get no branch: both are keyed by row position
    // against whatever stream reaches them, so hoisting a filter above them
    // would shift those positions and change which rows they act on. A
    // plugin NodeOp gets no branch either, for a stronger reason: it is
    // opaque, so the engine cannot know whether reordering around it is
    // safe and must always treat it as a barrier.
    bool changed = true;
    while (changed) {
        changed = false;
        for (std::size_t i = 1; i < nodes.size(); ++i) {
            const auto* filt = std::get_if<FilterOp>(&nodes[i].op->node);
            if (!filt) continue;
            const LazyOp& prev = *nodes[i - 1].op;
            bool hoist = false;
            if (std::holds_alternative<WithColumnOp>(prev.node)) {
                hoist = !expr_references(filt->pred, nodes[i - 1].write_idx);
            } else if (std::holds_alternative<SortByOp>(prev.node) ||
                       std::holds_alternative<RenameOp>(prev.node) ||
                       std::holds_alternative<SortByMultiOp>(prev.node) ||
                       std::holds_alternative<ReverseOp>(prev.node)) {
                hoist = true;
            }
            if (hoist) {
                std::swap(nodes[i - 1], nodes[i]);
                changed = true;
            }
        }
    }

    dstd::Vector<dstd::SharedPtr<const LazyOp>> out;
    out.reserve(nodes.size());
    for (Node& n : nodes) out.push_back(std::move(n.op));
    return out;
}

// Whether a variant holds one of `Alts`.
template <class... Alts, class Variant>
bool holds_any(const Variant& v) {
    return (std::holds_alternative<Alts>(v) || ...);
}

// Projection pushdown: for a schema-preserving plan (filter/sort_by/slice/tail/
// topk/sample/reverse/take/filter_mask/sort_by_multi) that ends in a select,
// insert a projection after the source
// keeping only the columns the output and ops read, renumbering the filters
// into it. Any other op - including a plugin NodeOp, deliberately absent from
// the whitelist below since it is opaque - leaves the plan unchanged; pushdown
// is an optimization, so bailing is always correct. Biggest payoff is a scan
// source that then reads only the kept columns.
dstd::Vector<dstd::SharedPtr<const LazyOp>> pushdown_projections(
    dstd::Span<const dstd::String> source_names,
    dstd::Span<const dstd::SharedPtr<const LazyOp>> ops) {
    const auto unchanged = [&] {
        return dstd::Vector<dstd::SharedPtr<const LazyOp>>(ops.begin(),
                                                           ops.end());
    };
    // The first op that names what it reads: a select, or a group-by (its
    // keys and the aggregates' columns; a dyn aggregate reads every arg
    // column, so it keeps the whole row). Whatever follows it reads its
    // output, which the projection does not change, and stays as it is.
    std::size_t last = ops.size();
    for (std::size_t i = 0; i < ops.size(); ++i)
        if (holds_any<SelectOp, GroupByOp>(ops[i]->node)) {
            last = i;
            break;
        }
    if (last == ops.size()) return unchanged();
    const auto* sel = std::get_if<SelectOp>(&ops[last]->node);
    const auto* gb = std::get_if<GroupByOp>(&ops[last]->node);
    if (sel && last == 0)
        return unchanged();  // a leading select is the projection
    if (gb && !gb->dyn.empty()) return unchanged();
    for (std::size_t i = 0; i < last; ++i) {
        const auto& n = ops[i]->node;
        if (!holds_any<FilterOp, WithColumnOp, SortByOp, SliceOp, TailOp,
                       TopkOp, SampleOp, ReverseOp, TakeOp, FilterMaskOp,
                       SortByMultiOp>(n))
            return unchanged();  // changes the schema or reads whole rows: bail
    }

    // The schema each op before the terminal reads: a with_column appends
    // its column or replaces one in place, every other op keeps the schema.
    dstd::Vector<dstd::Vector<dstd::String>> sch;
    sch.reserve(last + 1);
    sch.emplace_back(source_names.begin(), source_names.end());
    for (std::size_t i = 0; i < last; ++i)
        sch.push_back(out_schema(*ops[i], sch.back()));

    // The names read from each point on, walked back from the terminal: a
    // with_column makes its name and reads its expression's columns.
    dstd::Vector<dstd::String> need;
    auto add = [&](dstd::StringView nm) {
        if (std::find(need.begin(), need.end(), nm) == need.end())
            need.emplace_back(nm);
    };
    auto add_refs = [&](const Expr& e, dstd::Span<const dstd::String> at) {
        for (std::size_t c = 0; c < at.size(); ++c)
            if (expr_references(e, static_cast<std::int32_t>(c))) add(at[c]);
    };
    if (sel) {
        for (const dstd::String& nm : sel->names) add(nm);
    } else {
        for (const dstd::String& nm : gb->keys) add(nm);
        for (const GroupAgg& a : gb->aggs) {
            // A column named "" is a column; only a count and a udaf with
            // no value read none.
            if (a.op != Agg::Count && (a.op != Agg::Udaf || !a.column.empty()))
                add(a.column);
            if (agg_uses_by_col(to_agg_op(a.op))) add(a.by);
            for (const dstd::String& arg : a.args) add(arg);
        }
    }
    for (const dstd::String& nm : need)
        if (col_index(sch[last], nm) < 0) return unchanged();
    for (std::size_t i = last; i-- > 0;) {
        const auto& n = ops[i]->node;
        if (const auto* w = std::get_if<WithColumnOp>(&n)) {
            const auto made = std::find(need.begin(), need.end(), w->name);
            if (made != need.end()) need.erase(made);
            add_refs(w->expr, sch[i]);
        } else if (const auto* f = std::get_if<FilterOp>(&n)) {
            add_refs(f->pred, sch[i]);
        } else if (const auto* s = std::get_if<SortByOp>(&n)) {
            add(s->name);
        } else if (const auto* t = std::get_if<TopkOp>(&n)) {
            add(t->name);
        } else if (const auto* sm = std::get_if<SortByMultiOp>(&n)) {
            for (const dstd::String& nm : sm->by) add(nm);
        }
        // reverse/take/filter_mask read no column of their own: nothing to add.
    }

    dstd::Vector<dstd::String> live;
    for (const dstd::String& nm : source_names)
        if (std::find(need.begin(), need.end(), nm) != need.end())
            live.push_back(nm);
    // An empty projection would lose the row count.
    if (live.empty() || live.size() == source_names.size())
        return unchanged();  // nothing to prune

    // Each expression before the terminal, renumbered by name into the
    // pruned schema at its point.
    dstd::Vector<dstd::SharedPtr<const LazyOp>> out;
    out.reserve(ops.size() + 1);
    out.push_back(dstd::make_shared<LazyOp>(LazyOp{SelectOp{live}}));
    dstd::Vector<dstd::String> pruned = live;
    for (std::size_t i = 0; i < ops.size(); ++i) {
        const auto& op = ops[i];
        if (i >= last) {
            // The terminal and what follows read by name.
            out.push_back(op);
            continue;
        }
        dstd::Vector<std::int32_t> old_to_new(sch[i].size(), -1);
        for (std::size_t c = 0; c < sch[i].size(); ++c)
            old_to_new[c] =
                static_cast<std::int32_t>(col_index(pruned, sch[i][c]));
        if (const auto* f = std::get_if<FilterOp>(&op->node)) {
            out.push_back(dstd::make_shared<LazyOp>(
                LazyOp{FilterOp{expr_remap_cols(f->pred, old_to_new)}}));
        } else if (const auto* w = std::get_if<WithColumnOp>(&op->node)) {
            out.push_back(dstd::make_shared<LazyOp>(LazyOp{
                WithColumnOp{w->name, expr_remap_cols(w->expr, old_to_new)}}));
        } else {
            out.push_back(op);
        }
        pruned = out_schema(*out.back(), std::move(pruned));
    }
    return out;
}

struct PlanParts {
    dstd::SharedPtr<const Source> source;
    dstd::Vector<dstd::SharedPtr<const LazyOp>> ops;
};

PlanParts optimize_parts(dstd::SharedPtr<const Source> source,
                         dstd::Vector<dstd::SharedPtr<const LazyOp>> ops);

// `g` as an AggregateSpec: each named column is the expression `by` gives it
// (`names[i]` is `by[i]`), positional against the offering source.
dstd::Optional<AggregateSpec> aggregate_spec(
    const GroupByOp& g, dstd::Span<const dstd::String> names,
    dstd::Span<const Expr> by) {
    if (!g.dyn.empty()) return dstd::nullopt;
    auto expr_of = [&](dstd::StringView name) -> dstd::Optional<Expr> {
        const int c = col_index(names, name);
        if (c < 0) return dstd::nullopt;
        return by[static_cast<std::size_t>(c)];
    };
    AggregateSpec spec;
    spec.keys.reserve(g.keys.size());
    for (const dstd::String& key : g.keys) {
        dstd::Optional<Expr> e = expr_of(key);
        if (!e) return dstd::nullopt;
        spec.keys.push_back({key, std::move(*e)});
    }
    spec.aggs.reserve(g.aggs.size());
    for (const GroupAgg& a : g.aggs) {
        if (a.op == Agg::Udaf) return dstd::nullopt;
        AggregateExpr e;
        e.op = a.op;
        e.param = a.param;
        e.interp = a.interp;
        e.form = a.form;
        e.out = a.out;
        if (a.op != Agg::Count) {
            dstd::Optional<Expr> in = expr_of(a.column);
            if (!in) return dstd::nullopt;
            e.input = std::move(*in);
        }
        if (agg_uses_by_col(to_agg_op(a.op))) {
            dstd::Optional<Expr> b = expr_of(a.by);
            if (!b) return dstd::nullopt;
            e.by = std::move(*b);
        }
        spec.aggs.push_back(std::move(e));
    }
    return spec;
}

// The aggregate-projection merge: with_column steps directly before a
// group-by, offered as one aggregation whose keys and inputs are their
// expressions over the source columns. The number of ops it covers, or 0.
std::size_t offer_merged_aggregation(
    const Source& source, dstd::Span<const dstd::String> source_names,
    dstd::Span<const dstd::SharedPtr<const LazyOp>> ops, std::size_t at,
    dstd::Optional<SourceApplication>& app) {
    dstd::Vector<dstd::String> names(source_names.begin(), source_names.end());
    dstd::Vector<Expr> by;
    by.reserve(names.size());
    for (std::size_t i = 0; i < names.size(); ++i)
        by.push_back(expr_col(static_cast<std::int32_t>(i)));
    std::size_t j = at;
    for (; j < ops.size(); ++j) {
        const auto* w = std::get_if<WithColumnOp>(&ops[j]->node);
        if (!w) break;
        Expr e = expr_rebind_cols(w->expr, by);
        const int c = col_index(names, w->name);
        if (c >= 0) {
            by[static_cast<std::size_t>(c)] = std::move(e);
        } else {
            names.push_back(w->name);
            by.push_back(std::move(e));
        }
    }
    if (j == at || j >= ops.size()) return 0;
    const auto* g = std::get_if<GroupByOp>(&ops[j]->node);
    if (!g) return 0;
    dstd::Optional<AggregateSpec> spec = aggregate_spec(*g, names, by);
    if (!spec) return 0;
    app = source.apply_aggregation(*spec);
    return app ? j - at + 1 : 0;
}

// Offer `op` to the matching planning hook. `schema_changing` reports whether
// an accepted answer replaces the source schema.
dstd::Optional<SourceApplication> offer_op(const Source& source,
                                           dstd::Span<const dstd::String> names,
                                           const LazyOp& op,
                                           bool& schema_changing) {
    schema_changing = false;
    if (const auto* f = std::get_if<FilterOp>(&op.node))
        return source.apply_filter(f->pred);
    if (const auto* s = std::get_if<SelectOp>(&op.node)) {
        dstd::Vector<NamedExpr> exprs;
        exprs.reserve(s->names.size());
        for (const dstd::String& name : s->names) {
            const int c = col_index(names, name);
            if (c < 0) return dstd::nullopt;
            exprs.push_back({name, expr_col(c)});
        }
        schema_changing = true;
        return source.apply_projection(exprs);
    }
    if (const auto* g = std::get_if<GroupByOp>(&op.node)) {
        dstd::Vector<Expr> by;
        by.reserve(names.size());
        for (std::size_t i = 0; i < names.size(); ++i)
            by.push_back(expr_col(static_cast<std::int32_t>(i)));
        dstd::Optional<AggregateSpec> spec = aggregate_spec(*g, names, by);
        if (!spec) return dstd::nullopt;
        schema_changing = true;
        return source.apply_aggregation(*spec);
    }
    if (const auto* u = std::get_if<UniqueOp>(&op.node))
        return source.apply_distinct(u->subset);
    if (const auto* o = std::get_if<SortByOp>(&op.node)) {
        if (!o->nulls_last) return dstd::nullopt;
        return source.apply_sort({{o->name}, {o->descending}});
    }
    if (const auto* o = std::get_if<SortByMultiOp>(&op.node)) {
        for (bool last : o->nulls_last)
            if (!last) return dstd::nullopt;
        return source.apply_sort({o->by, o->descending});
    }
    if (const auto* o = std::get_if<TopkOp>(&op.node))
        return source.apply_topn({{o->name}, {o->largest}}, o->k);
    if (const auto* o = std::get_if<SliceOp>(&op.node)) {
        if (o->offset < 0 || o->len < 0) return dstd::nullopt;
        return source.apply_limit(o->offset, o->len);
    }
    if (const auto* o = std::get_if<TailOp>(&op.node)) {
        if (o->n < 0) return dstd::nullopt;
        return source.apply_tail(o->n);
    }
    if (const auto* j = std::get_if<JoinOp>(&op.node)) {
        // A source's join has the SQL rule for null keys; one that matches
        // nulls is run by the host.
        if (j->nulls_equal) return dstd::nullopt;
        // Only a right side that its own source fully absorbed can be handed
        // over; anything left above it would have to run first.
        PlanParts right =
            optimize_parts(detail::PlanAccess::source_ptr(j->other),
                           detail::PlanAccess::ops(j->other));
        if (!right.ops.empty()) return dstd::nullopt;
        schema_changing = true;
        return source.apply_join({std::move(right.source), j->left_on,
                                  j->right_on, j->how, j->suffix});
    }
    return dstd::nullopt;
}

// Offer ops to the source bottom up. An Exact answer removes the op; an
// Inexact one keeps it above the derived source, after which only filters
// (which commute with it) are still offered. The first refused op ends the
// walk.
PlanParts absorb_into_source(dstd::Span<const dstd::String> source_names,
                             PlanParts plan) {
    dstd::SharedPtr<const Source> source = std::move(plan.source);
    dstd::Vector<dstd::String> names(source_names.begin(), source_names.end());
    dstd::Vector<dstd::SharedPtr<const LazyOp>> kept;
    kept.reserve(plan.ops.size());
    bool offering = true;
    bool kept_only_filters = true;
    auto accept = [&](SourceApplication app, const LazyOp& op,
                      bool schema_changing) {
        if (!app.source || app.source == source)
            dstd::fatal(
                "source planning hook accepted an op without a new "
                "source",
                describe_op(op).c_str());
        if (schema_changing && app.status != ApplyStatus::Exact)
            dstd::fatal(
                "source planning hook accepted an op as inexact, but "
                "it changes the schema",
                describe_op(op).c_str());
        source = std::move(app.source);
        if (schema_changing) names = source->names();
        return app.status;
    };
    for (std::size_t i = 0; i < plan.ops.size(); ++i) {
        auto& op = plan.ops[i];
        const bool is_filter = std::holds_alternative<FilterOp>(op->node);
        if (offering && !kept.empty() && !(kept_only_filters && is_filter))
            offering = false;
        if (!offering) {
            kept.push_back(std::move(op));
            continue;
        }
        if (kept.empty() && std::holds_alternative<WithColumnOp>(op->node)) {
            dstd::Optional<SourceApplication> app;
            const std::size_t covered =
                offer_merged_aggregation(*source, names, plan.ops, i, app);
            if (covered) {
                accept(std::move(*app), *plan.ops[i + covered - 1], true);
                i += covered - 1;
                continue;
            }
        }
        bool schema_changing = false;
        dstd::Optional<SourceApplication> app =
            offer_op(*source, names, *op, schema_changing);
        if (!app) {
            offering = false;
            kept.push_back(std::move(op));
            continue;
        }
        if (accept(std::move(*app), *op, schema_changing) ==
            ApplyStatus::Inexact) {
            kept_only_filters = kept_only_filters && is_filter;
            kept.push_back(std::move(op));
        }
    }
    return {std::move(source), std::move(kept)};
}

PlanParts run_plan_rule(detail::PlanRule rule,
                        dstd::Span<const dstd::String> source_names,
                        PlanParts plan) {
    switch (rule) {
        case detail::PlanRule::PredicatePushdown:
            plan.ops = pushdown_predicates(source_names, plan.ops);
            return plan;
        case detail::PlanRule::ProjectionPushdown:
            plan.ops = pushdown_projections(source_names, plan.ops);
            return plan;
        case detail::PlanRule::SourceAbsorption:
            return absorb_into_source(source_names, std::move(plan));
    }
    return plan;
}

// Absorption is last, so the source names stay valid for every rule.
PlanParts optimize_parts(dstd::SharedPtr<const Source> source,
                         dstd::Vector<dstd::SharedPtr<const LazyOp>> ops) {
    if (ops.empty()) return PlanParts{std::move(source), std::move(ops)};
    const dstd::Vector<dstd::String> names = source->names();
    PlanParts plan{std::move(source), std::move(ops)};
    for (detail::PlanRule rule : detail::PLAN_PIPELINE)
        plan = run_plan_rule(rule, names, std::move(plan));
    return plan;
}

namespace {
// The mask of `pred` over `df`, admitted first at a byte a row at most.
dstd::Result<Series> admitted_mask(const DataFrame& df, const Expr& pred) {
    const auto rows = static_cast<std::size_t>(df.num_rows());
    memory::Reservation room = memory::detail::current_pool().try_reserve(rows);
    if (!room)
        return dstd::Unexpected(
            dstd::Error::from_format<"filter: no memory for {} bytes of mask">(
                dstd::Condition::OutOfMemory, rows));
    return eval(pred, column_ptrs(df.columns));
}

// The rows of `df` that `mask` keeps, the copy admitted first, so a frame
// too large for the memory left says so and does not end the process.
dstd::Result<DataFrame> admitted_filter(const DataFrame& df,
                                        const Series& mask) {
    const std::size_t need = dataframe::filter_bytes(df, mask, 1);
    memory::Reservation room = memory::detail::current_pool().try_reserve(need);
    if (!room)
        return dstd::Unexpected(dstd::Error::from_format<
                                "filter: no memory for {} bytes of kept rows">(
            dstd::Condition::OutOfMemory, need));
    return dataframe::filter(df, mask, 1);
}
}  // namespace

// Fuse [filter]* [with_column]* [select] into one pass: one AND-ed mask, gather
// only the columns the outputs read, one CSE-fused eval_many - no intermediate
// frame. nullopt for any other shape, or a with_column that replaces a column
// or reads another with_column; the caller then runs op-by-op.
dstd::Result<dstd::Optional<DataFrame>> try_fuse_map(
    const DataFrame& src, dstd::Span<const dstd::SharedPtr<const LazyOp>> ops) {
    dstd::Vector<const FilterOp*> filters;
    dstd::Vector<const WithColumnOp*> withs;
    const SelectOp* sel = nullptr;
    for (const auto& op : ops) {
        const auto& n = op->node;
        if (const auto* f = std::get_if<FilterOp>(&n)) {
            if (!withs.empty() || sel) return dstd::nullopt;
            filters.push_back(f);
        } else if (const auto* w = std::get_if<WithColumnOp>(&n)) {
            if (sel) return dstd::nullopt;
            withs.push_back(w);
        } else if (const auto* s = std::get_if<SelectOp>(&n)) {
            if (sel || rest_rule(*op, {}) != RestRule::Omits)
                return dstd::nullopt;
            sel = s;
        } else {
            return dstd::nullopt;
        }
    }
    if (!sel) return dstd::nullopt;

    const std::int32_t nsrc = static_cast<std::int32_t>(src.columns.size());
    // Only append-new with_columns that read source columns; see the contract.
    for (const WithColumnOp* w : withs) {
        if (col_index(src.names, w->name) >= 0) return dstd::nullopt;
        for (std::int32_t j = nsrc;
             j < nsrc + static_cast<std::int32_t>(withs.size()); ++j)
            if (expr_references(w->expr, j)) return dstd::nullopt;
    }

    dstd::Vector<Expr> outs;
    outs.reserve(sel->names.size());
    for (const dstd::String& nm : sel->names) {
        const Expr* we = nullptr;
        for (const WithColumnOp* w : withs)
            if (w->name == nm) we = &w->expr;
        if (we) {
            outs.push_back(*we);
        } else {
            int c = col_index(src.names, nm);
            if (c < 0) return dstd::nullopt;
            outs.push_back(expr_col(c));
        }
    }

    dstd::Vector<char> need(static_cast<std::size_t>(nsrc), 0);
    for (const Expr& e : outs)
        for (std::int32_t c = 0; c < nsrc; ++c)
            if (expr_references(e, c)) need[static_cast<std::size_t>(c)] = 1;
    dstd::Vector<std::int32_t> old_to_new(static_cast<std::size_t>(nsrc), -1);
    DataFrame sub;
    for (std::int32_t c = 0; c < nsrc; ++c)
        if (need[static_cast<std::size_t>(c)]) {
            old_to_new[static_cast<std::size_t>(c)] =
                static_cast<std::int32_t>(sub.columns.size());
            sub.names.push_back(src.names[static_cast<std::size_t>(c)]);
            sub.columns.push_back(
                src.columns[static_cast<std::size_t>(c)].share());
        }
    // Outputs that read no column carry no row count, so run op by op.
    if (sub.columns.empty()) return dstd::nullopt;

    if (!filters.empty()) {
        // A trivial `col <cmp> scalar` filter runs as a direct Series kernel;
        // only a compound predicate goes through the expression compiler.
        auto mask_of = [&](const Expr& p) -> dstd::Result<Series> {
            std::int32_t c;
            CmpOp op;
            Scalar rhs;
            if (expr_as_col_cmp(p, &c, &op, &rhs))
                return src.columns[static_cast<std::size_t>(c)].compare(op,
                                                                        rhs);
            return eval(p, column_ptrs(src.columns));
        };
        // The masks and the one they combine into, a byte a row each.
        const std::size_t mask_bytes =
            static_cast<std::size_t>(src.num_rows()) *
            (filters.size() > 1 ? 3 : 1);
        memory::Reservation masks_room =
            memory::detail::current_pool().try_reserve(mask_bytes);
        if (!masks_room)
            return dstd::Unexpected(dstd::Error::from_format<
                                    "filter: no memory for {} bytes of mask">(
                dstd::Condition::OutOfMemory, mask_bytes));
        auto first = mask_of(filters[0]->pred);
        if (!first) return first.error();
        Series mask = std::move(*first);
        for (std::size_t i = 1; i < filters.size(); ++i) {
            auto more = mask_of(filters[i]->pred);
            if (!more) return more.error();
            mask = mask & *more;
        }
        auto kept = admitted_filter(sub, mask);
        if (!kept) return kept.error();
        sub = std::move(*kept);
    }

    // Bare columns pass through zero-copy, `col <op> col` over two numeric
    // columns runs a direct Series kernel, and the rest go through the
    // CSE-fused compiler: it widens an integer true division to Float64 and
    // refuses Bool - Bool with an error.
    const auto direct = [&](const Expr& e, BinaryOp& op, std::int32_t& a,
                            std::int32_t& b) {
        if (!expr_as_col_binary(e, &op, &a, &b)) return false;
        const TypeId x = src.columns[static_cast<std::size_t>(a)].type();
        const TypeId y = src.columns[static_cast<std::size_t>(b)].type();
        const auto integral = [](TypeId t) {
            return t == TypeId::Bool || is_signed_int_id(t) ||
                   is_unsigned_int_id(t);
        };
        const auto numeric = [&](TypeId t) {
            return integral(t) || t == TypeId::Float32 || t == TypeId::Float64;
        };
        if (!numeric(x) || !numeric(y)) return false;
        if (op == BinaryOp::Div && integral(x) && integral(y)) return false;
        return !(op == BinaryOp::Sub && x == TypeId::Bool && y == TypeId::Bool);
    };
    dstd::Vector<Expr> computed;
    for (const Expr& e : outs) {
        std::int32_t a, b;
        BinaryOp op;
        if (expr_col_index(e) < 0 && !direct(e, op, a, b))
            computed.push_back(expr_remap_cols(e, old_to_new));
    }
    // Each new column: its width and a bit a row, or for text the text of
    // the columns it reads and a few words a row, so a cast of a number to
    // text fits too. The compiler's other temporaries are windows of a few
    // rows.
    dstd::Vector<DataType> types;
    types.reserve(sub.columns.size());
    for (const Series& c : sub.columns) types.push_back(c.data_type());
    const auto rows = static_cast<std::size_t>(sub.num_rows());
    constexpr std::size_t TEXT_ROW_BYTES = 32;
    std::size_t out_bytes = 0;
    for (const Expr& e : outs) {
        if (expr_col_index(e) >= 0) continue;
        const Expr local = expr_remap_cols(e, old_to_new);
        const dstd::Result<DataType> t = infer_type(local, types);
        const dstd::Optional<std::size_t> w =
            t ? byte_width(t->id) : dstd::nullopt;
        if (w) {
            out_bytes += rows * *w + rows / 8 + 64;
            continue;
        }
        std::size_t text = rows * TEXT_ROW_BYTES;
        for (std::size_t c = 0; c < sub.columns.size(); ++c)
            if (!byte_width(sub.columns[c].type()) &&
                expr_references(local, static_cast<std::int32_t>(c)))
                text += dataframe::held_bytes(sub.columns[c]);
        // The windows' parts and the column they join into.
        out_bytes += 2 * text;
    }
    memory::Reservation out_room;
    if (out_bytes != 0) {
        out_room = memory::detail::current_pool().try_reserve(out_bytes);
        if (!out_room)
            return dstd::Unexpected(
                dstd::Error::from_format<
                    "lazy: no memory for {} bytes of new columns">(
                    dstd::Condition::OutOfMemory, out_bytes));
    }
    dstd::Vector<Series> comp;
    if (!computed.empty()) {
        auto evaluated = eval_many(computed, column_ptrs(sub.columns));
        if (!evaluated) return evaluated.error();
        comp = std::move(*evaluated);
    }
    DataFrame out;
    out.names = dstd::make_shared_strings(sel->names);
    out.columns.reserve(outs.size());
    std::size_t ci = 0;
    for (const Expr& e : outs) {
        std::int32_t c = expr_col_index(e), a, b;
        BinaryOp op;
        if (c >= 0) {
            out.columns.push_back(
                sub.columns[static_cast<std::size_t>(old_to_new[c])].share());
        } else if (direct(e, op, a, b)) {
            const Series& x =
                sub.columns[static_cast<std::size_t>(old_to_new[a])];
            const Series& y =
                sub.columns[static_cast<std::size_t>(old_to_new[b])];
            Series r;
            switch (op) {
                case BinaryOp::Add:
                    r = x.add(y);
                    break;
                case BinaryOp::Sub:
                    r = x.sub(y);
                    break;
                case BinaryOp::Mul:
                    r = x.mul(y);
                    break;
                case BinaryOp::Div:
                    r = x.div(y);
                    break;
            }
            if (!r.valid())
                return invalid_argument<
                    "lazy: column arithmetic of {} and {} "
                    "failed">(type_name(x.type()), type_name(y.type()));
            out.columns.push_back(std::move(r));
        } else {
            out.columns.push_back(std::move(comp[ci++]));
        }
    }
    return dstd::Optional<DataFrame>(std::move(out));
}

// Build the cursor for one op over `in`, resolving names against `sch` (the
// op's input schema).
// `own_rest`: the rest column of `sch` comes from the input, not from a
// partner plan of `op`.
CursorResult make_cursor(const LazyOp& op, dstd::UniquePtr<Cursor> in,
                         dstd::Span<const dstd::String> sch,
                         std::uint64_t budget, bool own_rest,
                         const dstd::SharedPtr<RunCounters>& counters) {
    const auto own_sch = [&] {
        return dstd::Vector<dstd::String>(sch.begin(), sch.end());
    };
    return std::visit(
        Overloaded{
            [&](const FilterOp& o) -> CursorResult {
                return dstd::make_unique<FilterCursor>(std::move(in), o.pred);
            },
            [&](const SelectOp& o) -> CursorResult {
                dstd::Vector<int> idx;
                idx.reserve(o.names.size());
                for (const dstd::String& nm : without_rest(o.names))
                    idx.push_back(col_index(sch, nm));
                if (has_rest(sch) && o.names.size() != idx.size())
                    idx.push_back(static_cast<int>(sch.size()) - 1);
                return dstd::make_unique<SelectCursor>(std::move(in),
                                                       std::move(idx));
            },
            [&](const WithColumnOp& o) -> CursorResult {
                const bool rest = has_rest(sch);
                return dstd::make_unique<WithColumnCursor>(
                    std::move(in), o.expr, col_index(sch, o.name),
                    sch.size() - (rest ? 1 : 0), rest);
            },
            [&](const RenameOp&) -> CursorResult {
                return std::move(in);  // names-only; data passes through
            },
            [&](const DropOp& o) -> CursorResult {
                const bool rest = has_rest(sch);
                dstd::Vector<int> idx;
                for (std::size_t i = 0; i + (rest ? 1 : 0) < sch.size(); ++i)
                    if (std::find(o.names.begin(), o.names.end(), sch[i]) ==
                        o.names.end())
                        idx.push_back(static_cast<int>(i));
                if (!rest)
                    return dstd::make_unique<SelectCursor>(std::move(in),
                                                           std::move(idx));
                idx.push_back(static_cast<int>(sch.size()) - 1);
                return dstd::make_unique<SelectCursor>(
                    std::move(in), std::move(idx),
                    dstd::HashSet<dstd::String>(o.names.begin(),
                                                o.names.end()));
            },
            [&](const RenameColumnsOp& o) -> CursorResult {
                if (!has_rest(sch)) return std::move(in);
                auto map = rename_map(o.from, o.to);
                auto out = renamed_names(
                    dstd::Vector<dstd::String>(sch.begin(), sch.end() - 1),
                    map);
                if (!out) return out.error();
                return dstd::make_unique<RenameRestCursor>(
                    std::move(in), std::move(map),
                    dstd::HashSet<dstd::String>(out->begin(), out->end()));
            },
            [&](const SliceOp& o) -> CursorResult {
                return dstd::make_unique<SliceCursor>(std::move(in), o.offset,
                                                      o.len);
            },
            [&](const TailOp& o) -> CursorResult {
                return dstd::make_unique<TailCursor>(std::move(in), o.n);
            },
            [&](const DropNullsOp&) -> CursorResult {
                return dstd::make_unique<DropNullsCursor>(std::move(in),
                                                          has_rest(sch), false);
            },
            [&](const FillNullOp& o) -> CursorResult {
                return dstd::make_unique<FillNullCursor>(std::move(in), o.value,
                                                         has_rest(sch), false);
            },
            [&](const DropNansOp&) -> CursorResult {
                return dstd::make_unique<DropNullsCursor>(std::move(in),
                                                          has_rest(sch), true);
            },
            [&](const FillNanOp& o) -> CursorResult {
                return dstd::make_unique<FillNullCursor>(std::move(in), o.value,
                                                         has_rest(sch), true);
            },
            [&](const WithRowIndexOp&) -> CursorResult {
                return dstd::make_unique<WithRowIndexCursor>(std::move(in));
            },
            [&](const NullCountOp&) -> CursorResult {
                return dstd::make_unique<NullCountCursor>(std::move(in));
            },
            [&](const ExplodeOp& o) -> CursorResult {
                return dstd::make_unique<ExplodeCursor>(
                    std::move(in), own_sch(), o.column, budget);
            },
            [&](const UnpivotOp& o) -> CursorResult {
                return dstd::make_unique<UnpivotCursor>(
                    std::move(in), own_sch(), o.id_vars, o.value_vars, budget);
            },
            [&](const TopkOp& o) -> CursorResult {
                return dstd::make_unique<TopkCursor>(
                    std::move(in), own_sch(), o.name, o.k, o.largest, budget);
            },
            [&](const GroupByOp& o) -> CursorResult {
                return make_group_by(std::move(in), own_sch(), o.keys, o.aggs,
                                     budget, o.dyn, o.dyn_prefix);
            },
            [&](const SortByOp& o) -> CursorResult {
                return make_sort_merge(std::move(in), own_sch(),
                                       dstd::Vector<dstd::String>{o.name},
                                       dstd::Vector<bool>{o.descending}, budget,
                                       dstd::Vector<bool>{o.nulls_last});
            },
            [&](const SortByMultiOp& o) -> CursorResult {
                return make_sort_merge(std::move(in), own_sch(), o.by,
                                       o.descending, budget, o.nulls_last);
            },
            [&](const ReverseOp&) -> CursorResult {
                dstd::Vector<dstd::String> numbered{"row_index"};
                numbered.insert(numbered.end(), sch.begin(), sch.end());
                dstd::Vector<int> keep(sch.size());
                std::iota(keep.begin(), keep.end(), 1);
                auto sorted = make_sort_merge(
                    dstd::make_unique<WithRowIndexCursor>(std::move(in)),
                    std::move(numbered),
                    dstd::Vector<dstd::String>{"row_index"},
                    dstd::Vector<bool>{true}, budget);
                if (!sorted) return sorted.error();
                return dstd::make_unique<SelectCursor>(std::move(*sorted),
                                                       std::move(keep));
            },
            [&](const TakeOp& o) -> CursorResult {
                return dstd::make_unique<TakeCursor>(std::move(in), o.indices,
                                                     budget);
            },
            [&](const FilterMaskOp& o) -> CursorResult {
                return dstd::make_unique<FilterMaskCursor>(std::move(in),
                                                           o.mask.share());
            },
            [&](const JoinOp& o) -> CursorResult {
                // The right plan runs under the budget of this plan unless it
                // sets its own.
                LazyFrame other = o.other;
                if (budget != memory::NO_SPILL_BUDGET && budget > 0 &&
                    detail::PlanAccess::memory_budget(other) == 0)
                    other = other.memory_budget(budget);
                other =
                    detail::PlanAccess::with_run(std::move(other), counters);
                return dstd::make_unique<JoinCursor>(
                    std::move(in), own_sch(), o.left_fields, std::move(other),
                    o.left_on, o.right_on, o.how, o.suffix, budget,
                    o.nulls_equal, own_rest);
            },
            [&](const ConcatOp& o) -> CursorResult {
                return dstd::make_unique<ConcatCursor>(
                    std::move(in),
                    detail::PlanAccess::with_run(o.other, counters),
                    has_rest(sch));
            },
            [&](const TapOp& o) -> CursorResult {
                return dstd::make_unique<TapCursor>(std::move(in), own_sch(),
                                                    o.tap);
            },
            [&](const UnnestOp& o) -> CursorResult {
                return dstd::make_unique<UnnestCursor>(std::move(in), own_sch(),
                                                       o.column, o.keep_empty);
            },
            [&](const FrameOp& o) -> CursorResult {
                if (o.name == GROUP_TRANSFORM_OP)
                    return make_native_transform(std::move(in), sch, *o.args,
                                                 o.out_names, o.out_types,
                                                 budget);
                if (o.name == WINDOW_OP && budget != memory::NO_SPILL_BUDGET &&
                    budget > 0)
                    return make_window(std::move(in), sch, o.in_fields, o.name,
                                       o.op, o.args, budget);
                if (o.name == COMPARE_AGG_OP &&
                    budget != memory::NO_SPILL_BUDGET && budget > 0 &&
                    o.args->frames().size() == 1) {
                    LazyFrame other = o.args->frames().front();
                    if (detail::PlanAccess::memory_budget(other) == 0)
                        other = other.memory_budget(budget);
                    return make_compare_agg(std::move(in), own_sch(),
                                            std::move(other), o.args->i64_at(2),
                                            budget);
                }
                if ((o.name == ASOF_OP || o.name == INTERVAL_OP) &&
                    budget != memory::NO_SPILL_BUDGET && budget > 0 &&
                    o.args->frames().size() == 1) {
                    LazyFrame other = o.args->frames().front();
                    if (detail::PlanAccess::memory_budget(other) == 0)
                        other = other.memory_budget(budget);
                    auto joined = make_ordered_join(in, sch, o.name, *o.args,
                                                    other, budget);
                    if (!joined || *joined) return joined;
                }
                if (budget != memory::NO_SPILL_BUDGET && budget > 0) {
                    CursorResult streamed{dstd::UniquePtr<Cursor>{}};
                    if (o.name == COLUMN_OP)
                        streamed =
                            make_column_scan(in, sch, o.in_fields, *o.args);
                    else if (o.name == WITH_COLUMN_OP)
                        streamed =
                            make_series_column(in, sch, o.in_fields, *o.args);
                    if (!streamed || *streamed) return streamed;
                }
                const bool elementwise =
                    o.name == COLUMN_OP &&
                    column_op_elementwise(o.args->strings_at(2).front());
                return dstd::make_unique<FrameOpCursor>(
                    std::move(in), own_sch(), o.in_fields, o.name, o.op, o.args,
                    budget, elementwise);
            },
            [&](const UniqueOp& o) -> CursorResult {
                dstd::Vector<std::int64_t> key_idx;
                for (const dstd::String& name : o.subset) {
                    auto at = require_col(sch, name, "unique");
                    if (!at) return at.error();
                    key_idx.push_back(*at);
                }
                return make_unique_rows(std::move(in), own_sch(),
                                        std::move(key_idx), budget);
            },
            [&](const SampleOp& o) -> CursorResult {
                return dstd::make_unique<SampleCursor>(std::move(in), own_sch(),
                                                       o.n, o.seed);
            },
            [&](const HeadByOp& o) -> CursorResult {
                dstd::Vector<std::int64_t> key_idx;
                key_idx.reserve(o.keys.size());
                for (const dstd::String& name : o.keys) {
                    auto at = require_col(sch, name, "head_by");
                    if (!at) return at.error();
                    key_idx.push_back(*at);
                }
                return make_head_by(std::move(in), std::move(key_idx), o.n,
                                    budget);
            },
            [&](const IsDupOp& o) -> CursorResult {
                return dstd::make_unique<IsDupCursor>(std::move(in), budget,
                                                      o.unique);
            },
            [&](const GroupByDynamicOp& o) -> CursorResult {
                return make_group_by_dynamic(
                    std::move(in), own_sch(), o.time_col, o.every, o.period,
                    o.aggs, o.origin, o.origin_min, budget);
            },
            [&](const PivotOp& o) -> CursorResult {
                return make_pivot(std::move(in), budget, own_sch(), o.index,
                                  o.on, o.values, o.agg, o.fields);
            },
            [&](const ToDummiesOp& o) -> CursorResult {
                return dstd::make_unique<ToDummiesCursor>(std::move(in), budget,
                                                          own_sch(), o.column);
            },
            [&](const DescribeOp&) -> CursorResult {
                return dstd::make_unique<DescribeCursor>(std::move(in),
                                                         own_sch());
            },
            [&](const NodeOp& o) -> CursorResult {
                auto declared = call_node_output_schema(o, sch);
                if (!declared) return declared.error();
                return NodeCursor::make(o, std::move(in), sch,
                                        std::move(*declared), budget, counters);
            }},
        op.node);
}

}  // namespace

InMemorySource::InMemorySource(DataFrame frame)
    : frame_(dstd::make_shared<const DataFrame>(std::move(frame))) {}

dstd::Span<const dstd::SharedString> InMemorySource::index_names() const {
    return frame_->index_names();
}

Schema InMemorySource::schema() const {
    Schema s;
    s.fields.reserve(frame_->columns.size());
    for (std::size_t i = 0; i < frame_->columns.size(); ++i)
        s.fields.push_back(Field{dstd::String{frame_->names[i].view()},
                                 frame_->columns[i].data_type(), true});
    return s;
}

dstd::Result<ScanResult> InMemorySource::scan(const ScanRequest& req) const {
    // Honor projection zero-copy: share only the requested columns, in the
    // requested order. Every filter stays No - the whole-column engine applies
    // them (a resident source usually takes the as_frame() fast path anyway).
    dstd::SharedPtr<const DataFrame> src = frame_;
    if (!req.projection.empty()) {
        DataFrame proj;
        proj.names.reserve(req.projection.size());
        proj.columns.reserve(req.projection.size());
        for (const dstd::String& nm : req.projection) {
            const int c = col_index(frame_->names, nm);
            if (c < 0) return not_found<"scan: no column named {}">(nm).error();
            proj.names.push_back(frame_->names[static_cast<std::size_t>(c)]);
            proj.columns.push_back(
                frame_->columns[static_cast<std::size_t>(c)].share());
        }
        src = dstd::make_shared<const DataFrame>(std::move(proj));
    }
    ScanResult r;
    r.cursor = dstd::make_unique<InMemoryCursor>(std::move(src));
    r.filters.assign(req.filters.size(), Pushed::No);
    return r;
}

namespace {
dstd::Optional<DataFrame> empty_result_frame(const LazyFrame& lf);
}  // namespace

namespace {
// A lazy float sum adds in fixed chunks, which reads the rows on every thread
// at once.
dstd::Vector<GroupAgg> lazy_group_aggs(const GroupByOp& o) {
    dstd::Vector<GroupAgg> aggs = o.aggs;
    for (GroupAgg& a : aggs)
        if (a.op == Agg::Sum || a.op == Agg::Mean)
            a.sum_order = SumOrder::Chunked;
    return aggs;
}

}  // namespace

// Whole-column execution over a resident frame (map plans fuse via
// try_fuse_map): an op with an eager form runs it; any other runs its own
// cursor over the frame as one morsel, never spilling.
coro::CoroTask<dstd::Result<DataFrame>> LazyFrame::run_ops_in_memory(
    DataFrame df, dstd::Vector<dstd::SharedPtr<const LazyOp>> ops) {
    // A leading pure projection (projection pushdown's) shares the columns it
    // keeps, so the rest of the plan can still fuse.
    std::size_t first = 0;
    DataFrame projected;
    if (ops.size() > 1)
        if (const auto* s = std::get_if<SelectOp>(&ops.front()->node);
            s && !s->names.empty() &&
            rest_rule(*ops.front(), {}) == RestRule::Omits)
            if (dstd::Result<DataFrame> r = dataframe::select(df, s->names);
                r) {
                projected = std::move(*r);
                first = 1;
            }
    auto fused =
        first == 0
            ? try_fuse_map(df, ops)
            : try_fuse_map(projected,
                           dstd::Span<const dstd::SharedPtr<const LazyOp>>(
                               ops.data() + 1, ops.size() - 1));
    if (!fused) co_return fused.error();
    if (*fused) co_return std::move(**fused);
    for (std::size_t at = 0; at < ops.size(); ++at) {
        const auto& op = ops[at];
        const bool stopping = co_await coro::this_coro::stop_requested;
        if (stopping) co_await coro::stop_here();
        // A filter that a group-by reads next: the fold skips the dropped
        // rows by the mask's bits, so the kept rows are never copied.
        if (const auto* f = std::get_if<FilterOp>(&op->node);
            f && at + 1 < ops.size() && !df.row_index && !has_rest(df.names)) {
            if (const auto* g = std::get_if<GroupByOp>(&ops[at + 1]->node);
                g && g->dyn.empty()) {
                const dstd::Vector<GroupAgg> aggs = lazy_group_aggs(*g);
                // A column compare runs inside the fold, with no mask.
                std::int32_t x = -1;
                CmpOp cmp{};
                Scalar rhs{};
                if (expr_as_col_cmp_any(f->pred, &x, &cmp, &rhs)) {
                    auto one = dataframe::group_by_where(df, g->keys, aggs, x,
                                                         cmp, rhs);
                    if (!one) co_return one.error();
                    if (*one) {
                        df = std::move(**one);
                        ++at;
                        continue;
                    }
                }
                auto mask = admitted_mask(df, f->pred);
                if (!mask) co_return mask.error();
                auto kept = dataframe::group_by_kept(df, g->keys, aggs, *mask);
                if (!kept) co_return kept.error();
                if (*kept) {
                    df = std::move(**kept);
                    ++at;
                    continue;
                }
                auto filtered = admitted_filter(df, *mask);
                if (!filtered) co_return filtered.error();
                df = std::move(*filtered);
                continue;
            }
        }
        // A registry frame op takes the frame as it is: a morsel would first
        // flatten every column, also the ones the op does not read.
        if (const auto* f = std::get_if<FrameOp>(&op->node);
            f && f->name != GROUP_TRANSFORM_OP) {
            dstd::Vector<dstd::String> names = dstd::to_strings(df.names);
            auto running = run_frame_op(f->op.get(), *f->args, std::move(df),
                                        f->name, std::move(names));
            auto ran = co_await std::move(running);
            if (!ran) co_return ran.error();
            df = std::move(*ran);
            continue;
        }
        // A key join of two resident frames probes the whole frame once, as
        // eager does, not a morsel at a time. A right side that streams keeps
        // the streaming join, which can spill its build side.
        if (const auto* j = std::get_if<JoinOp>(&op->node);
            j && j->how != JoinHow::Cross && !df.row_index &&
            !has_rest(df.names) && resident_join(*j) &&
            plan_index(j->other).empty()) {
            auto collecting = j->other.collect();
            auto right = co_await std::move(collecting);
            if (!right) co_return right.error();
            auto joined = df.join(*right, j->left_on, j->right_on, j->how,
                                  j->suffix, j->nulls_equal);
            if (!joined) co_return joined.error();
            df = std::move(*joined);
            continue;
        }
        bool ok = true;
        dstd::Result<DataFrame> next = std::visit(
            Overloaded{
                [&](const FilterOp& o) -> dstd::Result<DataFrame> {
                    auto mask = admitted_mask(df, o.pred);
                    if (!mask) return mask.error();
                    return admitted_filter(df, *mask);
                },
                [&](const WithColumnOp& o) -> dstd::Result<DataFrame> {
                    auto column = eval(o.expr, column_ptrs(df.columns));
                    if (!column) return column.error();
                    return df.with_column(o.name, *column);
                },
                [&](const SelectOp& o) {
                    return df.select(without_rest(o.names));
                },
                [&](const RenameOp& o) { return df.rename(o.names); },
                [&](const DropOp& o) {
                    return df.select(
                        dropped_names(dstd::to_strings(df.names), o.names));
                },
                [&](const RenameColumnsOp& o) -> dstd::Result<DataFrame> {
                    auto names = renamed_names(dstd::to_strings(df.names),
                                               rename_map(o.from, o.to));
                    if (!names) return names.error();
                    return df.rename(*names);
                },
                [&](const SliceOp& o) -> dstd::Result<DataFrame> {
                    return df.slice(o.offset, o.len);
                },
                [&](const TailOp& o) -> dstd::Result<DataFrame> {
                    return df.tail(o.n);
                },
                [&](const DropNullsOp&) -> dstd::Result<DataFrame> {
                    return df.drop_nulls();
                },
                [&](const FillNullOp& o) -> dstd::Result<DataFrame> {
                    return df.fill_null(o.value);
                },
                [&](const DropNansOp&) -> dstd::Result<DataFrame> {
                    return df.drop_nans();
                },
                [&](const FillNanOp& o) -> dstd::Result<DataFrame> {
                    return df.fill_nan(o.value);
                },
                [&](const SortByOp& o) {
                    return df.sort_by(o.name, o.descending, o.nulls_last);
                },
                [&](const SortByMultiOp& o) {
                    dstd::Vector<std::uint8_t> desc, last;
                    for (bool d : o.descending) desc.push_back(d ? 1 : 0);
                    for (bool l : o.nulls_last) last.push_back(l ? 1 : 0);
                    return df.sort_by_multi(o.by, desc, last);
                },
                [&](const ReverseOp&) -> dstd::Result<DataFrame> {
                    return df.reverse();
                },
                [&](const TakeOp& o) -> dstd::Result<DataFrame> {
                    return df.take(o.indices);
                },
                [&](const FilterMaskOp& o) -> dstd::Result<DataFrame> {
                    return df.filter(o.mask);
                },
                [&](const UniqueOp& o) { return df.unique(o.subset); },
                [&](const SampleOp& o) -> dstd::Result<DataFrame> {
                    return df.sample(o.n, o.seed);
                },
                [&](const TopkOp& o) {
                    return df.topk(o.name, o.k, o.largest);
                },
                [&](const WithRowIndexOp& o) -> dstd::Result<DataFrame> {
                    return df.with_row_index(o.name);
                },
                [&](const NullCountOp&) -> dstd::Result<DataFrame> {
                    return df.null_count();
                },
                [&](const GroupByDynamicOp& o) {
                    return df.group_by_dynamic(o.time_col, o.every, o.period,
                                               o.aggs, o.origin, o.origin_min);
                },
                [&](const GroupByOp& o) -> dstd::Result<DataFrame> {
                    if (o.dyn.empty())
                        return df.group_by(o.keys, lazy_group_aggs(o));
                    // DataFrame::group_by drops the dyn side-channel; run the
                    // same AggState path the streaming cursor uses.
                    LoweredGroupAggs lowered = lower_group_aggs(o.aggs);
                    AggStatePtr state = agg_new(lowered.specs, o.dyn);
                    auto accumulated = agg_accumulate_chunk(
                        *state, df, o.keys, lowered.value_names, o.dyn_prefix);
                    if (!accumulated) return accumulated.error();
                    DataFrame grouped = agg_finalize(*state, o.keys);
                    if (dstd::Result<void> checked = agg_check(*state);
                        !checked)
                        return checked.error();
                    return grouped;
                },
                [&](const auto&) -> dstd::Result<DataFrame> {
                    ok = false;
                    return DataFrame{};
                }},
            op->node);
        if (!next) co_return next.error();
        if (!ok) {
            const std::int64_t rows = std::max<std::int64_t>(df.num_rows(), 1);
            const LazyFrame whole(
                dstd::make_shared<InMemorySource>(std::move(df)), {op},
                memory::NO_SPILL_BUDGET);
            auto draining = drain_stream(whole.stream(rows));
            next = co_await std::move(draining);
            if (!next) co_return next.error();
            // No morsel came out, so the op's declared schema names the
            // columns.
            if (next->names.empty())
                if (auto typed = empty_result_frame(whole))
                    next = std::move(*typed);
        }
        df = std::move(*next);
    }
    co_return df;
}

LazyFrame LazyFrame::scan(dstd::SharedPtr<const Source> source) {
    return LazyFrame(std::move(source), {});
}

namespace {

/// The plan a failed scan_file() holds: an empty schema and a scan that reports
/// the same error, so the failure surfaces from status() and from every read.
class FailedSource final : public Source {
   public:
    explicit FailedSource(dstd::Error error) : error_(std::move(error)) {}

    Schema schema() const override { return Schema{}; }

    dstd::Result<ScanResult> scan(const ScanRequest&) const override {
        return error_;
    }

   private:
    dstd::Error error_;
};

}  // namespace

LazyFrame LazyFrame::scan_file(dstd::PathView path, dstd::PathView index_dir,
                               dstd::StringView format) {
    const auto failed_plan = [](dstd::Error error) {
        return LazyFrame(dstd::make_shared<FailedSource>(error), {})
            .failed(error);
    };
    auto reader = claim_reader(path, format);
    if (!reader) return failed_plan(reader.error());
    if (!reader->is_builtin()) {
        auto opened = reader->plugin->open(path, index_dir);
        if (!opened) return failed_plan(opened.error());
        return LazyFrame(dstd::SharedPtr<const Source>(std::move(*opened)), {});
    }
    const TraceOpen open = trace_open();
    if (!open)
        return failed_plan(
            common::make_error<
                "the built-in reader is not available: the trace library did "
                "not register it">(common::ErrorCode::NotFound)
                .error());
    return open(path, index_dir);
}

LazyFrame LazyFrame::with_op(LazyOp op) const {
    auto ops = ops_;
    ops.push_back(dstd::make_shared<LazyOp>(std::move(op)));
    return with_ops(std::move(ops));
}

LazyFrame LazyFrame::select(dstd::Vector<dstd::String> names) const {
    return with_op(LazyOp{SelectOp{std::move(names)}});
}

LazyFrame LazyFrame::filter(Expr predicate) const {
    return with_op(LazyOp{FilterOp{std::move(predicate)}});
}

LazyFrame LazyFrame::with_column(dstd::String name, Expr expr) const {
    return with_op(LazyOp{WithColumnOp{std::move(name), std::move(expr)}});
}

LazyFrame LazyFrame::rename(dstd::Vector<dstd::String> names) const {
    return with_op(LazyOp{RenameOp{std::move(names)}});
}

LazyFrame LazyFrame::drop(dstd::Vector<dstd::String> names) const {
    return with_op(LazyOp{DropOp{std::move(names)}});
}

LazyFrame LazyFrame::rename_columns(dstd::Vector<dstd::String> from,
                                    dstd::Vector<dstd::String> to) const {
    if (from.size() != to.size())
        return failed(
            invalid_argument<"rename_columns: from and to differ in length">()
                .error());
    if (dstd::Vector<dstd::String> names = schema(); !names.empty())
        if (auto renamed =
                renamed_names(std::move(names), rename_map(from, to));
            !renamed)
            return failed(renamed.error());
    return with_op(LazyOp{RenameColumnsOp{std::move(from), std::move(to)}});
}

LazyFrame LazyFrame::slice(std::int64_t offset, std::int64_t len) const {
    return with_op(LazyOp{SliceOp{offset, len}});
}

LazyFrame LazyFrame::head(std::int64_t n) const { return slice(0, n); }

LazyFrame LazyFrame::tail(std::int64_t n) const {
    return with_op(LazyOp{TailOp{n}});
}

LazyFrame LazyFrame::drop_nulls() const {
    return with_op(LazyOp{DropNullsOp{}});
}

LazyFrame LazyFrame::fill_null(Scalar value) const {
    return with_op(LazyOp{FillNullOp{value}});
}

LazyFrame LazyFrame::drop_nans() const { return with_op(LazyOp{DropNansOp{}}); }

LazyFrame LazyFrame::fill_nan(Scalar value) const {
    const dftu_scalar raw = value;
    if (raw.kind == DFTU_SCALAR_TAG_STR || raw.kind == DFTU_SCALAR_TAG_ERR)
        return failed(
            invalid_argument<"fill_nan: a NaN takes a number or null">()
                .error());
    return with_op(LazyOp{FillNanOp{value}});
}

LazyFrame LazyFrame::take(dstd::Vector<std::int64_t> indices) const {
    return with_op(LazyOp{TakeOp{std::move(indices)}});
}

LazyFrame LazyFrame::filter_mask(Series mask) const {
    return with_op(LazyOp{FilterMaskOp{std::move(mask)}});
}

LazyFrame LazyFrame::reverse() const { return with_op(LazyOp{ReverseOp{}}); }

LazyFrame LazyFrame::with_row_index(dstd::String name) const {
    return without_index_columns(*this, {}).with_op(
        LazyOp{WithRowIndexOp{std::move(name)}});
}

LazyFrame LazyFrame::null_count() const {
    return without_index_columns(*this, {}).with_op(LazyOp{NullCountOp{}});
}

LazyFrame LazyFrame::explode(dstd::String column) const {
    return with_op(LazyOp{ExplodeOp{std::move(column)}});
}

LazyFrame LazyFrame::unpivot(dstd::Vector<dstd::String> id_vars,
                             dstd::Vector<dstd::String> value_vars) const {
    return with_op(
        LazyOp{UnpivotOp{std::move(id_vars), std::move(value_vars)}});
}

LazyFrame LazyFrame::topk(dstd::String name, std::int64_t k,
                          bool largest) const {
    return with_op(LazyOp{TopkOp{std::move(name), k, largest}});
}

LazyFrame LazyFrame::group_by(dstd::String key,
                              dstd::Vector<GroupAgg> aggs) const {
    return group_by(dstd::Vector<dstd::String>{std::move(key)},
                    std::move(aggs));
}

LazyFrame LazyFrame::group_by(dstd::Vector<dstd::String> keys,
                              dstd::Vector<GroupAgg> aggs,
                              dstd::Vector<AggDynSpec> dyn,
                              dstd::String dyn_prefix) const {
    for (const GroupAgg& a : aggs)
        for (const dstd::String& k : keys)
            if (!a.out.empty() && a.out == k)
                return failed(
                    invalid_argument<"group_by: the output name {} is a group "
                                     "key; give the aggregate another name">(
                        a.out)
                        .error());
    return with_op(LazyOp{GroupByOp{std::move(keys), std::move(aggs),
                                    std::move(dyn), std::move(dyn_prefix)}});
}

dstd::Result<dstd::Vector<GroupAgg>> LazyFrame::reduce_specs(
    Agg agg, dstd::Span<const dstd::String> keys) const {
    const Schema in = output_schema();
    dstd::Vector<dstd::String> names;
    dstd::Vector<TypeId> types;
    names.reserve(in.fields.size());
    types.reserve(in.fields.size());
    for (const Field& f : in.fields) {
        names.push_back(f.name);
        types.push_back(f.type.id);
    }
    if (auto ok = require_cols(names, keys, "reduce"); !ok) return ok.error();
    return dataframe::reduce_specs(names, types, agg, keys);
}

LazyFrame LazyFrame::reduce(Agg agg) const {
    auto specs = reduce_specs(agg);
    if (!specs) return failed(specs.error());
    return group_by(dstd::Vector<dstd::String>{}, std::move(*specs));
}

LazyGroupBy LazyFrame::group_by(dstd::Vector<dstd::String> keys) const {
    return LazyGroupBy(*this, std::move(keys));
}

LazyGroupBy::LazyGroupBy(LazyFrame plan, dstd::Vector<dstd::String> keys)
    : plan_(std::move(plan)), keys_(std::move(keys)) {
    const dstd::Vector<dstd::String> names = plan_.schema();
    if (names.empty()) return;
    if (auto bad = require_cols(names, keys_, "group_by"); !bad)
        plan_ = detail::PlanAccess::failed(plan_, bad.error());
}

LazyFrame LazyGroupBy::agg(dstd::Vector<GroupAgg> aggs) const {
    return plan_.group_by(keys_, std::move(aggs));
}

LazyFrame LazyGroupBy::reduce(Agg agg) const {
    auto specs = plan_.reduce_specs(agg, keys_);
    if (!specs) return detail::PlanAccess::failed(plan_, specs.error());
    return plan_.group_by(keys_, std::move(*specs));
}

LazyFrame LazyGroupBy::size() const {
    return plan_.group_by(keys_, {GroupAgg{Agg::Count, "", "size"}});
}

namespace {
// A computed KEY becomes the output key column, so it must be named as the
// eager DataFrame::group_by(Expr) path does ("key" for one key, "key<k>" for N)
// or lazy and eager schemas diverge; value/by temps stay hidden ("__gb_").
LazyFrame desugar_expr_group_by(const LazyFrame& self, dstd::Vector<Expr> keys,
                                dstd::Vector<AggExprSpec> aggs,
                                bool single_key) {
    LazyFrame lf = self;
    dstd::Vector<dstd::String> sch = lf.schema();
    int tmp = 0;
    auto resolve_val = [&](const Expr& e,
                           dstd::StringView prefix) -> dstd::String {
        const std::int32_t idx = expr_col_index(e);
        if (idx >= 0 && static_cast<std::size_t>(idx) < sch.size())
            return sch[static_cast<std::size_t>(idx)];
        dstd::String name = dstd::fmt<"__gb_{}{}">(prefix, tmp++);
        lf = lf.with_column(name, e);
        sch.push_back(name);
        return name;
    };

    dstd::Vector<dstd::String> key_names;
    key_names.reserve(keys.size());
    for (std::size_t k = 0; k < keys.size(); ++k) {
        const std::int32_t idx = expr_col_index(keys[k]);
        if (idx >= 0 && static_cast<std::size_t>(idx) < sch.size()) {
            key_names.push_back(sch[static_cast<std::size_t>(idx)]);
            continue;
        }
        dstd::String name =
            single_key ? dstd::String("key") : dstd::fmt<"key{}">(k);
        lf = lf.with_column(name, keys[k]);
        sch.push_back(name);
        key_names.push_back(std::move(name));
    }

    dstd::Vector<GroupAgg> gaggs;
    gaggs.reserve(aggs.size());
    for (const AggExprSpec& a : aggs) {
        GroupAgg g;
        g.op = from_agg_op(a.op);
        g.out = a.out;
        g.param = a.param;
        g.interp = a.interp;
        g.form = a.form;
        if (a.op == AggOp::Udaf) {
            g.fn = a.fn;
            if (a.value.valid()) g.column = resolve_val(a.value, "v");
            for (const Expr& arg : a.args)
                g.args.push_back(resolve_val(arg, "a"));
        } else if (a.op != AggOp::Count) {
            g.column = resolve_val(a.value, "v");
        }
        if (agg_uses_by_col(a.op)) g.by = resolve_val(a.by, "by");
        gaggs.push_back(std::move(g));
    }
    return lf.group_by(std::move(key_names), std::move(gaggs));
}
}  // namespace

LazyFrame LazyFrame::group_by(Expr key, dstd::Vector<AggExprSpec> aggs) const {
    return desugar_expr_group_by(*this, dstd::Vector<Expr>{std::move(key)},
                                 std::move(aggs), /*single_key=*/true);
}

LazyFrame LazyFrame::group_by(dstd::Vector<Expr> keys,
                              dstd::Vector<AggExprSpec> aggs) const {
    return desugar_expr_group_by(*this, std::move(keys), std::move(aggs),
                                 /*single_key=*/false);
}

LazyFrame LazyFrame::sort_by(dstd::String name, bool descending,
                             bool nulls_last) const {
    return with_op(LazyOp{SortByOp{std::move(name), descending, nulls_last}});
}

LazyFrame LazyFrame::sort_by_multi(dstd::Vector<dstd::String> by,
                                   bool descending, bool nulls_last) const {
    dstd::Vector<bool> flags(by.size(), descending);
    return sort_by_multi(std::move(by), std::move(flags),
                         dstd::Vector<bool>{nulls_last});
}

LazyFrame LazyFrame::sort_by_multi(dstd::Vector<dstd::String> by,
                                   dstd::Vector<bool> descending,
                                   dstd::Vector<bool> nulls_last) const {
    return with_op(LazyOp{SortByMultiOp{std::move(by), std::move(descending),
                                        std::move(nulls_last)}});
}

LazyFrame LazyFrame::unique(dstd::Vector<dstd::String> subset) const {
    const dstd::Vector<dstd::String> names = schema();
    if (!names.empty())
        if (auto bad = require_cols(names, subset, "unique"); !bad)
            return failed(bad.error());
    return with_op(LazyOp{UniqueOp{std::move(subset)}});
}

LazyFrame LazyFrame::drop_duplicates(dstd::Vector<dstd::String> subset) const {
    return unique(std::move(subset));
}

LazyFrame LazyFrame::sample(std::int64_t n, std::uint64_t seed) const {
    return with_op(LazyOp{SampleOp{n, seed}});
}

LazyFrame LazyFrame::head_by(dstd::Vector<dstd::String> keys,
                             std::int64_t n) const {
    const dstd::Vector<dstd::String> names = schema();
    if (!names.empty())
        if (auto bad = require_cols(names, keys, "head_by"); !bad)
            return failed(bad.error());
    return with_op(LazyOp{HeadByOp{std::move(keys), n}});
}

LazyFrame LazyFrame::is_duplicated() const {
    return with_op(LazyOp{IsDupOp{false}});
}

LazyFrame LazyFrame::is_unique() const {
    return with_op(LazyOp{IsDupOp{true}});
}

LazyFrame LazyFrame::group_by_dynamic(dstd::String time_col, std::int64_t every,
                                      std::int64_t period,
                                      dstd::Vector<GroupAgg> aggs,
                                      std::int64_t origin,
                                      bool origin_min) const {
    return with_op(
        LazyOp{GroupByDynamicOp{std::move(time_col), every, period,
                                std::move(aggs), origin, origin_min}});
}

LazyFrame LazyFrame::melt(dstd::Vector<dstd::String> id_vars,
                          dstd::Vector<dstd::String> value_vars) const {
    return unpivot(std::move(id_vars), std::move(value_vars));
}

LazyFrame LazyFrame::join(LazyFrame other, dstd::Vector<dstd::String> left_on,
                          dstd::Vector<dstd::String> right_on, JoinHow how,
                          dstd::String suffix, bool nulls_equal) const {
    if (auto other_status = other.status(); !other_status)
        return failed(other_status.error());
    if (!valid_join_how(how))
        return failed(invalid_argument<"join: unknown join kind {}">(
                          static_cast<int>(how))
                          .error());
    if (nulls_equal && (how == JoinHow::Cross || how == JoinHow::Lookup ||
                        how == JoinHow::Nest))
        return failed(
            invalid_argument<"join: nulls_equal does not apply to a {} join">(
                join_how_name(how))
                .error());
    if (how == JoinHow::Cross) {
        left_on.clear();
        right_on.clear();
    } else if (left_on.empty()) {
        return failed(invalid_argument<"join: no key columns">().error());
    }
    if (left_on.size() != right_on.size())
        return failed(
            invalid_argument<"join: left_on and right_on differ in length">()
                .error());
    {
        const IndexList left_index = plan_index(*this);
        const IndexList right_index = plan_index(other);
        if ((!left_index.empty() || !right_index.empty()) &&
            !index_join_keeps<dstd::String, dstd::String>(
                left_index, right_index, left_on, right_on)) {
            const LazyFrame bare_left = without_index_columns(*this, left_on);
            const LazyFrame bare_right = without_index_columns(other, right_on);
            if (bare_left.schema().size() != schema().size() ||
                bare_right.schema().size() != other.schema().size())
                return bare_left.join(bare_right, std::move(left_on),
                                      std::move(right_on), how,
                                      std::move(suffix), nulls_equal);
        }
    }
    {
        const dstd::Vector<dstd::String> left_names = schema();
        const dstd::Vector<dstd::String> right_names = other.schema();
        if (!left_names.empty() && !right_names.empty())
            if (auto names = join_out_names<dstd::String>(
                    left_names, right_names, left_on, right_on, how, suffix);
                !names)
                return failed(names.error());
    }
    dstd::Vector<Field> left_fields = output_schema().fields;
    return with_op(LazyOp{JoinOp{std::move(other), std::move(left_on),
                                 std::move(right_on), how, std::move(suffix),
                                 std::move(left_fields), nulls_equal}});
}

LazyFrame LazyFrame::join(LazyFrame other, dstd::Vector<dstd::String> on,
                          JoinHow how, dstd::String suffix,
                          bool nulls_equal) const {
    dstd::Vector<dstd::String> right_on = on;
    return join(std::move(other), std::move(on), std::move(right_on), how,
                std::move(suffix), nulls_equal);
}

LazyFrame LazyFrame::unnest(dstd::String column, bool keep_empty) const {
    const Schema in = output_schema();
    dstd::Vector<dstd::String> names;
    bool found = false;
    bool known = true;
    for (const Field& f : in.fields) {
        if (f.name != column) {
            names.push_back(f.name);
            continue;
        }
        found = true;
        const bool is_list = f.type.id == TypeId::List ||
                             f.type.id == TypeId::LargeList ||
                             f.type.id == TypeId::FixedSizeList;
        if (f.type.id == TypeId::Unknown) {
            known = false;
        } else if (!is_list) {
            return failed(
                invalid_argument<"unnest: {} is not a List column">(column)
                    .error());
        } else if (!f.type.fields.empty() &&
                   f.type.fields.front().type.id == TypeId::Struct) {
            for (const Field& sf : f.type.fields.front().type.fields) {
                // A column name is read back as a C string, which ends at a
                // NUL.
                if (std::memchr(sf.name.data(), 0, sf.name.size()) != nullptr)
                    return failed(
                        invalid_argument<
                            "unnest: a field of {} holds a NUL byte in its "
                            "name, which a column name cannot hold">(column)
                            .error());
                names.push_back(sf.name);
            }
        } else if (f.type.fields.empty()) {
            known = false;
        } else {
            names.push_back(f.name);
        }
    }
    if (!found && !in.fields.empty())
        return failed(not_found<"unnest: no column named {}">(column).error());
    if (!known || in.fields.empty()) names.clear();
    return with_op(
        LazyOp{UnnestOp{std::move(column), keep_empty, std::move(names)}});
}

namespace {

// The frame ops that have a native lazy op of the same operands. Called by
// name, such a frame op runs as its lazy twin, which streams and spills under
// the budget; the generic step below holds its whole input in memory. compare_
// and group_transform are left out: their lazy ops build on frame_op.
constexpr dstd::StringView NATIVE_TWINS[] = {"drop_nulls",
                                             "drop_nans",
                                             "fill_nan",
                                             "unique",
                                             "drop_duplicates",
                                             "reverse",
                                             "describe",
                                             "null_count",
                                             "head",
                                             "tail",
                                             "slice",
                                             "fill_null",
                                             "filter",
                                             "with_row_index",
                                             "explode",
                                             "to_dummies",
                                             "sort_by",
                                             "select",
                                             "rename",
                                             "sort_by_multi",
                                             "with_column",
                                             "unpivot",
                                             "topk",
                                             "pivot",
                                             "is_duplicated",
                                             "is_unique",
                                             "take",
                                             "sample",
                                             "group_by_dynamic",
                                             "group_by",
                                             "join",
                                             "concat",
                                             "unnest",
                                             "unique_by",
                                             "reduce"};

// The lazy op that does the work of frame op `name`, or null.
const dftu_op_desc* native_twin(dstd::StringView name, const dftu_op_desc& op,
                                std::size_t others) {
    constexpr dstd::StringView PREFIX = "dftu.frame.";
    if (!name.starts_with(PREFIX)) return nullptr;
    const dstd::StringView base = dstd::StringView(name).substr(PREFIX.size());
    if (std::find(std::begin(NATIVE_TWINS), std::end(NATIVE_TWINS), base) ==
        std::end(NATIVE_TWINS))
        return nullptr;
    const dstd::StringView lazy_base = base == "filter" ? "filter_mask" : base;
    const dftu_op_desc* lazy =
        dftu_op_find(dstd::fmt<"dftu.lazy.{}">(lazy_base).c_str());
    if (!lazy || dftu_op_kind_of(lazy->sig) != DFTU_OP_KIND_LAZY)
        return nullptr;
    if (dftu_op_arity(lazy->sig) != 1 + others) return nullptr;
    // A frame operand is a plan operand of the lazy op. An integer operand the
    // frame op lacks (the origin of group_by_dynamic) is zero in the operand
    // bag, the default of the frame op.
    for (int i = 1; i < DFTU_OP_MAX_ARGS; ++i) {
        dftu_op_tok want = DFTU_OP_SIG_ARG(op.sig, i);
        const dftu_op_tok got = DFTU_OP_SIG_ARG(lazy->sig, i);
        if (want == DFTU_TOK_FRAME) want = DFTU_TOK_LAZY;
        if (want == got) continue;
        if (want == DFTU_TOK_NONE &&
            (got == DFTU_TOK_I64 || got == DFTU_TOK_I32))
            continue;
        return nullptr;
    }
    return lazy;
}

}  // namespace

LazyFrame LazyFrame::frame_op(dstd::String name, OpArgs args,
                              dstd::Vector<LazyFrame> others,
                              dstd::Vector<dstd::String> out_names) const {
    for (const LazyFrame& other : others)
        if (auto other_status = other.status(); !other_status)
            return failed(other_status.error());
    auto found = find_op(name.c_str());
    if (!found)
        return failed(
            invalid_argument<
                "lazy frame op '{}': no op registered under this name">(name)
                .error());
    const dftu_op_desc* op = found->get();
    if (dftu_op_kind_of(op->sig) != DFTU_OP_KIND_FRAME ||
        DFTU_OP_SIG_ARG(op->sig, 0) != DFTU_TOK_FRAME)
        return failed(
            invalid_argument<"lazy frame op '{}': not a table -> table op">(
                name)
                .error());
    if (name == "dftu.frame.sort_by_multi_per_col" && others.empty()) {
        const auto& names = args.raw().args[1].list;
        const auto& flags = args.raw().args[2].i32list;
        const auto& last = args.raw().args[3].i32list;
        if (names.n > 0 && names.n == flags.n &&
            (last.n == 1 || last.n == names.n)) {
            dstd::Vector<dstd::String> by(names.items, names.items + names.n);
            dstd::Vector<bool> descending;
            for (std::int32_t i = 0; i < flags.n; ++i)
                descending.push_back(flags.items[i] != 0);
            dstd::Vector<bool> nulls_last;
            for (std::int32_t i = 0; i < last.n; ++i)
                nulls_last.push_back(last.items[i] != 0);
            return sort_by_multi(std::move(by), std::move(descending),
                                 std::move(nulls_last));
        }
    }
    if (const dftu_op_desc* lazy = native_twin(name, *op, others.size())) {
        dstd::Vector<dftu_lazyframe*> handles;
        handles.push_back(lazyframe_handle_wrap(LazyFrame(*this)));
        for (const LazyFrame& other : others)
            handles.push_back(lazyframe_handle_wrap(LazyFrame(other)));
        dstd::Vector<const dftu_lazyframe*> in(handles.begin(), handles.end());
        dftu_lazyframe* out = dftu_op_run_lazy(
            lazy, in.data(), static_cast<std::uint32_t>(in.size()),
            &args.raw());
        for (dftu_lazyframe* h : handles) dftu_lazyframe_free(h);
        if (out) {
            LazyFrame result = std::move(lazyframe_handle_unwrap(out));
            dftu_lazyframe_free(out);
            return result;
        }
    }
    auto owned = OwnedFrameOpArgs::make(*op, args, std::move(others));
    if (!owned) return failed(owned.error());
    return with_op(LazyOp{FrameOp{std::move(name),
                                  std::move(*found),
                                  std::move(*owned),
                                  std::move(out_names),
                                  {},
                                  output_schema().fields}});
}

// The type the composed window plan gives a transform of a column of type
// `in`: the running sum and product take the 64-bit type of the column's sign
// (a float keeps its width), the extremes, shift and fill keep the column's
// type, and a difference takes the column's difference type.
static TypeId native_out_type(GroupwiseOp kind, TypeId in) {
    switch (kind) {
        case GroupwiseOp::CumSum:
        case GroupwiseOp::CumProd:
            return running_type(in);
        case GroupwiseOp::Diff:
            return diff_type(in);
        default:
            return in;
    }
}

LazyFrame declare_appended_types(const LazyFrame& plan,
                                 dstd::Span<const DataType> appended) {
    const auto& ops = detail::PlanAccess::ops(plan);
    if (ops.empty()) return plan;
    const auto* f = std::get_if<FrameOp>(&ops.back()->node);
    if (!f || f->in_fields.size() + appended.size() != f->out_names.size())
        return plan;
    FrameOp typed = *f;
    typed.out_types.clear();
    for (std::size_t i = 0; i < f->in_fields.size(); ++i) {
        if (f->out_names[i] != f->in_fields[i].name) return plan;
        typed.out_types.push_back(f->in_fields[i].type);
    }
    typed.out_types.insert(typed.out_types.end(), appended.begin(),
                           appended.end());
    auto rebuilt = ops;
    rebuilt.back() = dstd::make_shared<LazyOp>(LazyOp{std::move(typed)});
    return detail::PlanAccess::with_error_of(
        detail::PlanAccess::make(detail::PlanAccess::source_ptr(plan),
                                 std::move(rebuilt),
                                 detail::PlanAccess::memory_budget(plan),
                                 detail::PlanAccess::index_decl(plan)),
        plan);
}

dstd::Optional<LazyFrame> native_group_transform(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys,
    GroupwiseOp kind, std::int64_t n, const Schema& typed) {
    switch (kind) {
        case GroupwiseOp::CumSum:
        case GroupwiseOp::CumMax:
        case GroupwiseOp::CumMin:
        case GroupwiseOp::CumProd:
        case GroupwiseOp::CumCount:
        case GroupwiseOp::Diff:
        case GroupwiseOp::FFill:
            break;
        case GroupwiseOp::Shift:
            if (n < 0 || n > NATIVE_SHIFT_MAX) return dstd::nullopt;
            break;
        default:
            return dstd::nullopt;
    }
    const Schema in = plan.output_schema();
    if (in.fields.empty() || typed.fields.empty()) return dstd::nullopt;
    for (const Field& f : in.fields)
        if (f.type.id == TypeId::Unknown || f.name == REST_COLUMN)
            return dstd::nullopt;
    for (const dstd::String& k : keys)
        if (!find_field(in, k)) return dstd::nullopt;
    dstd::Vector<dstd::String> out_names;
    dstd::Vector<DataType> out_types;
    for (const Field& f : typed.fields) {
        TypeId out = TypeId::Int64;
        if (kind != GroupwiseOp::CumCount) {
            NumClass cls = NumClass::Signed;
            const Field* src = find_field(in, f.name);
            if (!src || !num_class(src->type.id, cls)) return dstd::nullopt;
            out = native_out_type(kind, src->type.id);
        }
        out_names.push_back(f.name);
        out_types.push_back(scalar(out));
    }
    auto found = find_op(GROUP_TRANSFORM_OP);
    if (!found) return dstd::nullopt;
    const dftu_op_desc* op = found->get();
    dstd::Vector<const char*> key_ptrs;
    for (const dstd::String& k : keys) key_ptrs.push_back(k.c_str());
    OpArgs args;
    args.strlist(1, key_ptrs)
        .i32(2, static_cast<std::int32_t>(kind))
        .i64(3, n)
        .i32(4, 0)
        .i32(5, 1);
    auto owned = OwnedFrameOpArgs::make(*op, args, dstd::Vector<LazyFrame>{});
    if (!owned) return dstd::nullopt;
    auto ops = detail::PlanAccess::ops(plan);
    ops.push_back(dstd::make_shared<LazyOp>(LazyOp{
        FrameOp{GROUP_TRANSFORM_OP, std::move(*found), std::move(*owned),
                std::move(out_names), std::move(out_types), in.fields}}));
    return detail::PlanAccess::with_error_of(
        detail::PlanAccess::make(detail::PlanAccess::source_ptr(plan),
                                 std::move(ops),
                                 detail::PlanAccess::memory_budget(plan),
                                 detail::PlanAccess::index_decl(plan)),
        plan);
}

LazyFrame LazyFrame::compare_agg(LazyFrame variant, std::int64_t n_key) const {
    if (auto variant_status = variant.status(); !variant_status)
        return failed(variant_status.error());
    if (!plan_index(*this).empty() || !plan_index(variant).empty())
        return without_hidden_index_columns(*this).compare_agg(
            without_hidden_index_columns(variant), n_key);
    if (n_key < 1)
        return failed(invalid_argument<"compare_agg: n_key < 1">().error());
    const dstd::Vector<Field> lhs = output_schema().fields;
    const dstd::Vector<Field> rhs = variant.output_schema().fields;
    const auto nk = static_cast<std::size_t>(n_key);
    auto typed = [](dstd::Span<const Field> fs) {
        return !fs.empty() &&
               std::none_of(fs.begin(), fs.end(), [](const Field& f) {
                   return f.type.id == TypeId::Unknown;
               });
    };
    // A plan whose columns or types are only known after it runs cannot name
    // its delta columns here, so it is collected as the eager op does.
    if (!typed(lhs) || !typed(rhs)) {
        OpArgs args;
        args.i64(2, n_key);
        return frame_op("dftu.frame.compare_agg", args, {std::move(variant)});
    }
    auto composed = compose_compare_agg(*this, variant, lhs, rhs, nk);
    if (!composed) return failed(composed.error());
    // The rule of compare_agg drops the index, as the eager op does.
    auto bare = composed->with_index({});
    if (!bare) return failed(bare.error());
    return std::move(*bare);
}

LazyFrame LazyFrame::asof(LazyFrame other, dstd::String on,
                          dstd::Vector<dstd::String> by,
                          AsofDirection direction,
                          dstd::Optional<double> tolerance) const {
    if (auto other_status = other.status(); !other_status)
        return failed(other_status.error());
    auto composed =
        compose_asof(*this, std::move(other), on, by, direction, tolerance);
    if (!composed) return failed(composed.error());
    return std::move(*composed);
}

LazyFrame LazyFrame::interval(LazyFrame other, dstd::String point,
                              dstd::String lo, dstd::String hi,
                              dstd::Vector<dstd::String> by, bool outer) const {
    if (auto other_status = other.status(); !other_status)
        return failed(other_status.error());
    auto composed =
        compose_interval(*this, std::move(other), point, lo, hi, by, outer);
    if (!composed) return failed(composed.error());
    return std::move(*composed);
}

LazyFrame LazyFrame::concat(LazyFrame other) const {
    if (auto other_status = other.status(); !other_status)
        return failed(other_status.error());
    if (!index_same<dstd::String, dstd::String>(plan_index(*this),
                                                plan_index(other))) {
        // The index is dropped, so a label column the other side lacks goes
        // with it.
        const dstd::Vector<dstd::String> left_names = schema();
        const dstd::Vector<dstd::String> right_names = other.schema();
        const LazyFrame bare_left = without_index_columns(*this, right_names);
        const LazyFrame bare_right = without_index_columns(other, left_names);
        if (bare_left.schema().size() != left_names.size() ||
            bare_right.schema().size() != right_names.size())
            return bare_left.concat(bare_right);
    }
    const dstd::Vector<Field> lhs = output_schema().fields;
    const dstd::Vector<Field> rhs = other.output_schema().fields;
    if (lhs.size() != rhs.size())
        return failed(
            invalid_argument<"concat: column count differs ({} vs {})">(
                lhs.size(), rhs.size())
                .error());
    for (std::size_t i = 0; i < lhs.size(); ++i) {
        if (lhs[i].name != rhs[i].name)
            return failed(invalid_argument<"concat: column {} is '{}' vs '{}'">(
                              i, lhs[i].name, rhs[i].name)
                              .error());
        // String and LargeString concatenate (the eager kernel widens).
        const auto text = [](TypeId x) {
            return x == TypeId::String || x == TypeId::LargeString;
        };
        if (lhs[i].type.id != TypeId::Unknown &&
            rhs[i].type.id != TypeId::Unknown && lhs[i].type != rhs[i].type &&
            !(text(lhs[i].type.id) && text(rhs[i].type.id)))
            return failed(invalid_argument<"concat: column '{}' type differs">(
                              lhs[i].name)
                              .error());
    }
    return with_op(LazyOp{ConcatOp{std::move(other)}});
}

LazyFrame LazyFrame::pivot(dstd::String index, dstd::String on,
                           dstd::String values, dstd::String agg) const {
    const Schema in = output_schema();
    dstd::Vector<Field> fields;
    for (const dstd::String* name : {&index, &on, &values})
        if (const Field* f = find_field(in, *name)) fields.push_back(*f);
    if (fields.size() != 3) fields.clear();
    return with_op(
        LazyOp{PivotOp{std::move(index), std::move(on), std::move(values),
                       std::move(agg), std::move(fields)}});
}

LazyFrame LazyFrame::to_dummies(dstd::String column) const {
    return with_op(LazyOp{ToDummiesOp{std::move(column)}});
}

LazyFrame LazyFrame::describe() const {
    return without_index_columns(*this, {}).with_op(LazyOp{DescribeOp{}});
}

Schema LazyFrame::output_schema() const {
    Schema s = source_->schema();
    for (const auto& op : ops_) s = out_types(*op, std::move(s));
    return s;
}

bool LazyFrame::has_undeclared_columns() const { return can_carry_rest(*this); }

dstd::Vector<dstd::String> LazyFrame::schema() const {
    Schema s = output_schema();
    dstd::Vector<dstd::String> names;
    names.reserve(s.fields.size());
    for (const Field& f : s.fields) names.push_back(f.name);
    return names;
}

namespace {

// The scan request lowering hands `source` for `ops`, and which ops its filters
// came from. A leading Select is a pure source projection: pushdown_projections
// emits one with the filter col-refs already remapped into it, and a user's own
// leading select is one too. Push it into the scan so the source harvests only
// those columns; the source returns them in this exact order, so the
// now-identity Select and the remapped filters stay positionally aligned.
struct PlannedScan {
    ScanRequest req;
    // Ops before the filters that are folded into the scan.
    std::size_t first = 0;
    // The index in `ops` of each of req.filters.
    dstd::Vector<std::size_t> cand_pos;
};

PlannedScan plan_scan_request(
    dstd::Span<const dstd::SharedPtr<const LazyOp>> ops, std::uint64_t budget) {
    PlannedScan plan;
    ScanRequest& req = plan.req;
    if (!ops.empty())
        if (const auto* s = std::get_if<SelectOp>(&ops.front()->node);
            s && rest_rule(*ops.front(), {}) == RestRule::Omits) {
            req.projection = s->names;
            plan.first = 1;
        }

    // Candidate filters: the contiguous run right after the optional
    // projection. Their col-refs are positional against the scan's column set
    // (projection when present, else the source schema), which is exactly what
    // scan() resolves them against.
    req.memory_budget = budget;
    for (std::size_t i = plan.first; i < ops.size(); ++i) {
        const auto* f = std::get_if<FilterOp>(&ops[i]->node);
        if (!f) break;
        req.filters.push_back(f->pred);
        plan.cand_pos.push_back(i);
    }

    // A slice reachable from the scan through row-preserving ops bounds how
    // many rows the source need produce. Only when NOTHING removes rows on the
    // way: the source applies the request as a whole, and whether it honored a
    // filter is only known from the ScanResult it has not returned yet, so a
    // limit sent alongside an unapplied filter would truncate the source before
    // the engine ever filters. req.filters being empty is what rules that out.
    // The Slice op still runs below - limit is a hint, and a source may return
    // more rows than asked (or ignore it entirely).
    if (req.filters.empty()) {
        for (std::size_t i = plan.first; i < ops.size(); ++i) {
            const auto& n = ops[i]->node;
            if (const auto* s = std::get_if<SliceOp>(&n)) {
                // offset + len is how many rows must be produced to satisfy
                // the window. Signed overflow is UB, so leave the limit unset
                // when the sum would not fit; unset just means the source
                // produces everything, which is what a window that large
                // wanted anyway.
                if (s->offset >= 0 && s->len >= 0 &&
                    s->offset <=
                        std::numeric_limits<std::int64_t>::max() - s->len)
                    req.limit = s->offset + s->len;
                break;
            }
            // Row-count- and order-preserving ops keep a source prefix a valid
            // prefix of this op's output; anything else (filter, sort, group,
            // explode, unique, sample, take, reverse) does not.
            if (!std::holds_alternative<SelectOp>(n) &&
                !std::holds_alternative<WithColumnOp>(n) &&
                !std::holds_alternative<RenameOp>(n) &&
                !std::holds_alternative<FillNullOp>(n) &&
                !std::holds_alternative<FillNanOp>(n) &&
                !std::holds_alternative<WithRowIndexOp>(n))
                break;
        }
    }
    return plan;
}

// `explain()` of the plan `plan`: the scan, what the source says about it, and
// each op with what a plugin node says about it.
dstd::String plan_text(const PlanParts& plan, std::uint64_t memory_budget) {
    dstd::String s = dstd::fmt<"scan [{}]">(join_names(plan.source->names()));
    const PlannedScan scan = plan_scan_request(
        plan.ops, memory::resolve_spill_budget(memory_budget));
    const SourceExplain said = plan.source->explain(scan.req);
    if (const dstd::String line = explain_line(said.label, said.lines);
        !line.empty())
        s += dstd::fmt<"\n{}">(line);
    for (const auto& op : plan.ops) {
        s += dstd::fmt<"\n{}">(describe_op(*op));
        if (const auto* node = std::get_if<NodeOp>(&op->node);
            node && node->impl) {
            const dstd::Vector<ExplainLine> lines =
                node->impl->explain(node->args);
            if (const dstd::String line =
                    explain_line(dstd::fmt<"node '{}'">(node->name), lines);
                !line.empty())
                s += dstd::fmt<"\n{}">(line);
        }
    }
    return s;
}

}  // namespace

dstd::String LazyFrame::explain() const {
    return plan_text(optimize_parts(source_, ops_), memory_budget_);
}

LazyFrame LazyFrame::memory_budget(std::uint64_t bytes) const {
    return LazyFrame(source_, ops_, bytes, error_, index_);
}

LazyFrame LazyFrame::auto_spill() const {
    // Same policy as the default (0) and as View: ~1/3 of available
    // memory.
    return LazyFrame(source_, ops_, memory::resolve_spill_budget(0), error_,
                     index_);
}

dstd::Result<void> LazyFrame::status() const {
    if (error_) return *error_;
    return {};
}

dstd::Vector<dstd::String> LazyFrame::index_names() const {
    return plan_index(*this);
}

dstd::Result<LazyFrame> LazyFrame::with_index(
    dstd::Vector<dstd::String> names) const {
    const Schema schema = output_schema();
    const bool complete = !has_undeclared_columns();
    for (std::size_t i = 0; i < names.size(); ++i) {
        const Field* field = find_field(schema, names[i]);
        if (!field && complete)
            return not_found<"with_index: no column named {}">(names[i]);
        for (std::size_t j = 0; j < i; ++j)
            if (names[j] == names[i])
                return invalid_argument<"with_index: column {} repeats">(
                    names[i]);
        if (field && (field->type.id == TypeId::List ||
                      field->type.id == TypeId::Struct))
            return invalid_argument<
                "with_index: column {} has type {}, which has no hash and "
                "equality">(names[i], type_name(field->type.id));
    }
    auto decl = dstd::make_shared<const detail::IndexDecl>(
        detail::IndexDecl{std::move(names), ops_.size()});
    return LazyFrame(source_, ops_, memory_budget_, error_, std::move(decl));
}

LazyFrame LazyFrame::failed(dstd::Error error) const {
    if (error_) return *this;
    return LazyFrame(source_, ops_, memory_budget_,
                     dstd::make_shared<const dstd::Error>(std::move(error)),
                     index_);
}

LazyFrame LazyFrame::with_error_of(const LazyFrame& other) const {
    if (error_ || !other.error_) return *this;
    return LazyFrame(source_, ops_, memory_budget_, other.error_, index_);
}

LazyFrame LazyFrame::op(dstd::String name, OpArgs args) const {
    dstd::SharedPtr<NodeImpl> impl = find_node(name);
    if (!impl)
        return failed(
            invalid_argument<
                "lazy op '{}': no node registered under this name">(name)
                .error());
    return with_op(LazyOp{NodeOp{std::move(name), std::move(impl), args}});
}

dstd::Result<DataFrame> morsel_to_frame(
    Morsel&& m, NameCache& cache, dstd::Span<const dstd::String> static_names,
    const dstd::Optional<dstd::Vector<dstd::String>>& out_names) {
    return frame_from_morsel(std::move(m), cache, static_names, out_names);
}

namespace {

// The pull chain a streaming terminal drives: the source cursor with every
// op the source did not apply stacked on it, plus the schema at its output.
struct CursorChain {
    // The query run's Results pool, when the chain is a run. Declared first so
    // it closes after every cursor.
    memory::PoolHandle pool;
    // The run's budget bound on idle heap memory, for as long as the chain
    // runs.
    dstd::Optional<memory::JobBudgetScope> idle_budget;
    // Declared before the cursor so it outlives the cursor built over it.
    dstd::SharedPtr<const Source> source;
    dstd::UniquePtr<Cursor> cursor;
    dstd::Vector<dstd::String> schema;
};

// A cursor a source handed out, which may end with an error from next(),
// narrow() or reclaim(): each task is awaited through coro::settle, so an
// error becomes an error result (or nothing done, for the advisory calls) and a
// stop ends the caller as stopped.
class GuardCursor final : public Cursor {
   public:
    explicit GuardCursor(dstd::UniquePtr<Cursor> in) : in_(std::move(in)) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto task = in_->next(max_rows);
        auto settled = co_await coro::settle(std::move(task));
        if (settled.stopped) co_await coro::stop_here();
        if (settled.error) co_return std::move(*settled.error);
        co_return std::move(*settled.value);
    }

    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        return in_->try_next(max_rows, out);
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return in_->out_names();
    }

    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        auto task = in_->narrow(predicate);
        auto settled = co_await coro::settle(std::move(task));
        if (settled.stopped) co_await coro::stop_here();
        if (settled.error)
            DFTRACER_UTILS_LOG_WARN("source narrow failed: {}",
                                    settled.error->c_str());
        co_return settled.value.has_value() && *settled.value;
    }

    std::uint64_t resident_bytes() const override {
        return in_->resident_bytes();
    }

    coro::CoroTask<std::uint64_t> reclaim(std::uint64_t want) override {
        auto task = in_->reclaim(want);
        auto settled = co_await coro::settle(std::move(task));
        if (settled.stopped) co_await coro::stop_here();
        if (settled.error)
            DFTRACER_UTILS_LOG_WARN("source reclaim failed: {}",
                                    settled.error->c_str());
        co_return settled.value.has_value() ? *settled.value : 0;
    }

   private:
    dstd::UniquePtr<Cursor> in_;
};

// What an EXPLAIN ANALYZE run measured at one stage of the chain.
struct StageStats {
    dstd::String label;
    std::atomic<std::uint64_t> rows{0};
    std::atomic<std::uint64_t> ns{0};
};

// What an EXPLAIN ANALYZE run measured: each stage of the chain, from the scan
// up, and the votes the source gave the filters it was offered.
struct AnalyzeRun {
    dstd::SharedPtr<RunCounters> counters = dstd::make_shared<RunCounters>();
    dstd::Vector<dstd::UniquePtr<StageStats>> stages;
    dstd::Vector<Pushed> votes;

    StageStats* add_stage(dstd::String label) {
        stages.push_back(dstd::make_unique<StageStats>());
        stages.back()->label = std::move(label);
        return stages.back().get();
    }
};

// Counts the rows a stage hands on and the time spent in its next(), inputs
// included. Only an EXPLAIN ANALYZE chain has it.
class StatsCursor final : public Cursor {
   public:
    StatsCursor(dstd::UniquePtr<Cursor> in, StageStats* stats)
        : in_(std::move(in)), stats_(stats) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        const std::uint64_t start = dstd::steady_now_ns();
        auto task = in_->next(max_rows);
        MorselResult out = co_await std::move(task);
        note(start, out);
        co_return std::move(out);
    }

    bool try_next(std::int64_t max_rows, MorselResult& out) override {
        const std::uint64_t start = dstd::steady_now_ns();
        if (!in_->try_next(max_rows, out)) return false;
        note(start, out);
        return true;
    }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return in_->out_names();
    }

    coro::CoroTask<bool> narrow(const Expr& predicate) override {
        auto task = in_->narrow(predicate);
        co_return co_await std::move(task);
    }

    std::uint64_t resident_bytes() const override {
        return in_->resident_bytes();
    }

    coro::CoroTask<std::uint64_t> reclaim(std::uint64_t want) override {
        auto task = in_->reclaim(want);
        co_return co_await std::move(task);
    }

   private:
    void note(std::uint64_t start, const MorselResult& out) {
        stats_->ns.fetch_add(dstd::steady_now_ns() - start,
                             std::memory_order_relaxed);
        if (out && *out)
            stats_->rows.fetch_add(static_cast<std::uint64_t>((*out)->rows),
                                   std::memory_order_relaxed);
    }

    dstd::UniquePtr<Cursor> in_;
    StageStats* stats_;
};

// Lower `ops` onto `source`: push a leading projection and the contiguous run
// of filters after it into the scan, then stack every op the source did not
// apply exactly. This is the plan's lowering (b); the driver below runs it.
dstd::Result<CursorChain> lower_cursor_chain(
    dstd::SharedPtr<const Source> source_ptr,
    dstd::Span<const dstd::SharedPtr<const LazyOp>> ops, std::uint64_t budget,
    const dstd::SharedPtr<RunCounters>& counters, AnalyzeRun* analyze = nullptr,
    bool whole = false) {
    const Source& source = *source_ptr;
    const dstd::Vector<dstd::String> names = source.names();

    PlannedScan planned = plan_scan_request(ops, budget);
    ScanRequest& req = planned.req;
    req.counters = counters;
    req.whole = whole && ops.empty();
    const dstd::Vector<dstd::String> projection = req.projection;
    const dstd::Vector<std::size_t>& cand_pos = planned.cand_pos;

    auto planned_scan = source.plan(req);
    if (!planned_scan) return planned_scan.error();
    req.plan = std::move(*planned_scan);

    auto scanned = source.scan(req);
    if (!scanned) return scanned.error();
    ScanResult r = std::move(*scanned);

    // Drop every candidate the source applied exactly; the engine re-applies
    // No/Inexact (and any filter deeper in the plan).
    dstd::Vector<bool> drop(ops.size(), false);
    for (std::size_t k = 0; k < cand_pos.size() && k < r.filters.size(); ++k)
        if (r.filters[k] == Pushed::Exact) drop[cand_pos[k]] = true;

    CursorChain chain;
    chain.source = std::move(source_ptr);
    chain.cursor = dstd::make_unique<GuardCursor>(std::move(r.cursor));
    if (analyze) {
        analyze->votes = r.filters;
        chain.cursor = dstd::make_unique<StatsCursor>(
            std::move(chain.cursor), analyze->add_stage("scan"));
    }
    chain.schema = projection.empty() ? names : projection;
    if (!chain.schema.empty() &&
        std::find(drop.begin(), drop.end(), false) != drop.end()) {
        const Schema declared = source.schema();
        dstd::Vector<Field> fields;
        fields.reserve(chain.schema.size());
        for (const dstd::String& name : chain.schema) {
            const Field* f = find_field(declared, name);
            fields.push_back(f ? *f
                               : Field{name, scalar(TypeId::Unknown), true});
        }
        const bool rest = projection.empty() && source.undeclared_columns();
        chain.cursor = dstd::make_unique<AlignCursor>(std::move(chain.cursor),
                                                      std::move(fields), rest);
        if (rest) chain.schema.emplace_back(REST_COLUMN);
    }
    for (std::size_t i = 0; i < ops.size(); ++i) {
        if (drop[i]) continue;
        const bool own_rest = has_rest(chain.schema);
        if (!chain.schema.empty() && !own_rest && rest_partner(*ops[i])) {
            dstd::Vector<Field> fields;
            for (const dstd::String& name : chain.schema)
                fields.push_back(Field{name, scalar(TypeId::Unknown), true});
            chain.cursor = dstd::make_unique<AlignCursor>(
                std::move(chain.cursor), std::move(fields), true);
            chain.schema.emplace_back(REST_COLUMN);
        }
        const bool rest = has_rest(chain.schema);
        const RestRule rule =
            rest ? rest_rule(*ops[i], chain.schema) : RestRule::Moves;
        const auto* group = std::get_if<GroupByOp>(&ops[i]->node);
        if (rule == RestRule::Omits && !(group && !group->dyn.empty())) {
            dstd::Vector<int> idx(chain.schema.size() - 1);
            std::iota(idx.begin(), idx.end(), 0);
            chain.cursor = dstd::make_unique<SelectCursor>(
                std::move(chain.cursor), std::move(idx));
            chain.schema.pop_back();
        }
        auto made = make_cursor(*ops[i], std::move(chain.cursor), chain.schema,
                                budget, own_rest, counters);
        if (!made) return made.error();
        chain.cursor = std::move(*made);
        if (analyze)
            chain.cursor = dstd::make_unique<StatsCursor>(
                std::move(chain.cursor),
                analyze->add_stage(describe_op(*ops[i])));
        chain.schema = has_rest(chain.schema)
                           ? rest_out_schema(*ops[i], chain.schema)
                           : out_schema(*ops[i], std::move(chain.schema));
    }
    return chain;
}

// Whether a frame op names and types every output column.
bool frame_op_declares_output(const FrameOp& f) {
    if (f.out_names.empty() || f.out_types.size() != f.out_names.size())
        return false;
    return std::none_of(
        f.out_types.begin(), f.out_types.end(),
        [](const DataType& t) { return t.id == TypeId::Unknown; });
}

// A frame of no rows with the columns of the plan's output schema, or none when
// the schema cannot vouch for every one: the source may return columns beyond
// it, an op computes columns it does not type (a frame op that does not declare
// them, a plugin node), or a column has no type that can be rebuilt.
dstd::Optional<DataFrame> empty_result_frame(const LazyFrame& lf) {
    if (lf.has_undeclared_columns()) return dstd::nullopt;
    for (const auto& op : detail::PlanAccess::ops(lf)) {
        if (std::holds_alternative<NodeOp>(op->node)) return dstd::nullopt;
        if (const auto* f = std::get_if<FrameOp>(&op->node);
            f && !frame_op_declares_output(*f))
            return dstd::nullopt;
    }
    const Schema schema = lf.output_schema();
    if (schema.fields.empty()) return dstd::nullopt;
    DataFrame frame;
    for (const Field& field : schema.fields) {
        if (field.name == REST_COLUMN || field.type.id == TypeId::Unknown)
            return dstd::nullopt;
        dstd::Result<Series> column =
            null_column_of(field, 0, "collect", "the plan produced no rows");
        if (!column) return dstd::nullopt;
        frame.names.push_back(dstd::SharedString(field.name));
        frame.columns.push_back(std::move(*column));
    }
    return frame;
}

// The pull driver: demand up, data down, one morsel at a time. A stage that
// must wait co_awaits inside next(), so the worker is never parked. Abandoning
// this generator drops the chain, and dropping the source cursor is the scan
// early-out (~StreamViewCursor stops and wakes the producer).
coro::AsyncGenerator<dstd::Result<DataFrame>> drive_cursor_chain(
    CursorChain chain, std::int64_t rows, dstd::Optional<LazyFrame> empty) {
    NameCache cache;
    bool any = false;
    for (;;) {
        auto task = chain.cursor->next(rows);
        auto m = co_await std::move(task);
        if (!m) {
            co_yield dstd::Result<DataFrame>(m.error());
            break;
        }
        if (!*m) break;
        auto out = frame_from_morsel(std::move(**m), cache, chain.schema,
                                     chain.cursor->out_names());
        const bool failed = !out;
        any = true;
        co_yield std::move(out);
        if (failed) break;
    }
    if (any || !empty) co_return;
    // No morsel came, so no frame names the columns: the plan's schema does.
    if (auto typed = empty_result_frame(*empty))
        co_yield dstd::Result<DataFrame>(std::move(*typed));
}

}  // namespace

namespace {

coro::AsyncGenerator<dstd::Result<DataFrame>> stream_plan(
    PlanParts plan, std::uint64_t memory_budget, std::int64_t batch_size,
    const dstd::SharedPtr<RunCounters>& counters,
    dstd::Optional<LazyFrame> empty = dstd::nullopt, bool whole = false) {
    // 0 resolves to auto (~1/3 RAM), same policy as View.
    const std::uint64_t budget = memory::resolve_spill_budget(memory_budget);
    const std::int64_t eff_rows =
        batch_size > 0 ? batch_size : DEFAULT_BATCH_SIZE;

    // The run's pool is the scope while the chain is built and of every
    // coroutine the driver makes. It has no limit, as the plan's budget stays
    // with the fraction triggers and the governor answers to the process
    // budget.
    memory::PoolHandle pool = memory::detail::Manager::get().root().child(
        "query", memory::PoolKind::Results);
    memory::detail::Scope scope{pool ? *pool : memory::detail::current_pool()};
    auto lowered = lower_cursor_chain(std::move(plan.source), plan.ops, budget,
                                      counters, nullptr, whole);
    if (!lowered) return failed_stream(lowered.error());
    CursorChain chain = std::move(*lowered);
    chain.pool = std::move(pool);
    chain.idle_budget.emplace(budget);
    // Returned, not re-yielded through: an extra coroutine layer around a
    // parallel drain has miscompiled frames before (project_coro_threadlocal_
    // parser_pitfall), and it would delay the chain's destruction past the
    // consumer's last pull, which is the scan early-out.
    return drive_cursor_chain(std::move(chain), eff_rows, std::move(empty));
}

}  // namespace

namespace {

// Pulls `chain` to its end and drops the rows, so each stage's counts and
// times are the ones of a real run. The cursors are gone when it returns, and
// with them every cursor of the plugins, so the counters are complete.
coro::CoroTask<dstd::Result<void>> drain_analyzed(CursorChain chain,
                                                  std::int64_t rows) {
    dstd::Optional<dstd::Error> failed;
    for (;;) {
        auto task = chain.cursor->next(rows);
        auto m = co_await std::move(task);
        if (!m) {
            failed = m.error();
            break;
        }
        if (!*m) break;
    }
    chain.cursor.reset();
    if (failed) co_return *failed;
    co_return dstd::Result<void>{};
}

// The chain of `plan`, measuring into `run`, under the pool of the run.
dstd::Result<CursorChain> open_analyzed(PlanParts plan,
                                        std::uint64_t memory_budget,
                                        AnalyzeRun& run) {
    const std::uint64_t budget = memory::resolve_spill_budget(memory_budget);
    memory::PoolHandle pool = memory::detail::Manager::get().root().child(
        "query", memory::PoolKind::Results);
    memory::detail::Scope scope{pool ? *pool : memory::detail::current_pool()};
    auto lowered = lower_cursor_chain(std::move(plan.source), plan.ops, budget,
                                      run.counters, &run);
    if (!lowered) return lowered.error();
    CursorChain chain = std::move(*lowered);
    chain.pool = std::move(pool);
    return chain;
}

dstd::String format_millis(std::uint64_t ns) {
    return dstd::fmt<"{}.{}">(ns / 1000000, (ns / 100000) % 10);
}

}  // namespace

coro::CoroTask<dstd::Result<dstd::String>> LazyFrame::explain_analyze(
    std::int64_t batch_size) const {
    if (error_) co_return *error_;
    PlanParts plan = optimize_parts(source_, ops_);
    dstd::String text = plan_text(plan, memory_budget_);
    AnalyzeRun run;
    auto chain = open_analyzed(std::move(plan), memory_budget_, run);
    if (!chain) co_return chain.error();
    auto draining = drain_analyzed(
        std::move(*chain), batch_size > 0 ? batch_size : DEFAULT_BATCH_SIZE);
    auto ran = co_await std::move(draining);
    if (!ran) co_return ran.error();

    const char* const vote_name[] = {"no", "inexact", "exact"};
    text += "\nanalyze:";
    for (std::size_t i = 0; i < run.votes.size(); ++i)
        text += dstd::fmt<"\n  pushed filter {}: {}">(
            i, vote_name[static_cast<std::size_t>(run.votes[i])]);
    std::uint64_t rows_in = 0;
    for (std::size_t i = 0; i < run.stages.size(); ++i) {
        const StageStats& st = *run.stages[i];
        const std::uint64_t rows_out = st.rows.load(std::memory_order_relaxed);
        text +=
            i == 0
                ? dstd::fmt<"\n  {}: rows out {}, time (incl. inputs) {} ms">(
                      st.label, rows_out,
                      format_millis(st.ns.load(std::memory_order_relaxed)))
                : dstd::fmt<
                      "\n  {}: rows in {}, rows out {}, time (incl. inputs) {} "
                      "ms">(
                      st.label, rows_in, rows_out,
                      format_millis(st.ns.load(std::memory_order_relaxed)));
        rows_in = rows_out;
    }
    for (const CounterTotal& c : run.counters->totals())
        text += dstd::fmt<"\n  counter {}.{}: {}">(c.owner, c.name, c.value);
    co_return text;
}

coro::AsyncGenerator<dstd::Result<DataFrame>> LazyFrame::stream(
    std::int64_t batch_size) const {
    if (error_) return failed_stream(*error_);
    return stream_plan(optimize_parts(source_, ops_), memory_budget_,
                       batch_size, run_counters_);
}

namespace {

dstd::Result<CursorChain> open_chain(const LazyFrame& lf) {
    PlanParts plan = optimize_parts(detail::PlanAccess::source_ptr(lf),
                                    detail::PlanAccess::ops(lf));
    return lower_cursor_chain(
        std::move(plan.source), plan.ops,
        memory::resolve_spill_budget(detail::PlanAccess::memory_budget(lf)),
        detail::PlanAccess::run_counters(lf));
}

CursorResult without_rest_column(CursorChain chain) {
    if (!has_rest(chain.schema)) return std::move(chain.cursor);
    dstd::Vector<int> idx(chain.schema.size() - 1);
    std::iota(idx.begin(), idx.end(), 0);
    return dstd::make_unique<SelectCursor>(std::move(chain.cursor),
                                           std::move(idx));
}

CursorResult concat_side(const LazyFrame& other, bool rest) {
    auto opened = open_chain(other);
    if (!opened) return opened.error();
    CursorChain chain = std::move(*opened);
    if (!rest) return without_rest_column(std::move(chain));
    if (has_rest(chain.schema)) return std::move(chain.cursor);
    return dstd::make_unique<AlignCursor>(std::move(chain.cursor),
                                          other.output_schema().fields, true);
}

}  // namespace

dstd::Result<dstd::UniquePtr<Cursor>> LazyFrame::open_cursor() const {
    if (error_) return *error_;
    auto opened = open_chain(*this);
    if (!opened) return opened.error();
    return without_rest_column(std::move(*opened));
}

namespace {

DataFrame share_frame(const DataFrame& f) {
    DataFrame out;
    out.names = f.names;
    out.columns.reserve(f.columns.size());
    for (const Series& c : f.columns) out.columns.push_back(c.share());
    return out;
}

// Whether a join can give more bytes than its left side: only a semi or an
// anti join keeps a subset of the left rows and nothing else.
bool join_grows_bytes(JoinHow how) {
    return how != JoinHow::Semi && how != JoinHow::Anti;
}

// Whether an op can make more rows or bytes than it reads. A plan with one runs
// through the streaming path, where its output follows the budget.
bool may_expand(const LazyOp& op) {
    // A group transform, a window and a column op keep the input rows and add
    // columns of them.
    if (const auto* f = std::get_if<FrameOp>(&op.node))
        return f->name != GROUP_TRANSFORM_OP && f->name != WINDOW_OP &&
               f->name != COLUMN_OP;
    // Overlapping windows put a row in up to period / every of them.
    if (const auto* g = std::get_if<GroupByDynamicOp>(&op.node))
        return g->period > g->every;
    // A key join of two resident frames runs as eager does, one probe of the
    // whole frame; any other join streams, its build side under the budget,
    // and so does one whose right plan can grow, a join there that is not a
    // semi or anti join included (a key join can match many rows to many).
    if (const auto* j = std::get_if<JoinOp>(&op.node)) {
        const auto& right = detail::PlanAccess::ops(j->other);
        return !resident_join(*j) ||
               std::any_of(right.begin(), right.end(), [](const auto& o) {
                   const auto* r = std::get_if<JoinOp>(&o->node);
                   return (r && join_grows_bytes(r->how)) || may_expand(*o);
               });
    }
    return std::holds_alternative<ExplodeOp>(op.node) ||
           std::holds_alternative<UnnestOp>(op.node) ||
           std::holds_alternative<UnpivotOp>(op.node) ||
           std::holds_alternative<PivotOp>(op.node) ||
           std::holds_alternative<ToDummiesOp>(op.node) ||
           std::holds_alternative<ConcatOp>(op.node) ||
           std::holds_alternative<TakeOp>(op.node) ||
           std::holds_alternative<NodeOp>(op.node);
}

// The bytes of the columns of `f` the plan reads: those of a leading pure
// projection (see plan_scan_request), else every column.
std::uint64_t source_bytes(
    const DataFrame& f, dstd::Span<const dstd::SharedPtr<const LazyOp>> ops) {
    if (!ops.empty())
        if (const auto* s = std::get_if<SelectOp>(&ops.front()->node);
            s && rest_rule(*ops.front(), {}) == RestRule::Omits) {
            dstd::Vector<Series> read;
            read.reserve(s->names.size());
            for (const dstd::String& name : s->names) {
                const int c = col_index(f.names, name);
                if (c < 0) return spill::columns_bytes(f.columns);
                read.push_back(f.columns[static_cast<std::size_t>(c)].share());
            }
            return spill::columns_bytes(read);
        }
    return spill::columns_bytes(f.columns);
}

// The bytes the whole-frame run holds: what it reads of `f` plus what each
// resident join reads of its right frame.
std::uint64_t read_bytes(const DataFrame& f,
                         dstd::Span<const dstd::SharedPtr<const LazyOp>> ops) {
    std::uint64_t bytes = source_bytes(f, ops);
    for (const auto& op : ops) {
        const auto* j = std::get_if<JoinOp>(&op->node);
        if (!j || !resident_join(*j)) continue;
        const dstd::SharedPtr<const Source>& src =
            detail::PlanAccess::source_ptr(j->other);
        if (const DataFrame* right = src ? src->as_frame() : nullptr)
            bytes += read_bytes(*right, detail::PlanAccess::ops(j->other));
    }
    return bytes;
}

std::atomic<std::uint64_t> group_by_streams_{0};

coro::CoroTask<dstd::Result<DataFrame>> collect_plan(
    PlanParts plan, std::uint64_t memory_budget, std::int64_t batch_size,
    dstd::SharedPtr<RunCounters> counters, dstd::Optional<LazyFrame> empty) {
    const bool ends_in_group =
        !plan.ops.empty() &&
        (std::holds_alternative<GroupByOp>(plan.ops.back()->node) ||
         std::holds_alternative<GroupByDynamicOp>(plan.ops.back()->node));
    // A resident source runs whole-column, matching eager, unless an op can
    // make more than it reads or the frame is past half the automatic budget
    // (a sort or a group-by holds about its input again). An explicit
    // batch_size or memory_budget asks to stream/spill instead.
    if (batch_size <= 0 && memory_budget == 0 &&
        std::none_of(plan.ops.begin(), plan.ops.end(),
                     [](const auto& op) { return may_expand(*op); })) {
        if (const DataFrame* f = plan.source->as_frame();
            f && read_bytes(*f, plan.ops) <=
                     memory::resolve_spill_budget(0) / share::SPILL_STATE) {
            // A plan that ends in a group by and is out of memory as one
            // whole frame streams instead. Any other plan's result is as large
            // as what it streams, so it keeps the error. The stream's budget is
            // a share of the room left under the hard cap, which the automatic
            // one ignores.
            const bool spills = ends_in_group;
            auto running = detail::PlanAccess::run_in_memory(
                share_frame(*f), spills ? plan.ops : std::move(plan.ops));
            auto out = co_await std::move(running);
            if (out || !spills ||
                out.error().condition() != dstd::Condition::OutOfMemory)
                co_return out;
            if (const std::size_t cap = memory::config().hard_cap; cap != 0) {
                // Live bytes, not the pages the failed run left cached.
                const std::size_t used =
                    memory::detail::Manager::get().stats().live;
                memory_budget = std::max<std::uint64_t>(
                    1, used < cap ? (cap - used) / 4 : 0);
            }
        }
    }
    if (ends_in_group)
        group_by_streams_.fetch_add(1, std::memory_order_relaxed);
    const std::uint64_t budget = memory::resolve_spill_budget(memory_budget);
    const memory::JobBudgetScope idle_budget(budget);
    const bool whole = batch_size <= 0;
    auto draining =
        drain_stream(stream_plan(std::move(plan), memory_budget, batch_size,
                                 counters, std::move(empty), whole),
                     budget);
    co_return co_await std::move(draining);
}

}  // namespace

namespace {

// A plan optimized at every level: its own source and ops, and each child
// plan (a join's or concat's other side, a frame op's frame operands) keyed
// by the op that holds it.
struct PlannedTree {
    PlanParts parts;
    std::uint64_t memory_budget = 0;
    dstd::Vector<dstd::Pair<std::size_t, dstd::Vector<PlannedTree>>> children;
};

PlannedTree plan_tree(const LazyFrame& lf) {
    using detail::PlanAccess;
    PlannedTree t{
        optimize_parts(PlanAccess::source_ptr(lf), PlanAccess::ops(lf)),
        PlanAccess::memory_budget(lf),
        {}};
    for (std::size_t i = 0; i < t.parts.ops.size(); ++i) {
        const LazyOp& op = *t.parts.ops[i];
        dstd::Vector<PlannedTree> kids;
        if (const auto* j = std::get_if<JoinOp>(&op.node)) {
            kids.push_back(plan_tree(j->other));
        } else if (const auto* c = std::get_if<ConcatOp>(&op.node)) {
            kids.push_back(plan_tree(c->other));
        } else if (const auto* f = std::get_if<FrameOp>(&op.node)) {
            if (f->args)
                for (const LazyFrame& child : f->args->frames())
                    kids.push_back(plan_tree(child));
        }
        if (!kids.empty()) t.children.emplace_back(i, std::move(kids));
    }
    return t;
}

void tree_leaves(PlannedTree& t, dstd::Vector<PlannedTree*>& out) {
    out.push_back(&t);
    for (auto& [idx, kids] : t.children)
        for (PlannedTree& k : kids) tree_leaves(k, out);
}

// A source over one cursor a batch already opened; scanned exactly once.
class OpenedSource final : public Source {
   public:
    OpenedSource(Schema schema, dstd::UniquePtr<Cursor> cursor, bool undeclared)
        : schema_(std::move(schema)),
          cursor_(std::move(cursor)),
          undeclared_(undeclared) {}

    Schema schema() const override { return schema_; }
    bool undeclared_columns() const override { return undeclared_; }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        const dstd::Vector<dstd::String> all = names();
        dstd::Vector<int> pick;
        if (!req.projection.empty() && req.projection != all) {
            for (const dstd::String& n : req.projection) {
                const auto it = std::find(all.begin(), all.end(), n);
                if (it == all.end())
                    dstd::fatal(
                        "a batch-opened source cannot project a column it "
                        "does not declare");
                pick.push_back(static_cast<int>(it - all.begin()));
            }
        }
        std::lock_guard<std::mutex> lock(mu_);
        if (!cursor_) dstd::fatal("a batch-opened source was scanned twice");
        ScanResult r;
        r.filters.assign(req.filters.size(), Pushed::No);
        r.cursor = std::move(cursor_);
        if (!pick.empty()) {
            r.cursor = dstd::make_unique<AlignCursor>(std::move(r.cursor),
                                                      schema_.fields, false);
            r.cursor = dstd::make_unique<SelectCursor>(std::move(r.cursor),
                                                       std::move(pick));
        }
        return r;
    }

   private:
    Schema schema_;
    mutable std::mutex mu_;
    mutable dstd::UniquePtr<Cursor> cursor_;
    bool undeclared_;
};

// A frame a source with undeclared columns collected for a batch: the
// source's schema, and morsels named by the frame's columns, so the columns
// past that schema reach the plan as they would from the source's own scan.
class CollectedSource final : public Source {
   public:
    CollectedSource(Schema schema, DataFrame frame)
        : schema_(std::move(schema)),
          frame_(dstd::make_shared<const DataFrame>(std::move(frame))) {
        for (const dstd::SharedString& n : frame_->names)
            ids_.push_back(intern_->get_or_insert(n.view()));
    }

    Schema schema() const override { return schema_; }
    bool undeclared_columns() const override { return true; }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.filters.assign(req.filters.size(), Pushed::No);
        r.cursor = dstd::make_unique<Named>(
            dstd::make_unique<InMemoryCursor>(frame_), ids_, intern_);
        return r;
    }

   private:
    class Named final : public Cursor {
       public:
        Named(dstd::UniquePtr<Cursor> in, dstd::Vector<std::uint32_t> ids,
              dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern)
            : in_(std::move(in)),
              ids_(std::move(ids)),
              intern_(std::move(intern)) {}

        coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (m) {
                m->dyn_state().name_ids = ids_;
                m->dyn->intern = intern_;
            }
            co_return MorselResult(std::move(m));
        }

       private:
        dstd::UniquePtr<Cursor> in_;
        dstd::Vector<std::uint32_t> ids_;
        dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern_;
    };

    Schema schema_;
    dstd::SharedPtr<const DataFrame> frame_;
    dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern_ =
        dstd::make_shared<dftracer::utils::dstd::StringIntern>();
    dstd::Vector<std::uint32_t> ids_;
};

// The tree's own parts with every child op pointing at its rebuilt child.
PlanParts finish_tree(PlannedTree t) {
    for (auto& [idx, kids] : t.children) {
        dstd::Vector<LazyFrame> rebuilt;
        rebuilt.reserve(kids.size());
        for (PlannedTree& k : kids) {
            const std::uint64_t budget = k.memory_budget;
            PlanParts p = finish_tree(std::move(k));
            rebuilt.push_back(detail::PlanAccess::make(
                std::move(p.source), std::move(p.ops), budget));
        }
        const LazyOp& op = *t.parts.ops[idx];
        if (const auto* j = std::get_if<JoinOp>(&op.node)) {
            JoinOp next = *j;
            next.other = std::move(rebuilt.front());
            t.parts.ops[idx] =
                dstd::make_shared<LazyOp>(LazyOp{std::move(next)});
        } else if (const auto* c = std::get_if<ConcatOp>(&op.node)) {
            ConcatOp next = *c;
            next.other = std::move(rebuilt.front());
            t.parts.ops[idx] =
                dstd::make_shared<LazyOp>(LazyOp{std::move(next)});
        } else if (const auto* f = std::get_if<FrameOp>(&op.node)) {
            FrameOp next = *f;
            next.args = f->args->with_frames(std::move(rebuilt));
            t.parts.ops[idx] =
                dstd::make_shared<LazyOp>(LazyOp{std::move(next)});
        }
    }
    return std::move(t.parts);
}

// Leaves whose sources share a batch key (within one source type) read their
// data once. The top-level plans (`roots`) of a group that can stream stream
// through Source::open_batch() when the source supports it, so the caller must
// then drain those roots concurrently; the rest of the group reads through
// Source::collect_batch(), each leaf then scanning its result from memory.
// Either way a leaf keeps its remaining ops above its source.
coro::CoroTask<dstd::Result<void>> batch_leaves(
    dstd::Vector<PlannedTree*> leaves, dstd::Vector<PlannedTree*> roots = {}) {
    struct Group {
        std::type_index type;
        dstd::String key;
        dstd::Vector<PlannedTree*> members;
    };
    dstd::Vector<Group> groups;
    for (PlannedTree* leaf : leaves) {
        dstd::Optional<dstd::String> key = leaf->parts.source->batch_key();
        if (!key) continue;
        const Source& source = *leaf->parts.source;
        const std::type_index type(typeid(source));
        auto it = std::find_if(
            groups.begin(), groups.end(),
            [&](const Group& g) { return g.type == type && g.key == *key; });
        if (it == groups.end())
            groups.push_back({type, std::move(*key), {leaf}});
        else
            it->members.push_back(leaf);
    }
    // A member streams when it is a root and its leading projection, if any,
    // names only declared columns: the opened source projects them itself.
    auto streamable = [&](const PlannedTree* m) {
        if (std::find(roots.begin(), roots.end(), m) == roots.end())
            return false;
        if (m->parts.ops.empty()) return true;
        const auto* s = std::get_if<SelectOp>(&m->parts.ops.front()->node);
        if (!s) return true;
        const dstd::Vector<dstd::String> all = m->parts.source->names();
        return std::all_of(
            s->names.begin(), s->names.end(), [&](dstd::StringView n) {
                return std::find(all.begin(), all.end(), n) != all.end();
            });
    };
    auto sources_of = [](dstd::Span<PlannedTree* const> members) {
        dstd::Vector<dstd::SharedPtr<const Source>> out;
        out.reserve(members.size());
        for (PlannedTree* m : members) out.push_back(m->parts.source);
        return out;
    };
    auto collect_buffered = [&sources_of](dstd::Vector<PlannedTree*> members)
        -> coro::CoroTask<dstd::Result<void>> {
        auto sources = sources_of(members);
        auto collecting = sources.front()->collect_batch(sources);
        auto settled = co_await coro::settle(std::move(collecting));
        if (settled.stopped) co_await coro::stop_here();
        if (settled.error) co_return std::move(*settled.error);
        if (!*settled.value) co_return settled.value->error();
        dstd::Vector<DataFrame> frames = std::move(**settled.value);
        if (frames.size() != members.size())
            dstd::fatal(
                "Source::collect_batch returned a frame count that differs "
                "from its member count");
        for (std::size_t k = 0; k < members.size(); ++k)
            members[k]->parts.source =
                sources[k]->undeclared_columns()
                    ? dstd::SharedPtr<const Source>(
                          dstd::make_shared<CollectedSource>(
                              sources[k]->schema(), std::move(frames[k])))
                    : dstd::make_shared<InMemorySource>(std::move(frames[k]));
        co_return dstd::Result<void>{};
    };
    // Members that stream share one opened read; the rest of their group
    // share a buffered one. Fewer than two that stream read the whole group
    // buffered, as one read. Every buffered read runs before any opened read
    // starts: an opened read waits on cursors that nobody drains until the
    // caller starts draining, and a buffered read never waits on a cursor.
    dstd::Vector<dstd::Vector<PlannedTree*>> to_open;
    for (Group& g : groups) {
        if (g.members.size() < 2) continue;
        dstd::Vector<PlannedTree*> stream, buffered;
        for (PlannedTree* m : g.members)
            (streamable(m) && m->parts.source->streams_in_batch() ? stream
                                                                  : buffered)
                .push_back(m);
        if (stream.size() < 2) {
            buffered = g.members;
            stream.clear();
        }
        if (buffered.size() >= 2) {
            auto buffering = collect_buffered(std::move(buffered));
            auto buffered_ok = co_await std::move(buffering);
            if (!buffered_ok) co_return buffered_ok;
        }
        if (!stream.empty()) to_open.push_back(std::move(stream));
    }
    for (dstd::Vector<PlannedTree*>& members : to_open) {
        auto sources = sources_of(members);
        const std::uint64_t budget =
            memory::resolve_spill_budget(members.front()->memory_budget);
        auto opened = sources.front()->open_batch(sources, budget);
        if (!opened) co_return opened.error();
        if (*opened) {
            auto& cursors = **opened;
            if (cursors.size() != members.size())
                dstd::fatal(
                    "Source::open_batch returned a cursor count that differs "
                    "from its member count");
            for (std::size_t k = 0; k < members.size(); ++k)
                members[k]->parts.source = dstd::make_shared<OpenedSource>(
                    sources[k]->schema(), std::move(cursors[k]),
                    sources[k]->undeclared_columns());
            continue;
        }
        auto buffering = collect_buffered(std::move(members));
        auto buffered_ok = co_await std::move(buffering);
        if (!buffered_ok) co_return buffered_ok;
    }
    co_return dstd::Result<void>{};
}

}  // namespace

namespace {

coro::CoroTask<dstd::Result<DataFrame>> collect_owned(LazyFrame plan,
                                                      std::uint64_t budget,
                                                      std::int64_t batch_size) {
    const IndexList index = plan_index(plan);
    PlannedTree tree = plan_tree(plan);
    if (!tree.children.empty()) {
        dstd::Vector<PlannedTree*> leaves;
        tree_leaves(tree, leaves);
        auto batching = batch_leaves(std::move(leaves));
        auto batched = co_await std::move(batching);
        if (!batched) co_return batched.error();
    }
    auto collecting =
        collect_plan(finish_tree(std::move(tree)), budget, batch_size,
                     detail::PlanAccess::run_counters(plan), plan);
    auto collected = co_await std::move(collecting);
    if (collected) apply_index_names(index, *collected);
    co_return collected;
}

// A task that ends with `error`, for a terminal on a plan that failed to
// build.
template <class T>
coro::CoroTask<dstd::Result<T>> failed_task(dstd::Error error) {
    co_return dstd::Result<T>(std::move(error));
}

}  // namespace

coro::CoroTask<dstd::Result<DataFrame>> join_chunks(DataFrame f) {
    dstd::Vector<dstd::Optional<dstd::Error>> failed(f.columns.size());
    co_await each_column(f.columns.size(), [&f, &failed](std::size_t c) {
        if (f.columns[c].encoding() != Encoding::Chunked) return;
        auto joined = join_chunks(f.columns[c]);
        if (joined)
            f.columns[c] = std::move(*joined);
        else
            failed[c] = joined.error();
    });
    for (auto& e : failed)
        if (e) co_return *e;
    co_return f;
}

coro::CoroTask<dstd::Result<DataFrame>> LazyFrame::collect(
    std::int64_t batch_size) const {
    if (error_) return failed_task<DataFrame>(*error_);
    return collect_owned(*this, memory_budget_, batch_size);
}

coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> Source::collect_batch(
    dstd::Vector<dstd::SharedPtr<const Source>>) const {
    dstd::fatal(
        "Source::collect_batch: a source with a batch_key() must override it");
}

coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> collect_all(
    dstd::Vector<LazyFrame> plans) {
    for (const LazyFrame& lf : plans)
        if (auto status = lf.status(); !status) co_return status.error();
    dstd::Vector<PlannedTree> trees;
    trees.reserve(plans.size());
    dstd::Vector<IndexList> indexes;
    indexes.reserve(plans.size());
    for (const LazyFrame& lf : plans) {
        indexes.push_back(plan_index(lf));
        trees.push_back(plan_tree(lf));
    }
    dstd::Vector<PlannedTree*> leaves;
    dstd::Vector<PlannedTree*> roots;
    for (PlannedTree& t : trees) {
        roots.push_back(&t);
        tree_leaves(t, leaves);
    }
    auto batching = batch_leaves(std::move(leaves), std::move(roots));
    auto batched = co_await std::move(batching);
    if (!batched) co_return batched.error();

    // Drained together: a streamed batch feeds every root from one read, so
    // the roots run at once and split each one's spill budget between them.
    dstd::Vector<coro::CoroTask<dstd::Result<DataFrame>>> runs;
    runs.reserve(trees.size());
    for (std::size_t i = 0; i < trees.size(); ++i) {
        PlannedTree& t = trees[i];
        const std::uint64_t budget =
            common::share_spill_budget(t.memory_budget, trees.size());
        runs.push_back(collect_plan(finish_tree(std::move(t)), budget, 0,
                                    nullptr, plans[i]));
    }
    auto results = co_await coro::when_all(std::move(runs));
    dstd::Vector<DataFrame> frames;
    frames.reserve(results.size());
    for (std::size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) co_return results[i].error();
        apply_index_names(indexes[i], *results[i]);
        frames.push_back(std::move(*results[i]));
    }
    co_return frames;
}

LoweredGroupAggs lower_group_aggs(dstd::Span<const GroupAgg> aggs) {
    LoweredGroupAggs out;
    dstd::HashMap<dstd::String, std::int32_t> dedup;
    auto resolve = [&](dstd::StringView name, bool raw) -> std::int32_t {
        dstd::String key = agg_value_key(name, raw);
        auto it = dedup.find(key);
        if (it != dedup.end()) return it->second;
        const std::int32_t idx =
            static_cast<std::int32_t>(out.value_names.size());
        out.value_names.emplace_back(name);
        dedup.emplace(std::move(key), idx);
        return idx;
    };
    out.specs.reserve(aggs.size());
    for (const GroupAgg& a : aggs)
        out.specs.push_back(*lower_group_agg(a, resolve));
    return out;
}

dstd::Result<void> agg_accumulate_chunk(
    AggState& state, const DataFrame& frame,
    dstd::Span<const dstd::String> keys,
    dstd::Span<const dstd::String> value_names, dstd::StringView dyn_prefix) {
    dstd::Vector<const Series*> kcols;
    kcols.reserve(keys.size());
    for (const dstd::String& k : keys) {
        auto ki = require_col(frame.names, k, "group_by");
        if (!ki) return ki.error();
        kcols.push_back(&frame.columns[static_cast<std::size_t>(*ki)]);
    }
    dstd::Vector<const Series*> vcols;
    vcols.reserve(value_names.size());
    for (const dstd::String& v : value_names) {
        auto vi = require_col(frame.names, v, "group_by");
        if (!vi) return vi.error();
        vcols.push_back(&frame.columns[static_cast<std::size_t>(*vi)]);
    }
    // Under a hard cap the Float64 copies of Decimal values, made before the
    // fold reads them, are admitted first.
    memory::Reservation cast_room;
    if (memory::config().hard_cap != 0) {
        const std::size_t need = spill::cast_bytes(state, vcols);
        if (need != 0) {
            cast_room = memory::detail::current_pool().try_reserve(need);
            if (!cast_room)
                return dstd::Unexpected(dstd::Error::from_format<
                                        "group by: no memory for {} bytes of "
                                        "Float64 decimal copies">(
                    dstd::Condition::OutOfMemory, need));
        }
    }
    // Pass the row count explicitly: an empty key list (a global reduce to one
    // group) carries no key column to infer the length from.
    if (dyn_prefix.empty())
        return agg_accumulate(state, kcols, vcols, 0, frame.num_rows());
    dstd::Vector<AggDynInput> dcols;
    for (std::size_t i = 0; i < frame.names.size(); ++i)
        if (frame.names[i].view().rfind(dyn_prefix, 0) == 0)
            dcols.push_back(
                {dstd::String{frame.names[i].view().substr(dyn_prefix.size())},
                 &frame.columns[i]});
    return agg_accumulate(state, kcols, vcols, dcols, 0, frame.num_rows());
}

coro::CoroTask<dstd::Result<AggStatePtr>> LazyFrame::collect_group_state(
    dstd::Vector<dstd::String> keys, dstd::Vector<GroupAgg> aggs,
    dstd::Vector<AggDynSpec> dyn, dstd::String dyn_prefix,
    std::int64_t batch_size) const {
    if (error_) co_return *error_;
    LoweredGroupAggs lowered = lower_group_aggs(aggs);
    AggStatePtr state = agg_new(lowered.specs, dyn);
    auto gen = stream(batch_size);
    std::int64_t rows_seen = 0;
    for (;;) {
        auto df = co_await gen.next();
        if (!df) break;
        if (!*df) co_return df->error();
        agg_set_row_base(*state, rows_seen);
        rows_seen += (*df)->num_rows();
        auto accumulated =
            agg_accumulate_chunk(*state, **df, keys, lowered.value_names,
                                 dyn.empty() ? dstd::String() : dyn_prefix);
        if (!accumulated) co_return accumulated.error();
    }
    co_return std::move(state);
}

LazyFrame DataFrame::lazy() const {
    return LazyFrame::scan(dstd::make_shared<InMemorySource>(share()));
}

LazyFrame lazy(DataFrame frame) {
    return LazyFrame::scan(dstd::make_shared<InMemorySource>(std::move(frame)));
}

namespace detail {

const char* plan_rule_name(PlanRule rule) noexcept {
    switch (rule) {
        case PlanRule::PredicatePushdown:
            return "predicate_pushdown";
        case PlanRule::ProjectionPushdown:
            return "projection_pushdown";
        case PlanRule::SourceAbsorption:
            return "source_absorption";
    }
    return "unknown";
}

namespace {

LazyFrame rebuild(const LazyFrame& lf, PlanParts plan) {
    return PlanAccess::with_error_of(
        PlanAccess::make(std::move(plan.source), std::move(plan.ops),
                         PlanAccess::memory_budget(lf)),
        lf);
}

}  // namespace

LazyFrame apply_plan_rule(const LazyFrame& lf, PlanRule rule) {
    if (PlanAccess::ops(lf).empty()) return lf;
    return rebuild(
        lf, run_plan_rule(rule, PlanAccess::source(lf).names(),
                          {PlanAccess::source_ptr(lf), PlanAccess::ops(lf)}));
}

LazyFrame optimize_plan(const LazyFrame& lf) {
    return rebuild(
        lf, optimize_parts(PlanAccess::source_ptr(lf), PlanAccess::ops(lf)));
}

namespace {

void fingerprint_group_aggs(Fingerprint& fp, dstd::Span<const GroupAgg> aggs) {
    fp.pod(static_cast<std::uint64_t>(aggs.size()));
    for (const GroupAgg& a : aggs) {
        fp.pod(a.op);
        fp.str(a.column);
        fp.str(a.out);
        fp.pod(a.param);
        fp.pod(a.interp);
        fp.pod(a.form);
        fp.str(a.by);
        fp.str(a.fn);
        fp.strs(a.args);
    }
}

void fingerprint_op(Fingerprint& fp, const LazyOp& op) {
    fp.pod(static_cast<std::uint64_t>(op.node.index()));
    std::visit(
        Overloaded{
            [&](const FilterOp& o) { fp.pod(expr_fingerprint(o.pred)); },
            [&](const SelectOp& o) { fp.strs(o.names); },
            [&](const WithColumnOp& o) {
                fp.str(o.name);
                fp.pod(expr_fingerprint(o.expr));
            },
            [&](const RenameOp& o) { fp.strs(o.names); },
            [&](const DropOp& o) { fp.strs(o.names); },
            [&](const RenameColumnsOp& o) {
                fp.strs(o.from);
                fp.strs(o.to);
            },
            [&](const SliceOp& o) {
                fp.pod(o.offset);
                fp.pod(o.len);
            },
            [&](const TailOp& o) { fp.pod(o.n); },
            [&](const DropNullsOp&) {},
            [&](const FillNullOp& o) { fp.scalar(o.value); },
            [&](const DropNansOp&) {},
            [&](const FillNanOp& o) { fp.scalar(o.value); },
            [&](const WithRowIndexOp& o) { fp.str(o.name); },
            [&](const NullCountOp&) {},
            [&](const ExplodeOp& o) { fp.str(o.column); },
            [&](const UnpivotOp& o) {
                fp.strs(o.id_vars);
                fp.strs(o.value_vars);
            },
            [&](const TopkOp& o) {
                fp.str(o.name);
                fp.pod(o.k);
                fp.pod(o.largest);
            },
            [&](const GroupByOp& o) {
                fp.strs(o.keys);
                fingerprint_group_aggs(fp, o.aggs);
                fp.pod(static_cast<std::uint64_t>(o.dyn.size()));
                for (const AggDynSpec& d : o.dyn) {
                    fp.pod(d.op);
                    fp.pod(d.param);
                    fp.str(d.out_prefix);
                }
                fp.str(o.dyn_prefix);
            },
            [&](const SortByOp& o) {
                fp.str(o.name);
                fp.pod(o.descending);
                fp.pod(o.nulls_last);
            },
            [&](const UniqueOp& o) { fp.strs(o.subset); },
            [&](const SampleOp& o) {
                fp.pod(o.n);
                fp.pod(o.seed);
            },
            [&](const HeadByOp& o) {
                fp.strs(o.keys);
                fp.pod(o.n);
            },
            [&](const IsDupOp& o) { fp.pod(o.unique); },
            [&](const GroupByDynamicOp& o) {
                fp.str(o.time_col);
                fp.pod(o.every);
                fp.pod(o.period);
                fingerprint_group_aggs(fp, o.aggs);
                fp.pod(o.origin);
                fp.pod(o.origin_min);
            },
            [&](const PivotOp& o) {
                fp.str(o.index);
                fp.str(o.on);
                fp.str(o.values);
                fp.str(o.agg);
            },
            [&](const ToDummiesOp& o) { fp.str(o.column); },
            [&](const DescribeOp&) {},
            [&](const ReverseOp&) {},
            [&](const TakeOp& o) {
                fp.pod(static_cast<std::uint64_t>(o.indices.size()));
                fp.bytes(o.indices.data(),
                         o.indices.size() * sizeof(std::int64_t));
            },
            [&](const FilterMaskOp& o) {
                const dftu_series* m = o.mask.handle();
                fp.pod(m && m->data.block() ? m->data.data() : nullptr);
                fp.pod(m ? o.mask.length() : std::int64_t{0});
            },
            [&](const SortByMultiOp& o) {
                fp.strs(o.by);
                fp.pod(static_cast<std::uint64_t>(o.descending.size()));
                for (bool d : o.descending) fp.pod(d);
                fp.pod(static_cast<std::uint64_t>(o.nulls_last.size()));
                for (bool d : o.nulls_last) fp.pod(d);
            },
            [&](const JoinOp& o) {
                fp.pod(plan_fingerprint(o.other));
                fp.strs(o.left_on);
                fp.strs(o.right_on);
                fp.pod(o.how);
                fp.str(o.suffix);
                fp.pod(o.nulls_equal);
                fp.pod(static_cast<std::uint64_t>(o.left_fields.size()));
                for (const Field& f : o.left_fields) {
                    fp.str(f.name);
                    fp.pod(f.type.id);
                }
            },
            [&](const ConcatOp& o) { fp.pod(plan_fingerprint(o.other)); },
            [&](const TapOp& o) {
                fp.pod(static_cast<const void*>(o.tap.get()));
            },
            [&](const UnnestOp& o) {
                fp.str(o.column);
                fp.pod(o.keep_empty);
                fp.strs(o.out_names);
            },
            [&](const FrameOp& o) {
                fp.str(o.name);
                fp.pod(static_cast<const void*>(o.op.get()));
                fp.pod(static_cast<const void*>(o.args.get()));
                fp.strs(o.out_names);
                if (o.args)
                    for (const LazyFrame& f : o.args->frames())
                        fp.pod(plan_fingerprint(f));
            },
            [&](const NodeOp& o) {
                fp.str(o.name);
                fp.pod(static_cast<const void*>(o.impl.get()));
                fp.pod(static_cast<const void*>(&op));
            }},
        op.node);
}

void visit_plan_at(const LazyFrame& lf,
                   dstd::FunctionRef<void(const LazyFrame&, int)> f,
                   int depth) {
    f(lf, depth);
    for (const auto& op : PlanAccess::ops(lf)) {
        if (const auto* j = std::get_if<JoinOp>(&op->node)) {
            visit_plan_at(j->other, f, depth + 1);
        } else if (const auto* c = std::get_if<ConcatOp>(&op->node)) {
            visit_plan_at(c->other, f, depth + 1);
        } else if (const auto* fo = std::get_if<FrameOp>(&op->node)) {
            if (fo->args)
                for (const LazyFrame& child : fo->args->frames())
                    visit_plan_at(child, f, depth + 1);
        }
    }
}

}  // namespace

std::uint64_t plan_fingerprint(const LazyFrame& lf) {
    Fingerprint fp;
    fp.pod(static_cast<const void*>(&PlanAccess::source(lf)));
    fp.pod(PlanAccess::memory_budget(lf));
    const auto& ops = PlanAccess::ops(lf);
    fp.pod(static_cast<std::uint64_t>(ops.size()));
    for (const auto& op : ops) fingerprint_op(fp, *op);
    return fp.value();
}

void visit_plan(const LazyFrame& lf,
                dstd::FunctionRef<void(const LazyFrame&, int depth)> f) {
    visit_plan_at(lf, f, 0);
}

const dstd::SharedPtr<const Source>& plan_source(const LazyFrame& lf) {
    return PlanAccess::source_ptr(lf);
}

LazyFrame tap(const LazyFrame& lf, dstd::SharedPtr<const Tap> tap) {
    auto ops = PlanAccess::ops(lf);
    ops.push_back(dstd::make_shared<LazyOp>(LazyOp{TapOp{std::move(tap)}}));
    return PlanAccess::with_error_of(
        PlanAccess::make(PlanAccess::source_ptr(lf), std::move(ops),
                         PlanAccess::memory_budget(lf),
                         PlanAccess::index_decl(lf)),
        lf);
}

LazyFrame fail_plan(const LazyFrame& lf, dstd::Error error) {
    return PlanAccess::failed(lf, std::move(error));
}

LazyFrame rebase(const LazyFrame& lf, dstd::SharedPtr<const Source> source) {
    return PlanAccess::with_error_of(
        PlanAccess::make(std::move(source), PlanAccess::ops(lf),
                         PlanAccess::memory_budget(lf),
                         PlanAccess::index_decl(lf)),
        lf);
}

dstd::Optional<dstd::String> first_non_filter_op(const LazyFrame& lf) {
    for (const auto& op : PlanAccess::ops(lf))
        if (!std::holds_alternative<FilterOp>(op->node))
            return describe_op(*op);
    return dstd::nullopt;
}

dstd::Optional<dstd::String> first_op(const LazyFrame& lf) {
    const auto& ops = PlanAccess::ops(lf);
    if (ops.empty()) return dstd::nullopt;
    return describe_op(*ops.front());
}

dstd::Optional<dstd::Pair<std::int64_t, std::int64_t>> sole_slice(
    const LazyFrame& lf) {
    const auto& ops = PlanAccess::ops(lf);
    if (ops.size() != 1) return dstd::nullopt;
    const auto* s = std::get_if<SliceOp>(&ops.front()->node);
    if (!s || s->offset < 0 || s->len < 0) return dstd::nullopt;
    return dstd::Pair<std::int64_t, std::int64_t>{s->offset, s->len};
}

}  // namespace detail

namespace lazy_internal {

std::uint64_t group_by_streams() {
    return group_by_streams_.load(std::memory_order_relaxed);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
