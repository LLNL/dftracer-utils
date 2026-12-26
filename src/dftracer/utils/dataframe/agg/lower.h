// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_AGG_LOWER_H
#define DFTRACER_UTILS_DATAFRAME_AGG_LOWER_H

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe {

// A worker needs the domains of the other shards before it can tell
// whether its own integer sums fit.
struct AggSeedDomain {
    FieldStatDomain empty = FieldStatDomain::F64;
    bool has_i64 = false, has_u64 = false, has_f64 = false,
         has_negative = false;

    void add(const FieldStat& f) {
        if (!f.n) {
            empty = f.domain;
            return;
        }
        has_i64 |= f.domain == FieldStatDomain::I64;
        has_u64 |= f.domain == FieldStatDomain::U64;
        has_f64 |= f.domain == FieldStatDomain::F64;
        has_negative |= f.domain == FieldStatDomain::I64 && f.emin < 0;
    }
};

void agg_seed_finalize(dstd::Span<AggState* const> states,
                       dstd::Span<const AggSeedDomain> other);

/// Whether `specs` hold a UDAF that must not run on two threads at once (one
/// without DFTU_AGG_PARALLEL_SAFE, or one that is not registered): no callback
/// of it, bind and deserialize included. A parallel driver then leaves every
/// state of those specs to one thread at a time.
bool agg_specs_serial(dstd::Span<const AggSpec> specs);

/// The value columns that a Sum or Mean of `specs` reads, each once, as
/// indexes into the `values` of a fold.
dstd::Vector<std::int32_t> agg_float_sum_columns(
    dstd::Span<const AggSpec> specs);

/// How much a fold of `rows` rows of `column` can add to the magnitude of a
/// float sum or mean cell: its largest finite cell times `rows`; 0 for a column
/// that is not Float64. A group-by whose folds add up to less than the largest
/// double has no partial sum that overflows, and no direct fold into a state.
double agg_float_sum_growth(const Series& column, std::int64_t rows);

/// The bytes a fold takes to make one part of the Float64 `column` (@ref
/// agg_wide_values), with its flat copy when it is not FLAT.
std::size_t agg_wide_part_bytes(const Series& column);

/// The most of that over the columns `columns` (@ref agg_float_sum_columns) of
/// `values`.
double agg_float_sum_growth(dstd::Span<const std::int32_t> columns,
                            dstd::Span<const Series* const> values,
                            std::int64_t rows);

/// The same for the Float64 dyn inputs of a fold.
double agg_dyn_sum_growth(dstd::Span<const AggDynInput> dyn, std::int64_t rows);

/// `values` with each Float64 column of `columns` replaced by one part of its
/// cells, so a fold of `rows` rows of the parts cannot pass the largest
/// double: the low part holds the cells under a limit and the high part the
/// others, scaled by 2^-64. A null stays null. `values` of `owned` points at
/// the parts made, and `scaled` lists the entries of `columns` that were
/// replaced: the only ones whose sums a patch (@ref agg_patch_wide) may take
/// from the parts. Under a hard cap the copies are asked first, and the
/// OutOfMemory error comes back when the room is not there, unless `asked` says
/// that the caller holds it.
struct AggWideValues {
    dstd::Vector<Series> owned;
    dstd::Vector<const Series*> values;
    dstd::Vector<std::int32_t> scaled;
};
dstd::Result<void> agg_wide_values(dstd::Span<const std::int32_t> columns,
                                   dstd::Span<const Series* const> values,
                                   std::int64_t rows, bool high, bool asked,
                                   AggWideValues& out);

/// Makes the float sums of `into`, a partial that folded a morsel, right for
/// a morsel whose sum can pass the largest double: for each field that a Sum or
/// Mean reads over `columns`, the sum becomes the one of `low` and the scaled
/// part the one of `high`, both partials of the same morsel's parts (@ref
/// agg_wide_values), found by key. `columns` and `dyn_names` hold only what
/// the parts replaced (AggWideValues::scaled): a column left as it was gives
/// the same sum in both parts, which a patch would count twice. The float
/// cells of the dyn names `dyn_names` are patched the same way. The other
/// statistics of `into` stay as its fold made them. The cells are wide (@ref
/// FieldStat::wide), so a merge adds them without passing the largest double.
void agg_patch_wide(AggState& into, const AggState& low, const AggState& high,
                    dstd::Span<const std::int32_t> columns,
                    dstd::Span<const dstd::StringView> dyn_names);

/// Folds `rows` rows into `st` as @ref agg_accumulate does, for a morsel whose
/// float sums can pass the largest double alone: one fold of the cells fixes
/// the counts, minimums and maximums, and a fold of each of two parts of the
/// float columns, also of the dyn inputs, fixes the sums (@ref
/// agg_wide_values, @ref agg_patch_wide). Under a hard cap the OutOfMemory
/// error comes back when the parts do not fit.
dstd::Result<void> agg_fold_wide(AggState& st,
                                 dstd::Span<const Series* const> keys,
                                 dstd::Span<const Series* const> values,
                                 dstd::Span<const AggDynInput> dyn,
                                 std::int64_t rows);

/// The key a resolver dedups a value column by. A column read both as a
/// number and as its raw value takes two slots, so a Decimal one is cast to
/// Float64 for the number ops only.
inline dstd::String agg_value_key(dstd::StringView name, bool raw) {
    dstd::String key;
    key.reserve(name.size() + 1);
    key.push_back(raw ? 'r' : 'n');
    key.append(name.data(), name.size());
    return key;
}

/// The engine spec of `a`. `resolve(name, raw)` maps a column name to its
/// index among the value columns the engine reads (`raw` when the op reads the
/// value itself, see @ref agg_value_key), and returns that index or a Result of
/// it;
/// the lowering fails only with the error of a `resolve` that fails. A Udaf
/// takes `a.column` and then `a.args` as its arguments; its name is not looked
/// up here, the state reports an unknown name at the first accumulate.
template <class Resolve>
dstd::Result<AggSpec> lower_group_agg(const GroupAgg& a, Resolve&& resolve) {
    AggSpec sp;
    sp.op = to_agg_op(a.op);
    const bool raw = sp.op == AggOp::Udaf || agg_uses_raw_value(sp.op);
    auto index = [&](dstd::StringView name) -> dstd::Result<std::int32_t> {
        return resolve(name, raw);
    };
    sp.out = a.out;
    sp.param = a.param;
    sp.interp = a.interp;
    sp.form = a.form;
    if (sp.op == AggOp::Udaf) {
        sp.fn = a.fn;
        if (!a.column.empty()) {
            const dstd::Result<std::int32_t> value = index(a.column);
            if (!value) return value.error();
            sp.value_col = *value;
        }
        for (const dstd::String& arg : a.args) {
            const dstd::Result<std::int32_t> at = index(arg);
            if (!at) return at.error();
            sp.args.push_back(*at);
        }
    } else if (sp.op != AggOp::Count) {
        const dstd::Result<std::int32_t> value = index(a.column);
        if (!value) return value.error();
        sp.value_col = *value;
    }
    if (agg_uses_by_col(sp.op)) {
        const dstd::Result<std::int32_t> by = resolve(a.by, false);
        if (!by) return by.error();
        sp.by_col = *by;
    }
    return sp;
}

/// The specs of `aggs`, with each distinct value column named once, in first
/// use order: `add(name)` registers a new column and returns its index (or a
/// Result of it, whose error ends the lowering).
template <class Add>
dstd::Result<dstd::Vector<AggSpec>> lower_group_aggs_with(
    dstd::Span<const GroupAgg> aggs, Add&& add) {
    dstd::HashMap<dstd::String, std::int32_t> col_idx;
    auto resolve = [&](dstd::StringView name,
                       bool raw) -> dstd::Result<std::int32_t> {
        dstd::String key = agg_value_key(name, raw);
        auto it = col_idx.find(key);
        if (it != col_idx.end()) return it->second;
        const dstd::Result<std::int32_t> idx = add(name);
        if (!idx) return idx.error();
        col_idx.emplace(std::move(key), *idx);
        return *idx;
    };
    dstd::Vector<AggSpec> specs;
    specs.reserve(aggs.size());
    for (const GroupAgg& a : aggs) {
        dstd::Result<AggSpec> sp = lower_group_agg(a, resolve);
        if (!sp) return sp.error();
        specs.push_back(std::move(*sp));
    }
    return specs;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_AGG_LOWER_H
