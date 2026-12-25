// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/fnv1a.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/host/fold_adapter/ext.h>
#include <dftracer/utils/plugins/host/reserved_names.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>
#include <vector>

namespace dftracer::utils::plugins::host {
namespace {

dftu_status host_agg_new(::dftu_ctx* ctx, void* h, const char* name,
                         const char* const* key_names, std::uint32_t key_n,
                         const ::dftu_agg_col* specs, std::uint32_t spec_n,
                         ::dftu_agg** out) {
    if (!out) return host_fail(ctx, DFTU_E_INVALID, "agg_new: out is NULL");
    if (!name || (key_n && !key_names) || spec_n == 0 || !specs) {
        return host_fail(
            ctx, DFTU_E_INVALID,
            "agg_new: a name, at least one aggregate and the key names are "
            "required");
    }
    auto made = static_cast<PluginFold*>(h)->agg_new(name, {key_names, key_n},
                                                     {specs, spec_n});
    if (!made) return host_fail(ctx, made.error());
    *out = *made;
    return DFTU_OK;
}

dftu_status host_agg_accumulate(::dftu_ctx* ctx, void* h, ::dftu_agg* a,
                                const ::dftu_dataframe* df) {
    auto accumulated = static_cast<PluginFold*>(h)->agg_accumulate(a, df);
    if (!accumulated) return host_fail(ctx, accumulated.error());
    return DFTU_OK;
}

dftu_status host_agg_result(::dftu_ctx* ctx, void* h, const char* name,
                            ::dftu_dataframe** out) {
    if (!out) return host_fail(ctx, DFTU_E_INVALID, "agg_result: out is NULL");
    if (!name) {
        *out = nullptr;
        return DFTU_OK;
    }
    auto found = static_cast<PluginFold*>(h)->agg_result(name);
    if (!found) return host_fail(ctx, found.error());
    *out = *found;
    return DFTU_OK;
}

// Registration is a build-phase call: by the time a fold runs, the registry
// the host builds its slices from is already settled.
dftu_status host_register_state(::dftu_ctx* ctx, void*,
                                const ::dftu_state_desc* desc, void*) {
    return host_fail(
        ctx, DFTU_E_UNSUPPORTED,
        dstd::fmt<"register_state('{}') refused: a state type is registered "
                  "from the factory, not during the scan">(
            dstd::StringView(desc && desc->name ? desc->name : "(null)")));
}

const dftu_svc_agg g_agg = {sizeof(dftu_svc_agg), host_agg_new,
                            host_agg_accumulate, host_agg_result,
                            host_register_state};

// Finalize `acc` and move its columns into a dftu_dataframe handle (the
// engine's own ABI boundary type) so the result crosses as our DataFrame, no
// Arrow round-trip. agg_finalize reads the state, so this may run more than
// once for the same accumulator. Null if it has no state.
dstd::Result<::dftu_dataframe*> finalize_to_frame(const AggAccum& acc) {
    if (!acc.state) return nullptr;
    auto drained = acc.spiller.drain(*acc.state, acc.key_names);
    if (!drained) return drained.error();
    dataframe::DataFrame& out = *drained;
    dstd::Vector<dftu_series*> handles;
    handles.reserve(out.columns.size());
    for (dataframe::Series& c : out.columns) handles.push_back(c.release());
    dstd::Vector<const char*> names;
    names.reserve(out.names.size());
    for (const dstd::SharedString& n : out.names) names.push_back(n.c_str());
    return dftu_dataframe_new(names.data(), handles.data(),
                              static_cast<std::int32_t>(handles.size()));
}

using ColumnTypes = dstd::Vector<dataframe::DataType>;

ColumnTypes types_of(const AggFrame& frame) {
    ColumnTypes types;
    types.reserve(frame.columns.size());
    for (const dataframe::Series& c : frame.columns)
        types.push_back(c.data_type());
    return types;
}

// The types that the columns of `st` hold. `batch` has those of its last batch,
// for a value column that `st` keeps no type of.
ColumnTypes types_in(const dataframe::AggState& st, ColumnTypes batch) {
    using dataframe::DataType;
    using dataframe::TypeId;
    if (!st.inited) return batch;
    const auto at = [](const auto& v, std::size_t i) {
        return i < v.size()
                   ? v[i]
                   : typename std::remove_cvref_t<decltype(v)>::value_type{};
    };
    const auto typed = [](TypeId id, bool json, dataframe::TimeUnit unit,
                          dstd::StringView zone) {
        DataType t;
        t.id = id;
        t.set_json(json);
        t.set_time_unit(unit);
        t.set_timezone(zone);
        return t;
    };
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        // The state keeps no fields of a nested key.
        if (dataframe::is_nested(st.key_type[k])) continue;
        DataType t = typed(st.key_type[k], at(st.key_json, k) != 0,
                           at(st.key_time_unit, k), at(st.key_timezone, k));
        t.set_decimal(at(st.key_decimal_precision, k),
                      at(st.key_decimal_scale, k));
        t.set_fixed_size(at(st.key_byte_width, k));
        batch[k] = std::move(t);
    }
    const std::size_t values = batch.size() - st.nkeys;
    // A number or JSON text that only the ops over a value's text read.
    for (std::size_t c = 0; c < std::min(values, st.raw_form.size()); ++c) {
        if (st.raw_form[c] == dataframe::RawForm::Json)
            batch[st.nkeys + c] = typed(TypeId::String, true, {}, {});
        else if (st.raw_form[c] == dataframe::RawForm::Float)
            batch[st.nkeys + c] = typed(TypeId::Float64, false, {}, {});
    }
    for (std::size_t f = 0; f < st.nf; ++f) {
        const std::int32_t c = st.field_vc[f];
        DataType& t = batch[st.nkeys + static_cast<std::size_t>(c)];
        // A Decimal column folds through its Float64 copy.
        if (st.field_type[f] == TypeId::Unknown ||
            dataframe::agg_decimal_as_f64(st.specs, c, t.id))
            continue;
        DataType held =
            typed(st.field_type[f], at(st.field_json, f) != 0,
                  at(st.field_time_unit, f), at(st.field_timezone, f));
        // The state keeps no width and no scale of a value.
        held.set_fixed_size(t.fixed_size());
        held.set_decimal(t.decimal_precision(), t.decimal_scale());
        t = std::move(held);
    }
    return batch;
}

// Whether a column of type `t` and a live one of type `live` meet and cannot
// fail for their values.
bool meets(const dataframe::DataType& live, dataframe::TypeId t,
           const dataframe::TypeParams& params, bool key) {
    using dataframe::TypeId;
    if (dataframe::is_nested(t)) return false;
    if (live.id == t && live.params.same(t, params)) return true;
    const bool number = dataframe::is_numeric_dispatchable(t);
    if (live.params.is_json(live.id))
        return number || t == TypeId::String || t == TypeId::Bool;
    if (number && dataframe::is_numeric_dispatchable(live.id))
        return !key ||
               dataframe::col_domain(live.id) == dataframe::col_domain(t);
    return dataframe::narrow_varwidth_type(live.id) == TypeId::String &&
           dataframe::narrow_varwidth_type(t) == TypeId::String &&
           !params.is_json(t);
}

// Whether a delta of the types `b` merges into a live state of the types `a`
// and cannot fail.
bool merges_surely(const ColumnTypes& a, std::size_t nkeys,
                   const ColumnTypes& b) {
    for (std::size_t i = 0; i < a.size(); ++i)
        if (!(a[i] == b[i]) && !meets(a[i], b[i].id, b[i].params, i < nkeys))
            return false;
    return true;
}

// The column that holds the type of `c`, read in place, since data_type()
// copies and this runs on each batch.
const dftu_series& typed_column(const dataframe::Series& c) {
    const dftu_series* h = c.handle();
    while ((h->encoding == dataframe::Encoding::Chunked ||
            h->encoding == dataframe::Encoding::Selection ||
            h->encoding == dataframe::Encoding::Dictionary) &&
           !h->nested.empty())
        h = h->nested.front().series.get();
    return *h;
}

// Whether the fold of `frame` into the live state cannot fail. An empty one
// takes the types of what it folds, so it proves nothing. A float sum that can
// pass the largest double folds in two parts, which need memory that a hard
// cap can refuse. Notes in `frame` whether its types are those of the state.
bool folds_surely(const AggAccum& acc, AggFrame& frame) {
    const std::size_t nkeys = acc.key_names.size();
    if (acc.value_errors || !acc.types ||
        dataframe::agg_group_count(*acc.state) == 0)
        return false;
    for (std::size_t i = 0; i < frame.columns.size(); ++i) {
        const dftu_series& c = typed_column(frame.columns[i]);
        const dataframe::DataType& live = (*acc.types)[i];
        // A key is cast to the floats of the live state, while a merge has to
        // refuse two integers that round to one.
        const bool cast_key = i < nkeys &&
                              live.id == dataframe::TypeId::Float64 &&
                              dataframe::is_numeric_dispatchable(c.type);
        if (!cast_key && !meets(live, c.type, c.params, i < nkeys))
            return false;
        frame.other_types = frame.other_types || live.id != c.type ||
                            !live.params.same(c.type, c.params);
    }
    return std::all_of(
        acc.summed.begin(), acc.summed.end(), [&](std::int32_t c) {
            return dataframe::agg_float_sum_growth(
                       frame.columns[nkeys + static_cast<std::size_t>(c)],
                       frame.rows) < std::numeric_limits<double>::max();
        });
}

dstd::Vector<const dataframe::Series*> pointers_of(const AggFrame& frame) {
    dstd::Vector<const dataframe::Series*> columns;
    columns.reserve(frame.columns.size());
    for (const dataframe::Series& c : frame.columns) columns.push_back(&c);
    return columns;
}

// Whether the engine reads `c` as it is: text in any form, any other type only
// flat or in flat chunks.
bool read_in_place(const dftu_series& c) {
    if (dataframe::is_text_field_type(c.type)) return true;
    if (!c.is_chunked()) return c.encoding == dataframe::Encoding::Flat;
    return std::all_of(
        c.nested.begin(), c.nested.end(),
        [](const dftu_nested& chunk) { return read_in_place(*chunk.series); });
}

// Whether `frame` folds into `into` with its stats in light rows from start to
// end, as the plain row loop of the engine does: no chunked column, and no
// value column of another type than the live one.
bool keeps_light(const dataframe::AggState& into, const AggFrame& frame,
                 std::size_t nkeys, const ColumnTypes* live) {
    using dataframe::Encoding;
    using dataframe::TypeId;
    using Op = dataframe::AggOp;
    const bool starts = into.ngroups() == 0 && into.fstats.empty();
    if (!into.light_on && !starts) return false;
    for (const dataframe::AggSpec& spec : into.specs) {
        if (spec.op != Op::Count && spec.op != Op::CountValid &&
            spec.op != Op::Sum && spec.op != Op::Mean && spec.op != Op::Min &&
            spec.op != Op::Max && spec.op != Op::Var && spec.op != Op::Std)
            return false;
    }
    for (std::size_t i = 0; i < frame.columns.size(); ++i) {
        const dftu_series& c = *frame.columns[i].handle();
        const bool text = i < nkeys && dataframe::is_text_field_type(c.type);
        const bool number =
            (c.type == TypeId::Float32 && i >= nkeys) ||
            c.type == TypeId::Int8 || c.type == TypeId::Int16 ||
            c.type == TypeId::Int32 || c.type == TypeId::Int64 ||
            c.type == TypeId::Uint8 || c.type == TypeId::Uint16 ||
            c.type == TypeId::Uint32 || c.type == TypeId::Uint64 ||
            c.type == TypeId::Float64;
        const bool plain = text ? c.encoding == Encoding::Flat ||
                                      c.encoding == Encoding::Dictionary ||
                                      c.encoding == Encoding::View
                                : number && !c.is_chunked();
        if (!plain || !c.data.block()) return false;
        if (i >= nkeys && live != nullptr && !starts && (*live)[i].id != c.type)
            return false;
    }
    return true;
}

// The bytes of the tables of a state, and of the largest one of them.
struct TableBytes {
    std::size_t all = 0;
    std::size_t largest = 0;

    // What the tables take more while each moves to a buffer of twice its
    // size: they move one at a time, so one old buffer is there beside them.
    std::size_t growth() const { return dstd::bits::add_sat(all, largest); }
    // The same for groups that join tables which grow.
    std::size_t join() const { return dstd::bits::add_sat(all, growth()); }
};

// The tables of `st`, with full stats in place of light ones when `full`:
// whole, or without the `spare` cells that no group fills.
TableBytes tables_of(const dataframe::AggState& st, bool full, bool spare) {
    TableBytes out;
    std::size_t listed = 0;
    std::size_t rest = dataframe::agg_approx_bytes(st);
    const auto table = [&](const auto& v) {
        const std::size_t cell = sizeof(*v.data());
        const std::size_t bytes = (spare ? v.capacity() : v.size()) * cell;
        out.largest = std::max(out.largest, bytes);
        listed += bytes;
        rest -= std::min(rest, v.capacity() * cell);
    };
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k])
            table(st.skey_cols[k]);
        else
            table(st.ikey_cols[k]);
        table(st.nkey_cols[k]);
    }
    table(st.key_buckets.values());
    table(st.next_in_bucket);
    table(st.fast_slots);
    table(st.fast_words);
    table(st.fast_hash);
    table(st.counts);
    table(st.fstats);
    table(st.light);
    if (st.has_fl) {
        table(st.fl_first);
        table(st.fl_last);
        table(st.fl_first_idx);
        table(st.fl_last_idx);
        table(st.fl_first_s);
        table(st.fl_last_s);
    }
    // The others count as one table.
    const std::size_t settled = dstd::bits::mul_sat(
        full ? st.settled_cells() : 0, sizeof(dataframe::FieldStat));
    out.largest = std::max({out.largest, rest, settled});
    out.all = dstd::bits::add_sat(listed, dstd::bits::add_sat(rest, settled));
    return out;
}

// The words of a light row of `specs`.
std::size_t light_words_of(const dataframe::AggState& st) {
    if (st.light_on) return st.light_stride;
    const dataframe::AggStatePtr shape = dataframe::agg_new(st.specs);
    shape->init_light();
    return shape->light_stride;
}

// What `frames` or `delta` bring to a state.
struct Incoming {
    dstd::Span<const AggFrame> frames;
    const dataframe::AggState* delta = nullptr;
    // The column types of `delta`; null when they are not known.
    const ColumnTypes* delta_types = nullptr;
    // The two meet in a new state, and `into` stays as it is.
    bool copies = false;
};

// The most memory that the fold or merge of `in` into `into` takes past what
// both hold: a new group for each row, one growth of the tables and what a step
// holds only for a time. `live` has the column types of `into`, or null. Every
// fold and merge asks for this much under a hard cap.
std::size_t room_for(const dataframe::AggState& into, const ColumnTypes* live,
                     const Incoming& in, std::size_t nkeys,
                     dstd::Span<const std::int32_t> summed) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    constexpr double SPLIT = std::numeric_limits<double>::max();
    const bool same = in.delta != nullptr && live != nullptr &&
                      in.delta_types != nullptr && *live == *in.delta_types;
    bool light = true;
    double bound = into.float_bound;
    if (in.delta != nullptr) {
        bound += in.delta->float_bound;
        light = same && into.light_matches(*in.delta);
    }
    // A float sum that can pass the largest double leaves light rows too.
    double bound_after = bound;
    dstd::Vector<double> growths;
    growths.reserve(in.frames.size());
    for (const AggFrame& frame : in.frames) {
        light = light && keeps_light(into, frame, nkeys, live);
        double growth = 0.0;
        for (const std::int32_t c : summed)
            growth = std::max(
                growth, dataframe::agg_float_sum_growth(
                            frame.columns[nkeys + static_cast<std::size_t>(c)],
                            frame.rows));
        growths.push_back(growth);
        bound_after += growth;
    }
    // The parts of such a sum still keep them.
    const bool light_parts = light;
    light = light && bound_after < SPLIT;

    std::size_t bytes = 0;
    std::size_t for_a_time = 0;
    const std::size_t full = mul_sat(into.nf, sizeof(dataframe::FieldStat));
    const std::size_t words =
        light_parts ? mul_sat(light_words_of(into), sizeof(std::uint64_t))
                    : full;
    for (std::size_t f = 0; f < in.frames.size(); ++f) {
        const AggFrame& frame = in.frames[f];
        const dstd::Vector<const dataframe::Series*> columns =
            pointers_of(frame);
        const dstd::Span<const dataframe::Series* const> all(columns.data(),
                                                             columns.size());
        const auto rows = static_cast<std::size_t>(frame.rows);
        const std::size_t folded = dataframe::spill::fold_bytes(
            into, frame.rows, all.subspan(0, nkeys), all.subspan(nkeys), 0, 0);
        // `folded` counts full stats for each group and copy. The old buffer of
        // the largest table comes on top while it grows.
        const auto groups_with = [&](std::size_t cell) {
            const std::size_t less =
                mul_sat(mul_sat(rows, dataframe::AGG_GROWTH_COPIES),
                        full - std::min(full, cell));
            return add_sat(folded - std::min(folded, less),
                           mul_sat(rows, std::max(cell, sizeof(dstd::String))));
        };
        const std::size_t groups = groups_with(light ? words : full);
        bytes = add_sat(bytes, groups);
        std::size_t made = 0;
        for (const dataframe::Series& c : frame.columns)
            made = add_sat(made, dataframe::spill::flat_bytes(c));
        // A float sum that can pass the largest double folds into a state of
        // its own first. When this frame alone can pass it, that state takes
        // its sums from two more in light rows.
        bound += growths[f];
        if (bound >= SPLIT)
            made =
                add_sat(made, growths[f] >= SPLIT
                                  ? std::max(groups, mul_sat(groups_with(words),
                                                             std::size_t{2}))
                                  : groups);
        for_a_time = std::max(for_a_time, made);
    }

    TableBytes held = tables_of(into, !light, true);
    if (in.delta != nullptr) {
        const TableBytes joined = tables_of(*in.delta, !light, false);
        if (in.copies) {
            held.all = add_sat(held.all, joined.all);
            held.largest = add_sat(held.largest, joined.largest);
            bytes = add_sat(bytes, held.all);
        } else {
            bytes = add_sat(bytes, joined.join());
        }
        // Then the merge reads the delta back from its bytes first.
        if (!same)
            for_a_time = add_sat(
                for_a_time,
                mul_sat(tables_of(*in.delta, true, false).all, std::size_t{2}));
        bytes = add_sat(bytes, dataframe::agg_sketch_growth_bytes(*in.delta));
    }
    if (!light && !in.copies)
        bytes = add_sat(
            bytes, mul_sat(into.settled_cells(), sizeof(dataframe::FieldStat)));
    return add_sat(bytes, add_sat(held.growth(), for_a_time));
}

}  // namespace

const void* detail::agg_ext_vtable() { return &g_agg; }

dstd::Error PluginFold::agg_error(const AggAccum& acc, dstd::StringView what,
                                  const dstd::Error& error) const {
    return dstd::Error::from_format<"plugin '{}' agg '{}' {}: {}">(
        error.condition(), plugin_label(), acc.name, what, error.message());
}

dstd::Result<::dftu_agg*> PluginFold::agg_new(
    dstd::StringView name, dstd::Span<const char* const> key_names,
    dstd::Span<const ::dftu_agg_col> specs) {
    if (is_host_namespace(name)) {
        return common::make_error<
            "plugin '{}' agg '{}' refused: the 'dftu.' namespace belongs to "
            "the host">(common::ErrorCode::InvalidArgument, plugin_label(),
                        name);
    }
    std::uint64_t key = dftracer::utils::dstd::hash::fnv1a_hash(name);
    if (dstd::UniquePtr<AggAccum>* slot = aggs_.find(key))
        return reinterpret_cast<::dftu_agg*>(slot->get());

    dstd::Vector<dstd::String> value_names;
    auto column_index = [&](dstd::StringView col) -> std::int32_t {
        for (std::size_t i = 0; i < value_names.size(); ++i)
            if (value_names[i] == col) return static_cast<std::int32_t>(i);
        value_names.emplace_back(col);
        return static_cast<std::int32_t>(value_names.size() - 1);
    };

    dstd::Vector<dataframe::AggSpec> aspecs;
    aspecs.reserve(specs.size());
    for (std::uint32_t i = 0; i < specs.size(); ++i) {
        if (specs[i].op < DFTU_AGG_COUNT || specs[i].op > DFTU_AGG_REGR_R2) {
            return common::make_error<
                "plugin '{}' agg '{}' aggregate {} has an out-of-range op "
                "code {}">(common::ErrorCode::InvalidArgument, plugin_label(),
                           name, i, specs[i].op);
        }
        if (!specs[i].out || !specs[i].out[0]) {
            return common::make_error<
                "plugin '{}' agg '{}' aggregate {} is missing an output "
                "name">(common::ErrorCode::InvalidArgument, plugin_label(),
                        name, i);
        }
        dataframe::AggSpec s;
        s.op = static_cast<dataframe::AggOp>(specs[i].op);
        s.value_col = specs[i].value ? column_index(specs[i].value) : -1;
        s.out = specs[i].out;
        s.param = specs[i].param;
        s.by_col = specs[i].by ? column_index(specs[i].by) : -1;
        aspecs.push_back(std::move(s));
    }

    dstd::UniquePtr<AggAccum>* slot = aggs_.get_or_create(key, [&] {
        auto acc = dstd::make_unique<AggAccum>();
        acc->name = dstd::String(name);
        acc->key_names.reserve(key_names.size());
        for (const char* key_name : key_names)
            acc->key_names.emplace_back(key_name ? key_name : "");
        acc->value_names = std::move(value_names);
        acc->value_errors =
            std::any_of(aspecs.begin(), aspecs.end(), [](const auto& spec) {
                return spec.op == dataframe::AggOp::SetUnion;
            });
        acc->summed = dataframe::agg_float_sum_columns(aspecs);
        acc->state = dataframe::agg_new(std::move(aspecs));
        // The host compares the budget, because it counts the open batch too.
        // The spiller then writes whatever state it is given.
        acc->budget = memory::resolve_spill_budget(memory_budget_);
        acc->spiller = dataframe::AggSpiller(1);
        return acc;
    });
    return reinterpret_cast<::dftu_agg*>(slot->get());
}

dstd::Result<void> PluginFold::agg_accumulate(::dftu_agg* a,
                                              const ::dftu_dataframe* df) {
    if (!a || !df) {
        const auto refused = common::make_error<
            "plugin '{}' agg_accumulate: the accumulator and the frame are "
            "required">(common::ErrorCode::InvalidArgument, plugin_label());
        txn_->fail(refused.error());
        return refused;
    }
    AggAccum& acc = *reinterpret_cast<AggAccum*>(a);
    if (!acc.state) return {};

    // Series wraps and frees each shared handle; a missing column yields a null
    // handle, so skip the whole batch rather than accumulate a partial key.
    AggFrame frame;
    frame.columns.reserve(acc.key_names.size() + acc.value_names.size());
    for (const auto* names : {&acc.key_names, &acc.value_names}) {
        for (const dstd::String& name : *names) {
            dftu_series* column = dftu_dataframe_column(df, name.c_str());
            if (!column) return {};
            frame.columns.emplace_back(column);
        }
    }
    // Explicit, since a zero-key accumulator (the scalar case) has no key
    // column for the engine to size the batch from.
    frame.rows = dftu_dataframe_num_rows(df);

    const bool one_call = !txn_->is_open();
    if (one_call) txn_->open(false);
    txn_->touch(acc);
    dstd::Result<void> taken;
    // A fold that cannot fail waits until the store took the batch, and then
    // goes straight into the live state.
    if (!acc.delta && folds_surely(acc, frame))
        acc.staged.push_back(std::move(frame));
    else
        taken = agg_fold_delta(acc, frame);
    if (!taken) txn_->fail(taken.error());
    if (one_call) {
        if (taken) taken = commit_batch(nullptr);
        txn_->close();
    }
    return taken;
}

dstd::Result<void> PluginFold::agg_ask_room(AggAccum& acc, std::size_t bytes) {
    acc.room = memory::detail::current_pool().try_reserve(bytes);
    if (acc.room) return {};
    return agg_error(acc, "accumulate",
                     dstd::Error::from_format<
                         "no memory for the {} bytes that the batch can add">(
                         dstd::Condition::OutOfMemory, bytes));
}

dstd::Result<void> PluginFold::agg_fold(AggAccum& acc,
                                        dataframe::AggState& into,
                                        const AggFrame& frame) {
    dstd::Vector<const dataframe::Series*> columns = pointers_of(frame);
    dstd::Vector<dataframe::Series> flat;
    for (const dataframe::Series*& c : columns) {
        if (read_in_place(*c->handle())) continue;
        if (flat.empty()) flat.reserve(columns.size());
        flat.push_back(c->materialize());
        if (!flat.back().valid())
            return agg_error(acc, "accumulate",
                             dstd::Error::from_format<
                                 "a column of type '{}' cannot be made flat">(
                                 dstd::Condition::InvalidArgument,
                                 dataframe::type_name(c->type())));
        c = &flat.back();
    }
    const dstd::Span<const dataframe::Series* const> all(columns.data(),
                                                         columns.size());
    const std::size_t nkeys = acc.key_names.size();
    const auto folded = dataframe::agg_accumulate_exact(
        into, all.subspan(0, nkeys), all.subspan(nkeys),
        dstd::Span<const dataframe::AggDynInput>{}, frame.rows);
    if (!folded) return agg_error(acc, "accumulate", folded.error());
    return {};
}

dstd::Result<void> PluginFold::agg_unstage(AggAccum& acc) {
    acc.delta = dataframe::agg_new(dataframe::agg_specs(*acc.state));
    const dstd::Vector<AggFrame> frames = std::exchange(acc.staged, {});
    // In the order of the calls: a row picked by place depends on it.
    for (const AggFrame& frame : frames) {
        if (auto folded = agg_fold_delta(acc, frame); !folded) return folded;
    }
    return {};
}

dstd::Result<void> PluginFold::agg_fold_delta(AggAccum& acc,
                                              const AggFrame& frame) {
    if (!acc.delta) {
        if (auto moved = agg_unstage(acc); !moved) return moved;
    }
    if (memory::explicit_hard_cap() != 0) {
        const bool first = dataframe::agg_group_count(*acc.delta) == 0;
        const Incoming in{dstd::Span<const AggFrame>(&frame, 1)};
        if (auto room = agg_ask_room(
                acc, room_for(*acc.delta, first ? nullptr : &acc.delta_types,
                              in, acc.key_names.size(), acc.summed));
            !room)
            return room;
        acc.room.release();
    }
    if (auto folded = agg_fold(acc, *acc.delta, frame); !folded) return folded;
    acc.delta_types = types_in(*acc.delta, types_of(frame));
    return {};
}

dstd::Result<void> PluginFold::agg_make_room(AggAccum& acc, std::size_t extra) {
    if (acc.budget == memory::NO_SPILL_BUDGET ||
        dataframe::agg_group_count(*acc.state) == 0)
        return {};
    const std::size_t live = dataframe::agg_approx_bytes(*acc.state);
    if (dstd::bits::add_sat(live, extra) <= acc.budget) return {};
    if (memory::explicit_hard_cap() != 0) {
        // The spill sorts the groups through index tables of a word for each,
        // frees those and then ends the short form of the state.
        constexpr std::size_t SORT_TABLES = 5;
        const auto groups =
            static_cast<std::size_t>(dataframe::agg_group_count(*acc.state));
        const std::size_t need = std::max(
            dstd::bits::mul_sat(groups, SORT_TABLES * sizeof(std::int64_t)),
            dstd::bits::mul_sat(acc.state->settled_cells(),
                                sizeof(dataframe::FieldStat)));
        if (auto room = agg_ask_room(acc, need); !room) return room;
        acc.room.release();
    }
    auto spilled = acc.spiller.maybe_spill(acc.state);
    if (!spilled.has_value()) return agg_error(acc, "spill", spilled.error());
    return {};
}

dstd::Result<void> PluginFold::agg_prepare(AggAccum& acc) {
    const auto checked = [&](const dataframe::AggState& state) {
        const dstd::Result<void> ok = dataframe::agg_check(state);
        return ok ? dstd::Result<void>()
                  : agg_error(acc, "accumulate", ok.error());
    };
    if (acc.delta) {
        if (auto ok = checked(*acc.delta); !ok) return ok;
    }
    const ColumnTypes* const live = acc.types ? &*acc.types : nullptr;
    const bool copies =
        acc.delta && dataframe::agg_group_count(*acc.state) != 0 &&
        !(live != nullptr &&
          merges_surely(*live, acc.key_names.size(), acc.delta_types));
    const bool capped = memory::explicit_hard_cap() != 0;
    std::size_t need =
        acc.delta ? dataframe::agg_approx_bytes(*acc.delta) : std::size_t{0};
    if (capped && dataframe::agg_group_count(*acc.state) != 0)
        need = room_for(
            *acc.state, live,
            {dstd::Span<const AggFrame>(acc.staged.data(), acc.staged.size()),
             acc.delta.get(), &acc.delta_types, copies},
            acc.key_names.size(), acc.summed);
    // Before any copy of the live state, which a spill would waste.
    if (auto room = agg_make_room(acc, need); !room) return room;
    if (dataframe::agg_group_count(*acc.state) == 0) {
        // The batch becomes the live state, so it folds here, where it may
        // fail, and not after the store commit.
        if (acc.delta) return {};
        if (auto folded = agg_unstage(acc); !folded) return folded;
        return checked(*acc.delta);
    }
    if (capped) {
        if (auto room = agg_ask_room(acc, need); !room) return room;
    }
    if (!copies) return {};
    // Other column types can refuse the merge, so it runs on a copy.
    acc.room.release();
    ++acc.copies;
    acc.next = dataframe::agg_new(dataframe::agg_specs(*acc.state));
    dataframe::agg_merge(*acc.next, *acc.state);
    dataframe::agg_merge(*acc.next, *acc.delta);
    if (auto ok = checked(*acc.next); !ok) return ok;
    acc.delta_types = types_in(*acc.next, std::move(acc.delta_types));
    return {};
}

dstd::Result<void> PluginFold::agg_apply(AggAccum& acc) {
    acc.room.release();
    if (acc.next ||
        (acc.delta && dataframe::agg_group_count(*acc.state) == 0)) {
        acc.state = std::move(acc.next ? acc.next : acc.delta);
        acc.types = std::move(acc.delta_types);
    } else if (acc.delta) {
        dataframe::agg_merge(*acc.state, *acc.delta);
        if (!(*acc.types == acc.delta_types))
            acc.types = types_in(*acc.state, std::move(*acc.types));
    }
    bool other_types = false;
    for (const AggFrame& frame : acc.staged) {
        if (auto folded = agg_fold(acc, *acc.state, frame); !folded)
            return folded;
        other_types = other_types || frame.other_types;
    }
    // A fold of other types can widen the columns of the live state.
    if (other_types) acc.types = types_in(*acc.state, std::move(*acc.types));
    return {};
}

dstd::Result<void> PluginFold::agg_join(AggAccum& to, AggAccum& from) {
    const Incoming in{
        {}, from.state.get(), from.types ? &*from.types : nullptr};
    const auto need = [&] {
        return room_for(*to.state, to.types ? &*to.types : nullptr, in,
                        to.key_names.size(), to.summed);
    };
    if (memory::explicit_hard_cap() != 0) {
        if (auto room = agg_make_room(to, need()); !room) return room;
        if (auto room = agg_ask_room(to, need()); !room) return room;
        to.room.release();
    }
    dataframe::agg_merge(*to.state, *from.state);
    // The two may have met other column types.
    if (to.types && from.types)
        to.types = types_in(*to.state, std::move(*to.types));
    else
        to.types.reset();
    // The worker's spilled runs are part of its aggregate, so the master takes
    // them over with the in-memory half.
    to.spiller.adopt(from.spiller);
    return agg_make_room(to, 0);
}

// Cross-plugin reads see only what a plugin that already finalized published.
// The fold order puts every provider before its consumers, so a declared name
// is always there; an undeclared one reads back null rather than this fold's
// own partial state.
dstd::Result<::dftu_dataframe*> PluginFold::agg_result(
    dstd::StringView name) const {
    if (!results_) return nullptr;
    auto it =
        results_->aggs.find(dftracer::utils::dstd::hash::fnv1a_hash(name));
    if (it == results_->aggs.end() || !it->second) return nullptr;
    auto frame = finalize_to_frame(*it->second);
    if (!frame) {
        return dstd::Error::from_format<"plugin '{}' agg_result '{}': {}">(
            frame.error().condition(), plugin_label(), name,
            frame.error().message());
    }
    return *frame;
}

const AggAccum* PluginFold::find_agg(dstd::StringView name) const {
    const std::uint64_t key = dftracer::utils::dstd::hash::fnv1a_hash(name);
    auto it = aggs_.index().find(key);
    return it == aggs_.index().end() ? nullptr : aggs_[it->second].get();
}

std::size_t PluginFold::agg_spill_runs(dstd::StringView name) const {
    const AggAccum* const acc = find_agg(name);
    return acc ? acc->spiller.runs() : 0;
}

std::size_t PluginFold::agg_state_copies(dstd::StringView name) const {
    const AggAccum* const acc = find_agg(name);
    return acc ? acc->copies : 0;
}

void PluginFold::publish_aggs() {
    if (!results_) return;
    for (const auto& [key, idx] : aggs_.index()) {
        dstd::UniquePtr<AggAccum>& acc = aggs_[idx];
        if (!acc || !acc->state) continue;
        auto owner = results_->owners.find(key);
        if (owner != results_->owners.end() && owner->second != plugin_name_) {
            DFTRACER_UTILS_LOG_ERROR(
                "Plugin '{}' accumulator '{}' refused: '{}' already published "
                "that name; agg_result would return whichever finalized last. "
                "Names are lowercased, so two identifiers differing only in "
                "case collide here",
                plugin_name_, acc->name, owner->second);
            continue;
        }
        results_->aggs[key] = acc.get();
        results_->owners[key] = plugin_name_;
    }
}

dstd::Result<void> PluginFold::materialize_aggs() {
    if (!named_results_) return {};
    for (dstd::UniquePtr<AggAccum>& acc : aggs_) {
        if (!acc) continue;
        auto frame = finalize_to_frame(*acc);
        if (!frame) {
            return dstd::Error::from_format<
                "plugin '{}' agg '{}' finalize: {}">(frame.error().condition(),
                                                     plugin_label(), acc->name,
                                                     frame.error().message());
        }
        if (*frame != nullptr)
            named_results_->emit_frame(acc->name.c_str(), *frame);
    }
    return {};
}

}  // namespace dftracer::utils::plugins::host
