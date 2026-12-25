// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/views/aggfold.h>
#include <dftracer/utils/trace/views/batch_bridge.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/index_rule_fold.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_agg_partials.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <dftracer/utils/trace/views/view_source.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <iterator>
#include <limits>

namespace dftracer::utils::trace::views::detail {

// Hidden columns the shared derivation materializes on top of the base frame.
// Both the streaming path (prepare_engine_group's with_column exprs) and the
// fused fold (build_agg_input_frame) key/scale on these exact names.
static constexpr const char* SCALED_TS_COL = "__view_agg_engine_scaled_ts";
static constexpr const char* SCALED_DUR_COL = "__view_agg_engine_scaled_dur";
static constexpr const char* SCALED_TE_COL = "__view_agg_engine_scaled_te";
static constexpr const char* CAT_KEY_COL = "__view_agg_engine_cat_key";
static constexpr const char* BUCKET_KEY_COL = "__view_agg_engine_time_bucket";

namespace {

// The frame column name the raw scan produces for `field` fed as a value/by
// column: a top-level field keeps its name, an arg field becomes args.<name>
// (canonical_row_column_name), so the group_by references the column the scan
// emits. Empty field stays empty (Count()'s neutral value column). A
// path-decoded record's field is named by its path.
dstd::String value_col_name(dstd::StringView field, bool by_path) {
    return field.empty()
               ? dstd::String()
               : dstd::String(canonical_row_column_name(field, by_path));
}

// A field agg_field_typed_t/agg_field_t derives instead of reading straight
// (size = io-cat byte size, te = ts+dur). The raw scan builds it as a typed
// derived column (AGG_DERIVED_PREFIX / derived_agg_column) rather than reading
// a stored field. A path-decoded record has no derived fields.
bool is_derived_field(dstd::StringView f, bool by_path) {
    return !by_path && (f == "size" || f == "te");
}

// The frame column name a value/by field's group agg reads: a derived field
// (size/te) keeps its own name (build_row_frame emits it under that name from
// the derived token), any other field maps through value_col_name.
dstd::String value_col(dstd::StringView field, bool by_path) {
    return is_derived_field(field, by_path) ? dstd::String(field)
                                            : value_col_name(field, by_path);
}

// The raw-scan select token that produces a value/by field's column: a derived
// field routes through AGG_DERIVED_PREFIX (a typed derived column), any other
// field is selected by its own name. Empty field stays empty.
dstd::String value_select_token(dstd::StringView field, bool by_path) {
    if (field.empty()) return dstd::String();
    if (!is_derived_field(field, by_path)) return dstd::String(field);
    dstd::String token(AGG_DERIVED_PREFIX);
    token.append(field);
    return token;
}

bool has_occupancy(const ViewPlan& plan) {
    return std::any_of(plan.agg.begin(), plan.agg.end(),
                       [](const AggSpec& s) { return is_occupancy_op(s.op); });
}

// The raw [lo, hi) a windowed occupancy plan clips its intervals to; ts is
// integral, so the window's start rule lo <= ts < hi holds on the ceilings.
dstd::Optional<dstd::Pair<std::uint64_t, std::uint64_t>> occupancy_window(
    const ViewPlan& plan) {
    if (!plan.time_range || !has_occupancy(plan)) return dstd::nullopt;
    auto edge = [](double v) {
        return v > 0 ? static_cast<std::uint64_t>(std::ceil(v))
                     : std::uint64_t{0};
    };
    return dstd::make_pair(edge(plan.time_range->first),
                           edge(plan.time_range->second));
}

// Occupancy over a window or in buckets is bounded by them at finalize
// (agg_clip_occupancy), which needs the whole AggState.
bool clips_occupancy(const ViewPlan& plan) {
    return (plan.time_range || plan.time_bucket_us > 0) && has_occupancy(plan);
}

// ts/dur/te accumulate in the unrounded time_scale domain (agg_fold.h's
// field_scaled); a value agg over one needs the engine-side rescale path.
bool is_scaled_field(dstd::StringView f) {
    return f == "ts" || f == "dur" || f == "te";
}

// One row per dialect AggOp, exhaustive so -Wswitch names a new op: the engine
// code, which from_agg_op turns into the public selector.
dataframe::AggOp to_engine_op(AggOp op) {
    switch (op) {
        case AggOp::Count:
            return dataframe::AggOp::Count;
        case AggOp::Sum:
            return dataframe::AggOp::Sum;
        case AggOp::Min:
            return dataframe::AggOp::Min;
        case AggOp::Max:
            return dataframe::AggOp::Max;
        case AggOp::Mean:
            return dataframe::AggOp::Mean;
        case AggOp::Var:
            return dataframe::AggOp::Var;
        case AggOp::Std:
            return dataframe::AggOp::Std;
        case AggOp::Skew:
            return dataframe::AggOp::Skew;
        case AggOp::Kurt:
            return dataframe::AggOp::Kurt;
        case AggOp::SumSq:
            return dataframe::AggOp::SumSq;
        case AggOp::Pct:
            return dataframe::AggOp::Pct;
        case AggOp::Hist:
            return dataframe::AggOp::Hist;
        case AggOp::ArgMax:
            return dataframe::AggOp::ArgMax;
        case AggOp::SetUnion:
            return dataframe::AggOp::SetUnion;
        case AggOp::Busy:
            return dataframe::AggOp::Busy;
        case AggOp::Concurrency:
            return dataframe::AggOp::Concurrency;
        case AggOp::Utilization:
            return dataframe::AggOp::Utilization;
        case AggOp::Active:
            return dataframe::AggOp::Active;
    }
    dstd::fatal("agg engine: unknown aggregate op");
}

dataframe::Agg to_engine_agg(AggOp op) {
    return dataframe::from_agg_op(to_engine_op(op));
}

dataframe::GroupAgg to_group_agg(const AggSpec& spec, bool by_path) {
    dataframe::GroupAgg g;
    g.op = to_engine_agg(spec.op);
    g.out = agg_col_name(spec);
    g.param = spec.q;
    if (spec.op == AggOp::ArgMax) {
        g.column = value_col(spec.field, by_path);
        g.by = value_col(spec.by, by_path);
    } else if (is_occupancy_op(spec.op)) {
        // Occupancy has no value field; it reads the raw (ts, dur) pair, with
        // the endpoint-snap tolerance carried in param.
        g.column = "ts";
        g.by = "dur";
    } else if (spec.op == AggOp::Count) {
        // Count() is the group row count; Count(field) counts only the
        // field-present rows, which the engine's CountValid reads from the
        // field's per-group stat (FieldStat::n).
        if (!spec.field.empty()) {
            g.op = dataframe::Agg::CountValid;
            g.column = value_col(spec.field, by_path);
        }
    } else {
        g.column = value_col(spec.field, by_path);
    }
    return g;
}

// The final group-key column must be a String (group keys are text), but
// agg_finalize keeps a non-string key's native type (Int64/Uint64/Float64).
// Render it back to the decimal text form, keeping null keys null.
dataframe::Series key_column_to_string(const dataframe::Series& col) {
    using dataframe::TypeId;
    const std::int64_t n = col.length();
    dstd::Vector<dstd::String> vals(static_cast<std::size_t>(n));
    switch (col.type()) {
        case TypeId::String:
            return col.share();
        case TypeId::Int64: {
            const std::int64_t* d = col.data<std::int64_t>();
            for (std::int64_t i = 0; i < n; ++i)
                vals[static_cast<std::size_t>(i)] = dstd::to_string(d[i]);
            break;
        }
        case TypeId::Uint64: {
            const std::uint64_t* d = col.data<std::uint64_t>();
            for (std::int64_t i = 0; i < n; ++i)
                vals[static_cast<std::size_t>(i)] = dstd::to_string(d[i]);
            break;
        }
        case TypeId::Float64: {
            const double* d = col.data<double>();
            for (std::int64_t i = 0; i < n; ++i)
                vals[static_cast<std::size_t>(i)] =
                    dftracer::utils::dstd::double_text(d[i]);
            break;
        }
        default:
            dstd::fatal("agg engine: unexpected group-key column type");
    }
    dstd::Vector<dstd::StringView> views(vals.begin(), vals.end());
    if (col.null_count() == 0)
        return dataframe::Series::strings(
            dstd::Span<const dstd::StringView>(views));
    dstd::Vector<std::uint8_t> vbits((static_cast<std::size_t>(n) + 7) / 8, 0);
    for (std::int64_t i = 0; i < n; ++i)
        if (!col.is_null(i))
            vbits[static_cast<std::size_t>(i) >> 3] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    return dataframe::Series::strings(dstd::Span<const dstd::StringView>(views),
                                      vbits.data());
}

// Keys whose group column is an opaque identifier the post-aggregation re-key
// pass relabels to a human-readable name: fhash/hhash for file and host keys,
// pid for Rank (the `ranks` row set keys on pid).
bool key_is_resolved(GroupKey::Kind kind) {
    return kind == GroupKey::Kind::FilePath ||
           kind == GroupKey::Kind::FileName ||
           kind == GroupKey::Kind::HostName || kind == GroupKey::Kind::Rank;
}

// The raw scan/group-by field a key groups on: fhash/hhash for a resolved
// name key (the fold groups on the hash, a bijection, and relabels to the
// resolved name only after aggregation), pid for Rank (the rank map keys on
// pid, matching agg_fold.h's append_group_dim; a path plan's entity role
// instead), a group-key-string sentinel for
// an Arg/Field key (rendered like the engine agg path, then relabeled to
// group_col_name after aggregation), else the key's own column.
// Which group keys of a path-decoded `plan` read a field of mixed JSON types;
// each keys on the value's JSON text and gives a JSON key column.
dstd::Result<dstd::Vector<char>> json_keys(const ViewPlan& plan) {
    dstd::Vector<char> out(plan.group_by.size(), 0);
    if (!plan_by_path(plan)) return out;
    const auto plain_field = [](const GroupKey& gk) {
        return (gk.kind == GroupKey::Kind::Field ||
                gk.kind == GroupKey::Kind::Arg) &&
               gk.transform == GroupKey::Transform::None;
    };
    if (std::none_of(plan.group_by.begin(), plan.group_by.end(), plain_field))
        return out;
    const auto columns = scan::json_columns(plan);
    if (!columns) return columns.error();
    const auto& json = *columns;
    if (!json) return out;
    for (std::size_t j = 0; j < plan.group_by.size(); ++j)
        out[j] = plain_field(plan.group_by[j]) &&
                 json->count(plan.group_by[j].arg) != 0;
    return out;
}

dstd::String key_group_field(const GroupKey& gk) {
    switch (gk.kind) {
        case GroupKey::Kind::FilePath:
        case GroupKey::Kind::FileName:
            return "fhash";
        case GroupKey::Kind::HostName:
            return "hhash";
        case GroupKey::Kind::Rank:
            return gk.arg.empty() ? dstd::String("pid") : gk.arg;
        case GroupKey::Kind::Arg:
            return dstd::String(AGG_KEY_ARG_PREFIX) + gk.arg;
        case GroupKey::Kind::Field:
            return dstd::String(AGG_KEY_FIELD_PREFIX) + gk.arg;
        case GroupKey::Kind::Expr:
            return gk.arg;
        default:
            return group_col_name(gk);
    }
}

// Whether `gk` groups on a sentinel key column, whose null (a missing or
// JSON-null value) is its own group and stays null in the output.
bool key_is_nullable(const GroupKey& gk) {
    return gk.kind == GroupKey::Kind::Arg || gk.kind == GroupKey::Kind::Field;
}

// A String column of `cell(r)` for each row of `src`; a nullable key keeps its
// null cells null.
template <class Cell>
dataframe::Series group_key_column(const dataframe::Series& src,
                                   bool nullable_key, Cell&& cell) {
    const std::int64_t n = src.length();
    const bool nullable = nullable_key && src.null_count() > 0;
    dstd::Vector<dstd::String> vals(static_cast<std::size_t>(n));
    dstd::Vector<std::uint8_t> vbits(
        nullable ? (static_cast<std::size_t>(n) + 7) / 8 : 0, 0);
    for (std::int64_t r = 0; r < n; ++r) {
        if (nullable) {
            if (src.is_null(r)) continue;
            vbits[static_cast<std::size_t>(r) >> 3] |=
                static_cast<std::uint8_t>(1u << (r & 7));
        }
        vals[static_cast<std::size_t>(r)] = cell(r);
    }
    dstd::Vector<dstd::StringView> views(vals.begin(), vals.end());
    return dataframe::Series::strings(dstd::Span<const dstd::StringView>(views),
                                      nullable ? vbits.data() : nullptr);
}

// Resolve one already-stringified hash group-key column to its resolved name,
// matching resolve_group_keys/resolve_group_value exactly (same GroupResolver,
// same FileName-from-FilePath basename derivation).
dataframe::Series resolve_key_column(
    const dataframe::Series& hashes,
    const dftracer::utils::trace::index::plan::GroupResolver& resolver,
    const GroupKey& gk) {
    return group_key_column(hashes, key_is_nullable(gk), [&](std::int64_t i) {
        return resolve_group_value(resolver, gk,
                                   dstd::String(hashes.string_at(i)));
    });
}

// One raw group-key column cell rendered as the engine agg path builds its
// key: a String cell verbatim, an integer cell as decimal, a null cell as the
// empty string (the caller keeps a nullable key's null cell null).
dstd::String cell_to_key_string(const dataframe::Series& col, std::int64_t r) {
    using dataframe::TypeId;
    if (col.is_null(r)) return dstd::String();
    switch (col.type()) {
        case TypeId::String:
            return dstd::String(col.string_at(r));
        case TypeId::Int64:
            return dstd::to_string(col.data<std::int64_t>()[r]);
        case TypeId::Uint64:
            return dstd::to_string(col.data<std::uint64_t>()[r]);
        default:
            dstd::fatal("agg engine: unexpected transform key-column type");
    }
}

// The pre-transform value of group key `gk` for one raw cell, matching the
// engine agg path (resolve_group_keys: resolve_group_value after the fold's key
// rendering). A resolved-name key resolves its hash (or keeps the raw hash when
// no resolver is loaded); cat is lowercased like agg_fold.h's append_group_dim;
// the rest keep their rendered value.
dstd::String transform_key_base(
    const GroupKey& gk, dstd::String raw,
    const dftracer::utils::trace::index::plan::GroupResolver* resolver) {
    if (key_is_resolved(gk.kind))
        return resolver ? resolve_group_value(*resolver, gk, raw) : raw;
    if (gk.kind == GroupKey::Kind::Cat)
        ::dftracer::utils::common::detail::lower_ascii(raw);
    return raw;
}

dataframe::AggOp to_dyn_op(AggOp op) {
    if (!is_dyn_reduction(op))
        dstd::fatal("agg engine: op has no per-arg dyn reduction");
    return to_engine_op(op);
}

// The dyn reductions for an auto_numeric_metrics plan, matching the canonical
// dyn columns: an empty numeric_arg_aggs is the legacy bare-named per-arg mean;
// each explicit reduction becomes one AggDynSpec whose out_prefix (dyn_col_name
// with an empty key) gives the finalized column name out_prefix + arg.
dstd::Vector<dataframe::AggDynSpec> build_dyn_specs(const ViewPlan& plan) {
    dstd::Vector<dataframe::AggDynSpec> out;
    if (!plan.auto_numeric_metrics) return out;
    if (plan.numeric_arg_aggs.empty()) {
        out.push_back({dataframe::AggOp::Mean, 0.0, dstd::String()});
        return out;
    }
    for (const AggSpec& r : plan.numeric_arg_aggs)
        out.push_back(
            {to_dyn_op(r.op), r.q,
             dstd::String(dstd::StringView(dyn_col_name(r, dstd::String())))});
    return out;
}

// The shared engine-aggregation tail (dyn reorder/fixes, key rendering,
// busy_cell_us, resolver relabel), matching the canonical layout byte-for-byte.
// `r` arrives
// from agg_finalize as [keys, value specs, text specs, dyn]; `dyn_specs` are
// the AggState's dyn side-table reductions.
dstd::Result<dataframe::DataFrame> finalize_engine_frame(
    dataframe::DataFrame r, const ViewPlan& plan,
    dstd::Span<const dataframe::AggDynSpec> dyn_specs) {
    const std::size_t ng = plan.group_by.size();
    const std::size_t off = plan.time_bucket_us > 0 ? 1 : 0;
    dstd::Vector<dstd::String> key_names(ng);
    dstd::Vector<char> key_transformed(ng, 0);
    for (std::size_t j = 0; j < ng; ++j) {
        key_names[j] = group_col_name(plan.group_by[j]);
        key_transformed[j] =
            plan.group_by[j].transform != GroupKey::Transform::None ? 1 : 0;
    }
    dstd::Optional<std::size_t> cat_pos;
    for (std::size_t j = 0; j < ng; ++j)
        if (plan.group_by[j].kind == GroupKey::Kind::Cat && !key_transformed[j])
            cat_pos = j;
    std::size_t n_plan_value = 0, n_plan_text = 0;
    for (const auto& s : plan.agg) {
        if (s.op == AggOp::ArgMax || s.op == AggOp::SetUnion)
            ++n_plan_text;
        else
            ++n_plan_value;
    }
    if (plan.agg.empty()) n_plan_value = 1;
    const std::size_t fixed = off + ng + n_plan_value + n_plan_text;
    if (r.columns.size() < fixed || r.names.size() != r.columns.size())
        dstd::fatal("agg engine: the grouped result does not fit the plan");

    // agg_finalize appends dyn last; the canonical layout slots it between the
    // value and text columns. Rotate the [value..end) tail so [text, dyn]
    // becomes [dyn,
    // text], then build the post-finalize dyn fixes from the reductions.
    const std::size_t dyn_count = r.columns.size() - fixed;
    const std::size_t dyn_at = off + ng + n_plan_value;
    if (dyn_count && n_plan_text) {
        const auto first = static_cast<std::ptrdiff_t>(dyn_at);
        const auto mid = static_cast<std::ptrdiff_t>(dyn_at + n_plan_text);
        const auto last =
            static_cast<std::ptrdiff_t>(dyn_at + n_plan_text + dyn_count);
        std::rotate(r.names.begin() + first, r.names.begin() + mid,
                    r.names.begin() + last);
        std::rotate(r.columns.begin() + first, r.columns.begin() + mid,
                    r.columns.begin() + last);
    }
    dstd::Vector<DynFix> dyn;
    for (std::size_t k = 0; k < dyn_count && !dyn_specs.empty(); ++k) {
        const dataframe::AggDynSpec& sp = dyn_specs[k % dyn_specs.size()];
        dyn.push_back({dstd::String(r.names[dyn_at + k].view()),
                       sp.op == dataframe::AggOp::Pct,
                       sp.op == dataframe::AggOp::Count});
    }
    const std::size_t n_value_cols = n_plan_value + dyn_count;

    if (off) r.names[0] = dstd::SharedString{"time_bucket"};
    if (cat_pos) r.names[off + *cat_pos] = dstd::SharedString{"cat"};
    for (std::size_t j = 0; j < ng; ++j) {
        const GroupKey::Kind k = plan.group_by[j].kind;
        if (key_transformed[j] || k == GroupKey::Kind::Arg ||
            k == GroupKey::Kind::Field || k == GroupKey::Kind::Expr)
            r.names[off + j] = dstd::SharedString{key_names[j]};
    }
    const auto json_of_keys = json_keys(plan);
    if (!json_of_keys) return json_of_keys.error();
    const dstd::Vector<char>& json = *json_of_keys;
    for (std::size_t i = 0; i < off + ng; ++i)
        if (i < off || plan.group_by[i - off].kind != GroupKey::Kind::Expr) {
            r.columns[i] = key_column_to_string(r.columns[i]);
            if (i >= off && json[i - off])
                r.columns[i] = r.columns[i].as_json();
        }

    const bool occ_cell_col =
        std::any_of(plan.agg.begin(), plan.agg.end(), [](const AggSpec& s) {
            return s.op == AggOp::Busy || s.op == AggOp::Concurrency ||
                   s.op == AggOp::Utilization;
        });
    if (occ_cell_col) {
        const std::int64_t nrows = r.num_rows();
        dstd::Vector<std::int64_t> cell(
            static_cast<std::size_t>(nrows),
            static_cast<std::int64_t>(plan.occ_cell_us));
        const std::size_t at = off + ng + n_value_cols;
        r.names.insert(r.names.begin() + static_cast<std::ptrdiff_t>(at),
                       dstd::SharedString{"busy_cell_us"});
        r.columns.insert(r.columns.begin() + static_cast<std::ptrdiff_t>(at),
                         dataframe::Series::flat_i64(cell.data(), nrows));
    }

    bool needs_resolver = false;
    for (std::size_t j = 0; j < ng; ++j)
        needs_resolver =
            needs_resolver ||
            (key_is_resolved(plan.group_by[j].kind) && !key_transformed[j]);
    if (needs_resolver) {
        const dstd::SharedPtr<
            const dftracer::utils::trace::index::plan::GroupResolver>
            resolver = ensure_resolver(plan);
        for (std::size_t j = 0; j < ng; ++j) {
            if (!key_is_resolved(plan.group_by[j].kind) || key_transformed[j])
                continue;
            const std::size_t idx = off + j;
            r.columns[idx] =
                resolve_key_column(r.columns[idx], *resolver, plan.group_by[j]);
            r.names[idx] = dstd::SharedString{key_names[j]};
        }
    }

    for (const DynFix& d : dyn) {
        if (!d.pct) continue;
        const std::int64_t ci = r.column_index(d.out);
        if (ci < 0) continue;
        dataframe::Series& col = r.columns[static_cast<std::size_t>(ci)];
        if (col.type() != dataframe::TypeId::Float64) continue;
        const std::int64_t n = col.length();
        const double* src = col.data<double>();
        dstd::Vector<double> vals(static_cast<std::size_t>(n));
        for (std::int64_t i = 0; i < n; ++i)
            vals[static_cast<std::size_t>(i)] =
                std::isnan(src[i]) ? 0.0 : src[i];
        col = dataframe::Series::flat_f64(vals.data(), n);
    }
    for (const DynFix& d : dyn) {
        if (!d.count) continue;
        const std::int64_t ci = r.column_index(d.out);
        if (ci < 0) continue;
        dataframe::Series& col = r.columns[static_cast<std::size_t>(ci)];
        if (col.type() != dataframe::TypeId::Int64) continue;
        const std::int64_t n = col.length();
        const std::int64_t* src = col.data<std::int64_t>();
        dstd::Vector<double> vals(static_cast<std::size_t>(n));
        for (std::int64_t i = 0; i < n; ++i)
            vals[static_cast<std::size_t>(i)] = static_cast<double>(src[i]);
        col = dataframe::Series::flat_f64(vals.data(), n);
    }
    return r;
}

}  // namespace

dstd::String agg_value_base_field(dstd::StringView value_name) {
    if (value_name == SCALED_TS_COL) return "ts";
    if (value_name == SCALED_DUR_COL) return "dur";
    if (value_name == SCALED_TE_COL) return "te";
    return dstd::String(value_name);
}

dstd::Optional<dataframe::Schema> aggregated_output_schema(
    const ViewPlan& plan_in) {
    if (plan_in.auto_numeric_metrics) return dstd::nullopt;
    if (!resolve_record_schema(plan_in)) return dstd::nullopt;
    const ViewPlan plan = resolve_bucket_origin(plan_in);
    ensure_schema(plan);
    auto made = make_agg_input_spec(plan);
    if (!made) return dstd::nullopt;
    AggInputSpec& spec = *made;
    dataframe::LoweredGroupAggs lowered =
        dataframe::lower_group_aggs(spec.gaggs);
    dataframe::AggStatePtr st =
        dataframe::agg_new(std::move(lowered.specs), spec.dyn_specs);
    auto finalized = finalize_engine_result(*st, plan);
    if (!finalized) return dstd::nullopt;
    dataframe::DataFrame r = std::move(*finalized);
    // An aggregate that passes its input's values through (sum/min/max of an
    // integer field) takes the input's type, which only a scan settles.
    dstd::Vector<dstd::String> input_typed;
    for (const GroupKey& gk : plan.group_by)
        if (gk.kind == GroupKey::Kind::Expr) input_typed.push_back(gk.arg);
    for (const AggSpec& a : plan.agg)
        if (a.op == AggOp::Sum || a.op == AggOp::SumSq || a.op == AggOp::Min ||
            a.op == AggOp::Max || a.op == AggOp::ArgMax)
            input_typed.push_back(agg_col_name(a));
    dataframe::Schema s;
    s.fields.reserve(r.columns.size());
    for (std::size_t i = 0; i < r.columns.size(); ++i) {
        const bool follows_input =
            std::find(input_typed.begin(), input_typed.end(),
                      dstd::StringView(r.names[i])) != input_typed.end();
        s.fields.push_back(dataframe::Field{
            dstd::String{r.names[i].view()},
            follows_input ? dataframe::scalar(dataframe::TypeId::Unknown)
                          : r.columns[i].data_type(),
            true});
    }
    return s;
}

dstd::Result<dataframe::DataFrame> finalize_engine_result(
    const dataframe::AggState& st, const ViewPlan& plan) {
    dstd::Vector<dstd::String> names;
    names.reserve(1 + plan.group_by.size());
    if (plan.time_bucket_us > 0) names.push_back("time_bucket");
    for (const auto& gk : plan.group_by) names.emplace_back(group_col_name(gk));
    if (clips_occupancy(plan) && dataframe::agg_group_count(st) > 0) {
        const auto win = occupancy_window(plan).value_or(dstd::make_pair(
            std::uint64_t{0}, std::numeric_limits<std::uint64_t>::max()));
        dataframe::AggStatePtr clipped = dataframe::agg_clip_occupancy(
            st, win.first, win.second,
            static_cast<std::int64_t>(plan.time_bucket_us), plan.time_scale,
            static_cast<std::int64_t>(plan.bucket_origin_us));
        return finalize_engine_frame(dataframe::agg_finalize(*clipped, names),
                                     plan, build_dyn_specs(plan));
    }
    dataframe::DataFrame r = dataframe::agg_finalize(st, names);
    return finalize_engine_frame(std::move(r), plan, build_dyn_specs(plan));
}

bool scans_by_overlap(const ViewPlan& plan) {
    return occupancy_window(plan).has_value();
}

dstd::Result<AggInputSpec> make_agg_input_spec(const ViewPlan& plan) {
    AggInputSpec spec;
    const bool by_path = plan_by_path(plan);
    spec.by_path = by_path;
    const bool has_bucket = plan.time_bucket_us > 0;
    const bool has_occ = has_occupancy(plan);
    // A windowed occupancy plan scans every event overlapping the window:
    // occupancy reads the clipped interval, every other aggregate only the
    // events that start in the window.
    const auto win = occupancy_window(plan);
    auto masked = [&](dstd::StringView tok) -> dstd::String {
        return win && !tok.empty() ? window_token(win->first, win->second, tok)
                                   : dstd::String(tok);
    };
    // Path-decoded records carry their bound time and duration on the event,
    // not as "ts"/"dur" fields; an unbounded clip reads them unchanged.
    const bool role_time =
        by_path && !plan_record_schema(plan).roles.time.empty();
    const auto clip_or = [&](dstd::StringView part) -> dstd::String {
        if (win) return clip_token(win->first, win->second, part);
        if (role_time)
            return clip_token(0, std::numeric_limits<std::uint64_t>::max(),
                              part);
        return dstd::String(part);
    };
    const dstd::String clip_ts = clip_or("ts");
    const dstd::String clip_dur = clip_or("dur");

    dstd::Vector<dstd::String> key_fields;
    key_fields.reserve(plan.group_by.size());
    const auto json_of_keys = json_keys(plan);
    if (!json_of_keys) return json_of_keys.error();
    const dstd::Vector<char>& json = *json_of_keys;
    for (std::size_t j = 0; j < plan.group_by.size(); ++j)
        key_fields.push_back(json[j] ? dstd::String(AGG_KEY_JSON_PREFIX) +
                                           plan.group_by[j].arg
                                     : key_group_field(plan.group_by[j]));

    // A scaled value field (ts/dur/te) routes through a hidden pre-scaled
    // column when time_scale is non-identity and the raw scan is read unscaled.
    // Occupancy always reads raw ts/dur, so it is excluded and never rescaled.
    const bool has_scaled_value_agg =
        std::any_of(plan.agg.begin(), plan.agg.end(), [](const AggSpec& s) {
            return !is_occupancy_op(s.op) &&
                   (is_scaled_field(s.field) || is_scaled_field(s.by));
        });
    const bool needs_value_scale =
        plan.time_scale != 1.0 && (has_bucket || has_scaled_value_agg);
    auto scaled_name = [&](dstd::StringView f) -> dstd::String {
        if (!needs_value_scale) return dstd::String(f);
        if (f == "ts") return dstd::String(SCALED_TS_COL);
        if (f == "dur") return dstd::String(SCALED_DUR_COL);
        if (f == "te") return dstd::String(SCALED_TE_COL);
        return dstd::String(f);
    };

    // Auto-discovered numeric args stream as the AggState dyn side-table
    // (per-morsel dyn columns), so no name pre-scan and no dyn gaggs; the
    // reductions and the raw scan's dyn emission both key off the same specs.
    spec.dyn_specs = build_dyn_specs(plan);
    spec.emit_dyn = plan.auto_numeric_metrics;
    spec.dyn_prefix.assign(AGG_NUM_ARG_PREFIX);

    // Fixed gaggs in [value, text] order (dyn is separate); the engine emits
    // columns in gagg order.
    dstd::Vector<dataframe::GroupAgg> text_gaggs;
    if (plan.agg.empty()) {
        dataframe::GroupAgg g;
        g.op = dataframe::Agg::Count;
        g.out = agg_col_name(AggSpec(AggOp::Count));
        spec.gaggs.push_back(std::move(g));
    } else {
        auto computed_name = [&](dstd::StringView f) {
            return !f.empty() &&
                   std::any_of(
                       plan.computed.begin(), plan.computed.end(),
                       [&](const ComputedColumn& c) { return c.name == f; });
        };
        for (const auto& s : plan.agg) {
            dataframe::GroupAgg g = to_group_agg(s, by_path);
            // A computed column is read under its own name, not a row column's.
            if (computed_name(s.field)) g.column = s.field;
            if (computed_name(s.by)) g.by = s.by;
            // Occupancy reads raw ts/dur (never rescaled); every other value
            // agg over a scaled field routes to its pre-scaled column.
            if (is_occupancy_op(s.op)) {
                g.param = static_cast<double>(plan.occ_cell_us);
                g.column = clip_ts;
                g.by = clip_dur;
            } else {
                g.column = scaled_name(g.column);
                g.by = scaled_name(g.by);
                if (win) {
                    if (g.op == dataframe::Agg::Count) {
                        g.op = dataframe::Agg::CountValid;
                        g.column = window_token(win->first, win->second, "");
                    }
                    auto mask_col = [&](dstd::StringView field,
                                        dstd::String& col) {
                        if (field.empty() ||
                            (needs_value_scale && is_scaled_field(field)))
                            return;
                        col.assign(
                            masked(computed_name(field)
                                       ? field
                                       : value_select_token(field, by_path)));
                    };
                    mask_col(s.field, g.column);
                    mask_col(s.by, g.by);
                }
            }
            if (s.op == AggOp::ArgMax || s.op == AggOp::SetUnion)
                text_gaggs.push_back(std::move(g));
            else
                spec.gaggs.push_back(std::move(g));
        }
    }
    spec.gaggs.insert(spec.gaggs.end(),
                      std::make_move_iterator(text_gaggs.begin()),
                      std::make_move_iterator(text_gaggs.end()));

    // A fixed select list keeps every streamed morsel's columns identical, so
    // the streaming group_by (which resolves columns once against the schema)
    // cannot misalign. A group key selects the field it folds on (a hash for a
    // resolved-name key), not the resolved output column. A computed column is
    // not an event field: its inputs are selected instead.
    auto is_computed = [&](dstd::StringView f) {
        return std::any_of(
            plan.computed.begin(), plan.computed.end(),
            [&](const ComputedColumn& c) { return c.name == f; });
    };
    auto add_select = [&](dstd::StringView f) {
        if (f.empty()) return;
        if (std::find(spec.select.begin(), spec.select.end(), f) ==
            spec.select.end())
            spec.select.emplace_back(f);
    };
    auto add_field = [&](dstd::StringView f) {
        if (!is_computed(f)) add_select(f);
    };
    for (const dstd::String& f : key_fields) add_field(f);
    for (const ComputedColumn& c : plan.computed)
        for (const dstd::String& in : c.inputs) add_select(in);
    dstd::HashSet<dstd::String> masked_computed;
    for (const auto& s : plan.agg) {
        if (win && is_occupancy_op(s.op)) continue;
        if (win && s.op == AggOp::Count && s.field.empty())
            add_select(window_token(win->first, win->second, ""));
        // A derived value/by field (size/te) selects its typed derived column.
        for (const dstd::String* f : {&s.field, &s.by}) {
            if (win && is_computed(*f))
                masked_computed.insert(*f);
            else
                add_field(masked(value_select_token(*f, by_path)));
        }
    }
    if (has_bucket) add_field(clip_ts);
    if (has_occ) {
        add_field(clip_ts);
        add_field(clip_dur);
    }

    auto add_computed = [&](const ComputedColumn& c, bool mask) {
        dstd::Vector<std::int32_t> at;
        at.reserve(c.inputs.size());
        for (const dstd::String& in : c.inputs) {
            const dstd::String tok = mask ? masked(in) : dstd::String(in);
            add_select(tok);
            at.push_back(static_cast<std::int32_t>(
                std::find(spec.select.begin(), spec.select.end(), tok) -
                spec.select.begin()));
        }
        spec.computed.push_back({mask ? masked(c.name) : dstd::String(c.name),
                                 dataframe::expr_remap_cols(c.expr, at)});
    };
    for (const ComputedColumn& c : plan.computed) {
        add_computed(c, false);
        if (masked_computed.count(c.name)) add_computed(c, true);
    }

    // build_row_frame would pre-scale+round ts/dur; bucketing/occupancy/scaled
    // aggs need the raw values and reapply time_scale below as the fold does
    // (unrounded), so those read unscaled here.
    spec.base_time_scale =
        (has_bucket || has_occ || needs_value_scale) ? 1.0 : plan.time_scale;

    // Group-key transforms coarsen the key, so they apply before the group-by,
    // matching resolve_group_keys (resolve_group_value then
    // apply_group_transform).
    dstd::Vector<char> key_transformed(plan.group_by.size(), 0);
    dstd::Vector<dstd::String> tf_col(plan.group_by.size());
    for (std::size_t i = 0; i < plan.group_by.size(); ++i) {
        const GroupKey& gk = plan.group_by[i];
        if (gk.transform == GroupKey::Transform::None) continue;
        tf_col[i] = "__view_agg_engine_tf_" + dstd::to_string(i);
        key_transformed[i] = 1;
        spec.transforms.push_back({gk, key_fields[i], tf_col[i]});
        if (key_is_resolved(gk.kind)) spec.transform_wants_resolver = true;
    }

    spec.group_key_names.assign(key_fields.begin(), key_fields.end());
    for (std::size_t i = 0; i < plan.group_by.size(); ++i)
        if (key_transformed[i]) spec.group_key_names[i] = tf_col[i];
    // cat lowercases for grouping only, but a value agg (SetUnion(cat)) still
    // needs the raw case, so the lowered key goes to a hidden column.
    for (std::size_t i = 0; i < plan.group_by.size(); ++i) {
        if (plan.group_by[i].kind != GroupKey::Kind::Cat) continue;
        if (key_transformed[i]) continue;  // transform path lowercased it
        spec.group_key_names[i] = CAT_KEY_COL;
        spec.cat_lower_src = key_fields[i];
    }

    // Bucket key: match agg_fold.h's fold_event_over exactly. `ts` is raw; the
    // fold applies time_scale, floors (ts*scale - origin)/interval toward -inf,
    // rescales by the interval width, and shifts back by origin.
    if (has_bucket) {
        spec.bucket_ts_src = clip_ts;
        spec.bucket_scale = plan.time_scale;
        spec.bucket_interval = static_cast<double>(plan.time_bucket_us);
        spec.bucket_w = static_cast<std::int64_t>(plan.time_bucket_us);
        spec.bucket_origin = static_cast<std::int64_t>(plan.bucket_origin_us);
        spec.group_key_names.insert(spec.group_key_names.begin(),
                                    BUCKET_KEY_COL);
    }

    // Value fields that need the same unrounded time_scale (agg_fold.h's
    // field_scaled: ts/dur/te). Only the columns an agg spec references and
    // that the select actually carries are rescaled.
    if (needs_value_scale) {
        spec.value_scale = plan.time_scale;
        bool need_ts = false, need_dur = false, need_te = false;
        for (const auto& s : plan.agg) {
            if (is_occupancy_op(s.op)) continue;
            need_ts = need_ts || s.field == "ts" || s.by == "ts";
            need_dur = need_dur || s.field == "dur" || s.by == "dur";
            need_te = need_te || s.field == "te" || s.by == "te";
        }
        auto in_select = [&](dstd::StringView tok) {
            return std::find(spec.select.begin(), spec.select.end(), tok) !=
                   spec.select.end();
        };
        // Sources are select tokens (positional on the streaming path); the C++
        // path maps each to its frame column via canonical_row_column_name
        // (te's derived token becomes "te").
        if (need_ts && in_select(masked("ts")))
            spec.scale_ts_src = masked("ts");
        if (need_dur && in_select(masked("dur")))
            spec.scale_dur_src = masked("dur");
        if (need_te && in_select(masked(value_select_token("te", by_path))))
            spec.scale_te_src = masked(value_select_token("te", by_path));
    }

    return spec;
}

// Read numeric cell `r` of `c` (Uint64/Int64/Float64) as a double, for the
// unrounded time_scale rescale/bucket floor.
static double cell_as_double(const dataframe::Series& c, std::int64_t r) {
    switch (c.type()) {
        case dataframe::TypeId::Uint64:
            return static_cast<double>(c.data<std::uint64_t>()[r]);
        case dataframe::TypeId::Int64:
            return static_cast<double>(c.data<std::int64_t>()[r]);
        case dataframe::TypeId::Float64:
            return c.data<double>()[r];
        default:
            dstd::fatal("agg engine: unexpected numeric column type");
    }
}

static void append_transform_columns(
    dataframe::DataFrame& frame,
    dstd::Span<const AggInputSpec::Transform> transforms,
    const dftracer::utils::trace::index::plan::GroupResolver* resolver) {
    for (const AggInputSpec::Transform& t : transforms) {
        const dataframe::Series& src = frame.columns[static_cast<std::size_t>(
            frame.column_index(t.src_col))];
        frame.names.emplace_back(t.out_col);
        frame.columns.push_back(
            group_key_column(src, key_is_nullable(t.gk), [&](std::int64_t r) {
                return apply_group_transform(
                    t.gk, transform_key_base(t.gk, cell_to_key_string(src, r),
                                             resolver));
            }));
    }
}

namespace {

// Rows of `inner` with the group-key transform columns appended to each morsel
// as it streams. Row-local and row-keeping, so each morsel keeps the row ids
// and the order the inner scan gives, and the result equals transforming the
// whole frame.
class TransformSource final : public dataframe::Source {
   public:
    TransformSource(
        dstd::SharedPtr<const dataframe::Source> inner,
        dstd::Vector<AggInputSpec::Transform> tfs,
        dstd::SharedPtr<
            const dftracer::utils::trace::index::plan::GroupResolver>
            resolver)
        : inner_(std::move(inner)),
          tfs_(std::move(tfs)),
          resolver_(std::move(resolver)) {
        schema_ = inner_->schema();
        for (const AggInputSpec::Transform& t : tfs_)
            schema_.fields.push_back(dataframe::Field{
                dstd::String(t.out_col),
                dataframe::scalar(dataframe::TypeId::String), true});
    }

    dataframe::Schema schema() const override { return schema_; }
    bool undeclared_columns() const override { return true; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        dataframe::ScanRequest inner_req;
        inner_req.memory_budget = req.memory_budget;
        inner_req.counters = req.counters;
        inner_req.ordered = req.ordered;
        auto scanned = inner_->scan(inner_req);
        if (!scanned) return scanned.error();
        dataframe::ScanResult r;
        r.cursor = dstd::make_unique<Rows>(*this, std::move(scanned->cursor),
                                           req.projection);
        r.filters.assign(req.filters.size(), dataframe::Pushed::No);
        return r;
    }

   private:
    class Rows final : public dataframe::Cursor {
       public:
        Rows(const TransformSource& src, dstd::UniquePtr<dataframe::Cursor> in,
             dstd::Vector<dstd::String> projection)
            : in_(std::move(in)),
              inner_schema_(src.inner_->schema()),
              tfs_(src.tfs_),
              resolver_(src.resolver_),
              projection_(std::move(projection)) {}

        coro::CoroTask<dataframe::MorselResult> next(
            std::int64_t max_rows) override {
            auto next_task = in_->next(max_rows);
            auto pulled = co_await std::move(next_task);
            if (!pulled || !*pulled) co_return pulled;
            dataframe::Morsel& m = **pulled;
            if (auto named = name_columns(m); !named) co_return named.error();
            dataframe::DataFrame f;
            f.names = names_;
            f.columns = std::move(m.columns);
            append_transform_columns(f, tfs_, resolver_.get());
            if (!projection_.empty()) {
                auto selected = f.select(projection_);
                if (!selected) co_return selected.error();
                f = std::move(*selected);
            }
            dataframe::Morsel out;
            out.rows = m.rows;
            out.columns = std::move(f.columns);
            out.batch_index = m.batch_index;
            out.numbered = m.numbered;
            if (m.ordering == dataframe::Ordering::Sequence)
                out.ordering = dataframe::Ordering::Sequence;
            dataframe::MorselDyn& d = out.dyn_state();
            d.name_ids.clear();
            for (const auto& n : f.names)
                d.name_ids.push_back(intern_->get_or_insert(n));
            d.intern = intern_;
            co_return dstd::Optional<dataframe::Morsel>(std::move(out));
        }

        std::uint64_t resident_bytes() const override {
            return in_->resident_bytes();
        }
        coro::CoroTask<std::uint64_t> reclaim(std::uint64_t want) override {
            return in_->reclaim(want);
        }

       private:
        // Names the columns of `m` into names_, reusing the last names when
        // its ids repeat, and checks that each transform finds its source.
        dstd::Result<void> name_columns(const dataframe::Morsel& m) {
            const auto& ids = m.name_ids();
            const void* intern = m.dyn ? m.dyn->intern.get() : nullptr;
            if (named_once_ && ids == last_ids_ && intern == last_intern_)
                return {};
            names_.clear();
            if (ids.empty()) {
                for (const dataframe::Field& fd : inner_schema_.fields)
                    names_.emplace_back(dstd::StringView(fd.name));
            } else {
                for (std::uint32_t id : ids)
                    names_.emplace_back(m.dyn->intern->resolve(id));
            }
            if (names_.size() != m.columns.size())
                return common::make_error<
                    "agg engine: a scan morsel holds {} columns but names {}">(
                    common::ErrorCode::Internal, m.columns.size(),
                    names_.size());
            for (const AggInputSpec::Transform& t : tfs_)
                if (std::none_of(names_.begin(), names_.end(),
                                 [&](const dstd::SharedString& n) {
                                     return dstd::StringView(n) ==
                                            dstd::StringView(t.src_col);
                                 }))
                    return common::make_error<
                        "agg engine: the scan gave no column '{}' for a group "
                        "key">(common::ErrorCode::Internal,
                               dstd::StringView(t.src_col));
            last_ids_ = ids;
            last_intern_ = intern;
            named_once_ = true;
            return {};
        }

        dstd::UniquePtr<dataframe::Cursor> in_;
        dataframe::Schema inner_schema_;
        dstd::Vector<AggInputSpec::Transform> tfs_;
        dstd::SharedPtr<
            const dftracer::utils::trace::index::plan::GroupResolver>
            resolver_;
        dstd::Vector<dstd::String> projection_;
        dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern_ =
            dstd::make_shared<dftracer::utils::dstd::StringIntern>();
        dstd::Vector<dstd::SharedString> names_;
        dstd::Vector<std::uint32_t> last_ids_;
        const void* last_intern_ = nullptr;
        bool named_once_ = false;
    };

    dstd::SharedPtr<const dataframe::Source> inner_;
    dstd::Vector<AggInputSpec::Transform> tfs_;
    // Shared, so the plan can run after the ViewPlan that built it is gone.
    dstd::SharedPtr<const dftracer::utils::trace::index::plan::GroupResolver>
        resolver_;
    dataframe::Schema schema_;
};

}  // namespace

dstd::Result<dataframe::DataFrame> build_agg_input_frame(
    dstd::Span<const FoldEvent> events,
    const dftracer::utils::dstd::StringIntern& intern, const AggInputSpec& spec,
    const dftracer::utils::trace::index::plan::GroupResolver* resolver) {
    dataframe::DataFrame f = events_to_frame(events, intern,
                                             ColumnSpec{spec.select,
                                                        spec.base_time_scale,
                                                        spec.emit_dyn,
                                                        spec.by_path,
                                                        nullptr,
                                                        {},
                                                        {}});
    const std::int64_t n = f.num_rows();

    append_transform_columns(f, spec.transforms, resolver);

    if (!spec.computed.empty()) {
        dstd::Vector<const dataframe::Series*> inputs;
        inputs.reserve(spec.select.size());
        for (const dstd::String& tok : spec.select)
            inputs.push_back(&f.columns[static_cast<std::size_t>(
                f.column_index(canonical_row_column_name(tok, spec.by_path)))]);
        dstd::Vector<dstd::Pair<dstd::String, dataframe::Series>> out;
        out.reserve(spec.computed.size());
        for (const AggInputSpec::Computed& c : spec.computed) {
            auto value = dataframe::eval(c.expr, inputs);
            if (!value) return value.error();
            out.emplace_back(c.name, std::move(*value));
        }
        for (auto& [name, col] : out) {
            const std::int64_t at = f.column_index(name);
            if (at >= 0) {
                f.columns[static_cast<std::size_t>(at)] = std::move(col);
            } else {
                f.names.push_back(dstd::SharedString{std::move(name)});
                f.columns.push_back(std::move(col));
            }
        }
    }

    // cat/bucket/scale sources are select tokens; map each to its built frame
    // column (te's derived token resolves to "te").
    auto col_by_token = [&](dstd::StringView tok) -> const dataframe::Series& {
        return f.columns[static_cast<std::size_t>(
            f.column_index(canonical_row_column_name(tok, spec.by_path)))];
    };

    if (!spec.cat_lower_src.empty()) {
        const dataframe::Series& src = col_by_token(spec.cat_lower_src);
        dstd::Vector<dstd::String> vals(static_cast<std::size_t>(n));
        dstd::Vector<std::uint8_t> vbits((static_cast<std::size_t>(n) + 7) / 8,
                                         0);
        bool any_null = false;
        for (std::int64_t r = 0; r < n; ++r) {
            if (src.is_null(r)) {
                any_null = true;
                continue;
            }
            dstd::String s(src.string_at(r));
            ::dftracer::utils::common::detail::lower_ascii(s);
            vals[static_cast<std::size_t>(r)] = std::move(s);
            vbits[static_cast<std::size_t>(r) >> 3] |=
                static_cast<std::uint8_t>(1u << (r & 7));
        }
        f.names.emplace_back(CAT_KEY_COL);
        dstd::Vector<dstd::StringView> views(vals.begin(), vals.end());
        f.columns.push_back(dataframe::Series::strings(
            dstd::Span<const dstd::StringView>(views),
            any_null ? vbits.data() : nullptr));
    }

    if (!spec.bucket_ts_src.empty()) {
        const dataframe::Series& ts = col_by_token(spec.bucket_ts_src);
        dstd::Vector<std::int64_t> b(static_cast<std::size_t>(n));
        for (std::int64_t r = 0; r < n; ++r) {
            const double rel = cell_as_double(ts, r) * spec.bucket_scale -
                               static_cast<double>(spec.bucket_origin);
            const auto fl = static_cast<std::int64_t>(
                std::floor(rel / spec.bucket_interval));
            b[static_cast<std::size_t>(r)] =
                fl * spec.bucket_w + spec.bucket_origin;
        }
        f.names.emplace_back(BUCKET_KEY_COL);
        f.columns.push_back(dataframe::Series::flat_i64(b.data(), n));
    }

    auto scale_into = [&](dstd::StringView src_tok, dstd::StringView out) {
        if (src_tok.empty()) return;
        const dataframe::Series& c = col_by_token(src_tok);
        dstd::Vector<double> vals(static_cast<std::size_t>(n));
        dstd::Vector<std::uint8_t> vbits((static_cast<std::size_t>(n) + 7) / 8,
                                         0);
        bool any_null = false;
        for (std::int64_t r = 0; r < n; ++r) {
            if (c.is_null(r)) {
                any_null = true;
                continue;
            }
            vals[static_cast<std::size_t>(r)] =
                cell_as_double(c, r) * spec.value_scale;
            vbits[static_cast<std::size_t>(r) >> 3] |=
                static_cast<std::uint8_t>(1u << (r & 7));
        }
        f.names.emplace_back(out);
        f.columns.push_back(dataframe::Series::flat_f64(
            vals.data(), n, any_null ? vbits.data() : nullptr));
    };
    scale_into(spec.scale_ts_src, SCALED_TS_COL);
    scale_into(spec.scale_dur_src, SCALED_DUR_COL);
    scale_into(spec.scale_te_src, SCALED_TE_COL);

    return f;
}

coro::CoroTask<dstd::Result<EnginePrep>> prepare_engine_group(
    const ViewPlan& plan) {
    auto made = make_agg_input_spec(plan);
    if (!made) co_return made.error();
    AggInputSpec spec = std::move(*made);

    auto next = dstd::make_shared<ViewPlan>(plan);
    next->group_by.clear();
    next->agg.clear();
    // auto_numeric_metrics stays off here: it would make the raw view a non-row
    // query (is_row_query), so the ViewSource would buffer/re-aggregate instead
    // of streaming. The dyn emission is signalled to the ViewSource directly.
    next->auto_numeric_metrics = false;
    next->numeric_arg_aggs.clear();
    next->sort_col.clear();
    next->topk_col.clear();
    next->offset = 0;
    next->limit = 0;
    next->select = spec.select;
    next->schema.reset();
    next->resolver.reset();
    next->time_bucket_us = 0;
    next->bucket_origin_us = 0;
    next->bucket_origin_min = false;
    next->time_scale = spec.base_time_scale;

    dstd::SharedPtr<const ViewPlan> raw(std::move(next));
    dstd::SharedPtr<const dataframe::Source> source =
        ViewSource::engine_scan(raw, plan.auto_numeric_metrics);

    // Group-key transforms: the engine has no dirname/basename/bucket string
    // expr, so each streamed morsel gets its transformed key columns in C++.
    if (!spec.transforms.empty())
        source = dstd::make_shared<TransformSource>(
            std::move(source), spec.transforms,
            spec.transform_wants_resolver ? ensure_resolver(plan) : nullptr);
    dataframe::LazyFrame lf = dataframe::LazyFrame::scan(std::move(source))
                                  .memory_budget(plan.memory_budget);

    for (const AggInputSpec::Computed& c : spec.computed)
        lf = lf.with_column(dstd::String(c.name), c.expr);

    // Hidden columns index their source by its select position: expr_col is
    // positional, and the select columns keep positions 0..N-1 in both the
    // streaming morsel and the re-lazied transform frame.
    auto col_index = [&](dstd::StringView tok) {
        const auto it = std::find(spec.select.begin(), spec.select.end(), tok);
        return static_cast<std::int32_t>(it - spec.select.begin());
    };

    if (!spec.cat_lower_src.empty())
        lf = lf.with_column(CAT_KEY_COL,
                            dataframe::expr_lower(dataframe::expr_col(
                                col_index(spec.cat_lower_src))));

    if (!spec.bucket_ts_src.empty()) {
        dataframe::Expr ts_d = dataframe::expr_cast(
            dataframe::TypeId::Float64,
            dataframe::expr_col(col_index(spec.bucket_ts_src)));
        dataframe::Expr rel =
            ts_d * dataframe::expr_lit(spec.bucket_scale) -
            dataframe::expr_lit(static_cast<double>(spec.bucket_origin));
        dataframe::Expr floored = dataframe::expr_unary(
            dataframe::UnaryOp::Floor,
            rel / dataframe::expr_lit(spec.bucket_interval));
        dataframe::Expr bucket =
            dataframe::expr_cast(dataframe::TypeId::Int64, floored) *
                dataframe::expr_lit(spec.bucket_w) +
            dataframe::expr_lit(spec.bucket_origin);
        lf = lf.with_column(BUCKET_KEY_COL, bucket);
    }

    auto scale_col = [&](dstd::StringView src_name, dstd::StringView out) {
        if (src_name.empty()) return;
        lf = lf.with_column(
            dstd::String(out),
            dataframe::expr_cast(dataframe::TypeId::Float64,
                                 dataframe::expr_col(col_index(src_name))) *
                dataframe::expr_lit(spec.value_scale));
    };
    scale_col(spec.scale_ts_src, SCALED_TS_COL);
    scale_col(spec.scale_dur_src, SCALED_DUR_COL);
    scale_col(spec.scale_te_src, SCALED_TE_COL);

    co_return EnginePrep{std::move(lf), std::move(spec.group_key_names),
                         std::move(spec.gaggs), std::move(spec.dyn_specs),
                         std::move(spec.dyn_prefix)};
}

namespace {

// A paginated result is never cached.
void persist_rollup(const ViewPlan& plan, const dataframe::AggState& state) {
    const dstd::Path rdir =
        dftracer::utils::trace::index::cache::rollup_cache_path(plan);
    if (rdir.empty()) return;
    auto db = dftracer::utils::trace::index::cache::open_rollup_db(
        rdir,
        dftracer::utils::trace::index::cache::CacheStore::Mode::ReadWrite);
    if (!db) return;
    auto persisted = dftracer::utils::trace::index::cache::persist_rollup(
        *db, dftracer::utils::trace::index::cache::plan_signature(plan),
        dftracer::utils::trace::index::cache::rest_signature(plan),
        plan.time_bucket_us, plan.group_by, state);
    if (!persisted)
        DFTRACER_UTILS_LOG_WARN("rollup materialize skipped: {}",
                                persisted.error().message());
}

// Whether the scan of `plan` met a record of several calls that no index told
// of, so its frames hold one row where the record stands for more.
bool saw_call_totals(const ViewPlan& plan) {
    return plan.saw_call_totals &&
           plan.saw_call_totals->load(std::memory_order_relaxed);
}

// The rules for a scan of `plan`, which then notes a record of several calls
// when the rules are undecided.
dstd::Result<ScanRules> watched_scan_rules(ViewPlan& plan) {
    auto rules = scan_rules(plan);
    if (rules && rules->undecided)
        plan.saw_call_totals = dstd::make_shared<std::atomic<bool>>(false);
    return rules;
}

// Folds the events of `plan` as frames. The frame is not the answer when @ref
// saw_call_totals is true afterwards.
coro::CoroTask<dstd::Result<dataframe::DataFrame>> collect_frames(
    const ViewPlan& plan) {
    auto prepared = co_await prepare_engine_group(plan);
    if (!prepared) co_return prepared.error();
    EnginePrep& ep = *prepared;

    // materialize() persists the AggState partials as a rollup (opt-in).
    if (plan.materialize && !plan.limit && !plan.offset) {
        auto state = co_await ep.lf->collect_group_state(
            ep.group_key_names, ep.gaggs, ep.dyn_specs, ep.dyn_prefix);
        if (!state) co_return state.error();
        if (saw_call_totals(plan)) co_return dataframe::DataFrame();
        persist_rollup(plan, **state);
        co_return finalize_engine_result(**state, plan);
    }

    // A global aggregation (no group_by, no time_bucket) is one group, which
    // the streaming group_by cannot key, and clipped occupancy needs the whole
    // state; both fold into a single AggState and finalize that.
    if ((plan.group_by.empty() && plan.time_bucket_us == 0) ||
        clips_occupancy(plan)) {
        auto state = co_await ep.lf->collect_group_state(
            ep.group_key_names, ep.gaggs, ep.dyn_specs, ep.dyn_prefix);
        if (!state) co_return state.error();
        if (saw_call_totals(plan)) co_return dataframe::DataFrame();
        co_return finalize_engine_result(**state, plan);
    }

    auto grouped = co_await ep.lf
                       ->group_by(ep.group_key_names, ep.gaggs, ep.dyn_specs,
                                  ep.dyn_prefix)
                       .collect();
    if (!grouped) co_return grouped.error();
    if (saw_call_totals(plan)) co_return dataframe::DataFrame();
    auto joined = co_await dataframe::join_chunks(std::move(*grouped));
    if (!joined) co_return joined.error();
    co_return finalize_engine_frame(std::move(*joined), plan, ep.dyn_specs);
}

}  // namespace

coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_collect_via_engine(
    const ViewPlan& plan_in) {
    if (auto resolved = resolve_record_schema(plan_in); !resolved)
        co_return resolved.error();
    ViewPlan plan = resolve_bucket_origin(plan_in);
    ensure_schema(plan);

    // The rollup carries occupancy delta-maps (bootstrap/tier do not), so it is
    // tried first and is the only fast path that can serve occupancy.
    if (auto df = try_serve_rollup(plan)) co_return std::move(*df);
    {
        dataframe::AggStatePtr served;
        const auto no_scan = co_await try_serve_aggregate_no_scan(plan, served);
        if (!no_scan.has_value()) co_return no_scan.error();
        if (*no_scan) co_return finalize_engine_result(*served, plan);
    }

    dataframe::AggStatePtr scanned;
    const auto folded = co_await partials_scan_collect(plan, scanned);
    if (!folded.has_value()) co_return folded.error();
    if (!*folded) {
        auto rules = watched_scan_rules(plan);
        if (!rules) co_return rules.error();
        if (!rules->query || rules->undecided) {
            auto framed = co_await collect_frames(plan);
            if (!framed) co_return framed.error();
            if (!saw_call_totals(plan)) co_return std::move(*framed);
        }
        auto ruled = co_await rule_scan_collect(plan, std::move(*rules->query));
        if (!ruled) co_return ruled.error();
        scanned = std::move(*ruled);
    }
    if (plan.materialize && !plan.limit && !plan.offset)
        persist_rollup(plan, *scanned);
    co_return finalize_engine_result(*scanned, plan);
}

coro::CoroTask<dstd::Result<dataframe::AggStatePtr>> build_engine_agg_state(
    const ViewPlan& plan_in) {
    if (auto resolved = resolve_record_schema(plan_in); !resolved)
        co_return resolved.error();
    ViewPlan plan = resolve_bucket_origin(plan_in);
    ensure_schema(plan);
    dataframe::AggStatePtr scanned;
    // Named, not awaited in the condition: GCC 12.1 miscompiles a co_await in
    // an if header.
    const auto folded = co_await partials_scan_collect(plan, scanned);
    if (!folded.has_value()) co_return folded.error();
    if (*folded) co_return std::move(scanned);
    auto rules = watched_scan_rules(plan);
    if (!rules) co_return rules.error();
    if (!rules->query || rules->undecided) {
        auto prepared = co_await prepare_engine_group(plan);
        if (!prepared) co_return prepared.error();
        EnginePrep& ep = *prepared;
        auto state = co_await ep.lf->collect_group_state(
            ep.group_key_names, ep.gaggs, ep.dyn_specs, ep.dyn_prefix);
        if (!state || !saw_call_totals(plan)) co_return state;
    }
    co_return co_await rule_scan_collect(plan, std::move(*rules->query));
}

}  // namespace dftracer::utils::trace::views::detail
