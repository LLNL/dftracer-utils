// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/borrowed_inputs.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dataframe/internal/expr_windows.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>

#include <algorithm>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;

// The shared C ABI op codes (dftu_agg_op, used by both the dataframe agg C ABI
// and the plugin DFTU_SVC_AGG seam) must stay bit-identical to
// dataframe::AggOp, since both seams reinterpret the int as an AggOp.
#define DFTU_AGG_OP(id, code, name) \
    static_assert(code == static_cast<int>(dataframe::AggOp::id));
#include <dftracer/utils/dataframe/agg_ops.def>

#undef DFTU_AGG_OP

namespace dftracer::utils::dataframe {

namespace {

// A computed key. Under a hard cap it is made a row window at a time into a
// chunked column, each window admitted first, so no whole-length temporary
// is made.
dstd::Result<Series> computed_key(const Expr& key,
                                  dstd::Span<const Series* const> inputs) {
    constexpr std::int64_t WINDOW = std::int64_t{1} << 16;
    const std::int64_t n = inputs.empty() ? 0 : inputs[0]->length();
    if (memory::explicit_hard_cap() == 0) return eval(key, inputs);
    dstd::Result<ExprWindows> windows =
        ExprWindows::compile(dstd::Span<const Expr>(&key, 1), inputs);
    if (!windows) return windows.error();
    if (n == 0) {
        dstd::Result<dstd::Vector<Series>> none = windows->eval(0, 0);
        if (!none) return none.error();
        return std::move(none->front());
    }
    dstd::Vector<Series> parts;
    for (std::int64_t b = 0; b < n; b += WINDOW) {
        dstd::Result<dstd::Vector<Series>> made =
            windows->eval_admitted(b, std::min(WINDOW, n - b));
        if (!made) return made.error();
        parts.push_back(std::move(made->front()));
    }
    if (parts.size() == 1) return std::move(parts.front());
    return chunked_column(std::move(parts));
}

}  // namespace

AggExprSpec agg_count(dstd::String out) {
    return {AggOp::Count, Expr{}, std::move(out)};
}
AggExprSpec agg_count_valid(Expr value, dstd::String out) {
    return {AggOp::CountValid, std::move(value), std::move(out)};
}
AggExprSpec agg_sum(Expr value, dstd::String out) {
    return {AggOp::Sum, std::move(value), std::move(out)};
}
AggExprSpec agg_min(Expr value, dstd::String out) {
    return {AggOp::Min, std::move(value), std::move(out)};
}
AggExprSpec agg_max(Expr value, dstd::String out) {
    return {AggOp::Max, std::move(value), std::move(out)};
}
AggExprSpec agg_mean(Expr value, dstd::String out) {
    return {AggOp::Mean, std::move(value), std::move(out)};
}
AggExprSpec agg_var(Expr value, dstd::String out) {
    return {AggOp::Var, std::move(value), std::move(out)};
}
AggExprSpec agg_std(Expr value, dstd::String out) {
    return {AggOp::Std, std::move(value), std::move(out)};
}
AggExprSpec agg_skew(Expr value, dstd::String out) {
    return {AggOp::Skew, std::move(value), std::move(out)};
}
AggExprSpec agg_kurt(Expr value, dstd::String out) {
    return {AggOp::Kurt, std::move(value), std::move(out)};
}
AggExprSpec agg_skew_unbiased(Expr value, dstd::String out) {
    return {AggOp::SkewUnbiased, std::move(value), std::move(out)};
}
AggExprSpec agg_kurt_unbiased(Expr value, dstd::String out) {
    return {AggOp::KurtUnbiased, std::move(value), std::move(out)};
}
AggExprSpec agg_pct(Expr value, double q, dstd::String out) {
    return {AggOp::Pct, std::move(value), std::move(out), q};
}
dstd::Result<AggExprSpec> agg_quantile(Expr value, double q,
                                       Interpolation interp, dstd::String out) {
    if (!(q >= 0.0 && q <= 1.0))
        return common::make_error<
            "agg_quantile: the level must be in [0, 1], not {}">(
            common::ErrorCode::InvalidArgument, q);
    AggExprSpec s{AggOp::Quantile, std::move(value), std::move(out), q};
    s.interp = interp;
    return s;
}
AggExprSpec agg_hist(Expr value, dstd::String out) {
    return {AggOp::Hist, std::move(value), std::move(out)};
}
AggExprSpec agg_sumsq(Expr value, dstd::String out) {
    return {AggOp::SumSq, std::move(value), std::move(out)};
}
AggExprSpec agg_argmax(Expr value, Expr by, dstd::String out) {
    AggExprSpec s;
    s.op = AggOp::ArgMax;
    s.value = std::move(value);
    s.out = std::move(out);
    s.by = std::move(by);
    return s;
}
AggExprSpec agg_set_union(Expr value, dstd::String out, bool typed) {
    AggExprSpec s{AggOp::SetUnion, std::move(value), std::move(out)};
    s.param = typed ? 1.0 : 0.0;
    return s;
}

dstd::Result<DataFrame> group_agg_expr(
    dstd::Span<const Expr> keys, dstd::Span<const AggExprSpec> specs,
    dstd::Span<const Series* const> inputs,
    dstd::Span<const dstd::String> key_names) {
    // The value expressions (all numeric) compile into one program so a shared
    // subexpression is computed once (CSE); deduping identical value nodes maps
    // them to one evaluated column, folded into a single shared FieldStat.
    dstd::Vector<Expr> value_roots;
    dstd::HashMap<const ExprNode*, std::int32_t, dstd::PtrHash> value_col;
    auto dedup = [&](const Expr& e) -> std::int32_t {
        const ExprNode* np = e.node().get();
        auto it = value_col.find(np);
        if (it != value_col.end()) return it->second;
        const std::int32_t idx = static_cast<std::int32_t>(value_roots.size());
        value_roots.push_back(e);
        value_col.emplace(np, idx);
        return idx;
    };
    // The ops agg_uses_raw_value() names read their value as a String repr, so
    // it is String-typed in the common case; the numeric expr evaluator cannot
    // produce a String column, so a bare column reference bypasses it and
    // shares the input column directly (mirroring the key's dodge below). Only
    // a bare ref is supported for them - a computed expression is not.
    dstd::Vector<std::int32_t> raw_cols;  // input column indices
    dstd::Vector<AggSpec> col_specs;
    col_specs.reserve(specs.size());
    for (const AggExprSpec& sp : specs) {
        AggSpec cs;
        cs.op = sp.op;
        cs.out = sp.out;
        cs.param = sp.param;
        cs.interp = sp.interp;
        cs.form = sp.form;
        cs.fn = sp.fn;
        if (sp.op == AggOp::Count || !sp.value.valid()) {
            cs.value_col = -1;
        } else if (agg_uses_raw_value(sp.op) || sp.op == AggOp::Udaf) {
            const std::int32_t ci = expr_col_index(sp.value);
            if (ci < 0)
                return common::make_error(
                    common::ErrorCode::InvalidArgument,
                    "group_agg_expr: this aggregate's value must be a bare "
                    "column reference");
            raw_cols.push_back(ci);
            cs.value_col = static_cast<std::int32_t>(raw_cols.size() - 1);
        } else {
            cs.value_col = dedup(sp.value);
        }
        if (sp.op == AggOp::Udaf)
            for (const Expr& arg : sp.args) {
                const std::int32_t ci = expr_col_index(arg);
                if (ci < 0)
                    return common::make_error(
                        common::ErrorCode::InvalidArgument,
                        "group_agg_expr: a udaf argument must be a bare "
                        "column reference");
                raw_cols.push_back(ci);
                cs.args.push_back(
                    static_cast<std::int32_t>(raw_cols.size() - 1));
            }
        // The agg_uses_by_col() ops read a second column via by_col; leaving
        // it -1 would index values[SIZE_MAX] at accumulate.
        if (agg_uses_by_col(sp.op)) {
            if (!sp.by.valid())
                return common::make_error(
                    common::ErrorCode::InvalidArgument,
                    "group_agg_expr: this aggregate requires a `by` column");
            cs.by_col = dedup(sp.by);
        }
        col_specs.push_back(std::move(cs));
    }

    // A bare column reference is taken directly, any type (a String counter arg
    // aggregates like the eager group_by: numeric reducers skip it, first/last/
    // count still work). Only genuinely computed values run through the numeric
    // evaluator, and the group-by evaluates them a row window at a time, so no
    // full-length computed column is held.
    dstd::Vector<Series> value_cols(value_roots.size());
    dstd::Vector<Expr> roots(value_roots.size() + raw_cols.size());
    for (std::size_t i = 0; i < value_roots.size(); ++i) {
        const std::int32_t ci = expr_col_index(value_roots[i]);
        if (ci >= 0)
            value_cols[i] = inputs[static_cast<std::size_t>(ci)]->share();
        else
            roots[i] = value_roots[i];
    }
    // raw_col indices are 0-based within raw_cols; offset them past the
    // value_cols outputs once both column counts are known.
    const std::int32_t raw_base = static_cast<std::int32_t>(value_cols.size());
    for (AggSpec& cs : col_specs) {
        if (agg_uses_raw_value(cs.op) ||
            (cs.op == AggOp::Udaf && cs.value_col >= 0))
            cs.value_col += raw_base;
        for (std::int32_t& a : cs.args) a += raw_base;
    }

    dstd::Vector<const Series*> values;
    values.reserve(value_cols.size() + raw_cols.size());
    for (const Series& c : value_cols)
        values.push_back(c.valid() ? &c : nullptr);
    for (std::int32_t ci : raw_cols)
        values.push_back(inputs[static_cast<std::size_t>(ci)]);

    // Each key may be any type (e.g. a string category): a bare column
    // reference shares that input column directly; only a computed key routes
    // through the evaluator.
    dstd::Vector<Series> key_cols;
    key_cols.reserve(keys.size());
    for (const Expr& key : keys) {
        const std::int32_t ki = expr_col_index(key);
        if (ki >= 0) {
            key_cols.push_back(inputs[static_cast<std::size_t>(ki)]->share());
            continue;
        }
        dstd::Result<Series> k = computed_key(key, inputs);
        if (!k) return k.error();
        key_cols.push_back(std::move(*k));
    }
    dstd::Vector<const Series*> key_ptrs;
    key_ptrs.reserve(key_cols.size());
    for (const Series& c : key_cols) key_ptrs.push_back(&c);
    if (!keys.empty() && std::none_of(roots.begin(), roots.end(),
                                      [](const Expr& e) { return e.valid(); }))
        return group_agg(key_ptrs, values, std::move(col_specs), key_names);
    const AggComputed computed{roots, inputs};
    return group_agg_computed(key_ptrs, values, std::move(col_specs), key_names,
                              computed);
}

dstd::Result<DataFrame> group_agg_expr(const Expr& key,
                                       dstd::Span<const AggExprSpec> specs,
                                       dstd::Span<const Series* const> inputs,
                                       dstd::StringView key_name) {
    const dstd::String name(key_name);
    return group_agg_expr(dstd::Span<const Expr>(&key, 1), specs, inputs,
                          dstd::Span<const dstd::String>(&name, 1));
}

}  // namespace dftracer::utils::dataframe

dftu_agg_spec dftu_agg_count(const char* out) {
    return {DFTU_AGG_COUNT, nullptr, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_count_valid(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_COUNT_VALID, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_sum(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_SUM, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_min(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_MIN, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_max(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_MAX, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_mean(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_MEAN, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_var(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_VAR, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_std(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_STD, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_skew(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_SKEW, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_kurt(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_KURT, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_skew_unbiased(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_SKEW_UNBIASED, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_kurt_unbiased(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_KURT_UNBIASED, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_first(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_FIRST, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_last(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_LAST, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_pct(const dftu_expr* value, double q, const char* out) {
    return {DFTU_AGG_PCT, value, out, q, nullptr, 0};
}
dftu_agg_spec dftu_agg_quantile(const dftu_expr* value, double q,
                                std::int32_t interp, const char* out) {
    return {DFTU_AGG_QUANTILE, value, out, q, nullptr, interp};
}
dftu_agg_spec dftu_agg_hist(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_HIST, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_sumsq(const dftu_expr* value, const char* out) {
    return {DFTU_AGG_SUMSQ, value, out, 0.0, nullptr, 0};
}
dftu_agg_spec dftu_agg_argmax(const dftu_expr* value, const dftu_expr* by,
                              const char* out) {
    return {DFTU_AGG_ARGMAX, value, out, 0.0, by, 0};
}
dftu_agg_spec dftu_agg_set_union(const dftu_expr* value, const char* out,
                                 std::int32_t typed) {
    return {DFTU_AGG_SET_UNION, value, out, typed ? 1.0 : 0.0, nullptr, 0};
}

std::int32_t dftu_dataframe_group_agg_expr(
    const dftu_expr* key, const dftu_agg_spec* specs, std::int32_t n_specs,
    const dftu_series* const* inputs, std::int32_t n_inputs,
    dftu_series** out_key, dftu_series** out_values) {
    if (!key || !specs || n_specs <= 0) return -1;
    dftracer::utils::dstd::Vector<dataframe::AggExprSpec> cxx;
    cxx.reserve(static_cast<std::size_t>(n_specs));
    for (std::int32_t i = 0; i < n_specs; ++i) {
        dataframe::AggExprSpec s;
        s.op = static_cast<dataframe::AggOp>(specs[i].op);
        if (specs[i].value)
            s.value = dataframe::expr_handle_unwrap(specs[i].value);
        s.out = specs[i].out ? specs[i].out : "";
        s.param = specs[i].param;
        s.interp = static_cast<dataframe::Interpolation>(specs[i].interp);
        if (specs[i].by) s.by = dataframe::expr_handle_unwrap(specs[i].by);
        cxx.push_back(std::move(s));
    }
    const dataframe::BorrowedInputs borrowed(inputs, n_inputs);
    const auto& cols = borrowed.cols;
    std::int32_t written = -1;
    if (auto out = dataframe::group_agg_expr(dataframe::expr_handle_unwrap(key),
                                             cxx, cols, "key")) {
        *out_key = out->columns[0].release();
        for (std::size_t i = 1; i < out->columns.size(); ++i)
            out_values[i - 1] = out->columns[i].release();
        written = n_specs;
    }
    return written;
}
