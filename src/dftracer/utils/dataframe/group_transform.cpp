// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/native_transform.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

// The names of the temporary columns of one transform. The prefix is one that
// no column of the plan starts with, a data column or a label of its index, so
// a temporary column never takes the place of a column of the plan.
class Scratch {
   public:
    explicit Scratch(const LazyFrame& plan) {
        const Schema in = plan.output_schema();
        for (std::size_t i = 1; starts_a_name(in); ++i)
            prefix_ = dstd::fmt<"__dftu{}_">(i);
    }

    dstd::String row() const { return named("row"); }

    dstd::String named(dstd::StringView stem) const {
        return dstd::fmt<"{}{}__">(prefix_, stem);
    }

    dstd::String tmp(dstd::StringView stem, std::size_t i) const {
        return dstd::fmt<"{}{}_{}__">(prefix_, stem, i);
    }

   private:
    bool starts_a_name(const Schema& in) const {
        return std::any_of(
            in.fields.begin(), in.fields.end(), [&](const Field& f) {
                return dstd::StringView(f.name).starts_with(prefix_);
            });
    }

    dstd::String prefix_ = "__dftu_";
};

// `name` is a column the plan's own schema produced or a temporary column the
// transform has just added, so a miss is a broken transform.
std::int32_t index_of(const LazyFrame& plan, dstd::StringView name) {
    const dstd::Vector<dstd::String> sch = plan.schema();
    auto it = std::find(sch.begin(), sch.end(), name);
    if (it == sch.end())
        dstd::fatal("group_by transform: a column of its own plan is missing",
                    dstd::String(name).c_str());
    return static_cast<std::int32_t>(it - sch.begin());
}

Expr ref(const LazyFrame& plan, dstd::StringView name) {
    return expr_col(index_of(plan, name));
}

dftu_window_spec spec(dftu_window_func func,
                      dstd::Optional<dstd::CStringView> value,
                      dstd::CStringView out, std::int64_t offset = 0) {
    dftu_window_spec s{};
    s.func = func;
    s.value = value ? value->c_str() : nullptr;
    s.out = out.c_str();
    if (func >= DFTU_WINDOW_FRAME_SUM && func <= DFTU_WINDOW_FRAME_MEAN)
        s.param.frame = {offset,
                         DFTU_WINDOW_UNBOUNDED,
                         DFTU_WINDOW_UNBOUNDED,
                         DFTU_WINDOW_FRAME_ROWS,
                         0.0,
                         nullptr};
    else
        s.param.offset = offset;
    return s;
}

// The type the window kernel gives `s` over the plan's columns, or Unknown
// for a function or a column type it does not cover here.
DataType spec_type(const Schema& in, const dftu_window_spec& s) {
    switch (s.func) {
        case DFTU_WINDOW_ROW_NUMBER:
        case DFTU_WINDOW_RANK:
        case DFTU_WINDOW_DENSE_RANK:
        case DFTU_WINDOW_FRAME_COUNT:
            return scalar(TypeId::Int64);
        default:
            break;
    }
    const Field* f = nullptr;
    for (const Field& c : in.fields)
        if (s.value && c.name == s.value) f = &c;
    if (!f) return scalar(TypeId::Unknown);
    const TypeId t = f->type.id;
    const bool flt = t == TypeId::Float32 || t == TypeId::Float64;
    const bool uns = t == TypeId::Uint8 || t == TypeId::Uint16 ||
                     t == TypeId::Uint32 || t == TypeId::Uint64;
    const bool num = flt || uns || t == TypeId::Int8 || t == TypeId::Int16 ||
                     t == TypeId::Int32 || t == TypeId::Int64;
    switch (s.func) {
        case DFTU_WINDOW_RUNNING_MIN:
        case DFTU_WINDOW_RUNNING_MAX:
        case DFTU_WINDOW_LAG:
        case DFTU_WINDOW_LEAD:
        case DFTU_WINDOW_FILL_FORWARD:
            return f->type;
        case DFTU_WINDOW_RUNNING_SUM:
            if (t == TypeId::Duration) return f->type;
            if (!num) break;
            return scalar(running_type(t));
        case DFTU_WINDOW_RUNNING_PROD:
            if (!num) break;
            return scalar(running_type(t));
        case DFTU_WINDOW_DELTA:
            if (!num) break;
            return scalar(diff_type(t));
        default:
            break;
    }
    return scalar(TypeId::Unknown);
}

LazyFrame window(const LazyFrame& plan, dstd::Span<const dstd::String> part,
                 dstd::Span<const dstd::String> order,
                 dstd::Span<const dftu_window_spec> specs) {
    dstd::Vector<const char*> pc;
    dstd::Vector<const char*> oc;
    for (const dstd::String& s : part) pc.push_back(s.c_str());
    for (const dstd::String& s : order) oc.push_back(s.c_str());
    OpArgs a;
    a.strlist(1, pc).strlist(2, oc).winlist(3, specs);
    dstd::Vector<dstd::String> names = plan.schema();
    for (const dftu_window_spec& s : specs) names.emplace_back(s.out);
    LazyFrame out = plan.frame_op("dftu.frame.window", a, {}, std::move(names));
    // Declared only when every appended column has a known type, so the
    // schema never claims a type the kernel might not give.
    const Schema in = plan.output_schema();
    dstd::Vector<DataType> types;
    for (const dftu_window_spec& s : specs) {
        types.push_back(spec_type(in, s));
        if (types.back().id == TypeId::Unknown) return out;
    }
    return declare_appended_types(out, types);
}

// A single-spec list for window(); the spec's value column is unset.
struct OneSpec {
    dftu_window_spec spec_;
    operator dstd::Span<const dftu_window_spec>() const { return {&spec_, 1}; }
};

OneSpec one_spec(dftu_window_func func, dstd::CStringView out) {
    return {spec(func, dstd::nullopt, out)};
}

// The columns a transform leaves as they are: the keys and the label columns of
// the plan's index, which move with the rows and are no values.
dstd::Vector<dstd::String> not_values(const LazyFrame& plan,
                                      dstd::Span<const dstd::String> keys) {
    dstd::Vector<dstd::String> out(keys.begin(), keys.end());
    for (dstd::String& name : plan.index_names())
        if (std::find(out.begin(), out.end(), name) == out.end())
            out.push_back(std::move(name));
    return out;
}

// `plan` with its row numbers in the row column of `s`. with_row_index drops
// the index and its label columns; here they stay, and the index is declared
// again.
dstd::Result<LazyFrame> with_row(const LazyFrame& plan, const Scratch& s) {
    const dstd::String row = s.row();
    const dstd::Vector<dstd::String> index = plan.index_names();
    if (index.empty()) return plan.with_row_index(row);
    const dstd::Result<LazyFrame> flat = plan.with_index({});
    if (!flat) return flat.error();
    return flat->with_row_index(row).with_index(index);
}

// `plan` with the label columns of its index as ordinary columns.
dstd::Result<LazyFrame> unindexed(const LazyFrame& plan) {
    if (plan.index_names().empty()) return plan;
    return plan.with_index({});
}

// The label columns of `plan`'s index, then `columns`: what a transform keeps
// of a plan.
dstd::Vector<dstd::String> with_labels(const LazyFrame& plan,
                                       dstd::Span<const dstd::String> columns) {
    dstd::Vector<dstd::String> out = plan.index_names();
    for (const dstd::String& c : columns)
        if (std::find(out.begin(), out.end(), c) == out.end()) out.push_back(c);
    return out;
}

dstd::Result<dstd::Vector<dstd::String>> value_columns(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys, Agg agg) {
    const dstd::Vector<dstd::String> skip = not_values(plan, keys);
    auto specs = plan.reduce_specs(agg, skip);
    if (!specs) return specs.error();
    dstd::Vector<dstd::String> out;
    for (const GroupAgg& g : *specs) out.push_back(g.column);
    if (out.empty())
        return invalid_argument<"group_by transform: no eligible columns">();
    return out;
}

TypeId column_type(const LazyFrame& p, dstd::StringView c) {
    for (const Field& f : p.output_schema().fields)
        if (f.name == c) return f.type.id;
    return TypeId::Unknown;
}

bool is_temporal_column(const LazyFrame& p, dstd::StringView c) {
    return is_temporal_type(column_type(p, c));
}

// A temporal column, or one the plan cannot type, which may hold one at run
// time.
bool may_be_temporal(const LazyFrame& p, dstd::StringView c) {
    const TypeId t = column_type(p, c);
    return is_temporal_type(t) || t == TypeId::Unknown;
}

// `c` in the reverse order. `-1 - c` never overflows, where `-c` does at the
// most negative value. An unsigned column goes through Int64 bits and back,
// so a Uint64 above the Int64 range keeps its place. A float negates, since
// `-1 - c` rounds small values together.
Expr reversed(const LazyFrame& p, dstd::StringView c) {
    const TypeId t = column_type(p, c);
    if (t == TypeId::Float32 || t == TypeId::Float64)
        return ref(p, c) * lit(-1.0);
    if (is_unsigned_int_id(t))
        return expr_cast(
            TypeId::Uint64,
            lit(std::int64_t{-1}) - expr_cast(TypeId::Int64, ref(p, c)));
    return lit(std::int64_t{-1}) - ref(p, c);
}

// `out`, or null or NaN where `c` is: the running ops carry their value through
// such a row. A float takes `c` as the op's output type (null or NaN even when
// no value came before); another type takes `out + (c - c)`, of out's type. A
// temporal column (a date has no difference) takes its own null.
Expr keep_null(const LazyFrame& p, dstd::StringView c, dstd::StringView out) {
    const TypeId t = column_type(p, c);
    if (is_temporal_type(t))
        return expr_select(expr_is_null(ref(p, c)), ref(p, c), ref(p, out));
    if (t == TypeId::Float32 || t == TypeId::Float64) {
        // The output keeps the column's width, so a NaN row needs no widening.
        return expr_select(expr_is_na(ref(p, c)), expr_cast(t, ref(p, c)),
                           ref(p, out));
    }
    return expr_select(expr_is_na(ref(p, c)),
                       ref(p, out) + (ref(p, c) - ref(p, c)), ref(p, out));
}

// The columns `agg` broadcasts to and the non-key temporal and Bool columns
// `takes` accepts, in schema order.
template <class Takes>
dstd::Result<dstd::Vector<dstd::String>> value_columns_with(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys, Agg agg,
    Takes takes) {
    const dstd::Vector<dstd::String> skip = not_values(plan, keys);
    auto specs = plan.reduce_specs(agg, skip);
    if (!specs) return specs.error();
    dstd::Vector<dstd::String> out;
    for (const Field& f : plan.output_schema().fields) {
        const bool key =
            std::find(skip.begin(), skip.end(), f.name) != skip.end();
        const bool broadcast =
            std::any_of(specs->begin(), specs->end(),
                        [&](const GroupAgg& g) { return g.column == f.name; });
        const bool other =
            is_temporal_type(f.type.id) || f.type.id == TypeId::Bool;
        if (broadcast || (!key && other && takes(f.type.id)))
            out.push_back(f.name);
    }
    if (out.empty())
        return invalid_argument<"group_by transform: no eligible columns">();
    return out;
}

// Every temporal column differs by a Duration (temporal_arith.h): its own unit
// for a Timestamp, Duration, Time32 or Time64, seconds for a Date32 and
// milliseconds for a Date64.
bool diff_takes(TypeId t) { return is_temporal_type(t); }

bool is_value_bool(const Field& f, dstd::Span<const dstd::String> keys) {
    return f.type.id == TypeId::Bool &&
           std::find(keys.begin(), keys.end(), f.name) == keys.end();
}

// Each non-key Bool column as Int64, so a running sum or product counts its
// trues as pandas does.
LazyFrame bools_as_ints(const LazyFrame& plan,
                        dstd::Span<const dstd::String> keys) {
    const dstd::Vector<dstd::String> skip = not_values(plan, keys);
    LazyFrame out = plan;
    for (const Field& f : plan.output_schema().fields)
        if (is_value_bool(f, skip))
            out = out.with_column(f.name,
                                  expr_cast(TypeId::Int64, ref(out, f.name)));
    return out;
}

// A running max or min of a Bool column is a Bool again.
dstd::Result<LazyFrame> ints_as_bools(dstd::Result<LazyFrame> done,
                                      const LazyFrame& plan,
                                      dstd::Span<const dstd::String> keys) {
    if (!done) return done;
    const dstd::Vector<dstd::String> skip = not_values(plan, keys);
    LazyFrame out = std::move(*done);
    for (const Field& f : plan.output_schema().fields)
        if (is_value_bool(f, skip))
            out = out.with_column(f.name,
                                  expr_cast(TypeId::Bool, ref(out, f.name)));
    return out;
}

// The value columns of `plan` typed Float16, in schema order.
dstd::Vector<dstd::String> half_columns(const LazyFrame& plan,
                                        dstd::Span<const dstd::String> keys) {
    const dstd::Vector<dstd::String> skip = not_values(plan, keys);
    dstd::Vector<dstd::String> out;
    for (const Field& f : plan.output_schema().fields)
        if (f.type.id == TypeId::Float16 &&
            std::find(skip.begin(), skip.end(), f.name) == skip.end())
            out.push_back(f.name);
    return out;
}

// Each of `columns` as its exact Float32 image, which the window kernels have
// a lane type for.
LazyFrame halves_as_floats(const LazyFrame& plan,
                           dstd::Span<const dstd::String> columns) {
    LazyFrame out = plan;
    for (const dstd::String& c : columns)
        out = out.with_column(c, expr_cast(TypeId::Float32, ref(out, c)));
    return out;
}

// The width pandas keeps through a transform: its Float16 column back from the
// window plan's Float32 or Float64.
dstd::Result<LazyFrame> floats_as_halves(
    dstd::Result<LazyFrame> done, dstd::Span<const dstd::String> columns) {
    if (!done) return done;
    LazyFrame out = std::move(*done);
    for (const dstd::String& c : columns)
        out = out.with_column(c, expr_cast(TypeId::Float16, ref(out, c)));
    return out;
}

// pandas sums and multiplies a Float16 group column in float32 and casts back
// only when no value changes, a type the data decides; the lanes' Float32
// keeps its values. Rank gives float64 whatever the width.
bool keeps_halves(GroupwiseOp kind) {
    return kind != GroupwiseOp::CumSum && kind != GroupwiseOp::CumProd &&
           kind != GroupwiseOp::Rank;
}

// The transforms a Float16 value column runs on Float32 lanes.
bool runs_on_halves(GroupwiseOp kind) {
    switch (kind) {
        case GroupwiseOp::CumSum:
        case GroupwiseOp::CumProd:
        case GroupwiseOp::CumMax:
        case GroupwiseOp::CumMin:
        case GroupwiseOp::Diff:
        case GroupwiseOp::PctChange:
        case GroupwiseOp::Rank:
            return true;
        default:
            return false;
    }
}

// pandas refuses a diff and a percent change of a nullable boolean column.
dstd::Result<void> refuse_bool(const LazyFrame& plan,
                               dstd::Span<const dstd::String> keys,
                               dstd::StringView what) {
    const dstd::Vector<dstd::String> skip = not_values(plan, keys);
    for (const Field& f : plan.output_schema().fields)
        if (is_value_bool(f, skip))
            return invalid_argument<
                "group_by {}: column {} of type {} is not taken">(
                what, f.name, type_name(f.type.id));
    return {};
}

// A ratio column the plan cannot type may hold a Bool, a Timestamp, a date or
// a time at run time, which pandas refuses and a cast would take as 0/1 or
// raw ticks. `(c - c) + (c + c)` is refused for each of them and taken by a
// number or a Duration (a NaN in it stays unread).
LazyFrame refuses_untyped_non_ratios(const LazyFrame& plan, const Scratch& s,
                                     dstd::Span<const dstd::String> columns) {
    LazyFrame out = plan;
    std::size_t i = 0;
    for (const dstd::String& c : columns) {
        if (column_type(plan, c) != TypeId::Unknown) continue;
        out = out.with_column(
            s.tmp("noratio", i++),
            (ref(out, c) - ref(out, c)) + (ref(out, c) + ref(out, c)));
    }
    return out;
}

// pandas refuses a running sum and a percent change of a timestamp, date or
// time column and a running product of any temporal column, where the
// broadcast would drop the column without a word. A diff is taken by every
// temporal column.
dstd::Result<void> refuse_temporal(const LazyFrame& plan,
                                   dstd::Span<const dstd::String> keys,
                                   GroupwiseOp kind, dstd::StringView what) {
    const dstd::Vector<dstd::String> skip = not_values(plan, keys);
    for (const Field& f : plan.output_schema().fields) {
        if (!is_temporal_type(f.type.id) ||
            std::find(skip.begin(), skip.end(), f.name) != skip.end())
            continue;
        const bool taken =
            kind == GroupwiseOp::Diff
                ? diff_takes(f.type.id)
                : kind != GroupwiseOp::CumProd && f.type.id == TypeId::Duration;
        if (!taken)
            return invalid_argument<
                "group_by {}: column {} of type {} is not taken">(
                what, f.name, type_name(f.type.id));
    }
    return {};
}

// The columns a diff or a percent change runs over, after the refusals pandas
// makes.
dstd::Result<dstd::Vector<dstd::String>> lag_columns(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys,
    GroupwiseOp kind, dstd::StringView what) {
    if (auto ok = refuse_temporal(plan, keys, kind, what); !ok)
        return ok.error();
    if (auto ok = refuse_bool(plan, keys, what); !ok) return ok.error();
    if (kind == GroupwiseOp::Diff)
        return value_columns_with(plan, keys, Agg::Sum, diff_takes);
    return value_columns(plan, keys, Agg::Sum);
}

// A plan with its row numbers in `row`, and in `reversed` their negation when
// the order is the reverse one.
struct OrderedRows {
    LazyFrame plan;
    dstd::String row;
    dstd::String reversed;

    const dstd::String& order() const {
        return reversed.empty() ? row : reversed;
    }
};

dstd::Result<OrderedRows> ordered_rows(const LazyFrame& plan, const Scratch& s,
                                       bool reverse) {
    dstd::Result<LazyFrame> rows = with_row(plan, s);
    if (!rows) return rows.error();
    dstd::String row = s.row();
    if (!reverse) return OrderedRows{std::move(*rows), std::move(row), {}};
    dstd::String reversed = s.named("rev_row");
    LazyFrame out =
        rows->with_column(reversed, ref(*rows, row) * lit(std::int64_t{-1}));
    return OrderedRows{std::move(out), std::move(row), std::move(reversed)};
}

// One window column per value column, in row order or in its reverse, then the
// rows back in input order and `post` under the column's own name.
template <class Spec, class Post>
dstd::Result<LazyFrame> per_column(const LazyFrame& plan, const Scratch& s,
                                   dstd::Span<const dstd::String> keys,
                                   dstd::Span<const dstd::String> columns,
                                   Spec make_spec, Post post,
                                   bool reverse = false) {
    dstd::Result<OrderedRows> rows = ordered_rows(plan, s, reverse);
    if (!rows) return rows.error();
    LazyFrame out = std::move(rows->plan);
    dstd::Vector<dstd::String> outs;
    dstd::Vector<dftu_window_spec> specs;
    for (std::size_t i = 0; i < columns.size(); ++i)
        outs.push_back(s.tmp("w", i));
    for (std::size_t i = 0; i < columns.size(); ++i)
        specs.push_back(make_spec(columns[i], outs[i]));
    out = window(out, keys, dstd::Span<const dstd::String>(&rows->order(), 1),
                 specs)
              .sort_by(rows->row);
    for (std::size_t i = 0; i < columns.size(); ++i)
        out = out.with_column(columns[i], post(out, columns[i], outs[i]));
    return out.select(with_labels(plan, columns));
}

// per_column over the value columns `agg` broadcasts to.
template <class Spec, class Post>
dstd::Result<LazyFrame> per_value_column(const LazyFrame& plan,
                                         const Scratch& s,
                                         dstd::Span<const dstd::String> keys,
                                         Agg agg, Spec make_spec, Post post,
                                         bool reverse = false) {
    const dstd::Result<dstd::Vector<dstd::String>> columns =
        value_columns(plan, keys, agg);
    if (!columns) return columns.error();
    return per_column(plan, s, keys, *columns, make_spec, post, reverse);
}

// A running op over the value columns `agg` broadcasts to. The window skips a
// null, and a float column's NaN is skipped too, as pandas skips it: the
// window reads a copy with each NaN as null, and keep_null puts it back.
dstd::Result<LazyFrame> running(const LazyFrame& plan, const Scratch& s,
                                dstd::Span<const dstd::String> keys, Agg agg,
                                dftu_window_func func) {
    const dstd::Result<dstd::Vector<dstd::String>> columns =
        value_columns(plan, keys, agg);
    if (!columns) return columns.error();
    LazyFrame fed = plan;
    dstd::Vector<dstd::String> feed;
    for (std::size_t i = 0; i < columns->size(); ++i) {
        const dstd::String& c = (*columns)[i];
        const TypeId t = column_type(plan, c);
        if (t != TypeId::Float32 && t != TypeId::Float64) {
            feed.push_back(c);
            continue;
        }
        feed.push_back(s.tmp("nn", i));
        fed = fed.with_column(
            feed.back(), expr_select(expr_is_na(ref(fed, c)), expr_lit_null(t),
                                     ref(fed, c)));
    }
    return per_column(
        fed, s, keys, *columns,
        [&](dstd::CStringView c, dstd::CStringView o) {
            const auto at = std::find(columns->begin(), columns->end(),
                                      dstd::StringView(c));
            return spec(
                func,
                dstd::CStringView(
                    feed[static_cast<std::size_t>(at - columns->begin())]),
                o);
        },
        [](const LazyFrame& p, dstd::StringView c, dstd::StringView o) {
            return keep_null(p, c, o);
        });
}

dstd::Result<LazyFrame> ranked(const LazyFrame& plan, const Scratch& s,
                               dstd::Span<const dstd::String> keys,
                               RankMethod method, bool ascending) {
    const dstd::Result<dstd::Vector<dstd::String>> found =
        value_columns_with(plan, keys, Agg::Sum, [](TypeId) { return true; });
    if (!found) return found.error();
    const dstd::Vector<dstd::String>& columns = *found;
    dstd::Result<LazyFrame> rows = with_row(plan, s);
    if (!rows) return rows.error();
    LazyFrame out = std::move(*rows);
    const dstd::String row = s.row();
    for (std::size_t i = 0; i < columns.size(); ++i) {
        const dstd::String& c = columns[i];
        dstd::String key = c;
        // A temporal column ranks by its ticks and a Bool by 0 and 1. A float
        // column ranks a copy with each NaN as null, so the group's count of
        // present values leaves a NaN out, as pandas does.
        const TypeId t = column_type(out, c);
        if (is_temporal_type(t) || t == TypeId::Bool) {
            key = s.tmp("ticks", i);
            out = out.with_column(key, expr_cast(TypeId::Int64, ref(out, c)));
        } else if (t == TypeId::Float32 || t == TypeId::Float64) {
            key = s.tmp("nn", i);
            out = out.with_column(
                key, expr_select(expr_is_na(ref(out, c)), expr_lit_null(t),
                                 ref(out, c)));
        }
        if (!ascending) {
            const dstd::String neg = s.tmp("neg", i);
            out = out.with_column(neg, reversed(out, key));
            key = neg;
        }
        const dstd::String rk = s.tmp("rk", i);
        Expr value = expr_col(0);
        switch (method) {
            // Ties share a rank only when the row index is not part of the
            // order, so Min and Dense order by the value alone.
            case RankMethod::Dense:
                out = window(out, keys, dstd::Span<const dstd::String>(&key, 1),
                             one_spec(DFTU_WINDOW_DENSE_RANK, rk));
                value = ref(out, rk);
                break;
            case RankMethod::Ordinal: {
                const dstd::String order[] = {key, row};
                out = window(out, keys, order,
                             one_spec(DFTU_WINDOW_ROW_NUMBER, rk));
            }
                value = ref(out, rk);
                break;
            case RankMethod::Min:
                out = window(out, keys, dstd::Span<const dstd::String>(&key, 1),
                             one_spec(DFTU_WINDOW_RANK, rk));
                value = ref(out, rk);
                break;
            case RankMethod::Max:
            case RankMethod::Average: {
                // The max rank is the min rank in the opposite order, mirrored
                // through the group's count of present values; average is the
                // mean of the two.
                const dstd::String rev = s.tmp("rev", i);
                const dstd::String cnt = s.tmp("n", i);
                const dstd::String rk2 = s.tmp("rk2", i);
                out = out.with_column(rev, reversed(out, key));
                const dftu_window_spec rank_specs[] = {
                    spec(DFTU_WINDOW_RANK, dstd::nullopt, rk),
                    spec(DFTU_WINDOW_FRAME_COUNT, key, cnt)};
                out = window(out, keys, dstd::Span<const dstd::String>(&key, 1),
                             rank_specs);
                out = window(out, keys, dstd::Span<const dstd::String>(&rev, 1),
                             one_spec(DFTU_WINDOW_RANK, rk2));
                Expr max_rank =
                    ref(out, cnt) + lit(std::int64_t{1}) - ref(out, rk2);
                value = method == RankMethod::Max
                            ? max_rank
                            : (ref(out, rk) + max_rank) / lit(std::int64_t{2});
                break;
            }
        }
        // A null value has a null rank and a NaN one a NaN rank.
        const Expr missing = is_temporal_column(out, c)
                                 ? expr_lit_null(TypeId::Float64)
                                 : expr_cast(TypeId::Float64, ref(out, c));
        out = out.with_column(s.tmp("res", i),
                              expr_select(expr_is_na(ref(out, c)), missing,
                                          expr_cast(TypeId::Float64, value)));
    }
    out = out.sort_by(row);
    for (std::size_t i = 0; i < columns.size(); ++i)
        out = out.with_column(columns[i], ref(out, s.tmp("res", i)));
    return out.select(with_labels(plan, columns));
}

// The counter is one data column and no index. The labels of the index are
// ordinary columns first, so a label named like the counter is not the counter.
dstd::Result<LazyFrame> counter(const LazyFrame& plan, const Scratch& s,
                                dstd::Span<const dstd::String> part,
                                dstd::Span<const dstd::String> order,
                                dftu_window_func func,
                                dstd::StringView out_name) {
    const dstd::String w = s.named("rn");
    const dstd::String row = s.row();
    const dstd::Result<LazyFrame> flat = unindexed(plan);
    if (!flat) return flat.error();
    LazyFrame out = flat->with_row_index(row);
    out = window(out, part, order, one_spec(func, w)).sort_by(row);
    out = out.with_column(dstd::String(out_name),
                          ref(out, w) - lit(std::int64_t{1}));
    return out.select({dstd::String(out_name)});
}

// The nearest present value before (or, over the reversed row order, after)
// each row within its group.
dstd::Result<LazyFrame> filled(const LazyFrame& plan, const Scratch& s,
                               dstd::Span<const dstd::String> keys,
                               bool backward) {
    return per_value_column(
        plan, s, keys, Agg::First,
        [](dstd::CStringView c, dstd::CStringView o) {
            return spec(DFTU_WINDOW_FILL_FORWARD, c, o);
        },
        [](const LazyFrame& p, dstd::StringView, dstd::StringView o) {
            return ref(p, o);
        },
        backward);
}

// A trailing frame of `n` rows within the group, null until it holds `n`
// present values (the FRAME_* minimum count).
dstd::Result<LazyFrame> rolling(const LazyFrame& plan, const Scratch& s,
                                dstd::Span<const dstd::String> keys,
                                dftu_window_func func, std::int64_t n) {
    if (n < 1)
        return invalid_argument<"rolling: the window must be at least 1">();
    return per_value_column(
        plan, s, keys, Agg::Sum,
        [func, n](dstd::CStringView c, dstd::CStringView o) {
            dftu_window_spec w = spec(func, c, o, n);
            w.param.frame.preceding = n - 1;
            w.param.frame.following = 0;
            return w;
        },
        [](const LazyFrame& p, dstd::StringView, dstd::StringView o) {
            return ref(p, o);
        });
}

dstd::Result<LazyFrame> positional(const LazyFrame& plan, const Scratch& s,
                                   dstd::Span<const dstd::String> keys,
                                   CmpOp cmp, std::int64_t rn, bool from_end) {
    const dstd::Vector<dstd::String> input = plan.schema();
    dstd::Result<OrderedRows> rows = ordered_rows(plan, s, from_end);
    if (!rows) return rows.error();
    LazyFrame out = std::move(rows->plan);
    const dstd::String w = s.named("rn");
    out = window(out, keys, dstd::Span<const dstd::String>(&rows->order(), 1),
                 one_spec(DFTU_WINDOW_ROW_NUMBER, w));
    out = out.filter(
                 expr_cmp(cmp, ref(out, w), Scalar{detail::expr_scalar_i(rn)}))
              .sort_by(rows->row);
    return out.select(input);
}

}  // namespace

namespace {

// The window plan of a group-wise transform. The parameters carry the names
// of the LazyGroupBy members the cases below read; `halves` are the Float32
// lanes of Float16 columns.
dstd::Result<LazyFrame> transform_kind(
    const LazyFrame& plan, const Scratch& s,
    dstd::Span<const dstd::String> keys, GroupwiseOp kind, std::int64_t n,
    RankMethod method, bool ascending,
    dstd::Span<const dstd::String> halves = {}) {
    switch (kind) {
        case GroupwiseOp::CumSum:
            if (auto ok = refuse_temporal(plan, keys, kind, "cumsum"); !ok)
                return ok.error();
            return running(bools_as_ints(plan, keys), s, keys, Agg::Sum,
                           DFTU_WINDOW_RUNNING_SUM);
        case GroupwiseOp::CumProd:
            if (auto ok = refuse_temporal(plan, keys, kind, "cumprod"); !ok)
                return ok.error();
            return running(bools_as_ints(plan, keys), s, keys, Agg::Sum,
                           DFTU_WINDOW_RUNNING_PROD);
        case GroupwiseOp::CumMax:
            return ints_as_bools(running(bools_as_ints(plan, keys), s, keys,
                                         Agg::Max, DFTU_WINDOW_RUNNING_MAX),
                                 plan, keys);
        case GroupwiseOp::CumMin:
            return ints_as_bools(running(bools_as_ints(plan, keys), s, keys,
                                         Agg::Min, DFTU_WINDOW_RUNNING_MIN),
                                 plan, keys);
        case GroupwiseOp::CumCount: {
            const dstd::String row = s.row();
            return counter(plan, s, keys,
                           dstd::Span<const dstd::String>(&row, 1),
                           DFTU_WINDOW_ROW_NUMBER, "cumcount");
        }
        case GroupwiseOp::Shift: {
            const dftu_window_func func =
                n >= 0 ? DFTU_WINDOW_LAG : DFTU_WINDOW_LEAD;
            const std::int64_t offset = n >= 0 ? n : -n;
            return per_value_column(
                plan, s, keys, Agg::First,
                [func, offset](dstd::CStringView c, dstd::CStringView o) {
                    return spec(func, c, o, offset);
                },
                [](const LazyFrame& p, dstd::StringView, dstd::StringView o) {
                    return ref(p, o);
                });
        }
        case GroupwiseOp::Diff: {
            // A temporal column differs by a Duration, which `c - lag(c)`
            // keeps (its own unit, seconds for a date); DELTA gives a number.
            // A column the plan cannot type may hold either, so it subtracts
            // too: a Bool is refused there, never a difference of trues.
            const dstd::Result<dstd::Vector<dstd::String>> columns =
                lag_columns(plan, keys, kind, "diff");
            if (!columns) return columns.error();
            return per_column(
                plan, s, keys, *columns,
                [&plan](dstd::CStringView c, dstd::CStringView o) {
                    return may_be_temporal(plan, c)
                               ? spec(DFTU_WINDOW_LAG, c, o, 1)
                               : spec(DFTU_WINDOW_DELTA, c, o);
                },
                [](const LazyFrame& p, dstd::StringView c, dstd::StringView o) {
                    return may_be_temporal(p, c) ? ref(p, c) - ref(p, o)
                                                 : ref(p, o);
                });
        }
        case GroupwiseOp::PctChange: {
            const dstd::Result<dstd::Vector<dstd::String>> columns =
                lag_columns(plan, keys, kind, "pct_change");
            if (!columns) return columns.error();
            return per_column(
                refuses_untyped_non_ratios(plan, s, *columns), s, keys,
                *columns,
                [](dstd::CStringView c, dstd::CStringView o) {
                    return spec(DFTU_WINDOW_LAG, c, o, 1);
                },
                [halves](const LazyFrame& p, dstd::StringView c,
                         dstd::StringView o) {
                    // c / o - 1, rounded as pandas rounds it. A Duration
                    // over a Duration is refused; its change is the tick
                    // ratio. A column the plan cannot type may be a Duration,
                    // so it is cast whole too. pandas rounds a Float16 ratio
                    // to float16 before it subtracts.
                    if (may_be_temporal(p, c))
                        return expr_cast(TypeId::Float64, ref(p, c)) /
                                   expr_cast(TypeId::Float64, ref(p, o)) -
                               lit(1.0);
                    if (std::find(halves.begin(), halves.end(), c) !=
                        halves.end())
                        return expr_cast(TypeId::Float32,
                                         expr_cast(TypeId::Float16,
                                                   ref(p, c) / ref(p, o))) -
                               lit(1.0);
                    return ref(p, c) / ref(p, o) - lit(1.0);
                });
        }
        case GroupwiseOp::Rank:
            return ranked(plan, s, keys, method, ascending);
        case GroupwiseOp::NGroup:
            if (keys.empty())
                return invalid_argument<"ngroup: the group-by has no keys">();
            return counter(plan, s, {}, keys, DFTU_WINDOW_DENSE_RANK, "ngroup");
        case GroupwiseOp::Head:
            return positional(plan, s, keys, CmpOp::Le, n, false);
        case GroupwiseOp::Tail:
            return positional(plan, s, keys, CmpOp::Le, n, true);
        case GroupwiseOp::Nth:
            return n >= 0 ? positional(plan, s, keys, CmpOp::Eq, n + 1, false)
                          : positional(plan, s, keys, CmpOp::Eq, -n, true);
        case GroupwiseOp::FFill:
            return filled(plan, s, keys, false);
        case GroupwiseOp::BFill:
            return filled(plan, s, keys, true);
        case GroupwiseOp::RollingSum:
            return rolling(plan, s, keys, DFTU_WINDOW_FRAME_SUM, n);
        case GroupwiseOp::RollingMean:
            return rolling(plan, s, keys, DFTU_WINDOW_FRAME_MEAN, n);
        case GroupwiseOp::RollingMin:
            return rolling(plan, s, keys, DFTU_WINDOW_FRAME_MIN, n);
        case GroupwiseOp::RollingMax:
            return rolling(plan, s, keys, DFTU_WINDOW_FRAME_MAX, n);
    }
    dstd::fatal("group_by transform: unknown transform");
}

// A Float16 value column runs through its exact Float32 image, which the window
// kernels have a lane type for, and comes back as float16 where keeps_halves
// says pandas keeps the width.
dstd::Result<LazyFrame> composed_transform(const LazyFrame& plan,
                                           dstd::Span<const dstd::String> keys,
                                           GroupwiseOp kind, std::int64_t n,
                                           RankMethod method, bool ascending) {
    const Scratch s(plan);
    if (!runs_on_halves(kind))
        return transform_kind(plan, s, keys, kind, n, method, ascending);
    const dstd::Vector<dstd::String> halves = half_columns(plan, keys);
    if (halves.empty())
        return transform_kind(plan, s, keys, kind, n, method, ascending);
    dstd::Result<LazyFrame> out =
        transform_kind(halves_as_floats(plan, halves), s, keys, kind, n, method,
                       ascending, halves);
    if (!keeps_halves(kind)) return out;
    return floats_as_halves(std::move(out), halves);
}

}  // namespace

dstd::Result<LazyFrame> composed_group_transform(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys,
    GroupwiseOp kind, std::int64_t n, RankMethod method, bool ascending) {
    return composed_transform(plan, keys, kind, n, method, ascending);
}

dstd::Result<LazyFrame> LazyGroupBy::transform(GroupwiseOp kind, std::int64_t n,
                                               RankMethod method,
                                               bool ascending) const {
    dstd::Result<LazyFrame> composed =
        composed_transform(plan_, keys_, kind, n, method, ascending);
    if (!composed) return composed.error();
    if (plan_.index_names().empty())
        if (auto native = native_group_transform(plan_, keys_, kind, n,
                                                 composed->output_schema()))
            return std::move(*native);
    return composed;
}

dstd::Result<DataFrame> GroupBy::transform(GroupwiseOp kind, std::int64_t n,
                                           RankMethod method,
                                           bool ascending) const {
    for (const dstd::String& k : keys_)
        if (frame_.column_index(k) < 0)
            return not_found<"group_by: no column named {}">(k);
    dstd::Result<LazyFrame> plan =
        LazyGroupBy(frame_.lazy(), keys_).transform(kind, n, method, ascending);
    if (!plan) return plan.error();
    return dftracer::utils::default_runtime().submit(plan->collect()).get();
}

}  // namespace dftracer::utils::dataframe
