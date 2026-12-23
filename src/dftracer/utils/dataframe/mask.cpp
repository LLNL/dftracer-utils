// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/kernels/string_ops.h>
#include <dftracer/utils/dataframe/mask.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/fields.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <variant>

namespace dftracer::utils::dataframe {

using namespace dftracer::utils::duql;

namespace {

// A frame has no record schema; its columns are named as a dftracer View
// collects them, with domain fields under `args.`.
constexpr bool FRAME_ARGS_FALLBACK = true;

dstd::Unexpected<dstd::Error> unsupported(dstd::StringView why) {
    return common::make_error(DuqlErrc::Unsupported, why);
}

bool is_string(const Series& c) {
    return narrow_varwidth_type(c.type()) == TypeId::String;
}

bool is_bool(const Series& c) { return c.type() == TypeId::Bool; }

bool comparable(const Series& col, const LiteralValue& v) {
    if (is_string(col)) return std::holds_alternative<dstd::String>(v);
    if (is_bool(col)) return std::holds_alternative<bool>(v);
    return !std::holds_alternative<dstd::String>(v) &&
           !std::holds_alternative<bool>(v);
}

Series unknown(std::int64_t rows) { return Series::nulls(TypeId::Bool, rows); }

int cmp_code(CompareOp op) {
    switch (op) {
        case CompareOp::Gt:
            return DFTU_CMP_GT;
        case CompareOp::Ge:
            return DFTU_CMP_GE;
        case CompareOp::Lt:
            return DFTU_CMP_LT;
        case CompareOp::Le:
            return DFTU_CMP_LE;
        case CompareOp::Eq:
            return DFTU_CMP_EQ;
        case CompareOp::Ne:
            return DFTU_CMP_NE;
    }
    return DFTU_CMP_EQ;
}

Series negate(Series s) { return Series{dftu_series_logical_not(s.handle())}; }

// A type mismatch is UNKNOWN on every row, as in the row evaluator.
dstd::Result<Series> compare_mask(const Series& col, CompareOp op,
                                  const LiteralValue& v) {
    if (!comparable(col, v)) return unknown(col.length());
    const bool eq = op == CompareOp::Eq || op == CompareOp::Ne;
    if (is_string(col)) {
        const dstd::String& lit = std::get<dstd::String>(v);
        dftu_scalar rhs{};
        rhs.kind = DFTU_SCALAR_TAG_STR;
        rhs.len = static_cast<std::uint32_t>(lit.size());
        rhs.value.s = lit.data();
        Series m{dftu_series_compare(
            col.handle(), static_cast<dftu_cmp_op>(cmp_code(op)), rhs)};
        if (!m.handle())
            return unsupported("no comparison kernel for the column type");
        return m;
    }
    if (is_bool(col) && eq) {
        const bool want = (op == CompareOp::Eq) == std::get<bool>(v);
        return want ? col.share() : negate(col.share());
    }
    if (is_bool(col)) {
        const Series* const col_ptr = &col;
        return eval(expr_cmp_expr(static_cast<CmpOp>(cmp_code(op)), expr_col(0),
                                  expr_lit_bool(std::get<bool>(v))),
                    dstd::Span<const Series* const>(&col_ptr, 1));
    }
    Series m{dftu_series_compare(col.handle(),
                                 static_cast<dftu_cmp_op>(cmp_code(op)),
                                 number_scalar(v).value())};
    if (!m.handle())
        return unsupported("no comparison kernel for the column type");
    return m;
}

// Kleene OR of the equalities with the comparable elements; UNKNOWN when no
// element is comparable, as in the row evaluator.
dstd::Result<Series> in_mask(const Series& col,
                             const duql::detail::ArrayNode& arr, bool negated) {
    if (is_string(col)) {
        dstd::HashSet<dstd::StringView> set;
        for (const LiteralNode& e : arr.elements)
            if (const auto* lit = std::get_if<dstd::String>(&e.value))
                set.insert(*lit);
        if (set.empty()) return unknown(col.length());
        Series m{string_mask(col.handle(), [&set](dstd::StringView s) {
            return set.contains(s);
        })};
        if (!m.handle())
            return unsupported("no comparison kernel for the column type");
        return negated ? negate(std::move(m)) : std::move(m);
    }
    dstd::Optional<Series> acc;
    for (const LiteralNode& e : arr.elements) {
        if (!comparable(col, e.value)) continue;
        dstd::Result<Series> m = compare_mask(col, CompareOp::Eq, e.value);
        if (!m) return m.error();
        acc = acc ? Series{dftu_series_logical(acc->handle(), m->handle(),
                                               DFTU_LOGICAL_OR)}
                  : std::move(*m);
    }
    if (!acc) return unknown(col.length());
    return negated ? negate(std::move(*acc)) : std::move(*acc);
}

template <class Leaf>
dstd::Result<Series> field_mask(const DataFrame& b,
                                const duql::detail::FieldNode& field,
                                Leaf&& leaf) {
    if (field.any) return unsupported("any() has no dataframe-mask lowering");
    std::int64_t i = b.column_index(field.path);
    // A plain frame names a column by its raw name, such as size[B]; a raw
    // name with a backslash may spell another key's column name.
    if (i < 0 && field.path.find('\\') != dstd::String::npos) {
        const dstd::String raw = common::decode_column_key(field.path, false);
        if (raw.find('\\') == dstd::String::npos) i = b.column_index(raw);
    }
    if (i < 0) return unknown(b.num_rows());
    return leaf(b.columns[static_cast<std::size_t>(i)]);
}

dstd::Result<Series> leaf_mask(const duql::detail::ExprLeaf& leaf,
                               const DataFrame& b) {
    dstd::Vector<query::VectorColumn> cols;
    dstd::Vector<const Series*> inputs;
    cols.reserve(b.columns.size());
    inputs.reserve(b.columns.size());
    for (std::size_t i = 0; i < b.columns.size(); ++i) {
        cols.push_back(
            {dstd::String(b.names[i]), b.columns[i].data_type(), false});
        inputs.push_back(&b.columns[i]);
    }
    dstd::Vector<const TQuant*> quants;
    for_each_term(*leaf.term, [&](const Term& t) {
        if (const auto* q = std::get_if<TQuant>(&t.node)) quants.push_back(q);
    });
    dstd::Vector<Series> truths;
    truths.reserve(quants.size());
    for (const TQuant* q : quants) {
        auto t = quantify(*q, inputs, cols, FRAME_ARGS_FALLBACK);
        if (!t) return unsupported(t.error().message());
        truths.push_back(std::move(*t));
    }
    for (std::size_t i = 0; i < quants.size(); ++i) {
        cols.push_back({"", scalar(TypeId::Bool), false, false, quants[i]});
        inputs.push_back(&truths[i]);
    }
    auto e = vectorize_condition(*leaf.term, cols, FRAME_ARGS_FALLBACK);
    if (!e) return unsupported(e.error().message());
    return eval(*e, inputs);
}

dstd::Result<Series> lower(const duql::detail::QueryNode& node,
                           const DataFrame& b);

dstd::Result<Series> lower_logical(const duql::detail::QueryNode& left,
                                   const duql::detail::QueryNode& right,
                                   const DataFrame& b, dftu_logical_op op) {
    dstd::Result<Series> a = lower(left, b);
    if (!a) return a.error();
    dstd::Result<Series> c = lower(right, b);
    if (!c) return c.error();
    return Series{dftu_series_logical(a->handle(), c->handle(), op)};
}

dstd::Result<Series> lower(const duql::detail::QueryNode& node,
                           const DataFrame& b) {
    return std::visit(
        [&](const auto& n) -> dstd::Result<Series> {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, duql::detail::CompareNode>) {
                return field_mask(b, n.field, [&](const Series& c) {
                    return compare_mask(c, n.op, n.value.value);
                });
            } else if constexpr (std::is_same_v<T, duql::detail::InNode>) {
                return field_mask(b, n.field, [&](const Series& c) {
                    return in_mask(c, n.values, false);
                });
            } else if constexpr (std::is_same_v<T, duql::detail::NotInNode>) {
                return field_mask(b, n.field, [&](const Series& c) {
                    return in_mask(c, n.values, true);
                });
            } else if constexpr (std::is_same_v<T, duql::detail::MatchNode>) {
                return field_mask(
                    b, n.field, [&](const Series& c) -> dstd::Result<Series> {
                        if (!is_string(c) || !n.compiled)
                            return unknown(c.length());
                        const Series* const c_ptr = &c;
                        dstd::Result<Series> m =
                            eval(expr_str_pattern(expr_col(0), n.compiled),
                                 dstd::Span<const Series* const>(&c_ptr, 1));
                        if (!m) return m.error();
                        return n.negated ? negate(std::move(*m))
                                         : std::move(*m);
                    });
            } else if constexpr (std::is_same_v<T, duql::detail::AndNode>) {
                return lower_logical(*n.left, *n.right, b, DFTU_LOGICAL_AND);
            } else if constexpr (std::is_same_v<T, duql::detail::OrNode>) {
                return lower_logical(*n.left, *n.right, b, DFTU_LOGICAL_OR);
            } else if constexpr (std::is_same_v<T, duql::detail::NotNode>) {
                dstd::Result<Series> operand = lower(*n.operand, b);
                if (!operand) return operand.error();
                return negate(std::move(*operand));
            } else {
                return leaf_mask(n, b);
            }
        },
        node.data);
}

}  // namespace

dstd::Optional<dftu_scalar> number_scalar(const LiteralValue& v) {
    dftu_scalar s{};
    if (const auto* i = std::get_if<std::int64_t>(&v)) {
        s.kind = DFTU_SCALAR_TAG_I64;
        s.value.i = *i;
    } else if (const auto* u = std::get_if<std::uint64_t>(&v)) {
        s.kind = DFTU_SCALAR_TAG_U64;
        s.value.u = *u;
    } else if (const auto* d = std::get_if<double>(&v)) {
        s.kind = DFTU_SCALAR_TAG_F64;
        s.value.d = *d;
    } else {
        return dstd::nullopt;
    }
    return s;
}

// An UNKNOWN row keeps its null and stores data 0, so a selection over the data
// bits keeps only TRUE rows. The data buffer is replaced, not written, because
// a leaf may share a caller's column.
dstd::Result<Series> evaluate_mask(const duql::detail::QueryNode& node,
                                   const DataFrame& batch) {
    dstd::Result<Series> lowered = lower(node, batch);
    if (!lowered) return lowered.error();
    Series m = std::move(*lowered);
    if (m.handle() && m.handle()->encoding != Encoding::Flat)
        m = Series{dftu_series_materialize(m.handle())};
    dftu_series* s = m.handle();
    if (!s || !s->validity.block()) return m;
    const std::size_t bytes = buffer_bytes(s->type, s->length);
    auto data = new_buffer(bytes);
    const std::uint8_t* pd = s->data.data();
    const std::uint8_t* pv = s->validity.data();
    std::uint8_t* po = writable(data);
    for (std::size_t i = 0; i < bytes; ++i)
        po[i] = static_cast<std::uint8_t>(pd[i] & pv[i]);
    s->data = std::move(data);
    return m;
}

}  // namespace dftracer::utils::dataframe
