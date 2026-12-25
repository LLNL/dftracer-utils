// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/calendar.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dataframe/batch_ops.h>          // concat_columns
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/borrowed_inputs.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>  // cell_to_string
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dataframe/internal/expr_windows.h>
#include <dftracer/utils/dataframe/internal/fingerprint.h>
#include <dftracer/utils/dataframe/internal/float_divmod.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/scalar.h>  // scalar_as
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/internal/varwidth_offsets.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/kernels/string_ops.h>  // str_pattern
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/udf_registry.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/tuple.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/duql/substr_simd.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>

using namespace dftracer::utils;

namespace dftracer::utils::dataframe {

enum class ExprKind {
    LitI64,
    LitF64,
    Col,
    Binary,
    Prim,
    Unary,
    Clip,
    Fillna,
    Cmp,
    Logical,
    Not,
    Cast,
    StrPred,
    StrMap,
    StrLen,
    StrFind,
    StrReplace,
    StrSlice,
    IsIn,
    Select,
    IsNull,
    LitStr,
    LitBool,
    LitNull,
    Arith,
    Neg,
    CmpExpr,
    Coalesce,
    Extreme,
    Concat,
    Round,
    Log,
    Pow,
    StrSubstr,
    StrPattern,
    StrExtract,
    StrRegexReplace,
    Convert,
    ListLen,
    ListGet,
    ListSum,
    ListContains,
    StrFn,
    StrPredCol,
    StrReplaceCol,
    StrSubstrCol,
    RoundCol,
    StrExtractCol,
    DatePart,
    FormatTime,
    Udf
};

struct ExprNode {
    ExprKind kind;
    std::int32_t i = 0;     // col index / prim / unary / cmp op / logical op /
                            // cast type / binary op / str op / chars / all
    dftu_scalar scalar{};   // literal value / cmp rhs / clip lo / slice start
    dftu_scalar scalar2{};  // clip hi / slice len
    // Owns the text of a STR-tagged `scalar`, which borrows it, or a string
    // op's pattern / needle / from. The node is built once and never copied
    // (it lives behind shared_ptr<const>), and eval_many holds the roots for
    // the whole evaluation, so the borrow is valid for as long as the
    // compiled program can read it.
    dstd::String text;
    dstd::String text2;  // str_replace `to`
    bool wide = false;   // cmp: compare a number column in Float64
    dftracer::utils::dstd::SharedPtr<const duql::CompiledPattern>
        pattern;         // text: identity
    dftracer::utils::dstd::SharedPtr<const duql::Substitution>
        subst;           // regex replace
    Series values;       // is_in set
    dftracer::utils::dstd::SharedPtr<const ExprNode>
        a;               // first child (select: cond)
    dftracer::utils::dstd::SharedPtr<const ExprNode>
        b;               // second child (select: then)
    dftracer::utils::dstd::SharedPtr<const ExprNode> c;  // select: otherwise
    // Udf: the call's operands, and the registered UDF (named by `text`).
    dstd::Vector<dstd::SharedPtr<const ExprNode>> args;
    dstd::SharedPtr<const UdfRecord> udf;
};

namespace {

Expr make(ExprKind k, std::int32_t i, dftu_scalar s,
          dftracer::utils::dstd::SharedPtr<const ExprNode> a,
          dftracer::utils::dstd::SharedPtr<const ExprNode> b) {
    auto n = dstd::make_shared<ExprNode>();
    n->kind = k;
    n->i = i;
    n->scalar = s;
    n->a = std::move(a);
    n->b = std::move(b);
    return Expr{std::move(n)};
}

}  // namespace

Expr expr_col(std::int32_t index) {
    return make(ExprKind::Col, index, {}, nullptr, nullptr);
}
std::int32_t expr_col_index(const Expr& e) {
    const auto& n = e.node();
    return n && n->kind == ExprKind::Col ? n->i : -1;
}

namespace {

void fingerprint_node(detail::Fingerprint& fp, const ExprNode* n) {
    if (!n) {
        fp.pod(std::int32_t{-1});
        return;
    }
    fp.pod(static_cast<std::int32_t>(n->kind));
    fp.pod(n->i);
    fp.scalar(n->scalar);
    fp.scalar(n->scalar2);
    fp.str(n->text);
    fp.str(n->text2);
    fp.pod(n->wide);
    const dftu_series* vals = n->values.handle();
    fp.pod(vals && vals->data.block() ? vals->data.data() : nullptr);
    fp.pod(vals ? n->values.length() : std::int64_t{0});
    fingerprint_node(fp, n->a.get());
    fingerprint_node(fp, n->b.get());
    fingerprint_node(fp, n->c.get());
    for (const auto& arg : n->args) fingerprint_node(fp, arg.get());
}

}  // namespace

std::uint64_t expr_fingerprint(const Expr& e) {
    detail::Fingerprint fp;
    fingerprint_node(fp, e.node().get());
    return fp.value();
}

bool expr_as_col_cmp(const Expr& e, std::int32_t* col, CmpOp* op, Scalar* rhs) {
    const auto& n = e.node();
    // A Float64 compare is not the compare a source pushes down.
    if (!n || n->kind != ExprKind::Cmp || n->wide || !n->a ||
        n->a->kind != ExprKind::Col)
        return false;
    *col = n->a->i;
    *op = static_cast<CmpOp>(n->i);
    *rhs = n->scalar;
    return true;
}

bool expr_as_col_cmp_any(const Expr& e, std::int32_t* col, CmpOp* op,
                         Scalar* rhs) {
    const auto& n = e.node();
    if (!n || n->kind != ExprKind::Cmp || !n->a || n->a->kind != ExprKind::Col)
        return false;
    *col = n->a->i;
    *op = static_cast<CmpOp>(n->i);
    *rhs = n->scalar;
    return true;
}

bool expr_as_col_binary(const Expr& e, BinaryOp* op, std::int32_t* a,
                        std::int32_t* b) {
    const auto& n = e.node();
    if (!n || n->kind != ExprKind::Binary || !n->a || !n->b ||
        n->a->kind != ExprKind::Col || n->b->kind != ExprKind::Col)
        return false;
    *op = static_cast<BinaryOp>(n->i);
    *a = n->a->i;
    *b = n->b->i;
    return true;
}

bool expr_as_logical(const Expr& e, LogicalOp* op, Expr* a, Expr* b) {
    const auto& n = e.node();
    if (!n || n->kind != ExprKind::Logical || !n->a || !n->b) return false;
    *op = static_cast<LogicalOp>(n->i);
    *a = Expr{n->a};
    *b = Expr{n->b};
    return true;
}

bool expr_as_not(const Expr& e, Expr* a) {
    const auto& n = e.node();
    if (!n || n->kind != ExprKind::Not || !n->a) return false;
    *a = Expr{n->a};
    return true;
}

namespace {
bool node_references(const dftracer::utils::dstd::SharedPtr<const ExprNode>& n,
                     std::int32_t index) {
    if (!n) return false;
    if (n->kind == ExprKind::Col) return n->i == index;
    for (const auto& arg : n->args)
        if (node_references(arg, index)) return true;
    return node_references(n->a, index) || node_references(n->b, index) ||
           node_references(n->c, index);
}
}  // namespace

bool expr_references(const Expr& e, std::int32_t index) {
    return node_references(e.node(), index);
}

namespace {
std::int32_t node_max_col(
    const dftracer::utils::dstd::SharedPtr<const ExprNode>& n) {
    if (!n) return -1;
    if (n->kind == ExprKind::Col) return n->i;
    std::int32_t out =
        std::max({node_max_col(n->a), node_max_col(n->b), node_max_col(n->c)});
    for (const auto& arg : n->args) out = std::max(out, node_max_col(arg));
    return out;
}
}  // namespace

std::int32_t expr_max_col(const Expr& e) { return node_max_col(e.node()); }

namespace {
// Series is move-only, so a node copy shares the values set explicitly.
dftracer::utils::dstd::SharedPtr<ExprNode> clone(const ExprNode& n) {
    auto c = dstd::make_shared<ExprNode>();
    c->kind = n.kind;
    c->i = n.i;
    c->scalar = n.scalar;
    c->scalar2 = n.scalar2;
    c->text = n.text;
    c->text2 = n.text2;
    c->wide = n.wide;
    c->pattern = n.pattern;
    c->subst = n.subst;
    if (n.scalar.kind == DFTU_SCALAR_TAG_STR) {
        c->scalar.value.s = c->text.data();
        c->scalar.len = static_cast<std::uint32_t>(c->text.size());
    }
    if (n.values.valid()) c->values = n.values.share();
    c->a = n.a;
    c->b = n.b;
    c->c = n.c;
    c->args = n.args;
    c->udf = n.udf;
    return c;
}

// `n` with every Col leaf replaced by `leaf(node)`, sharing every subtree
// that comes out unchanged.
template <class Leaf>
dftracer::utils::dstd::SharedPtr<const ExprNode> node_map_leaves(
    const dftracer::utils::dstd::SharedPtr<const ExprNode>& n,
    const Leaf& leaf) {
    if (!n) return nullptr;
    if (n->kind == ExprKind::Col) return leaf(n);
    auto a = node_map_leaves(n->a, leaf);
    auto b = node_map_leaves(n->b, leaf);
    auto c3 = node_map_leaves(n->c, leaf);
    dstd::Vector<dstd::SharedPtr<const ExprNode>> args;
    bool same_args = true;
    for (const auto& arg : n->args) {
        args.push_back(node_map_leaves(arg, leaf));
        same_args = same_args && args.back() == arg;
    }
    if (a == n->a && b == n->b && c3 == n->c && same_args)
        return n;  // unchanged: share
    auto c = clone(*n);
    c->a = std::move(a);
    c->b = std::move(b);
    c->c = std::move(c3);
    c->args = std::move(args);
    return c;
}

dftracer::utils::dstd::SharedPtr<const ExprNode> node_remap(
    const dftracer::utils::dstd::SharedPtr<const ExprNode>& n,
    dstd::Span<const std::int32_t> old_to_new) {
    return node_map_leaves(
        n,
        [&](const dftracer::utils::dstd::SharedPtr<const ExprNode>& leaf)
            -> dftracer::utils::dstd::SharedPtr<const ExprNode> {
            const bool in_range =
                leaf->i >= 0 &&
                static_cast<std::size_t>(leaf->i) < old_to_new.size();
            auto c = clone(*leaf);
            c->i = in_range ? old_to_new[static_cast<std::size_t>(leaf->i)]
                            : leaf->i;
            return c;
        });
}
dftracer::utils::dstd::SharedPtr<const ExprNode> node_rebind(
    const dftracer::utils::dstd::SharedPtr<const ExprNode>& n,
    dstd::Span<const Expr> by) {
    return node_map_leaves(
        n, [&](const dftracer::utils::dstd::SharedPtr<const ExprNode>& leaf) {
            const bool in_range =
                leaf->i >= 0 && static_cast<std::size_t>(leaf->i) < by.size();
            return in_range && by[static_cast<std::size_t>(leaf->i)].valid()
                       ? by[static_cast<std::size_t>(leaf->i)].node()
                       : leaf;
        });
}

void canonical_scalar(dstd::String& out, const dftu_scalar& v) {
    out += dstd::to_string(v.kind);
    out += ':';
    if (v.kind == DFTU_SCALAR_TAG_STR) {
        const dftracer::utils::dstd::StringView s =
            v.value.s ? dftracer::utils::dstd::StringView(v.value.s, v.len)
                      : dftracer::utils::dstd::StringView();
        out += dstd::to_string(s.size());
        out += ':';
        out += s;
    } else {
        out += dstd::to_string(v.value.u);
    }
}

void canonical_text(dstd::String& out, dftracer::utils::dstd::StringView s) {
    out += dstd::to_string(s.size());
    out += ':';
    out += s;
}

void canonical_node(dstd::String& out, const ExprNode* n) {
    if (!n) {
        out += '_';
        return;
    }
    out += '(';
    out += dstd::to_string(static_cast<int>(n->kind));
    out += ',';
    out += dstd::to_string(n->i);
    out += ',';
    canonical_scalar(out, n->scalar);
    out += ',';
    canonical_scalar(out, n->scalar2);
    out += ',';
    canonical_text(out, n->text);
    out += ',';
    canonical_text(out, n->text2);
    out += ',';
    // Only a wide compare adds a mark, so persisted keys of others stay.
    if (n->wide) out += "w,";
    if (n->values.valid()) {
        out += dstd::to_string(static_cast<int>(n->values.type()));
        for (std::int64_t r = 0; r < n->values.length(); ++r) {
            out += ',';
            canonical_text(out, cell_to_string(n->values, r));
        }
    }
    out += ',';
    canonical_node(out, n->a.get());
    out += ',';
    canonical_node(out, n->b.get());
    out += ',';
    canonical_node(out, n->c.get());
    for (const auto& arg : n->args) {
        out += ',';
        canonical_node(out, arg.get());
    }
    out += ')';
}

}  // namespace

Expr expr_remap_cols(const Expr& e, dstd::Span<const std::int32_t> old_to_new) {
    return Expr{node_remap(e.node(), old_to_new)};
}

Expr expr_rebind_cols(const Expr& e, dstd::Span<const Expr> by_index) {
    return Expr{node_rebind(e.node(), by_index)};
}

dstd::String expr_canonical(const Expr& e) {
    dstd::String out;
    canonical_node(out, e.node().get());
    return out;
}
Expr expr_lit(std::int64_t value) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = value;
    return make(ExprKind::LitI64, 0, s, nullptr, nullptr);
}
Expr expr_lit(double value) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_F64;
    s.value.d = value;
    return make(ExprKind::LitF64, 0, s, nullptr, nullptr);
}
Expr expr_binary(BinaryOp op, const Expr& a, const Expr& b) {
    return make(ExprKind::Binary, static_cast<std::int32_t>(op), {}, a.node(),
                b.node());
}
Expr expr_prim(PrimOp prim, const Expr& a) {
    return make(ExprKind::Prim, static_cast<std::int32_t>(prim), {}, a.node(),
                nullptr);
}
Expr expr_unary(UnaryOp op, const Expr& a) {
    return make(ExprKind::Unary, static_cast<std::int32_t>(op), {}, a.node(),
                nullptr);
}
Expr expr_clip(const Expr& a, Scalar lo, Scalar hi) {
    auto n = dstd::make_shared<ExprNode>();
    n->kind = ExprKind::Clip;
    n->scalar = lo;
    n->scalar2 = hi;
    n->a = a.node();
    return Expr{std::move(n)};
}
// A STR scalar only borrows its text, and the caller's buffer may die before
// the Expr is evaluated. Take a copy the node owns and repoint at it.
static void own_str_scalar(const Expr& e, const dftu_scalar& raw) {
    if (raw.kind != DFTU_SCALAR_TAG_STR) return;
    auto* n = const_cast<ExprNode*>(e.node().get());
    n->text.assign(raw.value.s != nullptr ? raw.value.s : "", raw.len);
    n->scalar.value.s = n->text.data();
    n->scalar.len = static_cast<std::uint32_t>(n->text.size());
}
Expr expr_fillna(const Expr& a, Scalar fill, bool nan) {
    Expr e = make(ExprKind::Fillna, nan ? 1 : 0, fill, a.node(), nullptr);
    own_str_scalar(e, fill);
    return e;
}
Expr expr_cmp(CmpOp cmp, const Expr& a, Scalar rhs) {
    Expr e = make(ExprKind::Cmp, static_cast<std::int32_t>(cmp), rhs, a.node(),
                  nullptr);
    // A STR rhs only borrows its text, and the caller's buffer may die before
    // the Expr is evaluated. Take a copy the node owns and repoint at it.
    own_str_scalar(e, rhs);
    return e;
}
Expr expr_cmp_f64(CmpOp cmp, const Expr& a, Scalar rhs) {
    Expr e = expr_cmp(cmp, a, rhs);
    const_cast<ExprNode*>(e.node().get())->wide = true;
    return e;
}
Expr expr_logical(LogicalOp op, const Expr& a, const Expr& b) {
    return make(ExprKind::Logical, static_cast<std::int32_t>(op), {}, a.node(),
                b.node());
}
Expr expr_not(const Expr& a) {
    return make(ExprKind::Not, 0, {}, a.node(), nullptr);
}
Expr expr_cast(TypeId type, const Expr& a) {
    return make(ExprKind::Cast, static_cast<std::int32_t>(type), {}, a.node(),
                nullptr);
}
Expr expr_str_pred(StrPredOp op, const Expr& a,
                   dftracer::utils::dstd::StringView pattern) {
    Expr e = make(ExprKind::StrPred, static_cast<std::int32_t>(op), {},
                  a.node(), nullptr);
    const_cast<ExprNode*>(e.node().get())->text.assign(pattern);
    return e;
}
Expr expr_str_map(StrMapOp op, const Expr& a) {
    return make(ExprKind::StrMap, static_cast<std::int32_t>(op), {}, a.node(),
                nullptr);
}
Expr expr_lower(const Expr& a) { return expr_str_map(StrMapOp::Lower, a); }
Expr expr_str_size(const Expr& a, bool chars) {
    return make(ExprKind::StrLen, chars ? 1 : 0, {}, a.node(), nullptr);
}
Expr expr_str_find(const Expr& a, dftracer::utils::dstd::StringView needle) {
    Expr e = make(ExprKind::StrFind, 0, {}, a.node(), nullptr);
    const_cast<ExprNode*>(e.node().get())->text.assign(needle);
    return e;
}
Expr expr_str_replace(const Expr& a, dftracer::utils::dstd::StringView from,
                      dftracer::utils::dstd::StringView to, bool all) {
    Expr e = make(ExprKind::StrReplace, all ? 1 : 0, {}, a.node(), nullptr);
    auto* n = const_cast<ExprNode*>(e.node().get());
    n->text.assign(from);
    n->text2.assign(to);
    return e;
}
namespace {
dstd::Result<Expr> make_time_node(ExprKind k, std::int32_t part, const Expr& a,
                                  std::int64_t ns_per_unit,
                                  dftracer::utils::dstd::StringView fmt) {
    if (ns_per_unit <= 0)
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: time unit must be positive");
    auto n = dstd::make_shared<ExprNode>();
    n->kind = k;
    n->i = part;
    n->scalar.kind = DFTU_SCALAR_TAG_I64;
    n->scalar.value.i = ns_per_unit;
    n->text.assign(fmt);
    n->a = a.node();
    return Expr{std::move(n)};
}
}  // namespace
dstd::Result<Expr> expr_date_part(const Expr& a, std::int32_t part,
                                  std::int64_t ns_per_unit) {
    if (!common::is_date_part_code(part))
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: unknown date part");
    return make_time_node(ExprKind::DatePart, part, a, ns_per_unit, {});
}
dstd::Result<Expr> expr_format_time(const Expr& a,
                                    dftracer::utils::dstd::StringView fmt,
                                    std::int64_t ns_per_unit) {
    const dftracer::utils::dstd::StringView bad =
        common::invalid_time_format(fmt);
    if (!bad.empty())
        return common::make_error<"expr: invalid time format directive '{}'">(
            common::ErrorCode::InvalidArgument, bad);
    return make_time_node(ExprKind::FormatTime, 0, a, ns_per_unit, fmt);
}
Expr expr_str_slice(const Expr& a, std::int64_t start, std::int64_t len) {
    auto n = dstd::make_shared<ExprNode>();
    n->kind = ExprKind::StrSlice;
    n->scalar.kind = DFTU_SCALAR_TAG_I64;
    n->scalar.value.i = start;
    n->scalar2.kind = DFTU_SCALAR_TAG_I64;
    n->scalar2.value.i = len;
    n->a = a.node();
    return Expr{std::move(n)};
}
Expr expr_str_fn(StrFn fn, const Expr& a, const Expr* b,
                 dftracer::utils::dstd::StringView text,
                 dftracer::utils::dstd::StringView text2, std::int64_t i0,
                 std::int64_t i1) {
    auto n = dstd::make_shared<ExprNode>();
    n->kind = ExprKind::StrFn;
    n->i = static_cast<std::int32_t>(fn);
    n->scalar.kind = DFTU_SCALAR_TAG_I64;
    n->scalar.value.i = i0;
    n->scalar2.kind = DFTU_SCALAR_TAG_I64;
    n->scalar2.value.i = i1;
    n->text.assign(text);
    n->text2.assign(text2);
    n->a = a.node();
    if (b != nullptr) n->b = b->node();
    return Expr{std::move(n)};
}
Expr expr_is_in(const Expr& a, Series values) {
    Expr e = make(ExprKind::IsIn, 0, {}, a.node(), nullptr);
    const_cast<ExprNode*>(e.node().get())->values = std::move(values);
    return e;
}
Expr expr_is_null(const Expr& a, bool null) {
    return make(ExprKind::IsNull, null ? 1 : 0, {}, a.node(), nullptr);
}
Expr expr_is_na(const Expr& a, bool na) {
    return make(ExprKind::IsNull, na ? 2 : 3, {}, a.node(), nullptr);
}
Expr expr_select(const Expr& cond, const Expr& a, const Expr& b) {
    Expr e = make(ExprKind::Select, 0, {}, cond.node(), a.node());
    const_cast<ExprNode*>(e.node().get())->c = b.node();
    return e;
}

Expr expr_lit_str(dftracer::utils::dstd::StringView value) {
    Expr e = make(ExprKind::LitStr, 0, {}, nullptr, nullptr);
    const_cast<ExprNode*>(e.node().get())->text.assign(value);
    return e;
}
Expr expr_lit_bool(bool value) {
    return make(ExprKind::LitBool, value ? 1 : 0, {}, nullptr, nullptr);
}
Expr expr_lit_null(TypeId type) {
    return make(ExprKind::LitNull, static_cast<std::int32_t>(type), {}, nullptr,
                nullptr);
}
Expr expr_arith(ArithOp op, const Expr& a, const Expr& b) {
    return make(ExprKind::Arith, static_cast<std::int32_t>(op), {}, a.node(),
                b.node());
}
Expr expr_neg(const Expr& a) {
    return make(ExprKind::Neg, 0, {}, a.node(), nullptr);
}
Expr expr_cmp_expr(CmpOp cmp, const Expr& a, const Expr& b) {
    return make(ExprKind::CmpExpr, static_cast<std::int32_t>(cmp), {}, a.node(),
                b.node());
}

namespace {
// An n-ary node as a right fold of binary nodes; every n-ary form here is
// associative.
Expr fold_args(ExprKind k, std::int32_t i, dstd::Span<const Expr> args,
               dstd::StringView who) {
    if (args.empty())
        dstd::fatal("expr: an n-ary expression needs at least one operand",
                    who);
    Expr out = args.back();
    for (auto it = args.rbegin() + 1; it != args.rend(); ++it)
        out = make(k, i, {}, it->node(), out.node());
    return out;
}
}  // namespace

Expr udf_call_expr(dstd::SharedPtr<const UdfRecord> udf,
                   dstd::Span<const Expr> args) {
    auto n = dstd::make_shared<ExprNode>();
    n->kind = ExprKind::Udf;
    n->text = dstd::String(udf->name());
    n->udf = std::move(udf);
    for (const Expr& arg : args) {
        if (!arg.valid()) dstd::fatal("expr: a udf call has a null operand");
        n->args.push_back(arg.node());
    }
    return Expr{std::move(n)};
}

dstd::Result<Expr> expr_udf(dstd::StringView name,
                            dstd::Span<const Expr> args) {
    auto udf = find_udf(name);
    if (!udf)
        return common::make_error<"no udf named '{}'">(
            common::ErrorCode::NotFound, name);
    return udf_call_expr(std::move(udf), args);
}

Expr expr_coalesce(dstd::Span<const Expr> args) {
    return fold_args(ExprKind::Coalesce, 0, args, "coalesce");
}
Expr expr_extreme(dstd::Span<const Expr> args, bool least) {
    return fold_args(ExprKind::Extreme, least ? 1 : 0, args,
                     least ? "least" : "greatest");
}
Expr expr_concat(dstd::Span<const Expr> args) {
    if (args.size() == 1)
        return make(ExprKind::Concat, 0, {}, args.front().node(),
                    expr_lit_str("").node());
    return fold_args(ExprKind::Concat, 0, args, "concat");
}
Expr expr_round(const Expr& a, std::int64_t digits) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = digits;
    return make(ExprKind::Round, 0, s, a.node(), nullptr);
}
Expr expr_log(const Expr& a) {
    return make(ExprKind::Log, 0, {}, a.node(), nullptr);
}
Expr expr_pow(const Expr& a, const Expr& b) {
    return make(ExprKind::Pow, 0, {}, a.node(), b.node());
}
dstd::Result<Expr> expr_str_pred_col(StrPredOp op, const Expr& a,
                                     const Expr& needle) {
    if (op != StrPredOp::Contains && op != StrPredOp::StartsWith &&
        op != StrPredOp::EndsWith)
        return common::make_error(
            common::ErrorCode::InvalidArgument,
            "expr: a column needle takes contains, starts_with or ends_with");
    return make(ExprKind::StrPredCol, static_cast<std::int32_t>(op), {},
                a.node(), needle.node());
}
Expr expr_str_replace_col(const Expr& a, const Expr& from, const Expr& to) {
    Expr e = make(ExprKind::StrReplaceCol, 0, {}, a.node(), from.node());
    const_cast<ExprNode*>(e.node().get())->c = to.node();
    return e;
}
Expr expr_str_substr_col(const Expr& a, const Expr& start, const Expr* len) {
    Expr e = make(ExprKind::StrSubstrCol, 0, {}, a.node(), start.node());
    if (len != nullptr) const_cast<ExprNode*>(e.node().get())->c = len->node();
    return e;
}
Expr expr_round_col(const Expr& a, const Expr& digits) {
    return make(ExprKind::RoundCol, 0, {}, a.node(), digits.node());
}
Expr expr_str_substr(const Expr& a, std::int64_t start, std::int64_t len) {
    auto n = dstd::make_shared<ExprNode>();
    n->kind = ExprKind::StrSubstr;
    n->scalar.kind = DFTU_SCALAR_TAG_I64;
    n->scalar.value.i = start;
    n->scalar2.kind = DFTU_SCALAR_TAG_I64;
    n->scalar2.value.i = len;
    n->a = a.node();
    return Expr{std::move(n)};
}
namespace {
// A compiled pattern has no source text to persist, so each pattern node
// gets an identity no other node in any process shares: a persisted plan
// that holds one never matches another, where a shared text could match a
// different pattern.
dstd::String pattern_identity() {
    static const dstd::String seed = [] {
        std::random_device rd;
        return dstd::fmt<"{}.{}.{}">(rd(), rd(), rd());
    }();
    static std::atomic<std::uint64_t> next{0};
    return dstd::fmt<"pattern:{}:{}">(seed, next++);
}

Expr pattern_node(
    ExprKind k, const Expr& a,
    dftracer::utils::dstd::SharedPtr<const duql::CompiledPattern> p,
    std::int64_t group) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = group;
    Expr e = make(k, 0, s, a.node(), nullptr);
    auto* n = const_cast<ExprNode*>(e.node().get());
    n->pattern = std::move(p);
    n->text = pattern_identity();
    return e;
}
}  // namespace

Expr expr_str_pattern(
    const Expr& a,
    dftracer::utils::dstd::SharedPtr<const duql::CompiledPattern> p) {
    return pattern_node(ExprKind::StrPattern, a, std::move(p), 0);
}
Expr expr_str_extract(
    const Expr& a,
    dftracer::utils::dstd::SharedPtr<const duql::CompiledPattern> p,
    std::int64_t group) {
    return pattern_node(ExprKind::StrExtract, a, std::move(p), group);
}
Expr expr_str_extract_col(
    const Expr& a,
    dftracer::utils::dstd::SharedPtr<const duql::CompiledPattern> p,
    const Expr& group) {
    Expr e = pattern_node(ExprKind::StrExtractCol, a, std::move(p), 0);
    const_cast<ExprNode*>(e.node().get())->b = group.node();
    return e;
}
Expr expr_str_regex_replace(
    const Expr& a,
    dftracer::utils::dstd::SharedPtr<const duql::CompiledPattern> p,
    duql::Substitution sub) {
    Expr e = pattern_node(ExprKind::StrRegexReplace, a, std::move(p), 0);
    const_cast<ExprNode*>(e.node().get())->subst =
        dstd::make_shared<const duql::Substitution>(std::move(sub));
    return e;
}
Expr expr_convert(ConvertOp op, const Expr& a) {
    return make(ExprKind::Convert, static_cast<std::int32_t>(op), {}, a.node(),
                nullptr);
}
Expr expr_list_size(const Expr& a) {
    return make(ExprKind::ListLen, 0, {}, a.node(), nullptr);
}
Expr expr_list_get(const Expr& a, std::int64_t index) {
    dftu_scalar s{};
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = index;
    return make(ExprKind::ListGet, 0, s, a.node(), nullptr);
}
Expr expr_list_sum(const Expr& a) {
    return make(ExprKind::ListSum, 0, {}, a.node(), nullptr);
}
Expr expr_list_contains(const Expr& a, Scalar value) {
    Expr e = make(ExprKind::ListContains, 0, value, a.node(), nullptr);
    own_str_scalar(e, value);
    return e;
}

bool expr_as_col_str_pred(const Expr& e, std::int32_t* col, StrPredOp* op,
                          dftracer::utils::dstd::StringView* pattern) {
    const auto& n = e.node();
    if (!n || n->kind != ExprKind::StrPred || !n->a ||
        n->a->kind != ExprKind::Col)
        return false;
    *col = n->a->i;
    *op = static_cast<StrPredOp>(n->i);
    *pattern = n->text;
    return true;
}

bool expr_as_col_is_in(const Expr& e, std::int32_t* col, Series* values) {
    const auto& n = e.node();
    if (!n || n->kind != ExprKind::IsIn || !n->a || n->a->kind != ExprKind::Col)
        return false;
    *col = n->a->i;
    *values = n->values.share();
    return true;
}

bool expr_as_col_is_null(const Expr& e, std::int32_t* col, bool* null) {
    const auto& n = e.node();
    if (!n || n->kind != ExprKind::IsNull || n->i > 1 || !n->a ||
        n->a->kind != ExprKind::Col)
        return false;
    *col = n->a->i;
    *null = n->i != 0;
    return true;
}

// ---- compiler: type inference + CSE + lowering to a slot program ----------

namespace {

// The (from, to) columns of StrFn::Translate's text operands: `text` is the
// keys, one codepoint each; `text2` is one entry per key, a codepoint L then
// the value's codepoints, L = 1 + their count, or L = 0 for a deletion. False
// when either does not parse.
bool decode_translate_table(dftracer::utils::dstd::StringView text,
                            dftracer::utils::dstd::StringView text2,
                            Series& from, Series& to) {
    const auto step = [](dftracer::utils::dstd::StringView s, std::size_t pos,
                         std::uint32_t& cp) -> std::size_t {
        const auto c = static_cast<unsigned char>(s[pos]);
        const std::size_t n = c < 0x80 ? 1 : c < 0xE0 ? 2 : c < 0xF0 ? 3 : 4;
        if (c >= 0x80 && c < 0xC0) return 0;
        if (pos + n > s.size()) return 0;
        cp = n == 1 ? c : c & (0x7F >> n);
        for (std::size_t k = 1; k < n; ++k)
            cp = (cp << 6) | (static_cast<unsigned char>(s[pos + k]) & 0x3F);
        return n;
    };
    dstd::Vector<std::int32_t> koff{0}, voff{0};
    dstd::Vector<std::uint8_t> valid;
    dstd::String vdata;
    std::size_t pos = 0;
    std::size_t vpos = 0;
    bool any_null = false;
    while (pos < text.size()) {
        std::uint32_t cp;
        const std::size_t n = step(text, pos, cp);
        if (n == 0) return false;
        pos += n;
        koff.push_back(static_cast<std::int32_t>(pos));
        std::uint32_t count;
        const std::size_t ln =
            vpos < text2.size() ? step(text2, vpos, count) : 0;
        if (ln == 0) return false;
        vpos += ln;
        const std::size_t row = koff.size() - 2;
        if (valid.size() * 8 <= row) valid.push_back(0);
        if (count == 0) {
            any_null = true;
        } else {
            valid[row >> 3] |= static_cast<std::uint8_t>(1u << (row & 7));
            const std::size_t begin = vpos;
            for (std::uint32_t k = 1; k < count; ++k) {
                std::uint32_t ignored;
                const std::size_t m =
                    vpos < text2.size() ? step(text2, vpos, ignored) : 0;
                if (m == 0) return false;
                vpos += m;
            }
            vdata.append(text2.substr(begin, vpos - begin));
        }
        voff.push_back(static_cast<std::int32_t>(vdata.size()));
    }
    if (vpos != text2.size()) return false;
    const auto rows = static_cast<std::int64_t>(koff.size() - 1);
    from = Series{dftu_series_new_string(DFTU_TYPE_STRING, koff.data(),
                                         text.data(), rows, nullptr)};
    to = Series{dftu_series_new_string(DFTU_TYPE_STRING, voff.data(),
                                       vdata.data(), rows,
                                       any_null ? valid.data() : nullptr)};
    return from.handle() != nullptr && to.handle() != nullptr;
}

// Slot-IR opcodes.
enum {
    OpLoad,
    OpAdd,
    OpSub,
    OpMul,
    OpDiv,
    OpAdds,
    OpSubs,
    OpMuls,
    OpDivs,
    OpPrim,
    OpUnary,
    OpClip,
    OpFillna,
    OpCmp,
    OpLogical,
    OpNot,
    OpCast,
    OpStrPred,
    OpStrMap,
    OpStrLen,
    OpStrFind,
    OpStrReplace,
    OpStrSlice,
    OpIsIn,
    OpUdf,     // the bound UDF over the columns in `udf_args`
    OpConst,   // a column of `param` type filled with `scalar`
    OpSelect,  // c ? a : b, with the mask in slot `c`
    OpIsNull,  // the null (1), valid (0), na (2) or notna (3) mask of slot `a`
    OpConstNull,
    OpToI64,   // Uint64 -> Int64, null past int64
    OpArith,
    OpNeg,
    OpCmpExpr,
    OpExtreme,
    OpConcat,
    OpRound,
    OpLog,
    OpPow,
    OpStrSubstr,
    OpStrPattern,
    OpStrExtract,
    OpStrRegexReplace,
    OpConvert,
    OpListLen,
    OpListGet,
    OpListSum,
    OpListContains,
    OpStrFn,  // param = StrFn; scalar/scalar2 = i0/i1; text/text2
    OpStrPredCol,
    OpStrReplaceCol,
    OpStrSubstrCol,
    OpRoundCol,
    OpStrExtractCol,
    OpDatePart,   // param = part code, scalar = ns per unit
    OpFormatTime  // text = format, scalar = ns per unit
};

struct SlotOp {
    int opcode = 0;
    int a = -1;
    int b = -1;
    int c = -1;
    std::int32_t param = 0;
    dftu_scalar scalar{};
    dftu_scalar scalar2{};  // clip hi / slice len
    // Borrowed from the ExprNode that emitted the op, which outlives the
    // program (eval_many holds the roots).
    dftracer::utils::dstd::StringView text;
    dftracer::utils::dstd::StringView text2;
    const dftu_series* values = nullptr;
    // OP_STR_PATTERN / OP_STR_EXTRACT, keyed by the node identity in `text`.
    const duql::CompiledPattern* pattern = nullptr;
    const duql::Substitution* subst = nullptr;
    // OpUdf: the bound UDF and the slot of each operand.
    const UdfBinding* udf = nullptr;
    dstd::Vector<int> udf_args;
};

const int COL_OP[4] = {OpAdd, OpSub, OpMul, OpDiv};
const int SCALAR_OP[4] = {OpAdds, OpSubs, OpMuls, OpDivs};

// A compiled subexpression: either a compile-time scalar or a column in slot
// `slot` of type `type`. `full` is the complete DataType: a bare column
// reference passes its input DataType through, every other node reports a
// scalar DataType (no kernel here can target a parameterized type).
struct Val {
    bool is_scalar;
    int slot;
    TypeId type;
    dftu_scalar scalar;
    DataType full;
};

bool is_float(const Val& v) {
    if (v.is_scalar) return v.scalar.kind == DFTU_SCALAR_TAG_F64;
    return v.type == TypeId::Float32 || v.type == TypeId::Float64;
}

bool is_unknown(const Val& v) { return v.full.id == TypeId::Unknown; }
Val unknown_val() {
    return {false, -1, TypeId::Unknown, {}, scalar(TypeId::Unknown)};
}

dftu_scalar to_f64_scalar(dftu_scalar s) {
    dftu_scalar r{};
    r.kind = DFTU_SCALAR_TAG_F64;
    const bool numeric = s.kind == DFTU_SCALAR_TAG_I64 ||
                         s.kind == DFTU_SCALAR_TAG_U64 ||
                         s.kind == DFTU_SCALAR_TAG_F64;
    r.value.d = numeric ? scalar_as<double>(s) : s.value.d;
    return r;
}

bool is_int_type(TypeId t) {
    switch (t) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return true;
        default:
            return false;
    }
}

// Whether an int literal fits an integer column of `t`, as numpy 2 asks
// before it computes in the column's type.
bool int_literal_fits(TypeId t, const dftu_scalar& v) {
    if (v.kind == DFTU_SCALAR_TAG_U64) return t == TypeId::Uint64;
    if (v.kind != DFTU_SCALAR_TAG_I64) return true;
    const std::int64_t x = v.value.i;
    switch (t) {
        case TypeId::Int8:
            return x >= INT8_MIN && x <= INT8_MAX;
        case TypeId::Int16:
            return x >= INT16_MIN && x <= INT16_MAX;
        case TypeId::Int32:
            return x >= INT32_MIN && x <= INT32_MAX;
        case TypeId::Uint8:
            return x >= 0 && x <= UINT8_MAX;
        case TypeId::Uint16:
            return x >= 0 && x <= UINT16_MAX;
        case TypeId::Uint32:
            return x >= 0 && x <= UINT32_MAX;
        case TypeId::Uint64:
            return x >= 0;
        default:
            return true;
    }
}

bool is_num_type(TypeId t) {
    return is_int_type(t) || t == TypeId::Float32 || t == TypeId::Float64;
}

// Whether a number literal fits an integer column type, as polars asks of a
// clip bound; an infinite or NaN bound (a missing one) and any other column
// pass.
bool int_fits(dftu_scalar s, TypeId t) {
    const auto in = [&](std::int64_t lo, std::uint64_t hi) {
        if (s.kind == DFTU_SCALAR_TAG_F64) {
            // The bound truncates, as polars casts it; hi + 1 keeps 2**63 out
            // of Int64, where double(hi) is 2**63.
            const double d = std::trunc(s.value.d);
            return !std::isfinite(s.value.d) ||
                   (d >= static_cast<double>(lo) &&
                    d < static_cast<double>(hi) + 1.0);
        }
        if (s.kind == DFTU_SCALAR_TAG_U64) return s.value.u <= hi;
        return s.value.i >= lo &&
               (s.value.i < 0 || static_cast<std::uint64_t>(s.value.i) <= hi);
    };
    if (s.kind != DFTU_SCALAR_TAG_I64 && s.kind != DFTU_SCALAR_TAG_U64 &&
        s.kind != DFTU_SCALAR_TAG_F64)
        return true;
    switch (t) {
        case TypeId::Int8:
            return in(INT8_MIN, INT8_MAX);
        case TypeId::Int16:
            return in(INT16_MIN, INT16_MAX);
        case TypeId::Int32:
            return in(INT32_MIN, INT32_MAX);
        case TypeId::Int64:
            return in(INT64_MIN, INT64_MAX);
        case TypeId::Uint8:
            return in(0, UINT8_MAX);
        case TypeId::Uint16:
            return in(0, UINT16_MAX);
        case TypeId::Uint32:
            return in(0, UINT32_MAX);
        case TypeId::Uint64:
            return in(0, UINT64_MAX);
        default:
            return true;
    }
}

// The narrowest integer type that holds every value of integer type `t` and
// the integer literal `s`, Unknown when none does.
TypeId holding_int(TypeId t, dftu_scalar s) {
    const auto width = [](TypeId x) {
        switch (x) {
            case TypeId::Int8:
            case TypeId::Uint8:
                return 1;
            case TypeId::Int16:
            case TypeId::Uint16:
                return 2;
            case TypeId::Int32:
            case TypeId::Uint32:
                return 4;
            default:
                return 8;
        }
    };
    const bool t_signed = t == TypeId::Int8 || t == TypeId::Int16 ||
                          t == TypeId::Int32 || t == TypeId::Int64;
    const bool negative = s.kind == DFTU_SCALAR_TAG_I64 && s.value.i < 0;
    const TypeId sign[] = {TypeId::Int8, TypeId::Int16, TypeId::Int32,
                           TypeId::Int64};
    const TypeId usign[] = {TypeId::Uint8, TypeId::Uint16, TypeId::Uint32,
                            TypeId::Uint64};
    // An unsigned column with an unsigned literal stays unsigned; otherwise a
    // signed type, wider than an unsigned column.
    const bool keep_unsigned = !t_signed && !negative;
    for (TypeId x : keep_unsigned ? usign : sign) {
        const bool holds_t = t_signed || keep_unsigned ? width(x) >= width(t)
                                                       : width(x) > width(t);
        if (holds_t && int_fits(s, x)) return x;
    }
    return TypeId::Unknown;
}

bool is_text_type(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString;
}

// The type two numeric operands meet at: either float makes Float64, two
// different integer types meet at Int64.
TypeId promote(TypeId a, TypeId b) {
    if (a == TypeId::Float64 || b == TypeId::Float64 || a == TypeId::Float32 ||
        b == TypeId::Float32)
        return TypeId::Float64;
    return a == b && (a == TypeId::Int64 || a == TypeId::Uint64)
               ? a
               : TypeId::Int64;
}

TypeId arith_type(std::int32_t op, TypeId a, TypeId b) {
    return static_cast<ArithOp>(op) == ArithOp::Div ? TypeId::Float64
           : promote(a, b) == TypeId::Float64       ? TypeId::Float64
                                                    : TypeId::Int64;
}

// Depends only on each input column's DataType, never its data, so the same
// compile() drives eval() (Series::data_type()) and infer_type() (a schema
// with no data) and the two can never disagree.
class Compiler {
   public:
    explicit Compiler(dstd::Span<const DataType> input_types)
        : input_types_(input_types) {}

    // A root that folded to a scalar, as a column of that value in every row.
    Val column(const Val& v) {
        if (!v.is_scalar) return v;
        return broadcast(
            v.scalar, v.scalar.kind == DFTU_SCALAR_TAG_F64   ? TypeId::Float64
                      : v.scalar.kind == DFTU_SCALAR_TAG_U64 ? TypeId::Uint64
                                                             : TypeId::Int64);
    }

    // The first type error. compile() records it and returns an unknown value,
    // so the rest of the walk is harmless; the caller reads error() after it.
    bool failed() const { return !error_.empty(); }
    const dstd::String& error() const { return error_; }

    // Compiles both operands of `n` and passes each through `as` for `who`;
    // false when either type is unknown.
    bool operands(const ExprNode* n, Val& a, Val& b,
                  Val (Compiler::*as)(Val, dstd::StringView),
                  dstd::StringView who) {
        Val a0 = compile(n->a.get());
        Val b0 = compile(n->b.get());
        if (is_unknown(a0) || is_unknown(b0)) return false;
        a = (this->*as)(a0, who);
        b = (this->*as)(b0, who);
        return true;
    }

    Val compile(const ExprNode* n) {
        if (failed()) return unknown_val();
        switch (n->kind) {
            case ExprKind::LitI64:
            case ExprKind::LitF64:
                return {true, -1, TypeId::Int64, n->scalar,
                        scalar(TypeId::Int64)};
            case ExprKind::Col: {
                if (n->i < 0 ||
                    static_cast<std::size_t>(n->i) >= input_types_.size())
                    return fail("expr: column index out of range");
                const DataType& dt =
                    input_types_[static_cast<std::size_t>(n->i)];
                if (dt.id == TypeId::Unknown)
                    return {false, -1, TypeId::Unknown, {}, dt};
                int slot = emit(OpLoad, -1, -1, n->i, {});
                return {false, slot, dt.id, {}, dt};
            }
            case ExprKind::Binary:
                return compile_binary(n);
            case ExprKind::Prim: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_col(a0, "prim");
                if (a.type != TypeId::Int64 && a.type != TypeId::Uint64)
                    a = cast(a, TypeId::Int64);
                return {false,
                        emit(OpPrim, a.slot, -1, n->i, {}),
                        TypeId::Int64,
                        {},
                        scalar(TypeId::Int64)};
            }
            case ExprKind::Unary: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                const bool half = is_half(a0);
                Val a = widen_half(as_col(a0, "unary"));
                // is_nan/is_finite/is_infinite yield a Bool mask; log/sqrt/exp
                // widen to Float64; the rest keep the input type (integer
                // floor/ceil/round/trunc are identities).
                const auto op = static_cast<UnaryOp>(n->i);
                TypeId t;
                switch (op) {
                    case UnaryOp::IsNan:
                    case UnaryOp::IsFinite:
                    case UnaryOp::IsInfinite:
                        t = TypeId::Bool;
                        break;
                    case UnaryOp::Log:
                    case UnaryOp::Sqrt:
                    case UnaryOp::Exp:
                    case UnaryOp::Log1p:
                    case UnaryOp::Expm1:
                        t = TypeId::Float64;
                        break;
                    default:
                        t = a.type;
                        break;
                }
                Val out{false,
                        emit(OpUnary, a.slot, -1, n->i, {}),
                        t,
                        {},
                        scalar(t)};
                // numpy's half loops compute log, sqrt and exp in float32.
                if (half && t == TypeId::Float64)
                    out = cast(out, TypeId::Float32);
                return half ? narrow_half(out) : out;
            }
            case ExprKind::Clip: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                if (is_half(a0)) {
                    Val a = widen_half(as_col(a0, "clip"));
                    return narrow_half(col_val(
                        emit(OpClip, a.slot, -1, 0, scalar_as_half(n->scalar),
                             scalar_as_half(n->scalar2)),
                        a.type));
                }
                Val a = as_col(a0, "clip");
                if (!int_fits(n->scalar, a.type) ||
                    !int_fits(n->scalar2, a.type))
                    return fail(
                        dstd::fmt<"expr: a clip bound is out of range "
                                  "for a {} column">(type_name(a.type)));
                return {false,
                        emit(OpClip, a.slot, -1, 0, n->scalar, n->scalar2),
                        a.type,
                        {},
                        scalar(a.type)};
            }
            case ExprKind::Fillna: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_col(a0, "fillna");
                const dftu_scalar fill = n->scalar;
                if (is_text_type(a.type) ? fill.kind != DFTU_SCALAR_TAG_STR &&
                                               fill.kind != DFTU_SCALAR_TAG_NULL
                                         : fill.kind == DFTU_SCALAR_TAG_STR)
                    return fail(dstd::fmt<"expr: fillna of {} takes {}">(
                        type_name(a.type), is_text_type(a.type)
                                               ? "a string fill"
                                               : "a number fill"));
                return {false,
                        emit(OpFillna, a.slot, -1, n->i, n->scalar),
                        a.type,
                        {},
                        scalar(a.type)};
            }
            case ExprKind::Cmp: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_col(a0, "compare");
                if (n->wide &&
                    (is_int_type(a.type) || a.type == TypeId::Float16 ||
                     a.type == TypeId::Float32))
                    a = cast(a, TypeId::Float64);
                return {false,
                        emit(OpCmp, a.slot, -1, n->i, n->scalar),
                        TypeId::Bool,
                        {},
                        scalar(TypeId::Bool)};
            }
            case ExprKind::Logical: {
                Val a;
                Val b;
                if (!operands(n, a, b, &Compiler::as_col, "logical"))
                    return unknown_val();
                return {false,
                        emit(OpLogical, a.slot, b.slot, n->i, {}),
                        TypeId::Bool,
                        {},
                        scalar(TypeId::Bool)};
            }
            case ExprKind::Not: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_col(a0, "not");
                return {false,
                        emit(OpNot, a.slot, -1, 0, {}),
                        TypeId::Bool,
                        {},
                        scalar(TypeId::Bool)};
            }
            case ExprKind::Cast: {
                // A cast gives its type to a null literal and to a select
                // whose arms are both null literals.
                if (is_untyped_null(n->a.get()))
                    return typed_null(static_cast<TypeId>(n->i));
                if (is_null_select(n->a.get())) {
                    Val c = select_cond(n->a->a.get());
                    if (is_unknown(c)) return c;
                    return typed_null(static_cast<TypeId>(n->i));
                }
                Val a = as_col(compile(n->a.get()), "cast");
                return cast(a, static_cast<TypeId>(n->i));
            }
            case ExprKind::StrPred: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_str(a0, "string predicate", true);
                return {false,
                        emit_text(OpStrPred, a.slot, n->i, n->text),
                        TypeId::Bool,
                        {},
                        scalar(TypeId::Bool)};
            }
            case ExprKind::StrMap: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_str(a0, "string map", false);
                return {false,
                        emit(OpStrMap, a.slot, -1, n->i, {}),
                        TypeId::String,
                        {},
                        scalar(TypeId::String)};
            }
            case ExprKind::StrLen: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_str(a0, "string length", true);
                return {false,
                        emit(OpStrLen, a.slot, -1, n->i, {}),
                        TypeId::Int64,
                        {},
                        scalar(TypeId::Int64)};
            }
            case ExprKind::StrFind: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_str(a0, "string find", true);
                return {false,
                        emit_text(OpStrFind, a.slot, 0, n->text),
                        TypeId::Int64,
                        {},
                        scalar(TypeId::Int64)};
            }
            case ExprKind::StrReplace: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_str(a0, "string replace", false);
                return {
                    false,
                    emit_text(OpStrReplace, a.slot, n->i, n->text, n->text2),
                    TypeId::String,
                    {},
                    scalar(TypeId::String)};
            }
            case ExprKind::DatePart:
            case ExprKind::FormatTime: {
                const bool fmt = n->kind == ExprKind::FormatTime;
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                if (!a0.is_scalar && !is_num_type(a0.type))
                    return fail(
                        dstd::fmt<
                            "expr: {} needs a time or integer operand, got {}">(
                            (fmt ? "format_time" : "date_part"),
                            type_name(a0.type)));
                Val a = num(a0, fmt ? "format_time" : "date_part");
                SlotOp op;
                op.opcode = fmt ? OpFormatTime : OpDatePart;
                op.a = a.slot;
                op.param = n->i;
                op.scalar = n->scalar;
                op.text = n->text;
                return col_val(emit_op(op),
                               fmt ? TypeId::String : TypeId::Int64);
            }
            case ExprKind::StrSlice: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_str(a0, "string slice", false);
                return {false,
                        emit(OpStrSlice, a.slot, -1, 0, n->scalar, n->scalar2),
                        TypeId::String,
                        {},
                        scalar(TypeId::String)};
            }
            case ExprKind::IsIn: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_col(a0, "is_in");
                if (!n->values.valid())
                    return fail("expr: is_in needs a values column");
                // No value matches nothing, whatever type the empty list has.
                if (n->values.length() > 0 &&
                    value_domain(a.type) != value_domain(n->values.type()))
                    return fail(
                        dstd::fmt<
                            "expr: is_in over a {} column needs {} values, got "
                            "{}">(type_name(a.type), type_name(a.type),
                                  type_name(n->values.type())));
                SlotOp op;
                op.opcode = OpIsIn;
                op.a = a.slot;
                op.values = n->values.handle();
                return {
                    false, emit_op(op), TypeId::Bool, {}, scalar(TypeId::Bool)};
            }
            case ExprKind::Select:
                return compile_select(n);
            case ExprKind::LitStr: {
                dftu_scalar s{};
                s.kind = DFTU_SCALAR_TAG_STR;
                s.value.s = n->text.data();
                s.len = static_cast<std::uint32_t>(n->text.size());
                return broadcast(s, TypeId::String);
            }
            case ExprKind::LitBool: {
                dftu_scalar s{};
                s.kind = DFTU_SCALAR_TAG_I64;
                s.value.i = n->i;
                return broadcast(s, TypeId::Bool);
            }
            case ExprKind::LitNull:
                if (is_untyped_null(n))
                    return fail(
                        "expr: a null literal with no type needs a cast or a "
                        "select arm with a type beside it");
                return typed_null(static_cast<TypeId>(n->i));
            case ExprKind::Arith: {
                Val a;
                Val b;
                if (!operands(n, a, b, &Compiler::num, "arithmetic"))
                    return unknown_val();
                const TypeId t = arith_type(n->i, a.type, b.type);
                return col_val(emit(OpArith, a.slot, b.slot, n->i, {}), t);
            }
            case ExprKind::Neg: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = num(a0, "negation");
                const TypeId t =
                    a.type == TypeId::Float64 ? TypeId::Float64 : TypeId::Int64;
                return col_val(emit(OpNeg, a.slot, -1, 0, {}), t);
            }
            case ExprKind::CmpExpr: {
                Val a;
                Val b;
                if (!operands(n, a, b, &Compiler::operand, "compare"))
                    return unknown_val();
                same_domain(a, b, "compare");
                return col_val(emit(OpCmpExpr, a.slot, b.slot, n->i, {}),
                               TypeId::Bool);
            }
            case ExprKind::Coalesce: {
                Val a;
                Val b;
                if (!operands(n, a, b, &Compiler::operand, "coalesce"))
                    return unknown_val();
                if (!arms_agree(a, b))
                    return fail(
                        "expr: coalesce needs two temporal or decimal operands "
                        "of one type, unit, timezone and scale");
                const TypeId t = common_type(a, b, "coalesce");
                // Presence is the operand's own: a value that does not fit
                // `t` is a null result, not a reason to move on to `b`.
                const int present = emit(OpIsNull, a.slot, -1, 0, {});
                a = to_type(a, t);
                b = to_type(b, t);
                SlotOp op;
                op.opcode = OpSelect;
                op.a = a.slot;
                op.b = b.slot;
                op.c = present;
                return {false, emit_op(op), t, {}, full_of(a, b, t)};
            }
            case ExprKind::Extreme: {
                Val a;
                Val b;
                if (!operands(n, a, b, &Compiler::operand, "least/greatest"))
                    return unknown_val();
                same_domain(a, b, "least/greatest");
                const TypeId t = common_type(a, b, "least/greatest");
                return col_val(emit(OpExtreme, a.slot, b.slot, n->i, {}), t);
            }
            case ExprKind::Concat: {
                Val a0 = compile(n->a.get());
                Val b0 = compile(n->b.get());
                if (is_unknown(a0) || is_unknown(b0)) return unknown_val();
                Val a = as_str(a0, "concat", false);
                Val b = as_str(b0, "concat", false);
                return col_val(emit(OpConcat, a.slot, b.slot, 0, {}),
                               TypeId::String);
            }
            case ExprKind::Round: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                const bool integer = a0.is_scalar
                                         ? a0.scalar.kind != DFTU_SCALAR_TAG_F64
                                         : is_int_type(a0.type);
                if (integer && n->scalar.value.i >= 0) return a0;
                Val a = num(a0, "round");
                const TypeId t = integer ? TypeId::Int64 : TypeId::Float64;
                return col_val(emit(OpRound, a.slot, -1, 0, n->scalar), t);
            }
            case ExprKind::Log: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = num(a0, "log");
                return col_val(emit(OpLog, a.slot, -1, 0, {}), TypeId::Float64);
            }
            case ExprKind::Pow: {
                Val a;
                Val b;
                if (!operands(n, a, b, &Compiler::num, "pow"))
                    return unknown_val();
                return col_val(emit(OpPow, a.slot, b.slot, 0, {}),
                               TypeId::Float64);
            }
            case ExprKind::StrSubstr: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_str(a0, "substr", false);
                return col_val(
                    emit(OpStrSubstr, a.slot, -1, 0, n->scalar, n->scalar2),
                    TypeId::String);
            }
            case ExprKind::StrPredCol: {
                Val a0 = compile(n->a.get());
                Val b0 = compile(n->b.get());
                if (is_unknown(a0) || is_unknown(b0)) return unknown_val();
                Val a = as_str(a0, "string predicate", true);
                Val b = as_str(b0, "string predicate", true);
                return col_val(emit(OpStrPredCol, a.slot, b.slot, n->i, {}),
                               TypeId::Bool);
            }
            case ExprKind::StrReplaceCol: {
                Val a0 = compile(n->a.get());
                Val b0 = compile(n->b.get());
                Val c0 = compile(n->c.get());
                if (is_unknown(a0) || is_unknown(b0) || is_unknown(c0))
                    return unknown_val();
                Val a = as_str(a0, "string replace", false);
                Val b = as_str(b0, "string replace", false);
                Val c = as_str(c0, "string replace", false);
                SlotOp op;
                op.opcode = OpStrReplaceCol;
                op.a = a.slot;
                op.b = b.slot;
                op.c = c.slot;
                return col_val(emit_op(op), TypeId::String);
            }
            case ExprKind::StrSubstrCol: {
                Val a0 = compile(n->a.get());
                Val b0 = compile(n->b.get());
                Val c0 = n->c ? compile(n->c.get()) : Val{};
                if (is_unknown(a0) || is_unknown(b0) ||
                    (n->c && is_unknown(c0)))
                    return unknown_val();
                Val a = as_str(a0, "substr", false);
                Val b = num(b0, "substr");
                SlotOp op;
                op.opcode = OpStrSubstrCol;
                op.a = a.slot;
                op.b = b.slot;
                if (n->c) op.c = num(c0, "substr").slot;
                return col_val(emit_op(op), TypeId::String);
            }
            case ExprKind::RoundCol: {
                Val a0 = compile(n->a.get());
                Val b0 = compile(n->b.get());
                if (is_unknown(a0) || is_unknown(b0)) return unknown_val();
                const bool integer = a0.is_scalar
                                         ? a0.scalar.kind != DFTU_SCALAR_TAG_F64
                                         : is_int_type(a0.type);
                Val a = num(a0, "round");
                Val b = num(b0, "round");
                const bool unsigned_in =
                    a0.is_scalar ? a0.scalar.kind == DFTU_SCALAR_TAG_U64
                                 : a0.type == TypeId::Uint64;
                return col_val(emit(OpRoundCol, a.slot, b.slot, 0, {}),
                               unsigned_in ? TypeId::Uint64
                               : integer   ? TypeId::Int64
                                           : TypeId::Float64);
            }
            case ExprKind::StrPattern:
            case ExprKind::StrExtract:
            case ExprKind::StrExtractCol:
            case ExprKind::StrRegexReplace:
                return compile_pattern(n);
            case ExprKind::Convert:
                return compile_convert(n);
            case ExprKind::ListLen: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                as_list(a0, "list_len");
                return col_val(emit(OpListLen, a0.slot, -1, 0, {}),
                               TypeId::Int64);
            }
            case ExprKind::ListGet: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                const DataType elem = as_list(a0, "list_get");
                return {false,
                        emit(OpListGet, a0.slot, -1, 0, n->scalar),
                        elem.id,
                        {},
                        elem};
            }
            case ExprKind::ListSum: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                const TypeId e = as_list(a0, "list_sum").id;
                const TypeId t = e == TypeId::Float32 || e == TypeId::Float64
                                     ? TypeId::Float64
                                     : TypeId::Int64;
                return col_val(emit(OpListSum, a0.slot, -1, 0, {}), t);
            }
            case ExprKind::ListContains: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                as_list(a0, "list_contains");
                return col_val(emit(OpListContains, a0.slot, -1, 0, n->scalar),
                               TypeId::Bool);
            }
            case ExprKind::StrFn:
                return compile_str_fn(n);
            case ExprKind::Udf:
                return compile_udf(n);
            case ExprKind::IsNull: {
                Val a0 = compile(n->a.get());
                if (is_unknown(a0)) return unknown_val();
                Val a = as_col(a0, "is_null");
                return {false,
                        emit(OpIsNull, a.slot, -1, n->i, {}),
                        TypeId::Bool,
                        {},
                        scalar(TypeId::Bool)};
            }
        }
        dstd::fatal("expr: unknown node kind");
    }

    dstd::Vector<SlotOp> program;
    dstd::Vector<dstd::SharedPtr<const UdfBinding>> bindings;

   private:
    // The full DataType (unit, timezone, scale) of a select result of type
    // `t`, from an operand column of that type, else the bare type. The select
    // kernel keeps the arm's parameters; clip, fillna, the unary kernels and
    // least/greatest do not.
    static DataType full_of(const Val& a, const Val& b, TypeId t) {
        if (!a.is_scalar && a.type == t) return a.full;
        if (!b.is_scalar && b.type == t) return b.full;
        return scalar(t);
    }

    // Two arms the select kernel can join: a temporal or decimal column only
    // with a column of the same full type (unit, timezone, scale), never with
    // a number, which cannot broadcast into it.
    static bool arms_agree(const Val& a, const Val& b) {
        const auto special = [](const Val& v) {
            return !v.is_scalar &&
                   (is_temporal_type(v.type) || v.type == TypeId::Decimal128 ||
                    v.type == TypeId::Decimal256);
        };
        if (!special(a) && !special(b)) return true;
        return !a.is_scalar && !b.is_scalar && a.full == b.full;
    }

    static Val col_val(int slot, TypeId t) {
        return {false, slot, t, {}, scalar(t)};
    }

    // A numeric operand as Int64, Uint64 or Float64, the three types the
    // duql kernels read; a literal broadcasts.
    Val num(Val v, dstd::StringView who) {
        if (v.is_scalar)
            return broadcast(v.scalar, v.scalar.kind == DFTU_SCALAR_TAG_F64
                                           ? TypeId::Float64
                                       : v.scalar.kind == DFTU_SCALAR_TAG_U64
                                           ? TypeId::Uint64
                                           : TypeId::Int64);
        if (!is_num_type(v.type))
            return fail(dstd::fmt<"expr: {} needs a numeric operand, got {}">(
                who, type_name(v.type)));
        if (v.type == TypeId::Int64 || v.type == TypeId::Uint64 ||
            v.type == TypeId::Float64)
            return v;
        return cast(v, is_int_type(v.type) ? TypeId::Int64 : TypeId::Float64);
    }

    // An operand of a comparison-like node: numeric ones as num() makes
    // them, the rest as they are.
    Val operand(Val v, dstd::StringView who) {
        v = widen_half(v);
        if (v.is_scalar || is_num_type(v.type)) return num(v, who);
        return v;
    }

    void same_domain(const Val& a, const Val& b, dstd::StringView who) {
        const bool ok = (is_num_type(a.type) && is_num_type(b.type)) ||
                        (is_text_type(a.type) && is_text_type(b.type)) ||
                        (a.type == TypeId::Bool && b.type == TypeId::Bool);
        if (!ok)
            fail(dstd::fmt<"expr: {} of {} and {} has no ordering">(
                who, type_name(a.type), type_name(b.type)));
    }

    TypeId common_type(const Val& a, const Val& b, dstd::StringView who) {
        if (is_num_type(a.type) && is_num_type(b.type))
            return promote(a.type, b.type);
        if (a.type != b.type) {
            fail(dstd::fmt<"expr: {} needs one type, got {} and {}">(
                who, type_name(a.type), type_name(b.type)));
            return TypeId::Unknown;
        }
        return a.type;
    }

    Val to_type(Val v, TypeId t) {
        if (v.type == t) return v;
        if (v.type == TypeId::Uint64 && t == TypeId::Int64)
            return col_val(emit(OpToI64, v.slot, -1, 0, {}), t);
        return cast(v, t);
    }

    // The element type of a List operand, which must be known.
    DataType as_list(const Val& v, dstd::StringView who) {
        if (v.is_scalar ||
            (v.type != TypeId::List && v.type != TypeId::LargeList) ||
            v.full.fields.size() != 1) {
            fail(dstd::fmt<"expr: {} needs a List column with a known element "
                           "type, got {}">(
                who, type_name(v.is_scalar ? TypeId::Int64 : v.type)));
            return scalar(TypeId::Unknown);
        }
        return v.full.fields.front().type;
    }

    Val compile_pattern(const ExprNode* n) {
        Val a0 = compile(n->a.get());
        if (is_unknown(a0)) return unknown_val();
        const bool extract_col = n->kind == ExprKind::StrExtractCol;
        const bool extract = n->kind == ExprKind::StrExtract || extract_col;
        const bool replace = n->kind == ExprKind::StrRegexReplace;
        const bool text_out = extract || replace;
        Val a = as_str(a0,
                       extract   ? "string extract"
                       : replace ? "string regex replace"
                                 : "string pattern",
                       !text_out);
        if (replace && !n->subst)
            return fail("expr: a regex replace node needs a substitution");
        if (!n->pattern) return fail("expr: a pattern node needs a pattern");
        if (extract_col) {
            Val g0 = compile(n->b.get());
            if (is_unknown(g0)) return unknown_val();
            SlotOp op;
            op.opcode = OpStrExtractCol;
            op.a = a.slot;
            op.b = num(g0, "string extract").slot;
            op.text = n->text;
            op.pattern = n->pattern.get();
            return col_val(emit_op(op), TypeId::String);
        }
        const std::int64_t group = n->scalar.value.i;
        if (extract && (group < 0 || static_cast<std::uint64_t>(group) >
                                         duql::capture_count(*n->pattern)))
            return fail(
                dstd::fmt<"expr: extract group {} is not in the pattern">(
                    group));
        SlotOp op;
        op.opcode = extract   ? OpStrExtract
                    : replace ? OpStrRegexReplace
                              : OpStrPattern;
        op.subst = n->subst.get();
        op.a = a.slot;
        op.scalar = n->scalar;
        op.text = n->text;
        op.pattern = n->pattern.get();
        return col_val(emit_op(op), text_out ? TypeId::String : TypeId::Bool);
    }

    Val compile_convert(const ExprNode* n) {
        Val a0 = compile(n->a.get());
        if (is_unknown(a0)) return unknown_val();
        Val a = operand(a0, "convert");
        if (!is_num_type(a.type) && !is_text_type(a.type) &&
            a.type != TypeId::Bool)
            return fail(
                dstd::fmt<"expr: convert needs a scalar operand, got {}">(
                    type_name(a.type)));
        const auto op = static_cast<ConvertOp>(n->i);
        if (op == ConvertOp::Int && a.type == TypeId::Int64) return a;
        if (op == ConvertOp::String && a.type == TypeId::String) return a;
        const TypeId t = op == ConvertOp::Int     ? TypeId::Int64
                         : op == ConvertOp::Float ? TypeId::Float64
                                                  : TypeId::String;
        return col_val(emit(OpConvert, a.slot, -1, n->i, {}), t);
    }

    int emit_str_fn(const ExprNode* n, int a, int b) {
        SlotOp op;
        op.opcode = OpStrFn;
        op.a = a;
        op.b = b;
        op.param = n->i;
        op.scalar = n->scalar;
        op.scalar2 = n->scalar2;
        op.text = n->text;
        op.text2 = n->text2;
        return emit_op(op);
    }

    // The expression forms of the eager Series.str methods; the types are
    // the eager results'.
    Val compile_str_fn(const ExprNode* n) {
        const auto fn = static_cast<StrFn>(n->i);
        Val a0 = compile(n->a.get());
        Val b0{};
        if (fn == StrFn::Cat) {
            if (!n->b)
                return fail(
                    "expr: cat needs another column; the one-column join is "
                    "an aggregate (use Series.str.cat)");
            b0 = compile(n->b.get());
            if (is_unknown(b0)) return unknown_val();
        }
        if (is_unknown(a0)) return unknown_val();
        const DataType list_str = list_of(scalar(TypeId::String));
        if (fn == StrFn::Join) {
            const DataType elem = as_list(a0, "join");
            if (elem.id != TypeId::String)
                return fail(
                    dstd::fmt<
                        "expr: join needs a List<String> column, got List<{}>">(
                        type_name(elem.id)));
            return col_val(emit_str_fn(n, a0.slot, -1), TypeId::String);
        }
        if (fn == StrFn::Get && !a0.is_scalar &&
            (a0.type == TypeId::List || a0.type == TypeId::LargeList)) {
            const DataType elem = as_list(a0, "get");
            return {false,
                    emit(OpListGet, a0.slot, -1, 0, n->scalar),
                    elem.id,
                    {},
                    elem};
        }
        Val a = as_str(a0, "string method", false);
        switch (fn) {
            case StrFn::IsAlnum:
            case StrFn::IsAlpha:
            case StrFn::IsDigit:
            case StrFn::IsDecimal:
            case StrFn::IsNumeric:
            case StrFn::IsSpace:
            case StrFn::IsLower:
            case StrFn::IsUpper:
            case StrFn::IsTitle:
                return col_val(emit_str_fn(n, a.slot, -1), TypeId::Bool);
            case StrFn::Split:
            case StrFn::Partition:
            case StrFn::RPartition:
            case StrFn::Findall:
                return {false,
                        emit_str_fn(n, a.slot, -1),
                        TypeId::List,
                        {},
                        list_str};
            case StrFn::Rfind:
            case StrFn::Index:
            case StrFn::Rindex:
                return col_val(emit_str_fn(n, a.slot, -1), TypeId::Int64);
            case StrFn::Get:
                return col_val(emit_str_fn(n, a.slot, -1), TypeId::String);
            case StrFn::Cat: {
                Val b = as_str(b0, "cat", false);
                return col_val(emit_str_fn(n, a.slot, b.slot), TypeId::String);
            }
            case StrFn::Join:
                break;
            case StrFn::Normalize:
                if (n->scalar.value.i < 0 || n->scalar.value.i > 3)
                    return fail(
                        "expr: normalize form must be NFC, NFKC, NFD or NFKD");
                return col_val(emit_str_fn(n, a.slot, -1), TypeId::String);
            case StrFn::Translate: {
                Series from, to;
                const Series probe = Series::nulls(TypeId::String, 1);
                if (!decode_translate_table(n->text, n->text2, from, to) ||
                    !Series{dftu_series_str_translate(
                                probe.handle(), from.handle(), to.handle())}
                         .handle())
                    return fail(
                        "expr: translate table is not one distinct codepoint "
                        "per key");
                return col_val(emit_str_fn(n, a.slot, -1), TypeId::String);
            }
            case StrFn::Wrap:
                if (n->scalar.value.i < 1)
                    return fail("expr: wrap width must be at least 1");
                return col_val(emit_str_fn(n, a.slot, -1), TypeId::String);
            default:
                return col_val(emit_str_fn(n, a.slot, -1), TypeId::String);
        }
        dstd::fatal("expr: unknown string method");
    }

    Val as_col(Val v, dstd::StringView who) {
        if (v.is_scalar)
            return fail(dstd::fmt<"expr: {} needs a column operand">(who));
        return v;
    }

    // A string operand: String always; Binary too when `binary_ok` (the
    // predicate / length / find kernels read bytes, the maps produce text).
    Val as_str(Val v, dstd::StringView who, bool binary_ok) {
        Val a = as_col(v, who);
        // The kernels read 32-bit offsets: a large column casts to its small
        // type first, which fails only past 2 GiB of text.
        if (a.type == TypeId::LargeString) a = cast(a, TypeId::String);
        if (binary_ok && a.type == TypeId::LargeBinary)
            a = cast(a, TypeId::Binary);
        const bool ok =
            a.type == TypeId::String || (binary_ok && a.type == TypeId::Binary);
        if (!ok)
            return fail(dstd::fmt<"expr: {} needs a String{} column, got {}">(
                who, (binary_ok ? " or Binary" : ""), type_name(a.type)));
        return a;
    }

    // A cast to the column's own type keeps its parameters, as the kernel
    // shares the column.
    Val cast(Val v, TypeId t) {
        return {false,
                emit(OpCast, v.slot, -1, static_cast<std::int32_t>(t), {}),
                t,
                {},
                !v.is_scalar && v.type == t ? v.full : scalar(t)};
    }

    // A temporal or text operand keeps the older rule: a float or a division
    // makes Float64 (a text column casts), two other column types meet at
    // Int64, else the column's type.
    void old_binary_types(int op, Val& a, Val& b, TypeId& out_type) {
        const bool rf =
            op == static_cast<int>(BinaryOp::Div) || is_float(a) || is_float(b);
        if (rf) {
            promote_float(a);
            promote_float(b);
            const auto narrow = [](const Val& v) {
                return v.is_scalar || v.type == TypeId::Float32;
            };
            out_type =
                narrow(a) && narrow(b) ? TypeId::Float32 : TypeId::Float64;
        } else if (!a.is_scalar && !b.is_scalar && a.type != b.type) {
            a = cast(a, TypeId::Int64);
            b = cast(b, TypeId::Int64);
            out_type = TypeId::Int64;
        } else {
            out_type = a.is_scalar ? b.type : a.type;
        }
    }

    // The type the arithmetic kernel gives (kernels/arithmetic.cpp): numpy's
    // result type for two columns and its weak-scalar rule for a literal. A
    // true division of two integral operands widens them to Float64 first.
    bool numeric_binary_types(int op, Val& a, Val& b, TypeId& out_type) {
        const bool div = op == static_cast<int>(BinaryOp::Div);
        const auto integral = [](const Val& v) {
            if (v.is_scalar) return v.scalar.kind != DFTU_SCALAR_TAG_F64;
            return v.type == TypeId::Bool || is_signed_int_id(v.type) ||
                   is_unsigned_int_id(v.type);
        };
        if (div && integral(a) && integral(b)) {
            promote_float(a);
            promote_float(b);
            out_type = TypeId::Float64;
            return true;
        }
        if (!a.is_scalar && !b.is_scalar) {
            if (a.type == b.type && (a.type == TypeId::Decimal128 ||
                                     a.type == TypeId::Decimal256)) {
                // Decimal256 * and / run in Float64 (no exact 512-bit path).
                const bool exact = a.type == TypeId::Decimal128 ||
                                   op == static_cast<int>(BinaryOp::Add) ||
                                   op == static_cast<int>(BinaryOp::Sub);
                out_type = exact ? a.type : TypeId::Float64;
                return true;
            }
            out_type = numpy_result_type(a.type, b.type);
            if (out_type == TypeId::Bool) {
                if (op == static_cast<int>(BinaryOp::Sub))
                    return fail_false(
                        "expr: boolean subtract is not supported, use ^ or ~");
                if (div) out_type = TypeId::Float64;
            }
            return true;
        }
        const Val& c = a.is_scalar ? b : a;
        Val& lit = a.is_scalar ? a : b;
        const TypeId col = numpy_result_type(c.type, c.type);
        if (lit.scalar.kind == DFTU_SCALAR_TAG_F64) {
            out_type = is_float_id(col) ? col : TypeId::Float64;
            return true;
        }
        out_type = col == TypeId::Bool ? TypeId::Int64 : col;
        // The float kernels read the scalar as a double.
        if (is_float_id(out_type)) {
            lit.scalar = to_f64_scalar(lit.scalar);
            return true;
        }
        if (!int_literal_fits(out_type, lit.scalar))
            return fail_false(
                dstd::fmt<"expr: an int literal is out of range "
                          "for a {} column">(type_name(out_type)));
        return true;
    }

    // A temporal column with another column or a number, by the kernel's
    // rule (internal/temporal_arith.h): Timestamp + Duration is a Timestamp,
    // Timestamp - Timestamp a Duration, a Duration scales by an int; any other
    // pairing (a plain number column, a float factor) fails here, not at run
    // time.
    Val compile_temporal(int op, const Val& a, const Val& b) {
        const auto top = static_cast<TemporalOp>(op);
        dstd::Optional<TemporalResult> res;
        if (!a.is_scalar && !b.is_scalar)
            res = temporal_binop_result(
                a.full.id, a.full.time_unit(), a.full.timezone(), b.full.id,
                b.full.time_unit(), b.full.timezone(), top);
        else if (b.is_scalar || op == static_cast<int>(BinaryOp::Mul))
            res = temporal_scalarop_result(
                (a.is_scalar ? b : a).full.id,
                (a.is_scalar ? b : a).full.time_unit(), top);
        const Val& lit = a.is_scalar ? a : b;
        if (res && lit.is_scalar && lit.scalar.kind == DFTU_SCALAR_TAG_F64)
            return fail(
                "expr: a duration scales by an integer, not a float (the tick "
                "kernels would truncate it)");
        if (!res) {
            const auto name = [](const Val& v) -> dstd::StringView {
                return v.is_scalar ? "a number" : type_name(v.type);
            };
            return fail(dstd::fmt<"expr: arithmetic of {} and {} is not "
                                  "defined">(name(a), name(b)));
        }
        DataType full;
        full.id = res->id;
        full.set_time_unit(res->unit);
        if (res->id == TypeId::Timestamp) full.set_timezone(res->timezone);
        int slot;
        if (!a.is_scalar && !b.is_scalar)
            slot = emit(COL_OP[op], a.slot, b.slot, 0, {});
        else if (!a.is_scalar)
            slot = emit(SCALAR_OP[op], a.slot, -1, 0, b.scalar);
        else
            slot = emit(SCALAR_OP[op], b.slot, -1, 0, a.scalar);
        return {false, slot, res->id, {}, std::move(full)};
    }

    Val compile_binary(const ExprNode* n) {
        const int op = n->i;  // BinaryOp
        Val a = compile(n->a.get());
        Val b = compile(n->b.get());
        if (is_unknown(a) || is_unknown(b)) return unknown_val();
        if (a.is_scalar && b.is_scalar) return fold(op, a.scalar, b.scalar);
        const bool keep_half = keeps_half(a, b);
        if (keep_half && a.is_scalar) a.scalar = scalar_as_half(a.scalar);
        if (keep_half && b.is_scalar) b.scalar = scalar_as_half(b.scalar);
        a = widen_half(a);
        b = widen_half(b);
        Val out = compile_binary_wide(op, a, b);
        return keep_half ? narrow_half(out) : out;
    }

    // A Float16 column computes as its exact Float32 copy, since the kernels
    // have no Float16 lanes. numpy gives float16 back beside another float16,
    // a number, a bool or an 8-bit integer, rounding each step, so there the
    // Float32 result is cast back to Float16.
    static bool is_half(const Val& v) {
        return !v.is_scalar && v.type == TypeId::Float16;
    }
    static bool keeps_half(const Val& a, const Val& b) {
        const auto peer = [](const Val& v) {
            return v.is_scalar || v.type == TypeId::Float16 ||
                   v.type == TypeId::Bool || v.type == TypeId::Int8 ||
                   v.type == TypeId::Uint8;
        };
        return (is_half(a) && peer(b)) || (is_half(b) && peer(a));
    }
    Val widen_half(Val v) { return is_half(v) ? cast(v, TypeId::Float32) : v; }
    Val narrow_half(Val v) {
        if (is_unknown(v) || v.is_scalar || v.type != TypeId::Float32) return v;
        return cast(v, TypeId::Float16);
    }

    Val compile_binary_wide(int op, Val a, Val b) {
        const auto text = [](const Val& v) {
            return !v.is_scalar &&
                   (v.type == TypeId::String || v.type == TypeId::LargeString);
        };
        if (text(a) && text(b)) {
            if (op != static_cast<int>(BinaryOp::Add))
                return fail("expr: two text columns take only +");
            return col_val(emit(OpConcat, a.slot, b.slot, 0, {}),
                           TypeId::String);
        }
        if ((!a.is_scalar && is_temporal_type(a.type)) ||
            (!b.is_scalar && is_temporal_type(b.type)))
            return compile_temporal(op, a, b);

        TypeId out_type;
        const auto numeric = [](const Val& v) {
            return v.is_scalar || v.type == TypeId::Bool ||
                   is_float_id(v.type) || is_signed_int_id(v.type) ||
                   is_unsigned_int_id(v.type) || v.type == TypeId::Decimal128 ||
                   v.type == TypeId::Decimal256;
        };
        if (!numeric(a) || !numeric(b)) {
            old_binary_types(op, a, b, out_type);
        } else if (!numeric_binary_types(op, a, b, out_type)) {
            return unknown_val();
        }

        if (!a.is_scalar && !b.is_scalar)
            return {false,
                    emit(COL_OP[op], a.slot, b.slot, 0, {}),
                    out_type,
                    {},
                    scalar(out_type)};
        if (!a.is_scalar)  // col op scalar
            return {false,
                    emit(SCALAR_OP[op], a.slot, -1, 0, b.scalar),
                    out_type,
                    {},
                    scalar(out_type)};
        if (op == static_cast<int>(BinaryOp::Add) ||
            op == static_cast<int>(BinaryOp::Mul))  // scalar op col commutes
            return {false,
                    emit(SCALAR_OP[op], b.slot, -1, 0, a.scalar),
                    out_type,
                    {},
                    scalar(out_type)};
        // scalar - col and scalar / col have no scalar-first kernel: broadcast
        // the scalar to a column of the result type and run the column kernel.
        const Val left = broadcast(a.scalar, out_type);
        return {false,
                emit(COL_OP[op], left.slot, b.slot, 0, {}),
                out_type,
                {},
                scalar(out_type)};
    }

    void promote_float(Val& v) {
        if (v.is_scalar) {
            v.scalar = to_f64_scalar(v.scalar);
        } else if (v.type != TypeId::Float32 && v.type != TypeId::Float64) {
            v = cast(v, TypeId::Float64);
        }
    }

    // A call of a registered UDF over its operands, which bind sees as types
    // and, for a literal, as constants. The program holds the binding, which
    // keeps the plugin library loaded while it runs.
    Val compile_udf(const ExprNode* n) {
        dstd::Vector<Val> vals;
        dstd::Vector<DataType> types;
        dstd::Vector<dftu_scalar> scalars(n->args.size());
        dstd::Vector<const dftu_scalar*> consts(n->args.size(), nullptr);
        for (std::size_t i = 0; i < n->args.size(); ++i) {
            const ExprNode& arg = *n->args[i];
            Val v = compile(&arg);
            if (is_unknown(v)) return unknown_val();
            if (arg.kind == ExprKind::LitI64 || arg.kind == ExprKind::LitF64 ||
                arg.kind == ExprKind::LitStr || arg.kind == ExprKind::LitBool) {
                scalars[i] = arg.scalar;
                if (arg.kind == ExprKind::LitStr) {
                    scalars[i].kind = DFTU_SCALAR_TAG_STR;
                    scalars[i].value.s = arg.text.data();
                    scalars[i].len =
                        static_cast<std::uint32_t>(arg.text.size());
                } else if (arg.kind == ExprKind::LitBool) {
                    scalars[i].kind = DFTU_SCALAR_TAG_I64;
                    scalars[i].value.i = arg.i;
                }
                consts[i] = &scalars[i];
            }
            v = column(v);
            types.push_back(v.full);
            vals.push_back(std::move(v));
        }
        auto bound = bind_udf(
            n->udf, dstd::Span<const DataType>(types.data(), types.size()),
            dstd::Span<const dftu_scalar* const>(consts.data(), consts.size()));
        if (!bound) return fail(dstd::String(bound.error().message()));
        bindings.push_back(
            dstd::make_shared<const UdfBinding>(std::move(*bound)));
        SlotOp op;
        op.opcode = OpUdf;
        op.udf = bindings.back().get();
        for (const Val& v : vals) op.udf_args.push_back(v.slot);
        const TypeId type = bindings.back()->result_type().id;
        const int slot = static_cast<int>(program.size());
        program.push_back(std::move(op));
        return col_val(slot, type);
    }

    // A column of `t` holding `s` in every row, for a scalar arm of a select.
    Val broadcast(dftu_scalar s, TypeId t) {
        return {false,
                emit(OpConst, -1, -1, static_cast<std::int32_t>(t), s),
                t,
                {},
                scalar(t)};
    }

    // cond ? a : b. The arms promote as arithmetic does: either float makes
    // both Float64 (Float32 stays Float32 against scalars and Float32), two
    // different integer types meet at Int64; a scalar arm broadcasts into a
    // column of the promoted type. A string arm needs a string on the other
    // side too.
    Val compile_select(const ExprNode* n) {
        const bool null_a = is_untyped_null(n->b.get());
        const bool null_b = is_untyped_null(n->c.get());
        if (null_a && null_b)
            return fail(
                "expr: select needs an arm with a type beside a null literal");
        Val c = select_cond(n->a.get());
        Val a = null_a ? unknown_val() : compile(n->b.get());
        Val b = null_b ? unknown_val() : compile(n->c.get());
        if (is_unknown(c) || (!null_a && is_unknown(a)) ||
            (!null_b && is_unknown(b)))
            return unknown_val();
        // An untyped null arm is a null column of the other arm's full type.
        if (null_a) {
            b = typed_col(b);
            a = null_like(b);
        } else if (null_b) {
            a = typed_col(a);
            b = null_like(a);
        }
        if (keeps_half(a, b)) {
            // Both arms meet in Float32, where every peer is exact.
            for (Val* v : {&a, &b})
                *v = v->is_scalar
                         ? broadcast(to_f64_scalar(scalar_as_half(v->scalar)),
                                     TypeId::Float32)
                     : v->type != TypeId::Float32 ? cast(*v, TypeId::Float32)
                                                  : *v;
            return narrow_half(select_val(c, a, b));
        }
        a = widen_half(a);
        b = widen_half(b);
        if (a.is_scalar && b.is_scalar) {
            const bool f = a.scalar.kind == DFTU_SCALAR_TAG_F64 ||
                           b.scalar.kind == DFTU_SCALAR_TAG_F64;
            const TypeId t = f ? TypeId::Float64 : TypeId::Int64;
            if (f) {
                a.scalar = to_f64_scalar(a.scalar);
                b.scalar = to_f64_scalar(b.scalar);
            }
            a = broadcast(a.scalar, t);
            b = broadcast(b.scalar, t);
        } else {
            const auto text = [](const Val& v) {
                return !v.is_scalar && is_text_type(v.type);
            };
            if (text(a) || text(b)) {
                // Text of both widths meets at the wide one, as in concat.
                if (text(a) && text(b) && a.type != b.type)
                    for (Val* v : {&a, &b})
                        if (v->type == TypeId::String)
                            *v = cast(*v, TypeId::LargeString);
                if (a.is_scalar || b.is_scalar || a.type != b.type)
                    return fail(
                        "expr: select needs two text columns of one type");
            } else if (((!a.is_scalar && is_temporal_type(a.type)) ||
                        (!b.is_scalar && is_temporal_type(b.type))) &&
                       !arms_agree(a, b)) {
                return fail(
                    "expr: select needs two temporal or decimal arms of one "
                    "type, unit, timezone and scale");
            } else if (is_float(a) || is_float(b)) {
                const bool a32 = !a.is_scalar && a.type == TypeId::Float32;
                const bool b32 = !b.is_scalar && b.type == TypeId::Float32;
                const bool narrow = (a32 || b32) && (a.is_scalar || a32) &&
                                    (b.is_scalar || b32);
                const TypeId ft = narrow ? TypeId::Float32 : TypeId::Float64;
                if (a.is_scalar) {
                    a = broadcast(to_f64_scalar(a.scalar), ft);
                } else if (a.type != ft) {
                    a = cast(a, ft);
                }
                if (b.is_scalar) {
                    b = broadcast(to_f64_scalar(b.scalar), ft);
                } else if (b.type != ft) {
                    b = cast(b, ft);
                }
            } else {
                if (!arms_agree(a, b))
                    return fail(
                        "expr: select needs two temporal or decimal arms of "
                        "one type, unit, timezone and scale");
                TypeId t = a.is_scalar        ? b.type
                           : b.is_scalar      ? a.type
                           : a.type == b.type ? a.type
                                              : TypeId::Int64;
                // A UInt64 column meets another unsigned one at UInt64; no
                // integer type holds it beside a signed one.
                if (!a.is_scalar && !b.is_scalar && a.type != b.type &&
                    (a.type == TypeId::Uint64 || b.type == TypeId::Uint64)) {
                    const TypeId other =
                        a.type == TypeId::Uint64 ? b.type : a.type;
                    t = other == TypeId::Uint8 || other == TypeId::Uint16 ||
                                other == TypeId::Uint32 || other == TypeId::Bool
                            ? TypeId::Uint64
                            : TypeId::Unknown;
                }
                // A number past an integer column's type would wrap, so both
                // arms meet in the narrowest type that holds it, as polars.
                for (const Val* v : {&a, &b})
                    if (v->is_scalar && !int_fits(v->scalar, t))
                        t = holding_int(t, v->scalar);
                if (t == TypeId::Unknown)
                    return fail(
                        "expr: select has no integer type that holds both "
                        "arms");
                if (!a.is_scalar && a.type != t) a = cast(a, t);
                if (!b.is_scalar && b.type != t) b = cast(b, t);
                if (a.is_scalar) a = broadcast(a.scalar, t);
                if (b.is_scalar) b = broadcast(b.scalar, t);
            }
        }
        return select_val(c, a, b);
    }

    static bool is_untyped_null(const ExprNode* n) {
        return n != nullptr && n->kind == ExprKind::LitNull &&
               static_cast<TypeId>(n->i) == TypeId::Unknown;
    }

    static bool is_null_select(const ExprNode* n) {
        return n != nullptr && n->kind == ExprKind::Select &&
               is_untyped_null(n->b.get()) && is_untyped_null(n->c.get());
    }

    // The Bool column condition `n` of a select.
    Val select_cond(const ExprNode* n) {
        Val c0 = compile(n);
        if (is_unknown(c0)) return c0;
        Val c = as_col(c0, "select");
        if (c.type != TypeId::Bool)
            return fail(
                dstd::fmt<"expr: select needs a Bool condition, got {}">(
                    type_name(c.type)));
        return c;
    }

    Val typed_null(TypeId t) {
        if (!is_num_type(t) && t != TypeId::Bool && t != TypeId::String &&
            t != TypeId::Binary)
            return fail(
                dstd::fmt<"expr: no null literal of type {}">(type_name(t)));
        return col_val(
            emit(OpConstNull, -1, -1, static_cast<std::int32_t>(t), {}), t);
    }

    // A scalar as the column of its literal type.
    Val typed_col(const Val& v) {
        if (!v.is_scalar) return v;
        const TypeId t = v.scalar.kind == DFTU_SCALAR_TAG_F64 ? TypeId::Float64
                         : v.scalar.kind == DFTU_SCALAR_TAG_U64 ? TypeId::Uint64
                                                                : TypeId::Int64;
        return broadcast(v.scalar, t);
    }

    // A null column of the full type of column `v`.
    Val null_like(const Val& v) {
        Val out = col_val(emit(OpConstNull, v.slot, -1,
                               static_cast<std::int32_t>(v.type), {}),
                          v.type);
        out.full = v.full;
        return out;
    }

    Val select_val(const Val& c, const Val& a, const Val& b) {
        SlotOp op;
        op.opcode = OpSelect;
        op.a = a.slot;
        op.b = b.slot;
        op.c = c.slot;
        return {false, emit_op(op), a.type, {}, full_of(a, b, a.type)};
    }

    Val fold(int op, dftu_scalar a, dftu_scalar b) {
        const bool f = op == static_cast<int>(BinaryOp::Div) ||
                       a.kind == DFTU_SCALAR_TAG_F64 ||
                       b.kind == DFTU_SCALAR_TAG_F64;
        dftu_scalar r{};
        if (f) {
            double x = scalar_as<double>(a), y = scalar_as<double>(b);
            r.kind = DFTU_SCALAR_TAG_F64;
            r.value.d = op == 0   ? x + y
                        : op == 1 ? x - y
                        : op == 2 ? x * y
                                  : x / y;
        } else {
            std::int64_t x = a.value.i, y = b.value.i;
            r.kind = DFTU_SCALAR_TAG_I64;
            r.value.i = op == 0   ? wrap_add(x, y)
                        : op == 1 ? wrap_sub(x, y)
                        : op == 2 ? wrap_mul(x, y)
                        : y == -1 ? wrap_neg(x)
                                  : (y != 0 ? x / y : 0);
        }
        return {true, -1, TypeId::Int64, r,
                scalar(f ? TypeId::Float64 : TypeId::Int64)};
    }

    // Emit an op, hash-consing structurally identical ops to the same slot
    // (common-subexpression elimination).
    int emit(int opcode, int a, int b, std::int32_t param, dftu_scalar s,
             dftu_scalar s2 = {}) {
        SlotOp op;
        op.opcode = opcode;
        op.a = a;
        op.b = b;
        op.param = param;
        op.scalar = s;
        op.scalar2 = s2;
        return emit_op(op);
    }

    int emit_text(int opcode, int a, std::int32_t param,
                  dftracer::utils::dstd::StringView text,
                  dftracer::utils::dstd::StringView text2 = {}) {
        SlotOp op;
        op.opcode = opcode;
        op.a = a;
        op.param = param;
        op.text = text;
        op.text2 = text2;
        return emit_op(op);
    }

    int emit_op(const SlotOp& op) {
        auto bits = [](dftu_scalar x) {
            return x.kind == DFTU_SCALAR_TAG_F64
                       ? std::bit_cast<std::int64_t>(x.value.d)
                       : x.value.i;
        };
        // len is part of the key: a STR scalar's `bits` is its pointer, and
        // two scalars can share a pointer with different lengths (a prefix),
        // which would otherwise hash-cons to the same slot. A text operand is
        // keyed by value, a values set by identity.
        auto key = std::make_tuple(
            op.opcode, op.a, op.b, op.c, static_cast<int>(op.param),
            static_cast<int>(op.scalar.kind), bits(op.scalar), bits(op.scalar2),
            op.scalar.len, op.scalar2.len, dstd::String(op.text),
            dstd::String(op.text2),
            reinterpret_cast<std::uintptr_t>(op.values));
        auto it = memo_.find(key);
        if (it != memo_.end()) return it->second;
        int slot = static_cast<int>(program.size());
        program.push_back(op);
        memo_.emplace(key, slot);
        return slot;
    }

    Val fail(dstd::String message) {
        if (error_.empty()) error_ = std::move(message);
        return unknown_val();
    }

    bool fail_false(dstd::String message) {
        fail(std::move(message));
        return false;
    }

    dstd::Span<const DataType> input_types_;
    dstd::String error_;
    dstd::Map<dftracer::utils::dstd::Tuple<
                  int, int, int, int, int, int, std::int64_t, std::int64_t,
                  std::uint32_t, std::uint32_t, dstd::String, dstd::String,
                  std::uintptr_t>,
              int>
        memo_;
};

// dftu_series_slice returns null for List and Struct; take()'s gather_column
// handles those instead.
Series load_slice(const Series& in, std::int64_t offset, std::int64_t len) {
    if (dftu_series* v = dftu_series_slice(in.handle(), offset, len)) {
        Series s{v};
        if (s.encoding() != Encoding::Chunked) return s;
        // An invalid column is the kernel refusing its input, which
        // require_evaluated reports.
        dstd::Result<Series> joined = join_chunks(s);
        return joined ? std::move(*joined) : Series{};
    }
    dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(len));
    for (std::int64_t i = 0; i < len; ++i)
        idx[static_cast<std::size_t>(i)] = offset + i;
    return in.take(idx);
}

// The bytes of rows [b, b + len) of `c` alone: a slice shares its parent's
// buffers, so held_bytes would count the whole parent.
std::size_t rows_bytes(const Series& c, std::int64_t b, std::int64_t len) {
    if (len <= 0 || !c.valid()) return 0;
    if (b < 0) return held_bytes(c);
    const auto rows = static_cast<std::size_t>(len);
    const std::size_t bits = (rows + 7) / 8;
    if (const dstd::Optional<std::size_t> w = byte_width(c.type()))
        return rows * *w + bits;
    const dftu_series& h = *c.handle();
    const TypeId t = c.type();
    const bool wide = t == TypeId::LargeString || t == TypeId::LargeBinary;
    const bool text = wide || t == TypeId::String || t == TypeId::Binary;
    const auto at = static_cast<std::size_t>(b);
    if (text && h.encoding == Encoding::Flat && h.offsets.block() &&
        b + len <= h.length) {
        const std::size_t width = wide ? 8 : 4;
        std::int64_t lo = 0;
        std::int64_t hi = 0;
        if (wide) {
            const auto* off =
                reinterpret_cast<const std::int64_t*>(h.offsets.data());
            lo = off[at];
            hi = off[at + rows];
        } else {
            const auto* off =
                reinterpret_cast<const std::int32_t*>(h.offsets.data());
            lo = off[at];
            hi = off[at + rows];
        }
        return static_cast<std::size_t>(std::max<std::int64_t>(hi - lo, 0)) +
               (rows + 1) * width + bits;
    }
    if (text && h.encoding == Encoding::View && h.data.block() &&
        b + len <= h.length) {
        constexpr std::size_t VIEW_BYTES = 16;
        std::size_t total = rows * VIEW_BYTES + bits;
        for (std::size_t i = at; i < at + rows; ++i) {
            std::int32_t size = 0;
            std::memcpy(&size, h.data.data() + i * VIEW_BYTES, sizeof(size));
            total += size > 0 ? static_cast<std::size_t>(size) : 0;
        }
        return total;
    }
    // A flat list: its offsets and the child rows they span.
    if ((t == TypeId::List || t == TypeId::LargeList) &&
        h.encoding == Encoding::Flat && h.offsets.block() && h.child() &&
        b + len <= h.length) {
        const bool large = t == TypeId::LargeList;
        std::int64_t lo = 0;
        std::int64_t hi = 0;
        if (large) {
            const auto* off =
                reinterpret_cast<const std::int64_t*>(h.offsets.data());
            lo = off[at];
            hi = off[at + rows];
        } else {
            const auto* off =
                reinterpret_cast<const std::int32_t*>(h.offsets.data());
            lo = off[at];
            hi = off[at + rows];
        }
        const Series child{dftu_series_share(h.child().get())};
        return rows_bytes(child, lo, hi - lo) + (rows + 1) * (large ? 8 : 4) +
               bits;
    }
    // A struct: each field's share of the rows, when the fields line up.
    if (t == TypeId::Struct && h.encoding == Encoding::Flat &&
        b + len <= h.length &&
        std::all_of(h.nested.begin(), h.nested.end(),
                    [&](const dftu_nested& f) {
                        return f.series && f.series->length == h.length;
                    })) {
        std::size_t total = bits;
        for (const dftu_nested& f : h.nested)
            total +=
                rows_bytes(Series{dftu_series_share(f.series.get())}, b, len);
        return total;
    }
    // A chunked column: each part's share of the rows, exact.
    if (h.encoding == Encoding::Chunked && b + len <= h.length) {
        std::size_t total = 0;
        std::int64_t start = 0;
        for (const dftu_nested& part : h.nested) {
            if (!part.series) continue;
            const std::int64_t n = part.series->length;
            const std::int64_t lo = std::max(b, start);
            const std::int64_t hi = std::min(b + len, start + n);
            if (lo < hi)
                total +=
                    rows_bytes(Series{dftu_series_share(part.series.get())},
                               lo - start, hi - lo);
            start += n;
        }
        return total;
    }
    // A dictionary or selection of text writes each row's own value.
    if (text &&
        (h.encoding == Encoding::Dictionary ||
         h.encoding == Encoding::Selection) &&
        h.child() && h.data.block() && b + len <= h.length) {
        const Series child{dftu_series_share(h.child().get())};
        const std::int64_t values = child.length();
        const bool dict = h.encoding == Encoding::Dictionary;
        std::size_t total = rows * 8 + bits;
        for (std::size_t r = at; r < at + rows; ++r) {
            const std::int64_t v =
                dict ? reinterpret_cast<const std::int32_t*>(h.data.data())[r]
                     : reinterpret_cast<const std::int64_t*>(h.data.data())[r];
            if (v >= 0 && v < values) total += rows_bytes(child, v, 1);
        }
        return total;
    }
    // Anything else: its share of what the column holds, rounded up.
    const auto n =
        static_cast<std::size_t>(std::max<std::int64_t>(c.length(), 1));
    return (held_bytes(c) / n + 1) * rows;
}

// A failure a worker raises for the calling thread (index / rindex finding no
// match); require_evaluated returns it, since a parallel worker cannot. One
// per eval call, shared by its workers; the first message is kept.
struct EvalError {
    std::mutex mutex;
    // Not read from the message: with no memory left an error has none.
    bool failed = false;
    dstd::String message;
    dstd::Condition condition = dstd::Condition::InvalidArgument;

    void set(dstd::String text,
             dstd::Condition why = dstd::Condition::InvalidArgument) {
        std::lock_guard<std::mutex> lock(mutex);
        if (failed) return;
        failed = true;
        message = std::move(text);
        condition = why;
    }
};

template <class T>
Series const_fixed(TypeId t, const dftu_scalar& s, std::int64_t len) {
    dstd::Vector<T> v(static_cast<std::size_t>(len), scalar_as<T>(s));
    return Series::flat(t, v.data(), len);
}

// A column of `len` rows of type `t`, every row holding `s` (a select arm
// given as a literal). Refuses a type with no scalar form rather than build a
// column whose contents would be a guess: the error goes to the calling thread
// through `error` and the column is invalid.
Series const_column(TypeId t, const dftu_scalar& s, std::int64_t len,
                    EvalError& error) {
    switch (t) {
        case TypeId::Bool: {
            const bool on = scalar_as<std::int64_t>(s) != 0;
            dstd::Vector<std::uint8_t> bits(buffer_bytes(TypeId::Bool, len),
                                            on ? 0xFF : 0x00);
            return Series::flat(t, bits.data(), len);
        }
        case TypeId::Int8:
            return const_fixed<std::int8_t>(t, s, len);
        case TypeId::Int16:
            return const_fixed<std::int16_t>(t, s, len);
        case TypeId::Int32:
            return const_fixed<std::int32_t>(t, s, len);
        case TypeId::Int64:
            return const_fixed<std::int64_t>(t, s, len);
        case TypeId::Uint8:
            return const_fixed<std::uint8_t>(t, s, len);
        case TypeId::Uint16:
            return const_fixed<std::uint16_t>(t, s, len);
        case TypeId::Uint32:
            return const_fixed<std::uint32_t>(t, s, len);
        case TypeId::Uint64:
            return const_fixed<std::uint64_t>(t, s, len);
        case TypeId::Float32:
            return const_fixed<float>(t, s, len);
        case TypeId::Float64:
            return const_fixed<double>(t, s, len);
        case TypeId::String: {
            const dftracer::utils::dstd::StringView v(
                s.value.s ? s.value.s : "", s.len);
            const dstd::Vector<dftracer::utils::dstd::StringView> rows(
                static_cast<std::size_t>(len), v);
            return Series::strings(
                dftracer::utils::dstd::Span<
                    const dftracer::utils::dstd::StringView>(rows));
        }
        case TypeId::Unknown:
        case TypeId::Float16:
        case TypeId::Binary:
        case TypeId::List:
        case TypeId::Struct:
        case TypeId::Date32:
        case TypeId::Date64:
        case TypeId::Time32:
        case TypeId::Time64:
        case TypeId::Timestamp:
        case TypeId::Duration:
        case TypeId::Decimal128:
        case TypeId::Decimal256:
        case TypeId::FixedSizeBinary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Map:
            break;
    }
    error.set(dstd::fmt<"expr: a literal cannot broadcast to a {} column">(
        type_name(t)));
    return {};
}

// ---- duql kernels: flat loops over Int64 / Uint64 / Float64, String and Bool
// columns; every unknown result is a null cell
// ---------------------------------

Series flat_view(const Series& s) {
    if (!s.valid() || s.encoding() == Encoding::Flat) return s.share();
    return s.materialize();
}

// Forced inline, with TextCol::at: the per-row loops of the kernels below call
// both once per cell, and as calls they make those loops slower.
DFTRACER_UTILS_ALWAYS_INLINE inline bool valid_at(const dftu_series* h,
                                                  std::int64_t i) {
    return !h->validity.block() ||
           ((h->validity.data()[i >> 3] >> (i & 7)) & 1);
}

bool bit_at(const dftu_series* h, std::int64_t i) {
    return (h->data.data()[i >> 3] >> (i & 7)) & 1;
}

template <class T>
const T* values_of(const dftu_series* h) {
    return h->data.block() ? reinterpret_cast<const T*>(h->data.data())
                           : nullptr;
}

struct TextCol {
    const char* data = "";
    const std::int32_t* off32 = nullptr;
    const std::int64_t* off64 = nullptr;

    explicit TextCol(const dftu_series* h) {
        if (h->data.block())
            data = reinterpret_cast<const char*>(h->data.data());
        if (h->offsets.block() && !h->wide_offsets())
            off32 = reinterpret_cast<const std::int32_t*>(h->offsets.data());
        if (h->offsets.block() && h->wide_offsets())
            off64 = reinterpret_cast<const std::int64_t*>(h->offsets.data());
    }
    bool ok() const { return off32 || off64; }
    DFTRACER_UTILS_ALWAYS_INLINE dftracer::utils::dstd::StringView at(
        std::int64_t i) const {
        if (off32)
            return {data + off32[i],
                    static_cast<std::size_t>(off32[i + 1] - off32[i])};
        return {data + off64[i],
                static_cast<std::size_t>(off64[i + 1] - off64[i])};
    }
};

dstd::Vector<std::uint8_t> bitmap(std::int64_t n) {
    return dstd::Vector<std::uint8_t>(static_cast<std::size_t>((n + 7) / 8), 0);
}

void set_bit(dstd::Vector<std::uint8_t>& bits, std::int64_t i) {
    bits[static_cast<std::size_t>(i >> 3)] |=
        static_cast<std::uint8_t>(1u << (i & 7));
}

// Fixed-width output cells; a row never set is null.
template <class T>
class Cells {
   public:
    explicit Cells(std::int64_t n)
        : vals_(static_cast<std::size_t>(n)), valid_(bitmap(n)) {}
    void set(std::int64_t i, T v) {
        vals_[static_cast<std::size_t>(i)] = v;
        set_bit(valid_, i);
        ++set_;
    }
    void set(std::int64_t i, dftracer::utils::dstd::Optional<T> v) {
        if (v) set(i, *v);
    }
    Series finish(TypeId t) {
        const auto n = static_cast<std::int64_t>(vals_.size());
        const std::uint8_t* validity = set_ == n ? nullptr : valid_.data();
        const T* data = vals_.data();
        return Series::from_borrowed(t, data, n, std::move(vals_), validity);
    }

   private:
    dstd::Vector<T> vals_;
    dstd::Vector<std::uint8_t> valid_;
    std::int64_t set_ = 0;
};

class BoolCells {
   public:
    explicit BoolCells(std::int64_t n)
        : n_(n), bits_(bitmap(n)), valid_(bitmap(n)) {}
    void set(std::int64_t i, bool v) {
        if (v) set_bit(bits_, i);
        set_bit(valid_, i);
        ++set_;
    }
    Series finish() {
        return Series::flat(TypeId::Bool, bits_.data(), n_,
                            set_ == n_ ? nullptr : valid_.data());
    }

   private:
    std::int64_t n_;
    dstd::Vector<std::uint8_t> bits_;
    dstd::Vector<std::uint8_t> valid_;
    std::int64_t set_ = 0;
};

// String output rows, appended in row order.
class TextCells {
   public:
    explicit TextCells(std::int64_t n) : n_(n), valid_(bitmap(n)) {
        off_.reserve(static_cast<std::size_t>(n) + 1);
        off_.push_back(0);
    }
    dftracer::utils::dstd::String& buf() { return data_; }
    void end_row(bool valid) {
        if (valid) {
            set_bit(valid_, static_cast<std::int64_t>(off_.size()) - 1);
            ++set_;
        }
        Series::check_string_bytes(data_.size());
        off_.push_back(static_cast<std::int32_t>(data_.size()));
    }
    void add(dftracer::utils::dstd::StringView s) {
        data_.append(s);
        end_row(true);
    }
    Series finish() {
        return Series{
            dftu_series_new_string(DFTU_TYPE_STRING, off_.data(), data_.data(),
                                   n_, set_ == n_ ? nullptr : valid_.data())};
    }

   private:
    std::int64_t n_;
    dstd::Vector<std::int32_t> off_;
    dftracer::utils::dstd::String data_;
    dstd::Vector<std::uint8_t> valid_;
    std::int64_t set_ = 0;
};

// Calls fn with a value of the C++ type behind Int64, Uint64 or Float64.
template <class Fn>
void with_num(TypeId t, Fn&& fn) {
    if (t == TypeId::Int64)
        fn(std::int64_t{});
    else if (t == TypeId::Uint64)
        fn(std::uint64_t{});
    else
        fn(double{});
}

// Calls fn(pa, pb) with the typed value arrays of two numeric columns.
template <class Fn>
void with_num_cols(const dftu_series* a, const dftu_series* b, Fn&& fn) {
    with_num(a->type, [&](auto xa) {
        with_num(b->type, [&](auto xb) {
            fn(values_of<decltype(xa)>(a), values_of<decltype(xb)>(b));
        });
    });
}

// The text column of `sa` as its handle and cells, or an empty Series when it
// holds no text. Calls fn(handle, cells) for a text column.
template <class Fn>
Series with_text_col(const Series& sa, Fn&& fn) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a || !is_text_type(a->type)) return {};
    const TextCol ta(a);
    if (!ta.ok()) return {};
    return fn(a, ta);
}

template <class T>
constexpr bool IS_DOUBLE = std::is_same_v<T, double>;

template <class T>
int order(T a, T b) {
    return a < b ? -1 : (b < a ? 1 : 0);
}

// Exact comparison of an integer with a double, as the duql evaluator does
// it: the integer is never rounded to a double.
dftracer::utils::dstd::Optional<int> cmp_num(std::int64_t a, double d) {
    constexpr double TWO_POW_63 = 9223372036854775808.0;
    if (std::isnan(d)) return dftracer::utils::dstd::nullopt;
    if (d >= TWO_POW_63) return -1;
    if (d < -TWO_POW_63) return 1;
    const double f = std::floor(d);
    const auto fi = static_cast<std::int64_t>(f);
    if (a != fi) return order(a, fi);
    return d > f ? -1 : 0;
}

dftracer::utils::dstd::Optional<int> cmp_num(std::uint64_t a, double d) {
    constexpr double TWO_POW_64 = 18446744073709551616.0;
    if (std::isnan(d)) return dftracer::utils::dstd::nullopt;
    if (d < 0) return 1;
    if (d >= TWO_POW_64) return -1;
    const double f = std::floor(d);
    const auto fu = static_cast<std::uint64_t>(f);
    if (a != fu) return order(a, fu);
    return d > f ? -1 : 0;
}

dftracer::utils::dstd::Optional<int> cmp_num(std::int64_t a, std::uint64_t b) {
    if (a < 0) return -1;
    return order(static_cast<std::uint64_t>(a), b);
}

dftracer::utils::dstd::Optional<int> flip(
    dftracer::utils::dstd::Optional<int> c) {
    if (c) return -*c;
    return c;
}

template <class A, class B>
dftracer::utils::dstd::Optional<int> cmp_numbers(A a, B b) {
    if constexpr (std::is_same_v<A, B>) {
        if constexpr (IS_DOUBLE<A>)
            if (std::isnan(a) || std::isnan(b))
                return dftracer::utils::dstd::nullopt;
        return order(a, b);
    } else if constexpr (IS_DOUBLE<A>) {
        return flip(cmp_num(b, a));
    } else if constexpr (IS_DOUBLE<B>) {
        return cmp_num(a, b);
    } else if constexpr (std::is_same_v<A, std::int64_t>) {
        return cmp_num(a, b);
    } else {
        return flip(cmp_num(b, a));
    }
}

bool apply_cmp(CmpOp op, int c) {
    switch (op) {
        case CmpOp::Gt:
            return c > 0;
        case CmpOp::Ge:
            return c >= 0;
        case CmpOp::Lt:
            return c < 0;
        case CmpOp::Le:
            return c <= 0;
        case CmpOp::Eq:
            return c == 0;
        case CmpOp::Ne:
            return c != 0;
    }
    return false;
}

// An integer as sign and magnitude, so int64 and uint64 mix without loss.
struct Int {
    bool neg = false;
    std::uint64_t mag = 0;
};

constexpr std::uint64_t U64_MAX = std::numeric_limits<std::uint64_t>::max();
constexpr std::uint64_t I64_MIN_MAG = std::uint64_t{1} << 63;

Int int_of(std::int64_t v) {
    if (v < 0) return {true, std::uint64_t{0} - static_cast<std::uint64_t>(v)};
    return {false, static_cast<std::uint64_t>(v)};
}
Int int_of(std::uint64_t v) { return {false, v}; }

dftracer::utils::dstd::Optional<std::int64_t> i64_of(Int x) {
    if (!x.neg) {
        if (x.mag > static_cast<std::uint64_t>(
                        std::numeric_limits<std::int64_t>::max()))
            return dftracer::utils::dstd::nullopt;
        return static_cast<std::int64_t>(x.mag);
    }
    if (x.mag > I64_MIN_MAG) return dftracer::utils::dstd::nullopt;
    return static_cast<std::int64_t>(std::uint64_t{0} - x.mag);
}

dftracer::utils::dstd::Optional<Int> int_add(Int a, Int b) {
    if (a.neg == b.neg) {
        if (a.mag > U64_MAX - b.mag) return dftracer::utils::dstd::nullopt;
        return Int{a.neg, a.mag + b.mag};
    }
    if (a.mag >= b.mag) return Int{a.neg, a.mag - b.mag};
    return Int{b.neg, b.mag - a.mag};
}

dftracer::utils::dstd::Optional<std::int64_t> int_arith(ArithOp op, Int a,
                                                        Int b) {
    dftracer::utils::dstd::Optional<Int> out;
    switch (op) {
        case ArithOp::Add:
            out = int_add(a, b);
            break;
        case ArithOp::Sub:
            out = int_add(a, Int{!b.neg, b.mag});
            break;
        case ArithOp::Mul:
            if (a.mag != 0 && b.mag > U64_MAX / a.mag)
                return dftracer::utils::dstd::nullopt;
            out = Int{a.neg != b.neg, a.mag * b.mag};
            break;
        case ArithOp::FloorDiv: {
            if (b.mag == 0) return dftracer::utils::dstd::nullopt;
            Int q{a.neg != b.neg, a.mag / b.mag};
            if (q.neg && a.mag % b.mag != 0) ++q.mag;
            out = q;
            break;
        }
        case ArithOp::Mod: {
            if (b.mag == 0) return dftracer::utils::dstd::nullopt;
            std::uint64_t rem = a.mag % b.mag;
            if (rem != 0 && a.neg != b.neg) rem = b.mag - rem;
            out = Int{b.neg, rem};
            break;
        }
        case ArithOp::Div:
            return dftracer::utils::dstd::nullopt;
    }
    if (!out) return dftracer::utils::dstd::nullopt;
    if (out->mag == 0) return 0;
    return i64_of(*out);
}

dftracer::utils::dstd::Optional<double> of_double(double d) {
    if (std::isnan(d)) return dftracer::utils::dstd::nullopt;
    return d;
}

dftracer::utils::dstd::Optional<double> dbl_arith(ArithOp op, double a,
                                                  double b) {
    switch (op) {
        case ArithOp::Add:
            return of_double(a + b);
        case ArithOp::Sub:
            return of_double(a - b);
        case ArithOp::Mul:
            return of_double(a * b);
        case ArithOp::Div:
            if (b == 0) return dftracer::utils::dstd::nullopt;
            return of_double(a / b);
        case ArithOp::FloorDiv:
            if (b == 0) return dftracer::utils::dstd::nullopt;
            return of_double(float_floordiv(a, b));
        case ArithOp::Mod: {
            if (b == 0) return dftracer::utils::dstd::nullopt;
            return of_double(float_mod(a, b));
        }
    }
    return dftracer::utils::dstd::nullopt;
}

// A number as the output type R: past int64 is null, NaN is null.
template <class R, class V>
dftracer::utils::dstd::Optional<R> num_as(V v) {
    if constexpr (IS_DOUBLE<R>) {
        return of_double(static_cast<double>(v));
    } else if constexpr (std::is_same_v<R, V>) {
        return v;
    } else if constexpr (std::is_same_v<R, std::int64_t> &&
                         std::is_same_v<V, std::uint64_t>) {
        return i64_of(Int{false, v});
    } else {
        return dftracer::utils::dstd::nullopt;
    }
}

// A double truncated to int64; null when it is not finite or out of range.
dftracer::utils::dstd::Optional<std::int64_t> trunc_i64(double d) {
    if (!std::isfinite(d)) return dftracer::utils::dstd::nullopt;
    const double t = std::trunc(d);
    if (t >= -9223372036854775808.0 && t < 9223372036854775808.0)
        return static_cast<std::int64_t>(t);
    return dftracer::utils::dstd::nullopt;
}

bool same_rows(const dftu_series* a, const dftu_series* b) {
    return a && b && a->length == b->length;
}

Series arith_kernel(const Series& sa, const Series& sb, std::int32_t code) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    if (!same_rows(a, b)) return {};
    const auto op = static_cast<ArithOp>(code);
    const std::int64_t n = a->length;
    const TypeId t = arith_type(code, a->type, b->type);
    Series out;
    with_num(a->type, [&](auto xa) {
        with_num(b->type, [&](auto xb) {
            using A = decltype(xa);
            using B = decltype(xb);
            const A* pa = values_of<A>(a);
            const B* pb = values_of<B>(b);
            if constexpr (!IS_DOUBLE<A>) {
                if constexpr (!IS_DOUBLE<B>) {
                    if (t == TypeId::Int64) {
                        Cells<std::int64_t> c(n);
                        for (std::int64_t i = 0; i < n; ++i)
                            if (valid_at(a, i) && valid_at(b, i))
                                c.set(i, int_arith(op, int_of(pa[i]),
                                                   int_of(pb[i])));
                        out = c.finish(TypeId::Int64);
                        return;
                    }
                }
            }
            Cells<double> c(n);
            for (std::int64_t i = 0; i < n; ++i)
                if (valid_at(a, i) && valid_at(b, i))
                    c.set(i, dbl_arith(op, static_cast<double>(pa[i]),
                                       static_cast<double>(pb[i])));
            out = c.finish(TypeId::Float64);
        });
    });
    return out;
}

Series neg_kernel(const Series& sa) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a) return {};
    const std::int64_t n = a->length;
    Series out;
    with_num(a->type, [&](auto xa) {
        using A = decltype(xa);
        const A* pa = values_of<A>(a);
        if constexpr (IS_DOUBLE<A>) {
            Cells<double> c(n);
            for (std::int64_t i = 0; i < n; ++i)
                if (valid_at(a, i)) c.set(i, of_double(-pa[i]));
            out = c.finish(TypeId::Float64);
        } else {
            Cells<std::int64_t> c(n);
            for (std::int64_t i = 0; i < n; ++i) {
                if (!valid_at(a, i)) continue;
                const Int x = int_of(pa[i]);
                c.set(i, x.mag == 0
                             ? dftracer::utils::dstd::Optional<std::int64_t>{0}
                             : i64_of(Int{!x.neg, x.mag}));
            }
            out = c.finish(TypeId::Int64);
        }
    });
    return out;
}

bool is_num_col(const dftu_series* h) {
    return h->type == TypeId::Int64 || h->type == TypeId::Uint64 ||
           h->type == TypeId::Float64;
}

// -1/0/1 of row i of `a` against row i of `b` (both present), per domain:
// numbers exactly, strings bytewise, false before true; fn gets the order or
// nullopt when the two do not compare (a NaN).
template <class Fn>
bool order_rows(const dftu_series* a, const dftu_series* b, Fn&& fn) {
    const std::int64_t n = a->length;
    if (is_num_col(a) && is_num_col(b)) {
        with_num_cols(a, b, [&](const auto* pa, const auto* pb) {
            for (std::int64_t i = 0; i < n; ++i)
                if (valid_at(a, i) && valid_at(b, i))
                    fn(i, cmp_numbers(pa[i], pb[i]));
        });
        return true;
    }
    if (a->type == TypeId::Bool && b->type == TypeId::Bool) {
        for (std::int64_t i = 0; i < n; ++i)
            if (valid_at(a, i) && valid_at(b, i))
                fn(i, dftracer::utils::dstd::Optional<int>(
                          order(bit_at(a, i), bit_at(b, i))));
        return true;
    }
    const TextCol ta(a), tb(b);
    if (!is_text_type(a->type) || !is_text_type(b->type) || !ta.ok() ||
        !tb.ok())
        return false;
    for (std::int64_t i = 0; i < n; ++i)
        if (valid_at(a, i) && valid_at(b, i))
            fn(i,
               dftracer::utils::dstd::Optional<int>(order(ta.at(i), tb.at(i))));
    return true;
}

Series cmp_expr_kernel(const Series& sa, const Series& sb, std::int32_t code) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    if (!same_rows(a, b)) return {};
    const auto op = static_cast<CmpOp>(code);
    BoolCells c(a->length);
    if (!order_rows(
            a, b, [&](std::int64_t i, dftracer::utils::dstd::Optional<int> o) {
                if (o) c.set(i, apply_cmp(op, *o));
            }))
        return {};
    return c.finish();
}

Series extreme_kernel(const Series& sa, const Series& sb, bool least) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    if (!same_rows(a, b)) return {};
    const std::int64_t n = a->length;
    const int want = least ? -1 : 1;
    // Row i takes b only when b is strictly beyond a, as duql keeps the
    // first of equal operands.
    dstd::Vector<char> take_b(static_cast<std::size_t>(n), 0);
    dstd::Vector<char> known(static_cast<std::size_t>(n), 0);
    if (!order_rows(
            b, a, [&](std::int64_t i, dftracer::utils::dstd::Optional<int> o) {
                if (!o) return;
                known[static_cast<std::size_t>(i)] = 1;
                take_b[static_cast<std::size_t>(i)] = *o == want;
            }))
        return {};
    auto pick = [&](std::int64_t i) {
        return take_b[static_cast<std::size_t>(i)] != 0;
    };
    auto have = [&](std::int64_t i) {
        return known[static_cast<std::size_t>(i)] != 0;
    };
    if (is_num_col(a)) {
        Series out;
        const TypeId t = promote(a->type, b->type);
        with_num(t, [&](auto xr) {
            with_num(a->type, [&](auto xa) {
                with_num(b->type, [&](auto xb) {
                    using R = decltype(xr);
                    using A = decltype(xa);
                    using B = decltype(xb);
                    const A* pa = values_of<A>(a);
                    const B* pb = values_of<B>(b);
                    Cells<R> c(n);
                    for (std::int64_t i = 0; i < n; ++i)
                        if (have(i))
                            c.set(i, pick(i) ? num_as<R>(pb[i])
                                             : num_as<R>(pa[i]));
                    out = c.finish(t);
                });
            });
        });
        return out;
    }
    if (a->type == TypeId::Bool) {
        BoolCells c(n);
        for (std::int64_t i = 0; i < n; ++i)
            if (have(i)) c.set(i, pick(i) ? bit_at(b, i) : bit_at(a, i));
        return c.finish();
    }
    const TextCol ta(a), tb(b);
    TextCells c(n);
    for (std::int64_t i = 0; i < n; ++i) {
        if (have(i))
            c.add(pick(i) ? tb.at(i) : ta.at(i));
        else
            c.end_row(false);
    }
    return c.finish();
}

Series to_i64_kernel(const Series& sa) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a || a->type != TypeId::Uint64) return {};
    const auto* p = values_of<std::uint64_t>(a);
    Cells<std::int64_t> c(a->length);
    for (std::int64_t i = 0; i < a->length; ++i)
        if (valid_at(a, i)) c.set(i, i64_of(Int{false, p[i]}));
    return c.finish(TypeId::Int64);
}

// Round half away from zero to `digits` decimals, as the duql evaluator
// does; an integer operand comes back as Int64.
Series round_kernel(const Series& sa, std::int64_t digits) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a) return {};
    const std::int64_t n = a->length;
    const bool integer = a->type != TypeId::Float64;
    const bool in_range = digits >= -308 && digits <= 308;
    const double scale = std::pow(10.0, static_cast<double>(digits));
    Series out;
    with_num(a->type, [&](auto xa) {
        using A = decltype(xa);
        const A* pa = values_of<A>(a);
        auto rounded = [&](std::int64_t i) {
            return std::round(static_cast<double>(pa[i]) * scale) / scale;
        };
        if (integer) {
            Cells<std::int64_t> c(n);
            for (std::int64_t i = 0; i < n; ++i)
                if (in_range && valid_at(a, i)) c.set(i, trunc_i64(rounded(i)));
            out = c.finish(TypeId::Int64);
        } else {
            Cells<double> c(n);
            for (std::int64_t i = 0; i < n; ++i)
                if (in_range && valid_at(a, i)) c.set(i, of_double(rounded(i)));
            out = c.finish(TypeId::Float64);
        }
    });
    return out;
}

Series log_kernel(const Series& sa) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a) return {};
    Cells<double> c(a->length);
    with_num(a->type, [&](auto xa) {
        using A = decltype(xa);
        const A* pa = values_of<A>(a);
        for (std::int64_t i = 0; i < a->length; ++i) {
            const auto d = static_cast<double>(pa[i]);
            if (valid_at(a, i) && d > 0) c.set(i, std::log(d));
        }
    });
    return c.finish(TypeId::Float64);
}

Series pow_kernel(const Series& sa, const Series& sb) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    if (!same_rows(a, b)) return {};
    Cells<double> c(a->length);
    with_num_cols(a, b, [&](const auto* pa, const auto* pb) {
        for (std::int64_t i = 0; i < a->length; ++i)
            if (valid_at(a, i) && valid_at(b, i))
                c.set(i, of_double(std::pow(static_cast<double>(pa[i]),
                                            static_cast<double>(pb[i]))));
    });
    return c.finish(TypeId::Float64);
}

bool utf8_continuation(char c) {
    return (static_cast<unsigned char>(c) & 0xC0) == 0x80;
}

// Byte offset of code point `n` in `s`, or s.size() past the end.
std::size_t utf8_offset(dftracer::utils::dstd::StringView s, std::uint64_t n) {
    std::size_t i = 0;
    while (i < s.size() && n > 0) {
        ++i;
        while (i < s.size() && utf8_continuation(s[i])) ++i;
        --n;
    }
    return i;
}

Series substr_kernel(const Series& sa, std::int64_t start, std::int64_t len) {
    return with_text_col(sa, [&](const dftu_series* a, const TextCol& ta) {
        TextCells c(a->length);
        for (std::int64_t i = 0; i < a->length; ++i) {
            if (start < 0 || !valid_at(a, i)) {
                c.end_row(false);
                continue;
            }
            const dftracer::utils::dstd::StringView s = ta.at(i);
            const dftracer::utils::dstd::StringView rest =
                s.substr(utf8_offset(s, static_cast<std::uint64_t>(start)));
            c.add(len < 0 ? rest
                          : rest.substr(
                                0, utf8_offset(
                                       rest, static_cast<std::uint64_t>(len))));
        }
        return c.finish();
    });
}

// A time operand as whole units: a Float64 is floored, and a NaN, an infinity
// or a value past int64 is null.
template <class T>
dftracer::utils::dstd::Optional<std::int64_t> time_units(T x) {
    if constexpr (IS_DOUBLE<T>) {
        return trunc_i64(std::floor(x));
    } else if constexpr (std::is_same_v<T, std::uint64_t>) {
        if (x > static_cast<std::uint64_t>(
                    std::numeric_limits<std::int64_t>::max()))
            return dftracer::utils::dstd::nullopt;
        return static_cast<std::int64_t>(x);
    } else {
        return x;
    }
}

Series date_part_kernel(const Series& sa, std::int32_t part,
                        std::int64_t ns_per_unit) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a) return {};
    Cells<std::int64_t> c(a->length);
    with_num(a->type, [&](auto xa) {
        using A = decltype(xa);
        const A* pa = values_of<A>(a);
        const auto p = static_cast<common::DatePart>(part);
        for (std::int64_t i = 0; i < a->length; ++i) {
            if (!valid_at(a, i)) continue;
            if (const auto t = time_units<A>(pa[i]))
                c.set(i, common::date_part(common::civil_time(*t, ns_per_unit),
                                           p));
        }
    });
    return c.finish(TypeId::Int64);
}

Series format_time_kernel(const Series& sa,
                          dftracer::utils::dstd::StringView fmt,
                          std::int64_t ns_per_unit) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a) return {};
    TextCells c(a->length);
    with_num(a->type, [&](auto xa) {
        using A = decltype(xa);
        const A* pa = values_of<A>(a);
        for (std::int64_t i = 0; i < a->length; ++i) {
            const auto t = valid_at(a, i) ? time_units<A>(pa[i])
                                          : dftracer::utils::dstd::nullopt;
            if (t)
                common::format_time(c.buf(),
                                    common::civil_time(*t, ns_per_unit), fmt);
            c.end_row(t.has_value());
        }
    });
    return c.finish();
}

Series extract_kernel(const Series& sa, const duql::CompiledPattern& p,
                      std::size_t group) {
    return with_text_col(sa, [&](const dftu_series* a, const TextCol& ta) {
        TextCells c(a->length);
        for (std::int64_t i = 0; i < a->length; ++i) {
            dftracer::utils::dstd::StringView m;
            if (valid_at(a, i) &&
                duql::extract(p, ta.at(i), group, m) == duql::MatchResult::Yes)
                c.add(m);
            else
                c.end_row(false);
        }
        return c.finish();
    });
}

// An integer operand column as the scan evaluator reads one: a Float64 cell
// is not an integer and reads as null.
struct IntCol {
    const dftu_series* h;
    const void* p;
    explicit IntCol(const dftu_series* s)
        : h(s), p(s->data.block() ? s->data.data() : nullptr) {}
    dftracer::utils::dstd::Optional<Int> at(std::int64_t i) const {
        if (!valid_at(h, i)) return dftracer::utils::dstd::nullopt;
        if (h->type == TypeId::Int64)
            return int_of(static_cast<const std::int64_t*>(p)[i]);
        if (h->type == TypeId::Uint64)
            return int_of(static_cast<const std::uint64_t*>(p)[i]);
        return dftracer::utils::dstd::nullopt;
    }
};

Series str_pred_col_kernel(const Series& sa, const Series& sb,
                           std::int32_t code) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    if (!same_rows(a, b)) return {};
    const TextCol ta(a);
    const TextCol tb(b);
    if (!ta.ok() || !tb.ok()) return {};
    const auto op = static_cast<StrPredOp>(code);
    BoolCells c(a->length);
    for (std::int64_t i = 0; i < a->length; ++i) {
        if (!valid_at(a, i) || !valid_at(b, i)) continue;
        const dftracer::utils::dstd::StringView s = ta.at(i);
        const dftracer::utils::dstd::StringView n = tb.at(i);
        bool hit = false;
        if (op == StrPredOp::StartsWith)
            hit = s.starts_with(n);
        else if (op == StrPredOp::EndsWith)
            hit = s.ends_with(n);
        else
            hit = duql::detail::substr_find(s, n) >= 0;
        c.set(i, hit);
    }
    return c.finish();
}

Series str_replace_col_kernel(const Series& sa, const Series& sb,
                              const Series& sc) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const Series fc = flat_view(sc);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    const dftu_series* d = fc.handle();
    if (!same_rows(a, b) || !same_rows(a, d)) return {};
    const TextCol ta(a);
    const TextCol tb(b);
    const TextCol td(d);
    if (!ta.ok() || !tb.ok() || !td.ok()) return {};
    TextCells c(a->length);
    for (std::int64_t i = 0; i < a->length; ++i) {
        if (!valid_at(a, i) || !valid_at(b, i) || !valid_at(d, i)) {
            c.end_row(false);
            continue;
        }
        const dftracer::utils::dstd::StringView s = ta.at(i);
        const dftracer::utils::dstd::StringView from = tb.at(i);
        const dftracer::utils::dstd::StringView to = td.at(i);
        dftracer::utils::dstd::String& out = c.buf();
        std::size_t pos = 0;
        if (!from.empty()) {
            for (std::size_t hit = s.find(from);
                 hit != dftracer::utils::dstd::StringView::npos;
                 hit = s.find(from, pos)) {
                out.append(s.substr(pos, hit - pos));
                out.append(to);
                pos = hit + from.size();
            }
        }
        out.append(s.substr(pos));
        c.end_row(true);
    }
    return c.finish();
}

Series substr_col_kernel(const Series& sa, const Series& sb, const Series* sc) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const Series fc = sc ? flat_view(*sc) : Series{};
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    const dftu_series* d = fc.handle();
    if (!same_rows(a, b) || (sc && !same_rows(a, d))) return {};
    const TextCol ta(a);
    if (!ta.ok()) return {};
    const IntCol starts(b);
    const IntCol lens(sc ? d : b);
    TextCells c(a->length);
    for (std::int64_t i = 0; i < a->length; ++i) {
        const auto start =
            valid_at(a, i) ? starts.at(i) : dftracer::utils::dstd::nullopt;
        if (!start || start->neg) {
            c.end_row(false);
            continue;
        }
        const dftracer::utils::dstd::StringView s = ta.at(i);
        const dftracer::utils::dstd::StringView rest =
            s.substr(utf8_offset(s, start->mag));
        if (!sc) {
            c.add(rest);
            continue;
        }
        const auto len = lens.at(i);
        if (!len || len->neg)
            c.end_row(false);
        else
            c.add(rest.substr(0, utf8_offset(rest, len->mag)));
    }
    return c.finish();
}

Series round_col_kernel(const Series& sa, const Series& sb) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    if (!same_rows(a, b)) return {};
    const std::int64_t n = a->length;
    const IntCol digits(b);
    constexpr double TWO_POW_63 = 9223372036854775808.0;
    auto rounded = [](double x, const Int& d) {
        const double scale = std::pow(10.0, d.neg ? -static_cast<double>(d.mag)
                                                  : static_cast<double>(d.mag));
        return std::round(x * scale) / scale;
    };
    Series out;
    with_num(a->type, [&](auto xa) {
        using A = decltype(xa);
        const A* pa = values_of<A>(a);
        if constexpr (IS_DOUBLE<A>) {
            Cells<double> c(n);
            for (std::int64_t i = 0; i < n; ++i) {
                const auto d = valid_at(a, i) ? digits.at(i)
                                              : dftracer::utils::dstd::nullopt;
                if (d && d->mag <= 308) c.set(i, of_double(rounded(pa[i], *d)));
            }
            out = c.finish(TypeId::Float64);
        } else if constexpr (std::is_same_v<A, std::uint64_t>) {
            Cells<std::uint64_t> c(n);
            for (std::int64_t i = 0; i < n; ++i) {
                const auto d = valid_at(a, i) ? digits.at(i)
                                              : dftracer::utils::dstd::nullopt;
                if (!d) continue;
                if (!d->neg) {
                    c.set(i, pa[i]);
                } else if (d->mag <= 308) {
                    const double r = rounded(static_cast<double>(pa[i]), *d);
                    if (r >= 0 && r < TWO_POW_63)
                        c.set(i, static_cast<std::uint64_t>(r));
                }
            }
            out = c.finish(TypeId::Uint64);
        } else {
            Cells<std::int64_t> c(n);
            for (std::int64_t i = 0; i < n; ++i) {
                const auto d = valid_at(a, i) ? digits.at(i)
                                              : dftracer::utils::dstd::nullopt;
                if (!d) continue;
                if (!d->neg)
                    c.set(i, pa[i]);
                else if (d->mag <= 308)
                    c.set(i,
                          trunc_i64(rounded(static_cast<double>(pa[i]), *d)));
            }
            out = c.finish(TypeId::Int64);
        }
    });
    return out;
}

Series extract_col_kernel(const Series& sa, const Series& sb,
                          const duql::CompiledPattern& p) {
    const Series fa = flat_view(sa);
    const Series fb = flat_view(sb);
    const dftu_series* a = fa.handle();
    const dftu_series* b = fb.handle();
    if (!same_rows(a, b)) return {};
    const TextCol ta(a);
    if (!ta.ok()) return {};
    const IntCol groups(b);
    const std::uint64_t max_group = duql::capture_count(p);
    TextCells c(a->length);
    for (std::int64_t i = 0; i < a->length; ++i) {
        const auto g =
            valid_at(a, i) ? groups.at(i) : dftracer::utils::dstd::nullopt;
        dftracer::utils::dstd::StringView m;
        if (g && !g->neg && g->mag <= max_group &&
            duql::extract(p, ta.at(i), static_cast<std::size_t>(g->mag), m) ==
                duql::MatchResult::Yes)
            c.add(m);
        else
            c.end_row(false);
    }
    return c.finish();
}

template <class T>
void append_number(dftracer::utils::dstd::String& out, T v) {
    if constexpr (std::is_floating_point_v<T>) {
        char buf[32];
        if (char* end = dftracer::utils::dstd::to_chars_double(
                buf, buf + sizeof(buf), v))
            out.append(buf, end);
    } else {
        char buf[24];
        const auto res =
            dftracer::utils::dstd::to_chars(buf, buf + sizeof(buf), v);
        out.append(buf, res.ptr);
    }
}

template <class V>
dftracer::utils::dstd::Optional<V> parse_number(
    dftracer::utils::dstd::StringView s) {
    V out{};
    std::from_chars_result res{};
    if constexpr (std::is_same_v<V, double>)
        res = dftracer::utils::dstd::from_chars_double(s, out);
    else
        res = dftracer::utils::dstd::from_chars(s, out);
    if (res.ec != std::errc{} || res.ptr != s.data() + s.size())
        return dftracer::utils::dstd::nullopt;
    return out;
}

dftracer::utils::dstd::Optional<std::int64_t> text_to_int(
    dftracer::utils::dstd::StringView s) {
    if (auto i = parse_number<std::int64_t>(s)) return i;
    if (auto d = parse_number<double>(s)) return trunc_i64(*d);
    return dftracer::utils::dstd::nullopt;
}

// int(x) / float(x): numbers convert (a double truncates toward zero), Bool
// is 0/1, a String parses; anything out of range or unparseable is null.
template <class R>
Series to_number_kernel(const dftu_series* a, TypeId t) {
    const std::int64_t n = a->length;
    Cells<R> c(n);
    auto convert = [](auto v) -> dftracer::utils::dstd::Optional<R> {
        if constexpr (IS_DOUBLE<R>) {
            return of_double(static_cast<double>(v));
        } else if constexpr (IS_DOUBLE<decltype(v)>) {
            return trunc_i64(v);
        } else {
            return num_as<R>(v);
        }
    };
    if (a->type == TypeId::Bool) {
        for (std::int64_t i = 0; i < n; ++i)
            if (valid_at(a, i)) c.set(i, static_cast<R>(bit_at(a, i)));
    } else if (is_text_type(a->type)) {
        const TextCol ta(a);
        for (std::int64_t i = 0; i < n; ++i) {
            if (!valid_at(a, i)) continue;
            if constexpr (IS_DOUBLE<R>) {
                const auto d = parse_number<double>(ta.at(i));
                if (d) c.set(i, of_double(*d));
            } else {
                c.set(i, text_to_int(ta.at(i)));
            }
        }
    } else {
        with_num(a->type, [&](auto xa) {
            using A = decltype(xa);
            const A* pa = values_of<A>(a);
            for (std::int64_t i = 0; i < n; ++i)
                if (valid_at(a, i)) c.set(i, convert(pa[i]));
        });
    }
    return c.finish(t);
}

// string(x) and json(x): numbers in decimal or shortest round-trip form,
// Bool as true/false; json quotes a string and writes a null (or NaN) as
// null, string leaves them null.
Series to_text_kernel(const dftu_series* a, bool json) {
    const std::int64_t n = a->length;
    TextCells c(n);
    auto missing = [&]() {
        if (json)
            c.add("null");
        else
            c.end_row(false);
    };
    if (a->type == TypeId::Bool) {
        for (std::int64_t i = 0; i < n; ++i) {
            if (!valid_at(a, i))
                missing();
            else
                c.add(bit_at(a, i) ? "true" : "false");
        }
    } else if (is_text_type(a->type)) {
        const TextCol ta(a);
        if (json && memory::explicit_hard_cap() != 0) {
            // Sized first under a cap: a doubling buffer holds three times
            // its text at the last growth, past what the op admits.
            std::size_t size = 0;
            for (std::int64_t i = 0; i < n; ++i)
                size += valid_at(a, i) ? json::escaped_json_size(ta.at(i)) + 2
                                       : dstd::StringView("null").size();
            Series::check_string_bytes(size);
            c.buf().reserve(size);
        }
        for (std::int64_t i = 0; i < n; ++i) {
            if (!valid_at(a, i)) {
                missing();
            } else if (json) {
                c.buf() += '"';
                json::append_json_escaped(c.buf(), ta.at(i));
                c.buf() += '"';
                c.end_row(true);
            } else {
                c.add(ta.at(i));
            }
        }
    } else {
        with_num(a->type, [&](auto xa) {
            using A = decltype(xa);
            const A* pa = values_of<A>(a);
            for (std::int64_t i = 0; i < n; ++i) {
                bool nan = false;
                if constexpr (IS_DOUBLE<A>) nan = std::isnan(pa[i]);
                if (!valid_at(a, i) || nan) {
                    missing();
                } else {
                    append_number(c.buf(), pa[i]);
                    c.end_row(true);
                }
            }
        });
    }
    return c.finish();
}

Series convert_kernel(const Series& sa, std::int32_t code) {
    const Series fa = flat_view(sa);
    const dftu_series* a = fa.handle();
    if (!a) return {};
    switch (static_cast<ConvertOp>(code)) {
        case ConvertOp::Int:
            return to_number_kernel<std::int64_t>(a, TypeId::Int64);
        case ConvertOp::Float:
            return to_number_kernel<double>(a, TypeId::Float64);
        case ConvertOp::String:
            return to_text_kernel(a, false);
        case ConvertOp::Json:
            return to_text_kernel(a, true);
    }
    return {};
}

// A List column's flat parts: its int32 offsets and its element column as
// Int64 / Uint64 / Float64 when the elements are numeric.
struct ListParts {
    Series list;
    Series elems;
    const std::int32_t* off = nullptr;
};

dftracer::utils::dstd::Optional<ListParts> list_parts(const Series& s) {
    ListParts p;
    p.list = flat_view(s);
    if (p.list.type() == TypeId::LargeList)
        p.list = Series{narrow_large_list(p.list.handle())};
    const dftu_series* h = p.list.handle();
    if (!h || h->type != TypeId::List || !h->offsets.block() || !h->child())
        return dftracer::utils::dstd::nullopt;
    p.off = reinterpret_cast<const std::int32_t*>(h->offsets.data());
    Series child = flat_view(Series{dftu_series_share(h->child().get())});
    const TypeId t = child.type();
    if (is_num_type(t) && t != TypeId::Int64 && t != TypeId::Uint64 &&
        t != TypeId::Float64)
        child = Series{dftu_series_cast(
            child.handle(),
            static_cast<dftu_dtype>(is_int_type(t) ? TypeId::Int64
                                                   : TypeId::Float64))};
    if (!child.valid()) return dftracer::utils::dstd::nullopt;
    p.elems = std::move(child);
    return p;
}

// Sum of each list's elements: integers exactly (past int64 is null),
// doubles in order; a null or non-numeric element makes the row null.
Series list_sum_kernel(const Series& s) {
    auto parts = list_parts(s);
    if (!parts) return {};
    const dftu_series* h = parts->list.handle();
    const dftu_series* e = parts->elems.handle();
    const std::int32_t* off = parts->off;
    const std::int64_t n = h->length;
    if (!is_num_col(e)) {
        Cells<std::int64_t> c(n);
        for (std::int64_t i = 0; i < n; ++i)
            if (valid_at(h, i) && off[i] == off[i + 1]) c.set(i, 0);
        return c.finish(TypeId::Int64);
    }
    Series out;
    with_num(e->type, [&](auto xe) {
        using E = decltype(xe);
        const E* pe = values_of<E>(e);
        if constexpr (IS_DOUBLE<E>) {
            Cells<double> c(n);
            for (std::int64_t i = 0; i < n; ++i) {
                if (!valid_at(h, i)) continue;
                double total = 0;
                bool ok = true;
                for (std::int32_t k = off[i]; k < off[i + 1] && ok; ++k) {
                    ok = valid_at(e, k);
                    total += pe[k];
                }
                if (ok) c.set(i, of_double(total));
            }
            out = c.finish(TypeId::Float64);
        } else {
            Cells<std::int64_t> c(n);
            for (std::int64_t i = 0; i < n; ++i) {
                if (!valid_at(h, i)) continue;
                dftracer::utils::dstd::Optional<Int> total = Int{};
                for (std::int32_t k = off[i]; k < off[i + 1] && total; ++k)
                    total = valid_at(e, k) ? int_add(*total, int_of(pe[k]))
                                           : dftracer::utils::dstd::nullopt;
                if (total)
                    c.set(i,
                          total->mag == 0
                              ? dftracer::utils::dstd::Optional<std::int64_t>{0}
                              : i64_of(*total));
            }
            out = c.finish(TypeId::Int64);
        }
    });
    return out;
}

// Whether an element of each list equals `v`: numbers exactly, strings
// bytewise; an element of another domain never equals it.
Series list_contains_kernel(const Series& s, const dftu_scalar& v) {
    auto parts = list_parts(s);
    if (!parts) return {};
    const dftu_series* h = parts->list.handle();
    const dftu_series* e = parts->elems.handle();
    const std::int32_t* off = parts->off;
    const std::int64_t n = h->length;
    BoolCells c(n);
    auto each_row = [&](auto&& equal) {
        for (std::int64_t i = 0; i < n; ++i) {
            if (!valid_at(h, i)) continue;
            bool hit = false;
            for (std::int32_t k = off[i]; k < off[i + 1] && !hit; ++k)
                hit = valid_at(e, k) && equal(k);
            c.set(i, hit);
        }
    };
    if (v.kind == DFTU_SCALAR_TAG_STR && is_text_type(e->type)) {
        const TextCol te(e);
        const dftracer::utils::dstd::StringView want(v.value.s ? v.value.s : "",
                                                     v.len);
        each_row([&](std::int32_t k) { return te.at(k) == want; });
    } else if (v.kind != DFTU_SCALAR_TAG_STR && is_num_col(e)) {
        const TypeId vt = v.kind == DFTU_SCALAR_TAG_I64   ? TypeId::Int64
                          : v.kind == DFTU_SCALAR_TAG_U64 ? TypeId::Uint64
                                                          : TypeId::Float64;
        with_num(e->type, [&](auto xe) {
            with_num(vt, [&](auto xv) {
                using E = decltype(xe);
                using V = decltype(xv);
                const E* pe = values_of<E>(e);
                const V want = scalar_as<V>(v);
                each_row([&](std::int32_t k) {
                    const auto o = cmp_numbers(pe[k], want);
                    return o && *o == 0;
                });
            });
        });
    } else {
        each_row([](std::int32_t) { return false; });
    }
    return c.finish();
}

Series str_const(dftracer::utils::dstd::StringView t, std::int64_t len,
                 EvalError& error) {
    dftu_scalar sc{};
    sc.kind = DFTU_SCALAR_TAG_STR;
    sc.value.s = t.data();
    sc.len = static_cast<std::uint32_t>(t.size());
    return const_column(TypeId::String, sc, len, error);
}

// The OP_STR_FN runtime: the same C ABI kernels the eager Series.str calls, so
// an expression gives the eager result.
Series str_fn_eval(const SlotOp& op, const Series& a, const Series* b,
                   std::int64_t len, EvalError& error) {
    const dftu_series* h = a.handle();
    const std::int64_t i0 = op.scalar.value.i;
    const std::int64_t i1 = op.scalar2.value.i;
    const char* t = op.text.data();
    const auto tn = static_cast<std::int32_t>(op.text.size());
    const char fill = op.text.empty() ? ' ' : op.text.front();
    const auto fn = static_cast<StrFn>(op.param);
    switch (fn) {
        case StrFn::IsAlnum:
        case StrFn::IsAlpha:
        case StrFn::IsDigit:
        case StrFn::IsDecimal:
        case StrFn::IsNumeric:
        case StrFn::IsSpace:
        case StrFn::IsLower:
        case StrFn::IsUpper:
        case StrFn::IsTitle:
            return Series{dftu_series_str_is(h, op.param)};
        case StrFn::PadStart:
            return Series{dftu_series_str_pad_start(h, i0, fill)};
        case StrFn::PadEnd:
            return Series{dftu_series_str_pad_end(h, i0, fill)};
        case StrFn::Center:
            return Series{dftu_series_str_center(h, i0, fill)};
        case StrFn::Zfill:
            return Series{dftu_series_str_zfill(h, i0)};
        case StrFn::RemovePrefix:
            return Series{dftu_series_str_remove_prefix(h, t, tn)};
        case StrFn::RemoveSuffix:
            return Series{dftu_series_str_remove_suffix(h, t, tn)};
        case StrFn::Repeat:
            return Series{dftu_series_str_repeat(h, i0)};
        case StrFn::SliceReplace: {
            constexpr std::int64_t END =
                std::numeric_limits<std::int64_t>::max();
            Series head{dftu_series_str_slice_stop(h, 0, i0)};
            Series tail{dftu_series_str_slice(h, 0, 0)};
            if (i1 != std::numeric_limits<std::int64_t>::min()) {
                // As pandas: an empty [start, stop) keeps the row from start.
                Series picked{dftu_series_str_slice_stop(h, i0, i1)};
                Series after{dftu_series_str_slice_stop(h, i1, END)};
                Series from{dftu_series_str_slice_stop(h, i0, END)};
                if (!picked.handle() || !after.handle() || !from.handle())
                    return Series{};
                Series lens{dftu_series_str_len_bytes(picked.handle())};
                if (!lens.handle()) return Series{};
                dftu_scalar zero{};
                zero.kind = DFTU_SCALAR_TAG_I64;
                Series empty{
                    dftu_series_compare(lens.handle(), DFTU_CMP_EQ, zero)};
                if (!empty.handle()) return Series{};
                tail = Series{dftu_series_where(empty.handle(), from.handle(),
                                                after.handle())};
            }
            if (!head.handle() || !tail.handle()) return Series{};
            const Series mid = str_const(op.text, len, error);
            Series hm{dftu_series_str_cat(head.handle(), mid.handle())};
            if (!hm.handle()) return Series{};
            return Series{dftu_series_str_cat(hm.handle(), tail.handle())};
        }
        case StrFn::Split:
            return Series{dftu_series_str_split_n(
                h, t, tn, i0, static_cast<std::int32_t>(i1))};
        case StrFn::Partition:
            return Series{dftu_series_str_partition(h, t, tn, 0)};
        case StrFn::RPartition:
            return Series{dftu_series_str_partition(h, t, tn, 1)};
        case StrFn::Findall:
            return Series{dftu_series_str_findall(h, t, tn)};
        case StrFn::Extract:
            return Series{dftu_series_str_extract(h, t, tn, i0)};
        case StrFn::RegexReplace:
            return Series{dftu_series_str_regex_replace(
                h, t, tn, op.text2.data(),
                static_cast<std::int32_t>(op.text2.size()))};
        case StrFn::Normalize:
            return Series{
                dftu_series_str_normalize(h, static_cast<std::int32_t>(i0))};
        case StrFn::Translate: {
            Series from, to;
            if (!decode_translate_table(op.text, op.text2, from, to))
                return Series{};
            return Series{
                dftu_series_str_translate(h, from.handle(), to.handle())};
        }
        case StrFn::Wrap:
            return Series{
                dftu_series_str_wrap(h, i0, static_cast<std::int32_t>(i1))};
        case StrFn::Rfind:
            return Series{dftu_series_str_rfind(h, t, tn)};
        case StrFn::Index:
        case StrFn::Rindex: {
            Series r{fn == StrFn::Index ? dftu_series_str_find(h, t, tn)
                                        : dftu_series_str_rfind(h, t, tn)};
            if (!r.handle()) return Series{};
            dftu_scalar minus_one{};
            minus_one.kind = DFTU_SCALAR_TAG_I64;
            minus_one.value.i = -1;
            Series miss{
                dftu_series_compare(r.handle(), DFTU_CMP_EQ, minus_one)};
            if (miss.handle() && dftu_series_any(miss.handle()) != 0) {
                error.set(
                    dstd::fmt<"{}: substring '{}' not found in every row">(
                        fn == StrFn::Index ? "index" : "rindex", op.text));
                return Series{};
            }
            return r;
        }
        case StrFn::Join:
            return Series{dftu_series_list_join(h, t, tn)};
        case StrFn::Get: {
            // Character i0, from the end when negative; null past either end.
            constexpr std::int64_t END =
                std::numeric_limits<std::int64_t>::max();
            const std::int64_t stop = i0 == -1 || i0 == END ? END : i0 + 1;
            Series piece{dftu_series_str_slice_stop(h, i0, stop)};
            Series lens{dftu_series_str_len_chars(h)};
            if (!piece.handle() || !lens.handle()) return Series{};
            dftu_scalar bound{};
            bound.kind = DFTU_SCALAR_TAG_I64;
            bound.value.i = i0 < 0 ? -(i0 + 1) : i0;
            Series cond{dftu_series_compare(lens.handle(), DFTU_CMP_GT, bound)};
            const Series nulls = Series::nulls(TypeId::String, len);
            if (!cond.handle()) return Series{};
            return Series{dftu_series_where(cond.handle(), piece.handle(),
                                            nulls.handle())};
        }
        case StrFn::Cat: {
            if (b == nullptr) return Series{};
            if (op.text.empty())
                return Series{dftu_series_str_cat(h, b->handle())};
            const Series sep = str_const(op.text, len, error);
            Series ab{dftu_series_str_cat(h, sep.handle())};
            if (!ab.handle()) return Series{};
            return Series{dftu_series_str_cat(ab.handle(), b->handle())};
        }
    }
    return Series{};
}

constexpr std::size_t MOST_BYTES = std::numeric_limits<std::size_t>::max();

std::size_t add_bytes(std::size_t a, std::size_t b) {
    return a > MOST_BYTES - b ? MOST_BYTES : a + b;
}

std::size_t mul_bytes(std::size_t a, std::size_t b) {
    return b != 0 && a > MOST_BYTES / b ? MOST_BYTES : a * b;
}

std::size_t count_of(std::int64_t v) {
    return v > 0 ? static_cast<std::size_t>(v) : 0;
}

// What making the rows [b, b + len) of the nested column `c` flat allocates,
// with the index of their child rows: chunks are gathered one by one, and then
// joined when the rows span more than one.
std::size_t nested_bytes(const Series& c, std::int64_t b, std::int64_t len) {
    const dftu_series& h = *c.handle();
    if (!h.is_chunked()) return spill::nested_gather_bytes(c, b, len);
    const auto* starts = reinterpret_cast<const std::int64_t*>(h.data.data());
    std::size_t total = 0;
    std::size_t spanned = 0;
    for (std::size_t k = 0; k < h.nested.size(); ++k) {
        const std::int64_t lo = std::max(b, starts[k]);
        const std::int64_t hi = std::min(b + len, starts[k + 1]);
        if (hi <= lo) continue;
        const Series part{dftu_series_share(h.nested[k].series.get())};
        total = add_bytes(total, nested_bytes(part, lo - starts[k], hi - lo));
        ++spanned;
    }
    return spanned > 1 ? mul_bytes(total, 2) : total;
}

// What making the rows [b, b + len) of `c`, which is not flat, flat allocates.
std::size_t gathered_bytes(const Series& c, std::int64_t b, std::int64_t len) {
    return is_nested(c.type()) ? nested_bytes(c, b, len)
                               : rows_bytes(c, b, len);
}

// What a kernel spends to read the rows of `c`: nothing for a flat column it
// views, else the rows made flat.
std::size_t read_bytes(const Series* c, std::int64_t len) {
    if (c == nullptr || !c->valid() || c->encoding() == Encoding::Flat)
        return 0;
    std::size_t total = gathered_bytes(*c, 0, len);
    // A selection over a dictionary, or one with its own nulls over any
    // column that is not flat, makes that column flat whole before it gathers.
    const dftu_series& h = *c->handle();
    if (h.encoding == Encoding::Selection && h.child() &&
        (h.child()->encoding == Encoding::Dictionary ||
         (h.child()->encoding != Encoding::Flat && h.validity.block()))) {
        const Series child{dftu_series_share(h.child().get())};
        total = add_bytes(total, gathered_bytes(child, 0, child.length()));
    }
    return total;
}

// What a list kernel spends to make the whole child of a flat list flat.
std::size_t list_child_read(const Series* c) {
    if (c == nullptr) return 0;
    const dftu_series* h = c->handle();
    if (h == nullptr || !h->child() || h->child()->encoding == Encoding::Flat)
        return 0;
    const Series child{dftu_series_share(h->child().get())};
    return gathered_bytes(child, 0, child.length());
}

// The text a kernel writes back for the rows of `c`: a dictionary kernel maps
// every value of the dictionary, which a slice keeps whole.
std::size_t text_bytes(const Series* c, std::int64_t len) {
    if (c == nullptr) return 0;
    const std::size_t rows = rows_bytes(*c, 0, len);
    const dftu_series* h = c->handle();
    if (h == nullptr || h->encoding != Encoding::Dictionary || !h->child())
        return rows;
    const std::size_t dict =
        held_bytes(Series{dftu_series_share(h->child().get())});
    return std::max(rows, add_bytes(dict, count_of(len) * 4));
}

// The elements a list kernel makes numeric: list_parts casts the whole child
// of a flat list, else at most a byte of the rows an element.
std::size_t list_elements(const Series* c, std::int64_t len) {
    if (c == nullptr) return 0;
    const dftu_series* h = c->handle();
    if (h != nullptr && h->encoding == Encoding::Flat && h->child() &&
        (h->type == TypeId::List || h->type == TypeId::LargeList))
        return count_of(h->child()->length);
    return rows_bytes(*c, 0, len);
}

// The values of a dictionary operand, a byte each; zero for any other.
std::size_t dict_values(const Series* c) {
    const dftu_series* h = c != nullptr ? c->handle() : nullptr;
    if (h == nullptr || h->encoding != Encoding::Dictionary || !h->child())
        return 0;
    return count_of(h->child()->length);
}

// The longest text a row of `c` holds, at most.
std::size_t longest_row(const Series* c, std::int64_t len) {
    std::size_t most = 0;
    if (c == nullptr) return 0;
    // A dictionary kernel maps every value, not only the rows'.
    const dftu_series* h = c->handle();
    if (h != nullptr && h->encoding == Encoding::Dictionary && h->child()) {
        const Series child{dftu_series_share(h->child().get())};
        return longest_row(&child, child.length());
    }
    for (std::int64_t r = 0; r < len; ++r)
        most = std::max(most, rows_bytes(*c, r, 1));
    return most;
}

// The longest replacement of a translate table, in bytes.
std::size_t longest_translation(const SlotOp& op) {
    Series from;
    Series to;
    if (!decode_translate_table(op.text, op.text2, from, to))
        return op.text2.size();
    const dftu_series* h = to.handle();
    if (h == nullptr || !h->offsets.block()) return op.text2.size();
    const auto* off = reinterpret_cast<const std::int32_t*>(h->offsets.data());
    std::int32_t most = 0;
    for (std::int64_t r = 0; r < h->length; ++r)
        most = std::max(most, off[r + 1] - off[r]);
    return static_cast<std::size_t>(most);
}

// Whether a cast of `c` to `to` only writes new offsets, or none, and shares
// the text.
bool cast_shares_text(const Series* c, TypeId to) {
    const dftu_series* h = c != nullptr ? c->handle() : nullptr;
    if (h == nullptr || !same_offset_family(h->type, to)) return false;
    if (h->encoding == Encoding::Flat || h->encoding == Encoding::View)
        return true;
    return h->is_flat_dictionary() ||
           (h->encoding == Encoding::Selection && h->child() &&
            h->child()->encoding == Encoding::View);
}

// A bound on what op `op` allocates over `len` rows, from its operands and
// its parameters, taken before its kernel runs. A text output counts three
// times: the kernels grow their buffers by doubling. A UDF has no bound.
std::size_t op_room(const SlotOp& op, dstd::Span<const Series> s,
                    dstd::Span<const Series> inputs, std::int64_t offset,
                    std::int64_t len) {
    constexpr std::size_t GROWTH = 3;
    // Offsets, a bit and a string object a row.
    constexpr std::size_t ROW_BYTES = 48;
    constexpr std::size_t NUMBER_TEXT = 48;
    // A part split and partition size in two passes: its offset and a hit,
    // the hits in a vector that grows by doubling.
    constexpr std::size_t SPLIT_PART = 32;
    // A part a list kernel keeps: a string object in a growing vector, and
    // its offset.
    constexpr std::size_t LIST_ELEMENT = 64;
    constexpr std::size_t MOST_NORMALIZED = 18;
    constexpr std::size_t JSON_ESCAPE_MOST = 6;
    // A tab expands to up to eight spaces, each on its own line at width one;
    // a row is decoded to four bytes a codepoint twice, once expanded.
    constexpr std::size_t TAB_SPACES = 8;
    // Its word chunks take up to sixteen bytes a codepoint more, and each
    // buffer grows by doubling.
    constexpr std::size_t WRAP_ROW_TIMES = GROWTH * (4 + 4 * TAB_SPACES + 16);
    auto slot = [&](int i) -> const Series* {
        return i >= 0 ? &s[static_cast<std::size_t>(i)] : nullptr;
    };
    const Series* a = slot(op.a);
    const Series* b = slot(op.b);
    const Series* c = slot(op.c);
    const std::size_t rows = count_of(len);
    const std::size_t base =
        add_bytes(mul_bytes(rows, ROW_BYTES), (rows + 7) / 8 + 64);
    // A text kernel that maps a dictionary runs once a value of the
    // dictionary, which can be more than the window's rows.
    const std::size_t values = std::max(rows, dict_values(a));
    const std::size_t dict_base = mul_bytes(values - rows, ROW_BYTES);
    const std::size_t read = add_bytes(
        add_bytes(read_bytes(a, len), read_bytes(b, len)), read_bytes(c, len));
    const std::size_t ta = text_bytes(a, len);
    const std::size_t tb = text_bytes(b, len);
    auto made = [&](std::size_t out) {
        return add_bytes(read, add_bytes(mul_bytes(out, GROWTH), base));
    };
    // A string method, which can map a dictionary's values.
    auto made_text = [&](std::size_t out) {
        return add_bytes(made(out), dict_base);
    };
    switch (op.opcode) {
        case OpUdf:
            return 0;
        case OpLoad: {
            // A flat, view, dictionary or selection slice is shared; chunks
            // are joined and a flat nested column is taken, both copies.
            const Series& in = inputs[static_cast<std::size_t>(op.param)];
            const Encoding e = in.encoding();
            const bool shared = e == Encoding::Selection ||
                                (!is_nested(in.type()) &&
                                 (e == Encoding::Flat || e == Encoding::View ||
                                  e == Encoding::Dictionary));
            if (shared) return 0;
            // The gather of a nested window builds an index of its child rows.
            return add_bytes(gathered_bytes(in, offset, len), base);
        }
        case OpConst:
        case OpFillna:
            return made(add_bytes(ta, mul_bytes(rows, op.scalar.len)));
        case OpConcat:
        case OpExtreme:
        case OpSelect:
            return made(add_bytes(ta, tb));
        case OpCast:
            if (cast_shares_text(a, static_cast<TypeId>(op.param)))
                return add_bytes(base, dict_base);
            return add_bytes(
                made(add_bytes(ta, mul_bytes(values, NUMBER_TEXT))), dict_base);
        case OpConvert:
            // JSON escapes a control byte as six.
            return made(add_bytes(mul_bytes(ta, static_cast<ConvertOp>(
                                                    op.param) == ConvertOp::Json
                                                    ? JSON_ESCAPE_MOST
                                                    : 1),
                                  mul_bytes(rows, NUMBER_TEXT)));
        case OpIsIn:
            // A hash set of the needles: a view or a number in a slot each.
            // A dictionary operand also gets a flag a value.
            if (op.values == nullptr) return add_bytes(made(0), dict_values(a));
            return add_bytes(
                add_bytes(made(0), dict_values(a)),
                mul_bytes(count_of(op.values->length), 2 * LIST_ELEMENT));
        case OpListSum:
        case OpListContains:
            // The child cast to eight bytes an element, and wide offsets
            // made narrow.
            return add_bytes(made(add_bytes(mul_bytes(list_elements(a, len), 8),
                                            mul_bytes(rows + 1, 4))),
                             list_child_read(a));
        case OpStrMap: {
            // Lower, upper and the strips fold ASCII in place or shrink; the
            // case changes can grow a UTF-8 row up to three times.
            const auto map = static_cast<StrMapOp>(op.param);
            const bool grows = map == StrMapOp::Capitalize ||
                               map == StrMapOp::Title ||
                               map == StrMapOp::Swapcase;
            return add_bytes(made(grows ? mul_bytes(ta, 3) : ta), dict_base);
        }
        case OpStrSlice:
            return made_text(ta);
        case OpStrSubstr:
        case OpStrExtract:
        case OpStrSubstrCol:
        case OpStrExtractCol:
            return made(ta);
        case OpListGet:
            return add_bytes(made(ta), list_child_read(a));
        case OpStrReplace: {
            const std::size_t from = op.text.size();
            const std::size_t to = op.text2.size();
            // An empty pattern leaves the row as it is.
            return made_text(
                from == 0 ? ta : add_bytes(ta, mul_bytes(ta / from, to)));
        }
        case OpStrReplaceCol: {
            // Each row: a hit per byte of the row and one more, each writing
            // that row's replacement.
            if (a == nullptr || c == nullptr) return made(0);
            std::size_t out = 0;
            for (std::int64_t r = 0; r < len; ++r)
                out = add_bytes(out, mul_bytes(rows_bytes(*a, r, 1) + 1,
                                               rows_bytes(*c, r, 1) + 1));
            return made(out);
        }
        case OpStrRegexReplace: {
            std::size_t literal = 0;
            std::size_t groups = 0;
            if (op.subst != nullptr)
                for (const duql::Substitution::Piece& p : op.subst->pieces) {
                    if (p.is_group)
                        ++groups;
                    else
                        literal += p.text.size();
                }
            // A match per byte and one more a row; the groups of disjoint
            // matches hold each byte once.
            return made(add_bytes(
                add_bytes(ta, mul_bytes(add_bytes(ta, rows), literal)),
                mul_bytes(ta, groups)));
        }
        case OpFormatTime:
            return made(mul_bytes(rows, op.text.size() * 16 + 64));
        case OpStrFn: {
            const std::size_t i0 = count_of(op.scalar.value.i);
            const std::size_t t1 = op.text.size();
            const std::size_t t2 = op.text2.size();
            switch (static_cast<StrFn>(op.param)) {
                case StrFn::PadStart:
                case StrFn::PadEnd:
                case StrFn::Center:
                case StrFn::Zfill:
                    return made_text(add_bytes(ta, mul_bytes(values, i0)));
                case StrFn::RemovePrefix:
                case StrFn::RemoveSuffix:
                case StrFn::Extract:
                    return made_text(ta);
                case StrFn::Repeat:
                    return made_text(
                        mul_bytes(ta, std::max<std::size_t>(i0, 1)));
                case StrFn::SliceReplace:
                    // Five slices, the lengths, the mask, the text and two
                    // joins.
                    return made_text(
                        mul_bytes(add_bytes(ta, mul_bytes(rows, t1)), 8));
                case StrFn::Split: {
                    // The parts hold the row's bytes at most; a separator of
                    // t1 bytes ends a part every t1 bytes, and a row has one
                    // more.
                    // Two passes size the parts: an offset a part and a hit.
                    const std::size_t parts =
                        add_bytes(t1 == 0 ? 0 : ta / t1, rows);
                    return add_bytes(made(ta), mul_bytes(parts, SPLIT_PART));
                }
                case StrFn::Partition:
                case StrFn::RPartition:
                    // Three parts a row, the row's bytes and the separator.
                    return add_bytes(made(add_bytes(ta, mul_bytes(rows, t1))),
                                     mul_bytes(rows, 3 * SPLIT_PART));
                case StrFn::Findall: {
                    // A pattern can match at every byte, even empty, and once
                    // more at a row's end; a match is a byte at most here.
                    const std::size_t parts = add_bytes(ta, rows);
                    return made(add_bytes(ta, mul_bytes(parts, LIST_ELEMENT)));
                }
                case StrFn::RegexReplace:
                    return made_text(
                        add_bytes(mul_bytes(add_bytes(ta, rows), t2 + 1),
                                  mul_bytes(ta, t2)));
                case StrFn::Normalize:
                    // A row is decoded to four bytes a codepoint, each up to
                    // eighteen codepoints.
                    return add_bytes(made_text(mul_bytes(ta, MOST_NORMALIZED)),
                                     mul_bytes(longest_row(a, len),
                                               GROWTH * 4 * MOST_NORMALIZED));
                case StrFn::Translate:
                    // A codepoint is a byte at least and becomes one
                    // replacement at most.
                    // The table is built first: a string a key and a value.
                    return add_bytes(made_text(mul_bytes(
                                         ta, std::max<std::size_t>(
                                                 longest_translation(op), 1))),
                                     mul_bytes(t1 + t2, 2 * LIST_ELEMENT));
                case StrFn::Wrap:
                    return add_bytes(
                        made_text(
                            add_bytes(mul_bytes(ta, 2 * TAB_SPACES), rows)),
                        mul_bytes(longest_row(a, len), WRAP_ROW_TIMES));
                case StrFn::Join:
                    // The elements' text and a separator an element; a child
                    // that is not flat is made flat whole first.
                    return add_bytes(
                        made(add_bytes(ta,
                                       mul_bytes(list_elements(a, len), t1))),
                        list_child_read(a));
                case StrFn::Get:
                    return made_text(mul_bytes(ta, 2));
                case StrFn::Cat:
                    return made(mul_bytes(
                        add_bytes(add_bytes(ta, tb), mul_bytes(rows, t1)), 2));
                default:
                    // Finds and case tests scan the text with up to two bits a
                    // byte (candidate and case bits); a length or find over a
                    // dictionary keeps a number a value.
                    return add_bytes(made_text(0), add_bytes(ta, tb) / 4 + 1);
            }
        }
        case OpIsNull:
            // A nested column gives its nulls and no values.
            if (a != nullptr && a->valid() && is_nested(a->type())) return base;
            [[fallthrough]];
        default:
            // A scan of text operands keeps two bits a byte at most; an
            // arithmetic, length or find kernel over a dictionary makes a
            // number a value.
            return add_bytes(made_text(0), add_bytes(ta, tb) / 4 + 1);
    }
}

// Evaluate the slot program over rows [offset, offset+len) and extract one
// column per requested final slot (shared, so distinct outputs that resolved to
// the same slot alias the one buffer).
dstd::Vector<Series> eval_chunk(dstd::Span<const SlotOp> prog,
                                dstd::Span<const Series> inputs,
                                dstd::Span<const int> finals,
                                std::int64_t offset, std::int64_t len,
                                EvalError& error, bool admit = false) {
    dstd::Vector<Series> s(prog.size());
    // A UDF asks for no room, so a window that calls one keeps the rooms of its
    // other ops to the end, which holds back the windows beside it.
    dstd::Vector<memory::Reservation> kept;
    const bool keep =
        admit && std::any_of(prog.begin(), prog.end(), [](const SlotOp& op) {
            return op.opcode == OpUdf;
        });
    if (keep) kept.reserve(prog.size());
    for (std::size_t k = 0; k < prog.size(); ++k) {
        const SlotOp& op = prog[k];
        // Held while the op runs: the heap counts what the op made from then
        // on, and a room kept beside it would count the slot twice.
        memory::Reservation room;
        if (admit) {
            const std::size_t need = op_room(op, s, inputs, offset, len);
            if (need != 0) {
                room = memory::detail::current_pool().try_reserve(need);
                if (!room) {
                    error.set(dstd::fmt<"expr: no memory for {} bytes of a "
                                        "row window">(need),
                              dstd::Condition::OutOfMemory);
                    return {};
                }
                if (keep) kept.push_back(std::move(room));
            }
        }
        auto A = [&]() { return s[static_cast<std::size_t>(op.a)].handle(); };
        auto B = [&]() { return s[static_cast<std::size_t>(op.b)].handle(); };
        auto SA = [&]() -> const Series& {
            return s[static_cast<std::size_t>(op.a)];
        };
        auto SB = [&]() -> const Series& {
            return s[static_cast<std::size_t>(op.b)];
        };
        switch (op.opcode) {
            case OpUdf: {
                dstd::Vector<const Series*> columns;
                for (const int slot : op.udf_args)
                    columns.push_back(&s[static_cast<std::size_t>(slot)]);
                // An admitted window keeps a UDF's parallel loops (ours and
                // the runtime's) on this thread, where a group it runs skips
                // the admission gate.
                const detail::SerialScope serial(admit);
                dstd::Optional<utils::detail::ParallelRegionGuard> region;
                if (admit) region.emplace();
                auto ran = op.udf->run(dstd::Span<const Series* const>(
                                           columns.data(), columns.size()),
                                       len);
                if (!ran)
                    error.set(
                        dstd::String(ran.error().message()),
                        ran.error().condition() == dstd::Condition::Cancelled
                            ? dstd::Condition::Cancelled
                            : dstd::Condition::InvalidArgument);
                else
                    s[k] = std::move(*ran);
                break;
            }
            case OpLoad:
                s[k] = load_slice(inputs[static_cast<std::size_t>(op.param)],
                                  offset, len);
                break;
            case OpAdd:
                s[k] = Series{dftu_series_add(A(), B())};
                break;
            case OpSub:
                s[k] = Series{dftu_series_sub(A(), B())};
                break;
            case OpMul:
                s[k] = Series{dftu_series_mul(A(), B())};
                break;
            case OpDiv:
                s[k] = Series{dftu_series_div(A(), B())};
                break;
            case OpAdds:
                s[k] = Series{dftu_series_add_scalar(A(), op.scalar)};
                break;
            case OpSubs:
                s[k] = Series{dftu_series_sub_scalar(A(), op.scalar)};
                break;
            case OpMuls:
                s[k] = Series{dftu_series_mul_scalar(A(), op.scalar)};
                break;
            case OpDivs:
                s[k] = Series{dftu_series_div_scalar(A(), op.scalar)};
                break;
            case OpPrim:
                s[k] = Series{
                    dftu_series_prim(A(), static_cast<dftu_prim_op>(op.param))};
                break;
            case OpUnary: {
                dftu_series* r = nullptr;
                switch (static_cast<UnaryOp>(op.param)) {
                    case UnaryOp::Abs:
                        r = dftu_series_abs(A());
                        break;
                    case UnaryOp::Round:
                        r = dftu_series_round(A());
                        break;
                    case UnaryOp::Floor:
                        r = dftu_series_floor(A());
                        break;
                    case UnaryOp::Ceil:
                        r = dftu_series_ceil(A());
                        break;
                    case UnaryOp::Log:
                        r = dftu_series_log(A());
                        break;
                    case UnaryOp::Sqrt:
                        r = dftu_series_sqrt(A());
                        break;
                    case UnaryOp::Exp:
                        r = dftu_series_exp(A());
                        break;
                    case UnaryOp::Log1p:
                        r = dftu_series_log1p(A());
                        break;
                    case UnaryOp::Expm1:
                        r = dftu_series_expm1(A());
                        break;
                    case UnaryOp::Sign:
                        r = dftu_series_sign(A());
                        break;
                    case UnaryOp::Negate:
                        r = dftu_series_negate(A());
                        break;
                    case UnaryOp::Trunc:
                        r = dftu_series_trunc(A());
                        break;
                    case UnaryOp::IsNan:
                        r = dftu_series_is_nan(A());
                        break;
                    case UnaryOp::IsFinite:
                        r = dftu_series_is_finite(A());
                        break;
                    case UnaryOp::IsInfinite:
                        r = dftu_series_is_infinite(A());
                        break;
                }
                s[k] = Series{r};
                break;
            }
            case OpClip:
                s[k] = Series{dftu_series_clip(A(), op.scalar, op.scalar2)};
                break;
            case OpFillna:
                if (op.param) {
                    const Series nan_free{dftu_series_fill_nan(A(), op.scalar)};
                    s[k] = nan_free.handle()
                               ? Series{dftu_series_fillna(nan_free.handle(),
                                                           op.scalar)}
                               : Series{};
                } else {
                    s[k] = Series{dftu_series_fillna(A(), op.scalar)};
                }
                break;
            case OpCmp:
                s[k] = Series{dftu_series_compare(
                    A(), static_cast<dftu_cmp_op>(op.param), op.scalar)};
                break;
            case OpLogical:
                s[k] = Series{dftu_series_logical(
                    A(), B(), static_cast<dftu_logical_op>(op.param))};
                break;
            case OpNot:
                s[k] = Series{dftu_series_logical_not(A())};
                break;
            case OpCast:
                s[k] = Series{
                    dftu_series_cast(A(), static_cast<dftu_dtype>(op.param))};
                break;
            case OpStrPred: {
                const char* p = op.text.data();
                const auto n = static_cast<std::int32_t>(op.text.size());
                dftu_series* r = nullptr;
                switch (static_cast<StrPredOp>(op.param)) {
                    case StrPredOp::Contains:
                        r = dftu_series_str_contains(A(), p, n);
                        break;
                    case StrPredOp::StartsWith:
                        r = dftu_series_str_starts_with(A(), p, n);
                        break;
                    case StrPredOp::EndsWith:
                        r = dftu_series_str_ends_with(A(), p, n);
                        break;
                    case StrPredOp::Like:
                        r = dftu_series_str_like(A(), p, n);
                        break;
                    case StrPredOp::Matches:
                        r = dftu_series_str_matches(A(), p, n);
                        break;
                    case StrPredOp::Search:
                        r = dftu_series_str_search(A(), p, n);
                        break;
                }
                s[k] = Series{r};
                break;
            }
            case OpStrMap: {
                dftu_series* r = nullptr;
                switch (static_cast<StrMapOp>(op.param)) {
                    case StrMapOp::Lower:
                        r = dftu_series_to_lowercase(A());
                        break;
                    case StrMapOp::Upper:
                        r = dftu_series_to_uppercase(A());
                        break;
                    case StrMapOp::Strip:
                        r = dftu_series_str_strip(A());
                        break;
                    case StrMapOp::Lstrip:
                        r = dftu_series_str_lstrip(A());
                        break;
                    case StrMapOp::Rstrip:
                        r = dftu_series_str_rstrip(A());
                        break;
                    case StrMapOp::Capitalize:
                        r = dftu_series_str_case(A(), 0);
                        break;
                    case StrMapOp::Title:
                        r = dftu_series_str_case(A(), 1);
                        break;
                    case StrMapOp::Swapcase:
                        r = dftu_series_str_case(A(), 2);
                        break;
                }
                s[k] = Series{r};
                break;
            }
            case OpStrLen:
                s[k] = Series{op.param ? dftu_series_str_len_chars(A())
                                       : dftu_series_str_len_bytes(A())};
                break;
            case OpStrFind:
                s[k] = Series{dftu_series_str_find(
                    A(), op.text.data(),
                    static_cast<std::int32_t>(op.text.size()))};
                break;
            case OpStrReplace: {
                const char* f = op.text.data();
                const auto fn = static_cast<std::int32_t>(op.text.size());
                const char* t = op.text2.data();
                const auto tn = static_cast<std::int32_t>(op.text2.size());
                s[k] = Series{
                    op.param ? dftu_series_str_replace_all(A(), f, fn, t, tn)
                             : dftu_series_str_replace(A(), f, fn, t, tn)};
                break;
            }
            case OpStrSlice:
                s[k] = Series{dftu_series_str_slice(A(), op.scalar.value.i,
                                                    op.scalar2.value.i)};
                break;
            case OpIsIn:
                s[k] = Series{dftu_series_is_in(A(), op.values)};
                break;
            case OpIsNull:
                switch (op.param) {
                    case 0:
                        s[k] = Series{dftu_series_valid_mask(A())};
                        break;
                    case 1:
                        s[k] = Series{dftu_series_null_mask(A())};
                        break;
                    case 2:
                        s[k] = Series{dftu_series_na_mask(A())};
                        break;
                    default:
                        s[k] = Series{dftu_series_notna_mask(A())};
                        break;
                }
                break;
            case OpConst:
                s[k] = const_column(static_cast<TypeId>(op.param), op.scalar,
                                    len, error);
                break;
            case OpSelect:
                s[k] = Series{dftu_series_where(
                    s[static_cast<std::size_t>(op.c)].handle(), A(), B())};
                break;
            case OpConstNull:
                s[k] = op.a >= 0
                           ? null_column_like(SA(), len)
                           : Series::nulls(static_cast<TypeId>(op.param), len);
                break;
            case OpToI64:
                s[k] = to_i64_kernel(SA());
                break;
            case OpArith:
                s[k] = arith_kernel(SA(), SB(), op.param);
                break;
            case OpNeg:
                s[k] = neg_kernel(SA());
                break;
            case OpCmpExpr:
                s[k] = cmp_expr_kernel(SA(), SB(), op.param);
                break;
            case OpExtreme:
                s[k] = extreme_kernel(SA(), SB(), op.param != 0);
                break;
            case OpConcat:
                s[k] = Series{dftu_series_str_cat(A(), B())};
                break;
            case OpRound:
                s[k] = round_kernel(SA(), op.scalar.value.i);
                break;
            case OpLog:
                s[k] = log_kernel(SA());
                break;
            case OpPow:
                s[k] = pow_kernel(SA(), SB());
                break;
            case OpStrSubstr:
                s[k] =
                    substr_kernel(SA(), op.scalar.value.i, op.scalar2.value.i);
                break;
            case OpStrPredCol:
                s[k] = str_pred_col_kernel(SA(), SB(), op.param);
                break;
            case OpStrReplaceCol:
                s[k] = str_replace_col_kernel(
                    SA(), SB(), s[static_cast<std::size_t>(op.c)]);
                break;
            case OpStrSubstrCol:
                s[k] = substr_col_kernel(
                    SA(), SB(),
                    op.c >= 0 ? &s[static_cast<std::size_t>(op.c)] : nullptr);
                break;
            case OpRoundCol:
                s[k] = round_col_kernel(SA(), SB());
                break;
            case OpStrExtractCol:
                s[k] = extract_col_kernel(SA(), SB(), *op.pattern);
                break;
            case OpDatePart:
                s[k] = date_part_kernel(SA(), op.param, op.scalar.value.i);
                break;
            case OpFormatTime:
                s[k] = format_time_kernel(SA(), op.text, op.scalar.value.i);
                break;
            case OpStrPattern:
                s[k] = str_pattern(SA(), *op.pattern);
                break;
            case OpStrExtract:
                s[k] =
                    extract_kernel(SA(), *op.pattern,
                                   static_cast<std::size_t>(op.scalar.value.i));
                break;
            case OpStrRegexReplace:
                s[k] = str_regex_replace(SA(), *op.pattern, *op.subst);
                break;
            case OpConvert:
                s[k] = convert_kernel(SA(), op.param);
                break;
            case OpListLen:
                s[k] = Series{dftu_series_list_len(A())};
                break;
            case OpListGet:
                s[k] = Series{dftu_series_list_get(A(), op.scalar.value.i)};
                break;
            case OpListSum:
                s[k] = list_sum_kernel(SA());
                break;
            case OpListContains:
                s[k] = list_contains_kernel(SA(), op.scalar);
                break;
            case OpStrFn:
                s[k] = str_fn_eval(op, SA(), op.b >= 0 ? &SB() : nullptr, len,
                                   error);
                break;
            default:
                return {};
        }
        if (!s[k].handle()) return {};
    }
    dstd::Vector<Series> outs;
    outs.reserve(finals.size());
    for (int f : finals) outs.push_back(s[static_cast<std::size_t>(f)].share());
    return outs;
}

// eval_chunk returns no columns when a kernel does not take its input type;
// reported here, on the calling thread, since the parallel workers cannot
// return an error.
dstd::Result<void> require_evaluated(dstd::Span<const Series> outs,
                                     EvalError& error) {
    if (outs.empty()) {
        dstd::String message;
        dstd::Condition condition;
        bool failed;
        {
            std::lock_guard<std::mutex> lock(error.mutex);
            message.swap(error.message);
            condition = error.condition;
            failed = error.failed;
        }
        if (failed) return dstd::Unexpected(dstd::Error(condition, message));
        return common::make_error(
            common::ErrorCode::InvalidArgument,
            "expr: an operation does not take its input column type");
    }
    return {};
}

dstd::Vector<DataType> types_of(dstd::Span<const Series* const> inputs) {
    dstd::Vector<DataType> out;
    out.reserve(inputs.size());
    for (const Series* s : inputs) out.push_back(s->data_type());
    return out;
}

// The roots compiled into one program, so hash-consing (CSE) spans all of
// them. The ops borrow from the roots' nodes and from the compiler's UDF
// bindings, so both live here, and a Program never moves.
struct Program {
    Program(dstd::Span<const Expr> r, dstd::Span<const Series* const> inputs)
        : roots(r.begin(), r.end()),
          input_types(types_of(inputs)),
          c(input_types) {}
    Program(const Program&) = delete;
    Program& operator=(const Program&) = delete;

    dstd::Vector<Expr> roots;
    dstd::Vector<DataType> input_types;
    Compiler c;
    dstd::Vector<Series> flat;  // the inputs the program loads, shared
    dstd::Vector<int> finals;   // the slot of each root
    dstd::Vector<TypeId> final_types;
};

dstd::Result<dstd::UniquePtr<Program>> compile_program(
    dstd::Span<const Expr> roots, dstd::Span<const Series* const> inputs) {
    auto p = dstd::make_unique<Program>(roots, inputs);
    p->finals.reserve(roots.size());
    p->final_types.reserve(roots.size());
    for (const Expr& root : p->roots) {
        if (!root.valid())
            return common::make_error(common::ErrorCode::InvalidArgument,
                                      "expr: null expression");
        const Val v = p->c.column(p->c.compile(root.node().get()));
        p->finals.push_back(v.slot);
        p->final_types.push_back(v.type);
        if (p->c.failed())
            return common::make_error(common::ErrorCode::InvalidArgument,
                                      p->c.error());
    }
    p->flat.resize(inputs.size());
    for (const SlotOp& op : p->c.program)
        if (op.opcode == OpLoad) {
            const auto i = static_cast<std::size_t>(op.param);
            if (!p->flat[i].valid()) p->flat[i] = inputs[i]->share();
        }
    return p;
}

constexpr std::int64_t GRAIN = 1 << 16;

// Windows that evaluate under a cap at once, and whether one runs alone.
std::atomic<std::int64_t> ADMITTED_IN_FLIGHT{0};
std::atomic<bool> ADMITTED_ALONE{false};
// Set while this thread evaluates an admitted window, so a group a UDF runs
// inside it skips the gate and cannot wait on its own window.
thread_local bool ADMITTED_HERE = false;
// How long a gate wait lasts before the window goes on anyway: work a UDF
// hands to another thread (a submit, a Python lane) can wait on a window
// that waits for it, and reservations still guard every allocation.
constexpr std::uint64_t GATE_WAIT_NS = std::uint64_t{5} * 1000 * 1000 * 1000;

// Polls `ready` until it holds or the gate wait ends; false when it ended.
template <class Ready>
bool gate_wait(Ready ready) {
    if (ready()) return true;
    const std::uint64_t end = dstd::steady_now_ns() + GATE_WAIT_NS;
    while (!ready()) {
        if (dstd::steady_now_ns() > end) return false;
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
    return true;
}

// A window refused while other windows hold room waits until they finish,
// then runs once alone, so a refusal does not depend on thread timing. With
// `retry` false it comes back at once, for a caller that tries again itself.
// The enter and the take of the alone flag each write one atomic and read the
// other, which needs sequential order.
template <class Run>
dstd::Result<dstd::Vector<Series>> run_admitted(Run run, bool retry = true) {
    if (ADMITTED_HERE) return run();
    ADMITTED_HERE = true;
    for (;;) {
        const bool clear = gate_wait(
            [] { return !ADMITTED_ALONE.load(std::memory_order_acquire); });
        ADMITTED_IN_FLIGHT.fetch_add(1, std::memory_order_seq_cst);
        if (!clear || !ADMITTED_ALONE.load(std::memory_order_seq_cst)) break;
        ADMITTED_IN_FLIGHT.fetch_sub(1, std::memory_order_seq_cst);
    }
    dstd::Result<dstd::Vector<Series>> outs = run();
    ADMITTED_IN_FLIGHT.fetch_sub(1, std::memory_order_seq_cst);
    if (retry && !outs &&
        outs.error().condition() == dstd::Condition::OutOfMemory &&
        gate_wait([] {
            bool idle = false;
            return ADMITTED_ALONE.compare_exchange_strong(
                idle, true, std::memory_order_seq_cst);
        })) {
        gate_wait([] {
            return ADMITTED_IN_FLIGHT.load(std::memory_order_seq_cst) == 0;
        });
        outs = run();
        ADMITTED_ALONE.store(false, std::memory_order_release);
    }
    ADMITTED_HERE = false;
    return outs;
}

}  // namespace

dstd::Result<dstd::Vector<Series>> eval_many(
    dstd::Span<const Expr> roots, dstd::Span<const Series* const> inputs) {
    if (roots.empty())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: needs at least one expression");
    if (inputs.empty())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: needs at least one input column");

    // Bare column references share the input; the evaluator would slice and
    // concat a copy.
    bool all_cols = true;
    for (const Expr& root : roots) {
        const std::int32_t i = root.valid() ? expr_col_index(root) : -1;
        all_cols &= i >= 0 && static_cast<std::size_t>(i) < inputs.size();
    }
    if (all_cols) {
        dstd::Vector<Series> outs;
        outs.reserve(roots.size());
        for (const Expr& root : roots) {
            const Series& in =
                *inputs[static_cast<std::size_t>(expr_col_index(root))];
            outs.push_back(in.encoding() == Encoding::Flat ? in.share()
                                                           : in.materialize());
        }
        return outs;
    }

    dstd::Result<dstd::UniquePtr<Program>> compiled =
        compile_program(roots, inputs);
    if (!compiled) return compiled.error();
    const Program& prog = **compiled;
    const dstd::Span<const SlotOp> program(prog.c.program);
    const dstd::Span<const Series> flat(prog.flat);
    const dstd::Span<const int> finals(prog.finals);
    // Inputs are read in place; each chunk's OP_LOAD slices its rows as a
    // view of the input (a window that spans chunks of a CHUNKED input is
    // joined there, in parallel).
    dstd::Vector<bool> used(inputs.size(), false);
    for (std::size_t i = 0; i < inputs.size(); ++i) used[i] = flat[i].valid();
    EvalError error;

    // Under a hard cap each window reserves its temporaries before it makes
    // them: a window runs on each thread, so together they can pass the cap.
    // A column of all the rows is asked first too.
    const bool capped = memory::explicit_hard_cap() != 0;
    const auto column_room =
        [&](std::size_t bytes) -> dstd::Result<memory::Reservation> {
        if (!capped) return memory::Reservation{};
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(bytes);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"expr: no memory for {} bytes of a "
                                         "column">(dstd::Condition::OutOfMemory,
                                                   bytes));
        return room;
    };
    // No columns and no error: out of room, and `last_try` is false.
    const auto eval_window = [&](std::int64_t lo, std::int64_t len,
                                 bool last_try) {
        if (!capped) return eval_chunk(program, flat, finals, lo, len, error);
        dstd::Result<dstd::Vector<Series>> outs = run_admitted(
            [&]() -> dstd::Result<dstd::Vector<Series>> {
                EvalError own;
                dstd::Vector<Series> made =
                    eval_chunk(program, flat, finals, lo, len, own, true);
                if (auto ok = require_evaluated(made, own); !ok)
                    return ok.error();
                return made;
            },
            last_try);
        if (outs) return std::move(*outs);
        if (last_try ||
            outs.error().condition() != dstd::Condition::OutOfMemory)
            error.set(dstd::String(outs.error().message()),
                      outs.error().condition());
        return dstd::Vector<Series>{};
    };

    const std::int64_t n = inputs.front()->length();
    // Window starts: a CHUNKED input's own chunks when every chunked input
    // shares them (each window reads its chunk in place and the results stay
    // chunks), otherwise GRAIN-row windows.
    dstd::Vector<std::int64_t> bounds;
    for (std::size_t i = 0; i < inputs.size(); ++i) {
        if (!used[i] || !inputs[i]->handle()->is_chunked()) continue;
        const dftu_series& h = *inputs[i]->handle();
        const auto* starts =
            reinterpret_cast<const std::int64_t*>(h.data.data());
        dstd::Vector<std::int64_t> own(starts, starts + h.nested.size() + 1);
        if (bounds.empty()) {
            bounds = std::move(own);
        } else if (bounds != own) {
            bounds.clear();
            break;
        }
    }
    const bool by_chunk = !bounds.empty();
    if (!by_chunk) {
        if (n <= GRAIN) {
            dstd::Vector<Series> outs = eval_window(0, n, true);
            if (auto ok = require_evaluated(outs, error); !ok)
                return ok.error();
            return outs;
        }
        for (std::int64_t lo = 0; lo < n; lo += GRAIN) bounds.push_back(lo);
        bounds.push_back(n);
    }

    const auto windows = static_cast<std::int64_t>(bounds.size() - 1);
    dstd::Vector<dstd::Vector<Series>> parts(static_cast<std::size_t>(windows));
    // Window 0 runs first: a fixed-width output of it gets one column of all
    // the rows, and each window copies its part in and drops it at once. The
    // parts then never all live together, so their pages are reused, not
    // purged and faulted back on the next call.
    parts[0] = eval_window(0, bounds[1], true);
    if (auto ok = require_evaluated(parts[0], error); !ok) return ok.error();
    const std::size_t nout = finals.size();
    dstd::Vector<Series> whole(nout);
    dstd::Vector<std::size_t> width(nout, 0);
    if (!by_chunk)
        for (std::size_t j = 0; j < nout; ++j) {
            const Series& p = parts[0][j];
            const dstd::Optional<std::size_t> w = byte_width(p.data_type());
            if (!w || *w == 0 || p.type() == TypeId::Bool ||
                p.encoding() != Encoding::Flat || !p.handle()->nested.empty() ||
                p.length() != bounds[1])
                continue;
            const auto room = column_room(static_cast<std::size_t>(n) * *w +
                                          static_cast<std::size_t>(n + 7) / 8);
            if (!room) return room.error();
            auto* h = new dftu_series();
            h->type = p.type();
            h->params = p.handle()->params;
            h->length = n;
            h->data = new_buffer(static_cast<std::size_t>(n) * *w);
            h->validity = new_buffer(static_cast<std::size_t>((n + 7) / 8));
            whole[j] = Series{h};
            width[j] = *w;
        }
    dstd::Vector<std::atomic<std::int64_t>> nulls(nout);
    dstd::Vector<std::atomic<bool>> mixed(nout);
    for (std::size_t j = 0; j < nout; ++j) {
        nulls[j].store(0, std::memory_order_relaxed);
        mixed[j].store(false, std::memory_order_relaxed);
    }
    // Copies part `j` of window `k` into its rows of the whole column; a part
    // of another shape stays for the join below.
    auto place = [&](std::int64_t k, std::size_t j) {
        Series& p = parts[static_cast<std::size_t>(k)][j];
        dftu_series* h = whole[j].handle();
        if (!h) return;
        const std::int64_t lo = bounds[static_cast<std::size_t>(k)];
        const std::int64_t len = bounds[static_cast<std::size_t>(k) + 1] - lo;
        if (p.type() != h->type || p.encoding() != Encoding::Flat ||
            p.handle()->fixed_size() != h->fixed_size() || p.length() != len ||
            (len > 0 && !p.handle()->data.block())) {
            mixed[j].store(true, std::memory_order_relaxed);
            return;
        }
        std::memcpy(writable(h->data) + static_cast<std::size_t>(lo) * width[j],
                    p.handle()->data.data(),
                    static_cast<std::size_t>(len) * width[j]);
        // Window starts are multiples of GRAIN, so of 8: whole bytes.
        std::uint8_t* bits = writable(h->validity) + lo / 8;
        const std::int64_t missing = p.null_count();
        if (missing == 0) {
            std::memset(bits, 0xFF, static_cast<std::size_t>((len + 7) / 8));
        } else {
            std::memset(bits, 0, static_cast<std::size_t>((len + 7) / 8));
            for (std::int64_t i = 0; i < len; ++i)
                if (!p.is_null(i))
                    bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
            nulls[j].fetch_add(missing, std::memory_order_relaxed);
        }
        p = Series{};
    };
    for (std::size_t j = 0; j < nout; ++j) place(0, j);
    // One task per window: without a parallel backend parallel_for runs the
    // whole range as one call, which must still fill every window.
    const coro::CancelView cancel = udf_cancel();
    std::atomic<bool> failed{false};
    parallel_for(windows - 1, 1, [&](std::int64_t b, std::int64_t e) {
        const UdfCancelScope cancel_scope(cancel);
        for (std::int64_t k = b + 1; k < e + 1; ++k) {
            const std::int64_t lo = bounds[static_cast<std::size_t>(k)];
            const std::int64_t hi = bounds[static_cast<std::size_t>(k) + 1];
            parts[static_cast<std::size_t>(k)] =
                eval_window(lo, hi - lo, false);
            if (parts[static_cast<std::size_t>(k)].size() != nout) {
                failed.store(true, std::memory_order_relaxed);
                continue;
            }
            for (std::size_t j = 0; j < nout; ++j) place(k, j);
        }
    });
    if (failed.load(std::memory_order_relaxed))
        for (std::int64_t k = 1; k < windows; ++k) {
            dstd::Vector<Series>& part = parts[static_cast<std::size_t>(k)];
            if (part.size() == nout) continue;
            // A window refused while others held room runs again here, one at
            // a time, so a refusal does not depend on the thread count.
            if (capped && !error.failed) {
                const std::int64_t lo = bounds[static_cast<std::size_t>(k)];
                part = eval_window(
                    lo, bounds[static_cast<std::size_t>(k) + 1] - lo, true);
            }
            if (auto ok = require_evaluated(part, error); !ok)
                return ok.error();
            for (std::size_t j = 0; j < nout; ++j) place(k, j);
        }
    dstd::Vector<Series> outs;
    outs.reserve(nout);
    for (std::size_t j = 0; j < nout; ++j) {
        if (dftu_series* h = whole[j].handle()) {
            if (!mixed[j].load(std::memory_order_relaxed)) {
                h->null_count = nulls[j].load(std::memory_order_relaxed);
                if (h->null_count == 0) h->validity = BufferView{};
                outs.push_back(std::move(whole[j]));
                continue;
            }
            // A part of another shape: the copied windows rejoin as slices
            // of the whole column.
            h->null_count = nulls[j].load(std::memory_order_relaxed);
            for (std::int64_t k = 0; k < windows; ++k) {
                Series& p = parts[static_cast<std::size_t>(k)][j];
                if (!p.valid()) {
                    const std::int64_t lo = bounds[static_cast<std::size_t>(k)];
                    p = whole[j].slice(
                        lo, bounds[static_cast<std::size_t>(k) + 1] - lo);
                }
            }
        }
        if (by_chunk) {
            dstd::Vector<Series> pieces;
            pieces.reserve(parts.size());
            for (const dstd::Vector<Series>& part : parts)
                pieces.push_back(part[j].share());
            dstd::Result<Series> chunked = chunked_column(std::move(pieces));
            if (!chunked) return chunked.error();
            outs.push_back(std::move(*chunked));
            continue;
        }
        dstd::Vector<const Series*> ptrs;
        ptrs.reserve(parts.size());
        bool all_flat = true;
        std::size_t bytes = 0;
        for (const dstd::Vector<Series>& part : parts) {
            ptrs.push_back(&part[j]);
            all_flat &= part[j].encoding() == Encoding::Flat;
            if (capped) bytes += rows_bytes(part[j], 0, part[j].length());
        }
        const auto room = column_room(bytes);
        if (!room) return room.error();
        // Fresh flat parts join by a copy of their bytes; views would be
        // built row by row on one thread.
        dstd::Result<Series> joined =
            all_flat ? concat_flat_columns(ptrs) : concat_columns(ptrs);
        if (!joined) return joined.error();
        outs.push_back(std::move(*joined));
    }
    return outs;
}

struct ExprWindows::Impl {
    dstd::UniquePtr<Program> program;
    coro::CancelView cancel;
};

ExprWindows::ExprWindows(dstd::UniquePtr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}
ExprWindows::ExprWindows(ExprWindows&&) noexcept = default;
ExprWindows& ExprWindows::operator=(ExprWindows&&) noexcept = default;
ExprWindows::~ExprWindows() = default;

dstd::Result<ExprWindows> ExprWindows::compile(
    dstd::Span<const Expr> roots, dstd::Span<const Series* const> inputs) {
    if (roots.empty())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: needs at least one expression");
    if (inputs.empty())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: needs at least one input column");
    dstd::Result<dstd::UniquePtr<Program>> compiled =
        compile_program(roots, inputs);
    if (!compiled) return compiled.error();
    auto impl = dstd::make_unique<Impl>();
    impl->program = std::move(*compiled);
    impl->cancel = udf_cancel();
    return ExprWindows(std::move(impl));
}

dstd::Span<const TypeId> ExprWindows::types() const {
    return impl_->program->final_types;
}

dstd::Result<dstd::Vector<Series>> ExprWindows::eval(std::int64_t offset,
                                                     std::int64_t len) const {
    const UdfCancelScope cancel_scope(impl_->cancel);
    const Program& p = *impl_->program;
    EvalError error;
    dstd::Vector<Series> outs =
        eval_chunk(p.c.program, p.flat, p.finals, offset, len, error);
    if (dstd::Result<void> ok = require_evaluated(outs, error); !ok)
        return ok.error();
    return outs;
}

dstd::Result<dstd::Vector<Series>> ExprWindows::eval_admitted(
    std::int64_t offset, std::int64_t len, bool retry) const {
    if (memory::explicit_hard_cap() == 0 || len <= 0) return eval(offset, len);
    return run_admitted([&] { return eval_room(offset, len); }, retry);
}

dstd::Result<dstd::Vector<Series>> ExprWindows::eval_room(
    std::int64_t offset, std::int64_t len) const {
    const Program& p = *impl_->program;
    dstd::Vector<Series> outs;
    {
        const UdfCancelScope cancel_scope(impl_->cancel);
        EvalError error;
        outs =
            eval_chunk(p.c.program, p.flat, p.finals, offset, len, error, true);
        if (dstd::Result<void> ok = require_evaluated(outs, error); !ok)
            return ok.error();
    }
    // A result that is not flat (a dictionary a kernel mapped, a selection)
    // becomes flat here, admitted, so no caller expands it on its own.
    for (Series& out : outs) {
        if (out.encoding() == Encoding::Flat) continue;
        const std::size_t need = read_bytes(&out, out.length());
        memory::Reservation room =
            memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"expr: no memory for {} bytes of a "
                                         "row window">(
                    dstd::Condition::OutOfMemory, need));
        out = out.materialize();
    }
    return outs;
}

dstd::Result<Series> eval(const Expr& root,
                          dstd::Span<const Series* const> inputs) {
    if (!root.valid())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: null expression");
    dstd::Result<dstd::Vector<Series>> outs =
        eval_many(dstd::Span<const Expr>(&root, 1), inputs);
    if (!outs) return outs.error();
    return std::move(outs->front());
}

dstd::Result<DataType> infer_type(const Expr& root,
                                  dstd::Span<const DataType> input_types) {
    if (!root.valid())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  "expr: null expression");
    Compiler c(input_types);
    DataType type = c.column(c.compile(root.node().get())).full;
    if (c.failed())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  c.error());
    return type;
}

}  // namespace dftracer::utils::dataframe

// ---- C ABI ----------------------------------------------------------------

struct dftu_expr : dftracer::utils::dstd::HeapObject {
    dftracer::utils::dataframe::Expr e;
};

namespace dftracer::utils::dataframe {
const Expr& expr_handle_unwrap(const dftu_expr* h) { return h->e; }
dftu_expr* expr_handle_wrap(Expr e) { return new dftu_expr{{}, std::move(e)}; }
}  // namespace dftracer::utils::dataframe

namespace {
dftu_expr* wrap(dataframe::Expr e) { return new dftu_expr{{}, std::move(e)}; }
const dataframe::Expr& unwrap(const dftu_expr* e) { return e->e; }
}  // namespace

dftu_expr* dftu_expr_col(std::int32_t index) {
    return wrap(dataframe::expr_col(index));
}
dftu_expr* dftu_expr_lit_i64(std::int64_t value) {
    return wrap(dataframe::expr_lit(static_cast<std::int64_t>(value)));
}
dftu_expr* dftu_expr_lit_f64(double value) {
    return wrap(dataframe::expr_lit(value));
}
dftu_expr* dftu_expr_binary(std::int32_t op, const dftu_expr* a,
                            const dftu_expr* b) {
    return wrap(dataframe::expr_binary(static_cast<dataframe::BinaryOp>(op),
                                       unwrap(a), unwrap(b)));
}
dftu_expr* dftu_expr_prim(std::int32_t prim, const dftu_expr* a) {
    return wrap(
        dataframe::expr_prim(static_cast<dataframe::PrimOp>(prim), unwrap(a)));
}
dftu_expr* dftu_expr_unary(std::int32_t op, const dftu_expr* a) {
    return wrap(
        dataframe::expr_unary(static_cast<dataframe::UnaryOp>(op), unwrap(a)));
}
dftu_expr* dftu_expr_clip(const dftu_expr* a, dftu_scalar lo, dftu_scalar hi) {
    return wrap(dataframe::expr_clip(unwrap(a), lo, hi));
}
std::int32_t dftu_expr_col_index(const dftu_expr* e) {
    return e ? dataframe::expr_col_index(unwrap(e)) : -1;
}
std::int32_t dftu_expr_as_col_cmp(const dftu_expr* e, std::int32_t* col,
                                  std::int32_t* cmp, dftu_scalar* rhs) {
    if (!e || !col || !cmp || !rhs) return 0;
    std::int32_t c = -1;
    dataframe::CmpOp op{};
    dataframe::Scalar r;
    if (!dataframe::expr_as_col_cmp(unwrap(e), &c, &op, &r)) return 0;
    *col = c;
    *cmp = static_cast<std::int32_t>(op);
    *rhs = r;
    return 1;
}
std::int32_t dftu_expr_as_logical(const dftu_expr* e, std::int32_t* op,
                                  dftu_expr** a, dftu_expr** b) {
    if (!e || !op || !a || !b) return 0;
    dataframe::LogicalOp lop{};
    dataframe::Expr lhs, rhs;
    if (!dataframe::expr_as_logical(unwrap(e), &lop, &lhs, &rhs)) return 0;
    *op = static_cast<std::int32_t>(lop);
    *a = wrap(std::move(lhs));
    *b = wrap(std::move(rhs));
    return 1;
}
std::int32_t dftu_expr_as_not(const dftu_expr* e, dftu_expr** a) {
    if (!e || !a) return 0;
    dataframe::Expr inner;
    if (!dataframe::expr_as_not(unwrap(e), &inner)) return 0;
    *a = wrap(std::move(inner));
    return 1;
}
std::int32_t dftu_expr_as_col_str_pred(const dftu_expr* e, std::int32_t* col,
                                       std::int32_t* op, const char** pattern,
                                       std::int32_t* pattern_size) {
    if (!e || !col || !op || !pattern || !pattern_size) return 0;
    std::int32_t c = -1;
    dataframe::StrPredOp sop{};
    dftracer::utils::dstd::StringView pat;
    if (!dataframe::expr_as_col_str_pred(unwrap(e), &c, &sop, &pat)) return 0;
    *col = c;
    *op = static_cast<std::int32_t>(sop);
    *pattern = pat.data();
    *pattern_size = static_cast<std::int32_t>(pat.size());
    return 1;
}
std::int32_t dftu_expr_as_col_is_in(const dftu_expr* e, std::int32_t* col,
                                    dftu_series** values) {
    if (!e || !col || !values) return 0;
    std::int32_t c = -1;
    dataframe::Series v;
    if (!dataframe::expr_as_col_is_in(unwrap(e), &c, &v)) return 0;
    *col = c;
    *values = v.release();
    return 1;
}
dftu_expr* dftu_expr_cmp(std::int32_t cmp, const dftu_expr* a,
                         dftu_scalar rhs) {
    return wrap(dataframe::expr_cmp(static_cast<dataframe::CmpOp>(cmp),
                                    unwrap(a), rhs));
}
dftu_expr* dftu_expr_logical(std::int32_t op, const dftu_expr* a,
                             const dftu_expr* b) {
    return wrap(dataframe::expr_logical(static_cast<dataframe::LogicalOp>(op),
                                        unwrap(a), unwrap(b)));
}
dftu_expr* dftu_expr_not(const dftu_expr* a) {
    return wrap(dataframe::expr_not(unwrap(a)));
}
dftu_expr* dftu_expr_cast(std::int32_t type, const dftu_expr* a) {
    return wrap(
        dataframe::expr_cast(static_cast<dataframe::TypeId>(type), unwrap(a)));
}
dftu_expr* dftu_expr_lower(const dftu_expr* a) {
    return wrap(dataframe::expr_lower(unwrap(a)));
}
dftu_expr* dftu_expr_str_pred(std::int32_t op, const dftu_expr* a,
                              const char* pattern, std::int32_t pattern_size) {
    if (!a || (pattern_size > 0 && !pattern)) return nullptr;
    return wrap(dataframe::expr_str_pred(
        static_cast<dataframe::StrPredOp>(op), unwrap(a),
        dftracer::utils::dstd::StringView(
            pattern ? pattern : "", static_cast<std::size_t>(pattern_size))));
}
dftu_expr* dftu_expr_str_pred_col(std::int32_t op, const dftu_expr* a,
                                  const dftu_expr* needle) {
    if (!a || !needle) return nullptr;
    if (op != static_cast<std::int32_t>(dataframe::StrPredOp::Contains) &&
        op != static_cast<std::int32_t>(dataframe::StrPredOp::StartsWith) &&
        op != static_cast<std::int32_t>(dataframe::StrPredOp::EndsWith))
        return nullptr;
    auto e = dataframe::expr_str_pred_col(static_cast<dataframe::StrPredOp>(op),
                                          unwrap(a), unwrap(needle));
    return e ? wrap(std::move(*e)) : nullptr;
}
dftu_expr* dftu_expr_str_replace_col(const dftu_expr* a, const dftu_expr* from,
                                     const dftu_expr* to) {
    if (!a || !from || !to) return nullptr;
    return wrap(
        dataframe::expr_str_replace_col(unwrap(a), unwrap(from), unwrap(to)));
}
dftu_expr* dftu_expr_str_substr_col(const dftu_expr* a, const dftu_expr* start,
                                    const dftu_expr* len) {
    if (!a || !start) return nullptr;
    const dataframe::Expr l = len ? unwrap(len) : dataframe::Expr{};
    return wrap(dataframe::expr_str_substr_col(unwrap(a), unwrap(start),
                                               len ? &l : nullptr));
}
dftu_expr* dftu_expr_round_col(const dftu_expr* a, const dftu_expr* digits) {
    if (!a || !digits) return nullptr;
    return wrap(dataframe::expr_round_col(unwrap(a), unwrap(digits)));
}
dftu_expr* dftu_expr_str_map(std::int32_t op, const dftu_expr* a) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_str_map(static_cast<dataframe::StrMapOp>(op),
                                        unwrap(a)));
}
dftu_expr* dftu_expr_str_fn(std::int32_t fn, const dftu_expr* a,
                            const dftu_expr* b, const char* text,
                            std::int32_t text_size, const char* text2,
                            std::int32_t text2_size, std::int64_t i0,
                            std::int64_t i1) {
    if (!a || fn < 0 || fn > DFTU_STR_FN_WRAP || (text_size > 0 && !text) ||
        (text2_size > 0 && !text2))
        return nullptr;
    const dataframe::Expr other = b ? unwrap(b) : dataframe::Expr{};
    return wrap(dataframe::expr_str_fn(
        static_cast<dataframe::StrFn>(fn), unwrap(a), b ? &other : nullptr,
        dftracer::utils::dstd::StringView(text ? text : "",
                                          static_cast<std::size_t>(text_size)),
        dftracer::utils::dstd::StringView(text2 ? text2 : "",
                                          static_cast<std::size_t>(text2_size)),
        i0, i1));
}
dftu_expr* dftu_expr_str_len(const dftu_expr* a, std::int32_t chars) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_str_size(unwrap(a), chars != 0));
}
dftu_expr* dftu_expr_str_find(const dftu_expr* a, const char* needle,
                              std::int32_t needle_size) {
    if (!a || (needle_size > 0 && !needle)) return nullptr;
    return wrap(dataframe::expr_str_find(
        unwrap(a),
        dftracer::utils::dstd::StringView(
            needle ? needle : "", static_cast<std::size_t>(needle_size))));
}
dftu_expr* dftu_expr_str_replace(const dftu_expr* a, const char* from,
                                 std::int32_t from_size, const char* to,
                                 std::int32_t to_size, std::int32_t all) {
    if (!a || (from_size > 0 && !from) || (to_size > 0 && !to)) return nullptr;
    return wrap(dataframe::expr_str_replace(
        unwrap(a),
        dftracer::utils::dstd::StringView(from ? from : "",
                                          static_cast<std::size_t>(from_size)),
        dftracer::utils::dstd::StringView(to ? to : "",
                                          static_cast<std::size_t>(to_size)),
        all != 0));
}
dftu_expr* dftu_expr_date_part(const dftu_expr* a, std::int32_t part,
                               std::int64_t ns_per_unit) {
    if (!a || !dftracer::utils::common::is_date_part_code(part) ||
        ns_per_unit <= 0)
        return nullptr;
    auto e = dataframe::expr_date_part(unwrap(a), part, ns_per_unit);
    return e ? wrap(std::move(*e)) : nullptr;
}
dftu_expr* dftu_expr_format_time(const dftu_expr* a, const char* fmt,
                                 std::int32_t fmt_size,
                                 std::int64_t ns_per_unit) {
    if (!a || fmt_size < 0 || (fmt_size > 0 && !fmt) || ns_per_unit <= 0)
        return nullptr;
    const dftracer::utils::dstd::StringView f(
        fmt ? fmt : "", static_cast<std::size_t>(fmt_size));
    if (!dftracer::utils::common::invalid_time_format(f).empty())
        return nullptr;
    auto e = dataframe::expr_format_time(unwrap(a), f, ns_per_unit);
    return e ? wrap(std::move(*e)) : nullptr;
}
dftu_expr* dftu_expr_str_slice(const dftu_expr* a, std::int64_t start,
                               std::int64_t len) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_str_slice(unwrap(a), start, len));
}
dftu_expr* dftu_expr_is_in(const dftu_expr* a, const dftu_series* values) {
    if (!a || !values) return nullptr;
    return wrap(dataframe::expr_is_in(
        unwrap(a), dataframe::Series{dftu_series_share(values)}));
}
dftu_expr* dftu_expr_select(const dftu_expr* cond, const dftu_expr* a,
                            const dftu_expr* b) {
    if (!cond || !a || !b) return nullptr;
    return wrap(dataframe::expr_select(unwrap(cond), unwrap(a), unwrap(b)));
}
dftu_expr* dftu_expr_is_na(const dftu_expr* a, std::int32_t na) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_is_na(unwrap(a), na != 0));
}

dftu_expr* dftu_expr_is_null(const dftu_expr* a, std::int32_t null) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_is_null(unwrap(a), null != 0));
}
dftu_expr* dftu_expr_lit_str(const char* value, std::int32_t len) {
    if (len < 0 || (len > 0 && !value)) return nullptr;
    return wrap(dataframe::expr_lit_str(dftracer::utils::dstd::StringView(
        value ? value : "", static_cast<std::size_t>(len))));
}
dftu_expr* dftu_expr_lit_bool(std::int32_t value) {
    return wrap(dataframe::expr_lit_bool(value != 0));
}
dftu_expr* dftu_expr_lit_null(std::int32_t type) {
    return wrap(dataframe::expr_lit_null(static_cast<dataframe::TypeId>(type)));
}
dftu_expr* dftu_expr_arith(std::int32_t op, const dftu_expr* a,
                           const dftu_expr* b) {
    if (!a || !b) return nullptr;
    return wrap(dataframe::expr_arith(static_cast<dataframe::ArithOp>(op),
                                      unwrap(a), unwrap(b)));
}
dftu_expr* dftu_expr_neg(const dftu_expr* a) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_neg(unwrap(a)));
}
dftu_expr* dftu_expr_cmp_expr(std::int32_t cmp, const dftu_expr* a,
                              const dftu_expr* b) {
    if (!a || !b) return nullptr;
    return wrap(dataframe::expr_cmp_expr(static_cast<dataframe::CmpOp>(cmp),
                                         unwrap(a), unwrap(b)));
}
namespace {
bool expr_args(const dftu_expr* const* args, std::int32_t n,
               dftracer::utils::dstd::Vector<dataframe::Expr>& out) {
    if (!args || n <= 0) return false;
    out.reserve(static_cast<std::size_t>(n));
    for (std::int32_t i = 0; i < n; ++i) {
        if (!args[i]) return false;
        out.push_back(unwrap(args[i]));
    }
    return true;
}
}  // namespace
dftu_expr* dftu_expr_coalesce(const dftu_expr* const* args, std::int32_t n) {
    dftracer::utils::dstd::Vector<dataframe::Expr> v;
    if (!expr_args(args, n, v)) return nullptr;
    return wrap(dataframe::expr_coalesce(v));
}
dftu_expr* dftu_expr_extreme(const dftu_expr* const* args, std::int32_t n,
                             std::int32_t least) {
    dftracer::utils::dstd::Vector<dataframe::Expr> v;
    if (!expr_args(args, n, v)) return nullptr;
    return wrap(dataframe::expr_extreme(v, least != 0));
}
dftu_expr* dftu_expr_concat(const dftu_expr* const* args, std::int32_t n) {
    dftracer::utils::dstd::Vector<dataframe::Expr> v;
    if (!expr_args(args, n, v)) return nullptr;
    return wrap(dataframe::expr_concat(v));
}
dftu_expr* dftu_expr_round(const dftu_expr* a, std::int64_t digits) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_round(unwrap(a), digits));
}
dftu_expr* dftu_expr_log(const dftu_expr* a) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_log(unwrap(a)));
}
dftu_expr* dftu_expr_pow(const dftu_expr* a, const dftu_expr* b) {
    if (!a || !b) return nullptr;
    return wrap(dataframe::expr_pow(unwrap(a), unwrap(b)));
}
dftu_expr* dftu_expr_str_substr(const dftu_expr* a, std::int64_t start,
                                std::int64_t len) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_str_substr(unwrap(a), start, len));
}
dftu_expr* dftu_expr_convert(std::int32_t op, const dftu_expr* a) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_convert(static_cast<dataframe::ConvertOp>(op),
                                        unwrap(a)));
}
dftu_expr* dftu_expr_list_len(const dftu_expr* a) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_list_size(unwrap(a)));
}
dftu_expr* dftu_expr_list_get(const dftu_expr* a, std::int64_t index) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_list_get(unwrap(a), index));
}
dftu_expr* dftu_expr_list_sum(const dftu_expr* a) {
    if (!a) return nullptr;
    return wrap(dataframe::expr_list_sum(unwrap(a)));
}
dftu_expr* dftu_expr_list_contains(const dftu_expr* a, dftu_scalar value) {
    if (!a ||
        (value.kind == DFTU_SCALAR_TAG_STR && value.len > 0 && !value.value.s))
        return nullptr;
    return wrap(dataframe::expr_list_contains(unwrap(a), value));
}
void dftu_expr_free(dftu_expr* e) { delete e; }

dftu_series* dftu_expr_eval(const dftu_expr* root,
                            const dftu_series* const* inputs,
                            std::int32_t n_inputs) {
    if (!root) return nullptr;
    const dataframe::BorrowedInputs borrowed(inputs, n_inputs);
    const auto& cols = borrowed.cols;
    dftu_series* out = nullptr;
    if (auto r = dataframe::eval(unwrap(root), cols)) out = r->release();
    return out;
}

std::int32_t dftu_expr_eval_many(const dftu_expr* const* roots,
                                 std::int32_t n_roots,
                                 const dftu_series* const* inputs,
                                 std::int32_t n_inputs, dftu_series** out) {
    if (!roots || n_roots <= 0) return -1;
    dftracer::utils::dstd::Vector<dataframe::Expr> exprs;
    exprs.reserve(static_cast<std::size_t>(n_roots));
    for (std::int32_t i = 0; i < n_roots; ++i) {
        if (!roots[i]) return -1;
        exprs.push_back(unwrap(roots[i]));
    }
    const dataframe::BorrowedInputs borrowed(inputs, n_inputs);
    const auto& cols = borrowed.cols;
    std::int32_t written = -1;
    if (auto res = dataframe::eval_many(exprs, cols)) {
        for (std::size_t i = 0; i < res->size(); ++i)
            out[i] = (*res)[i].release();
        written = static_cast<std::int32_t>(res->size());
    }
    return written;
}
