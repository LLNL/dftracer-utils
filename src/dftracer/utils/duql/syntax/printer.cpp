// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/tuple.h>
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/detail/string_literal.h>
#include <dftracer/utils/duql/syntax/tree.h>
#include <dftracer/utils/duql/term.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <charconv>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace dftracer::utils::duql::syntax {

// The fields equal() compares, for each node that has no operator==.
static auto fields(const Unary& x) { return std::tie(x.op, x.operand); }
static auto fields(const Binary& x) { return std::tie(x.op, x.left, x.right); }
static auto fields(const In& x) {
    return std::tie(x.negated, x.list_param, x.subject, x.list, x.subquery);
}
static auto fields(const Contains& x) {
    return std::tie(x.text, x.negated, x.path, x.any);
}
static auto fields(const Between& x) {
    return std::tie(x.negated, x.subject, x.low, x.high);
}
static auto fields(const Like& x) {
    return std::tie(x.negated, x.icase, x.pattern, x.escape, x.pattern_param,
                    x.subject);
}
static auto fields(const Is& x) {
    return std::tie(x.negated, x.missing, x.subject);
}
static auto fields(const Arrow& x) {
    return std::tie(x.rowset, x.target_key, x.path, x.key);
}
static auto fields(const Arg& x) { return std::tie(x.name, x.value); }
static auto fields(const Call& x) { return std::tie(x.name, x.args); }
static auto fields(const Over& x) { return std::tie(x.rows, x.call, x.width); }
static auto fields(const List& x) { return std::tie(x.items); }
static auto fields(const Tuple& x) { return std::tie(x.items); }
static auto fields(const Subquery& x) { return std::tie(x.pipeline); }
static auto fields(const Index& x) { return std::tie(x.base, x.index); }
static auto fields(const Expr& x) { return std::tie(x.node); }
static auto fields(const Assign& x) { return std::tie(x.name, x.value); }
static auto fields(const Item& x) { return std::tie(x.name, x.value); }
static auto fields(const SortKey& x) {
    return std::tie(x.descending, x.nulls, x.value);
}
static auto fields(const Where& x) { return std::tie(x.condition); }
static auto fields(const Derive& x) { return std::tie(x.fields); }
static auto fields(const Parse& x) { return std::tie(x.column, x.pattern); }
static auto fields(const Select& x) { return std::tie(x.items); }
static auto fields(const Drop& x) { return std::tie(x.paths); }
static auto fields(const Rename& x) { return std::tie(x.pairs); }
static auto fields(const Distinct& x) { return std::tie(x.keys); }
static auto fields(const Group& x) { return std::tie(x.keys, x.aggregates); }
static auto fields(const Agg& x) { return std::tie(x.aggregates); }
static auto fields(const Window& x) {
    return std::tie(x.partition, x.order, x.fields);
}
static auto fields(const Pivot& x) {
    return std::tie(x.key, x.values, x.labels, x.aggregates);
}
static auto fields(const Unpivot& x) {
    return std::tie(x.paths, x.key_name, x.value_name);
}
static auto fields(const Sort& x) { return std::tie(x.keys); }
static auto fields(const Take& x) {
    return std::tie(x.count, x.last, x.by, x.order);
}
static auto fields(const Skip& x) { return std::tie(x.count); }
static auto fields(const Sample& x) {
    return std::tie(x.amount, x.percent, x.seed);
}
static auto fields(const Expand& x) {
    return std::tie(x.path, x.as, x.with_index, x.keep_empty);
}
static auto fields(const Lookup& x) {
    return std::tie(x.rowset, x.kind, x.into, x.side, x.keys);
}
static auto fields(const AsofLookup& x) {
    return std::tie(x.rowset, x.side, x.direction, x.within, x.keys, x.time);
}
static auto fields(const OverlapLookup& x) {
    return std::tie(x.rowset, x.into, x.side, x.keys);
}
static auto fields(const Union& x) { return std::tie(x.other); }
static auto fields(const CallStage& x) { return std::tie(x.call); }
static auto fields(const TimeRange& x) {
    return std::tie(x.overlap, x.low, x.high);
}
static auto fields(const CallTree&) { return std::tie(); }
static auto fields(const Use& x) { return std::tie(x.call); }
static auto fields(const Sink& x) { return std::tie(x.name, x.options); }
static auto fields(const Bucket& x) {
    return std::tie(x.fill, x.fill_mode, x.as, x.width, x.every, x.at, x.low,
                    x.high);
}
static auto fields(const Session& x) {
    return std::tie(x.keys, x.gap, x.max, x.as);
}
static auto fields(const Stage& x) { return std::tie(x.node); }
static auto fields(const From& x) { return std::tie(x.quoted, x.name); }
static auto fields(const Pipeline& x) { return std::tie(x.sources, x.stages); }
static auto fields(const Let& x) { return std::tie(x.name, x.pipeline); }
static auto fields(const Def& x) { return std::tie(x.name, x.params, x.body); }
static auto fields(const RowSet& x) { return std::tie(x.name, x.pipeline); }
static auto fields(const SourceDecl& x) {
    return std::tie(x.name, x.rowsets, x.defs);
}
static auto fields(const Program& x) {
    return std::tie(x.explain, x.decls, x.pipeline);
}

template <class T>
static bool eq(const T& a, const T& b);

template <class T>
static bool eq(const dstd::UniquePtr<T>& a, const dstd::UniquePtr<T>& b) {
    if (!a || !b) return !a && !b;
    return eq(*a, *b);
}

template <class A, class B>
static bool eq(const dstd::Pair<A, B>& a, const dstd::Pair<A, B>& b) {
    return eq(a.first, b.first) && eq(a.second, b.second);
}

template <class... Ts>
static bool eq(const dstd::Variant<Ts...>& a, const dstd::Variant<Ts...>& b) {
    if (a.index() != b.index()) return false;
    return std::visit(
        [&](const auto& x) {
            return eq(x, std::get<std::decay_t<decltype(x)>>(b));
        },
        a);
}

template <class... Ts>
static bool eq(const dstd::Tuple<Ts...>& a, const dstd::Tuple<Ts...>& b) {
    return [&]<std::size_t... I>(std::index_sequence<I...>) {
        return (eq(std::get<I>(a), std::get<I>(b)) && ...);
    }(std::index_sequence_for<Ts...>{});
}

template <class T>
static bool eq(const T& a, const T& b) {
    if constexpr (requires { fields(a); })
        return eq(fields(a), fields(b));
    else if constexpr (requires {
                           dstd::Span<const typename T::value_type>(a);
                       })
        return std::equal(
            a.begin(), a.end(), b.begin(), b.end(),
            [](const auto& x, const auto& y) { return eq(x, y); });
    else
        return a == b;
}

bool equal(const Program& a, const Program& b) { return eq(a, b); }

namespace {

enum Prec : int {
    Or = 1,
    And,
    Not,
    Cmp,
    Add,
    Mul,
    Neg,
    Coalesce,
    Postfix,
    Primary,
};

constexpr std::array<dstd::StringView, 12> RESERVED = {
    "and",     "or", "not",    "in",   "like", "ilike",
    "between", "is", "escape", "null", "true", "false"};

bool is_ident(dstd::StringView s) {
    if (s.empty()) return false;
    auto head = [](char c) { return dstd::is_ascii_alpha(c) || c == '_'; };
    if (!head(s[0])) return false;
    for (char c : s) {
        if (!head(c) && !dstd::is_ascii_digit(c)) return false;
    }
    return true;
}

bool is_reserved(dstd::StringView s) {
    for (dstd::StringView r : RESERVED) {
        if (r.size() != s.size()) continue;
        bool same = true;
        for (std::size_t i = 0; i < s.size() && same; ++i) {
            same = dstd::to_ascii_lower(s[i]) == r[i];
        }
        if (same) return true;
    }
    return false;
}

void put_string(dstd::String& out, dstd::StringView raw) {
    out += duql::detail::quote_string(raw);
}

bool all_digits(dstd::StringView s) {
    return !s.empty() && std::all_of(s.begin(), s.end(), dstd::is_ascii_digit);
}

void put_key(dstd::String& out, const PathStep& step, bool first) {
    if (!step.quoted && ((is_ident(step.key) && !is_reserved(step.key)) ||
                         (!first && all_digits(step.key)))) {
        out += step.key;
    } else {
        out += '`';
        out += step.key;
        out += '`';
    }
}

void put_steps(dstd::String& out, dstd::Span<const PathStep> steps) {
    bool first = true;
    for (const PathStep& step : steps) {
        if (step.wildcard()) {
            out += ".*";
        } else if (!step.key.empty() || !step.index) {
            if (!first) out += '.';
            put_key(out, step, first);
        }
        if (step.index) {
            out += '[';
            out += dstd::int_text(*step.index);
            out += ']';
        }
        first = false;
    }
}

void put_path(dstd::String& out, const Path& path) {
    if (path.root == PathRoot::Current) out += '.';
    if (path.root == PathRoot::Enclosing) out += "^.";
    put_steps(out, path.steps);
}

dstd::String number(const Literal& lit) {
    if (!lit.number_text.empty()) return lit.number_text;
    if (const auto* i = std::get_if<std::int64_t>(&lit.value)) {
        return dstd::int_text(*i);
    }
    if (const auto* u = std::get_if<std::uint64_t>(&lit.value)) {
        return dstd::int_text(*u);
    }
    dstd::String s = dstd::double_text(std::get<double>(lit.value));
    if (s.find_first_of(".eEn") == dstd::String::npos) s += ".0";
    return s;
}

class Printer {
   public:
    dstd::String out;

    void expr(const Expr& e, int min_prec) {
        dstd::String text;
        std::swap(text, out);
        int prec = node(e.node);
        std::swap(text, out);
        if (prec < min_prec) {
            out += '(';
            out += text;
            out += ')';
        } else {
            out += text;
        }
    }

    void expr(const ExprPtr& e, int min_prec) {
        assert(e);
        if (e) expr(*e, min_prec);
    }

    void exprs(dstd::Span<const ExprPtr> items) {
        dstd::fmt_append_join<", ">(
            out, items,
            [&](dstd::String&, const ExprPtr& item) { expr(item, Or); });
    }

    void inline_pipeline(const Pipeline& p) { pipeline(p, " | "); }

    void pipeline(const Pipeline& p, dstd::StringView sep) {
        bool first = true;
        if (!p.sources.empty()) {
            out += "from ";
            dstd::fmt_append_join<", ">(
                out, p.sources,
                [&](dstd::String&, const auto& s) { source(s); });
            first = false;
        }
        for (const Stage& s : p.stages) {
            if (!first) out += sep;
            stage(s.node);
            first = false;
        }
    }

    void subquery(const PipelinePtr& p) {
        assert(p && !p->sources.empty());
        out += '(';
        if (p) inline_pipeline(*p);
        out += ')';
    }

    void def(const Def& d) {
        out += "def ";
        out += d.name;
        if (!d.params.empty()) {
            out += '(';
            dstd::fmt_append_join<", ">(out, d.params);
            out += ')';
        }
        out += " = ";
        if (const auto* p = std::get_if<PipelinePtr>(&d.body))
            inline_pipeline(**p);
        else
            expr(std::get<ExprPtr>(d.body), Or);
    }

   private:
    void source(const From& f) {
        if (const auto* p = std::get_if<Param>(&f.name)) {
            out += '$';
            out += p->name;
        } else if (f.quoted) {
            put_string(out, std::get<dstd::String>(f.name));
        } else {
            out += std::get<dstd::String>(f.name);
        }
    }

    int node(const ExprNode& n) {
        return std::visit([&](const auto& x) { return print(x); }, n);
    }

    int print(const Literal& lit) {
        const auto& v = lit.value;
        if (std::holds_alternative<Null>(v)) {
            out += "null";
        } else if (const auto* b = std::get_if<bool>(&v)) {
            out += *b ? "true" : "false";
        } else if (const auto* s = std::get_if<dstd::String>(&v)) {
            put_string(out, *s);
        } else {
            dstd::String text = number(lit);
            out += text;
            if (!text.empty() && text[0] == '-') return Neg;
        }
        return Primary;
    }

    int print(const Duration& d) {
        out += d.amount;
        out += d.unit;
        return Primary;
    }

    int print(const Path& p) {
        put_path(out, p);
        return Primary;
    }

    int print(const Param& p) {
        out += '$';
        out += p.name;
        return Primary;
    }

    int print(const Unary& u) {
        if (u.op == UnaryOp::Not) {
            out += "not ";
            expr(u.operand, Cmp);
            return Not;
        }
        out += '-';
        expr(u.operand, Coalesce);
        return Neg;
    }

    int print(const Binary& b) {
        struct Info {
            dstd::StringView text;
            int prec;
            int left;
            int right;
        };
        // One case per BinaryOp: the spelling, its precedence and the
        // precedence each side prints at. No default, so -Wswitch fails here
        // when an operator has no case.
        Info i{"?", Primary, Primary, Primary};
#define DFTRACER_UTILS_BINARY_CASE(name, text, prec, left, right) \
    case BinaryOp::name:                                          \
        i = Info{text, prec, left, right};                        \
        break;
        switch (b.op) {
            DFTRACER_UTILS_BINARY_CASE(Or, "or", Or, Or, And)
            DFTRACER_UTILS_BINARY_CASE(And, "and", And, And, Not)
            DFTRACER_UTILS_BINARY_CASE(Eq, "==", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Ne, "!=", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Lt, "<", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Le, "<=", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Gt, ">", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Ge, ">=", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Regex, "~", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Iregex, "~*", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Nregex, "!~", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Niregex, "!~*", Cmp, Add, Add)
            DFTRACER_UTILS_BINARY_CASE(Add, "+", Add, Add, Mul)
            DFTRACER_UTILS_BINARY_CASE(Sub, "-", Add, Add, Mul)
            DFTRACER_UTILS_BINARY_CASE(Mul, "*", Mul, Mul, Neg)
            DFTRACER_UTILS_BINARY_CASE(Div, "/", Mul, Mul, Neg)
            DFTRACER_UTILS_BINARY_CASE(Idiv, "//", Mul, Mul, Neg)
            DFTRACER_UTILS_BINARY_CASE(Mod, "%", Mul, Mul, Neg)
            DFTRACER_UTILS_BINARY_CASE(Coalesce, "??", Coalesce, Coalesce,
                                       Postfix)
        }
#undef DFTRACER_UTILS_BINARY_CASE
        expr(b.left, i.left);
        out += ' ';
        out += i.text;
        out += ' ';
        expr(b.right, i.right);
        return i.prec;
    }

    int print(const In& in) {
        expr(in.subject, Add);
        out += in.negated ? " not in " : " in ";
        if (!in.list_param.empty()) {
            out += '$';
            out += in.list_param;
        } else if (in.subquery) {
            subquery(in.subquery);
        } else {
            out += '[';
            exprs(in.list);
            out += ']';
        }
        return Cmp;
    }

    int print(const Contains& c) {
        put_string(out, c.text);
        out += c.negated ? " not in " : " in ";
        if (c.any) out += "any(";
        put_path(out, c.path);
        if (c.any) out += ')';
        return Cmp;
    }

    int print(const Between& b) {
        expr(b.subject, Add);
        out += b.negated ? " not between " : " between ";
        expr(b.low, Add);
        out += " and ";
        expr(b.high, Add);
        return Cmp;
    }

    int print(const Like& l) {
        expr(l.subject, Add);
        out += l.negated ? " not " : " ";
        out += l.icase ? "ilike " : "like ";
        if (l.pattern_param.empty()) {
            put_string(out, l.pattern);
        } else {
            out += '$';
            out += l.pattern_param;
        }
        if (l.escape) {
            out += " escape ";
            put_string(out, *l.escape);
        }
        return Cmp;
    }

    int print(const Is& is) {
        expr(is.subject, Add);
        out += is.negated ? " is not " : " is ";
        out += is.missing ? "missing" : "null";
        return Cmp;
    }

    int print(const Arrow& a) {
        expr(a.key, Postfix);
        out += " -> ";
        out += a.rowset;
        if (a.target_key) {
            out += '(';
            put_path(out, *a.target_key);
            out += ')';
        }
        out += '.';
        put_steps(out, a.path.steps);
        return Postfix;
    }

    int print(const Call& c) {
        out += c.name;
        out += '(';
        dstd::fmt_append_join<", ">(out, c.args,
                                    [&](dstd::String&, const auto& arg) {
                                        if (!arg.name.empty()) {
                                            out += arg.name;
                                            out += " = ";
                                        }
                                        expr(arg.value, Or);
                                    });
        out += ')';
        return Primary;
    }

    int print(const Over& o) {
        expr(o.call, Postfix);
        out += " over ";
        expr(o.width, Primary);
        if (o.rows) out += " rows";
        return Postfix;
    }

    int print(const List& l) {
        out += '[';
        exprs(l.items);
        out += ']';
        return Primary;
    }

    int print(const Tuple& t) {
        out += '(';
        exprs(t.items);
        out += ')';
        return Primary;
    }

    int print(const Index& i) {
        expr(i.base, Postfix);
        out += '[';
        expr(i.index, Or);
        out += ']';
        return Postfix;
    }

    int print(const Subquery& s) {
        subquery(s.pipeline);
        return Primary;
    }

    void assigns(dstd::Span<const Assign> fields) {
        dstd::fmt_append_join<", ">(out, fields,
                                    [&](dstd::String&, const Assign& field) {
                                        out += field.name;
                                        out += " = ";
                                        expr(field.value, Or);
                                    });
    }

    void block(dstd::Span<const Assign> fields) {
        out += "{ ";
        assigns(fields);
        out += fields.empty() ? "}" : " }";
    }

    void items(dstd::Span<const Item> list) {
        dstd::fmt_append_join<", ">(out, list,
                                    [&](dstd::String&, const Item& item) {
                                        if (!item.name.empty()) {
                                            out += item.name;
                                            out += " = ";
                                        }
                                        expr(item.value, Or);
                                    });
    }

    void keys(dstd::Span<const SortKey> list) {
        for (std::size_t i = 0; i < list.size(); ++i) {
            if (i) out += ", ";
            const SortKey& k = list[i];
            if (k.descending) {
                out += '-';
                expr(k.value, Coalesce);
            } else {
                std::size_t at = out.size();
                expr(k.value, Or);
                if (out.size() > at && out[at] == '-') {
                    out.insert(at, 1, '(');
                    out += ')';
                }
            }
            if (k.nulls == NullsOrder::First) out += " nulls first";
            if (k.nulls == NullsOrder::Last) out += " nulls last";
        }
    }

    void paths(dstd::Span<const Path> list) {
        dstd::fmt_append_join<", ">(
            out, list,
            [](dstd::String& o, const Path& path) { put_path(o, path); });
    }

    void stage(const StageNode& n) {
        std::visit([&](const auto& x) { print_stage(x); }, n);
    }

    void print_stage(const Where& s) {
        out += "where ";
        expr(s.condition, Or);
    }

    void print_stage(const Derive& s) {
        out += "derive ";
        assigns(s.fields);
    }

    void print_stage(const Parse& s) {
        out += "parse ";
        put_path(out, s.column);
        out += " ~ ";
        expr(s.pattern, Or);
    }

    void print_stage(const Select& s) {
        out += "select ";
        items(s.items);
    }

    void print_stage(const Drop& s) {
        out += "drop ";
        paths(s.paths);
    }

    void print_stage(const Rename& s) {
        out += "rename ";
        dstd::fmt_append_join<", ">(out, s.pairs,
                                    [](dstd::String& o, const auto& pair) {
                                        o += pair.first;
                                        o += " = ";
                                        put_path(o, pair.second);
                                    });
    }

    void print_stage(const Distinct& s) {
        out += "distinct";
        if (!s.keys.empty()) {
            out += ' ';
            items(s.keys);
        }
    }

    void print_stage(const Group& s) {
        out += "group ";
        if (!s.keys.empty()) {
            items(s.keys);
            out += ' ';
        }
        block(s.aggregates);
    }

    void print_stage(const Agg& s) {
        out += "agg ";
        block(s.aggregates);
    }

    void print_stage(const Window& s) {
        out += "window ";
        if (!s.partition.empty()) {
            items(s.partition);
            out += ' ';
        }
        if (!s.order.empty()) {
            out += "sort ";
            keys(s.order);
            out += ' ';
        }
        block(s.fields);
    }

    void print_stage(const Pivot& s) {
        out += "pivot ";
        expr(s.key, Add);
        if (!s.values.empty()) {
            out += " in [";
            for (std::size_t i = 0; i < s.values.size(); ++i) {
                if (i) out += ", ";
                expr(s.values[i], Or);
                if (i < s.labels.size() && !s.labels[i].empty()) {
                    out += " as ";
                    out += s.labels[i];
                }
            }
            out += ']';
        }
        out += ' ';
        block(s.aggregates);
    }

    void print_stage(const Unpivot& s) {
        out += "unpivot ";
        paths(s.paths);
        out += " as ";
        out += s.key_name;
        out += ", ";
        out += s.value_name;
    }

    void print_stage(const Sort& s) {
        out += "sort ";
        keys(s.keys);
    }

    void print_stage(const Take& s) {
        out += "take ";
        out += s.count;
        if (!s.last.empty()) {
            out += "..";
            out += s.last;
        }
        if (!s.by.empty()) {
            out += " by ";
            exprs(s.by);
        }
        if (!s.order.empty()) {
            out += " sort ";
            keys(s.order);
        }
    }

    void print_stage(const Skip& s) {
        out += "skip ";
        out += s.count;
    }

    void print_stage(const Sample& s) {
        out += "sample ";
        out += s.amount;
        if (s.percent) out += '%';
        if (!s.seed.empty()) {
            out += " seed ";
            out += s.seed;
        }
    }

    void print_stage(const Expand& s) {
        out += "expand ";
        put_path(out, s.path);
        if (!s.as.empty()) {
            out += " as ";
            out += s.as;
        }
        if (!s.with_index.empty()) {
            out += " with_index ";
            out += s.with_index;
        }
        if (s.keep_empty) out += " keep_empty";
    }

    void join_key(const dstd::Pair<ExprPtr, ExprPtr>& k) {
        expr(k.first, Add);
        if (k.second) {
            out += " == ";
            expr(k.second, Add);
        }
    }

    void join_keys(dstd::StringView rowset, const PipelinePtr& side,
                   dstd::Span<const dstd::Pair<ExprPtr, ExprPtr>> keys) {
        out += "lookup ";
        if (side)
            subquery(side);
        else
            out += rowset;
        out += " on ";
        dstd::fmt_append_join<", ">(
            out, keys, [&](dstd::String&, const auto& key) { join_key(key); });
    }

    void print_stage(const Lookup& s) {
        join_keys(s.rowset, s.side, s.keys);
        if (s.kind == LookupKind::Inner) out += " inner";
        if (s.kind == LookupKind::Anti) out += " anti";
        if (!s.into.empty()) {
            out += " into ";
            out += s.into;
        }
    }

    void print_stage(const OverlapLookup& s) {
        join_keys(s.rowset, s.side, s.keys);
        out += " overlap";
        if (!s.into.empty()) {
            out += " into ";
            out += s.into;
        }
    }

    void print_stage(const AsofLookup& s) {
        join_keys(s.rowset, s.side, s.keys);
        out += " asof ";
        join_key(s.time);
        switch (s.direction) {
            case AsofDirection::Backward:
                break;
            case AsofDirection::Forward:
                out += " forward";
                break;
            case AsofDirection::Nearest:
                out += " nearest";
                break;
        }
        if (s.within) {
            out += " within ";
            expr(s.within, Add);
        }
    }

    void print_stage(const Union& s) {
        out += "union ";
        subquery(s.other);
    }

    void print_stage(const Use& s) { print(s.call); }

    void print_stage(const CallStage& s) {
        out += "call ";
        print(s.call);
    }

    void print_stage(const TimeRange& s) {
        out += "time_range ";
        if (s.low) {
            expr(s.low, Or);
            out += ' ';
        }
        out += "..";
        if (s.high) {
            out += ' ';
            expr(s.high, Or);
        }
        if (s.overlap) out += " overlap";
    }

    void print_stage(const CallTree&) { out += "call_tree"; }

    void print_stage(const Sink& s) {
        out += "sink ";
        if (s.kind == Sink::Kind::Trace) out += "trace ";
        if (s.kind == Sink::Kind::Table) out += "table ";
        put_string(out, s.name);
        for (const auto& [key, value] : s.options) {
            out += ' ';
            out += key;
            out += ' ';
            put_string(out, value);
        }
    }

    void print_stage(const Bucket& s) {
        out += "bucket ";
        expr(s.width, Or);
        if (s.every) {
            out += " every ";
            expr(s.every, Or);
        }
        if (s.at) {
            out += " at ";
            expr(s.at, Or);
        }
        if (s.fill) out += " fill";
        if (s.fill_mode == FillMode::Forward) out += " forward";
        if (s.fill_mode == FillMode::Linear) out += " linear";
        if (s.low) {
            out += " from ";
            expr(s.low, Or);
            out += " to ";
            expr(s.high, Or);
        }
        if (!s.as.empty()) {
            out += " as ";
            out += s.as;
        }
    }

    void print_stage(const Session& s) {
        out += "session ";
        if (!s.keys.empty()) {
            items(s.keys);
            out += ' ';
        }
        out += "gap ";
        expr(s.gap, Or);
        if (s.max) {
            out += " max ";
            expr(s.max, Or);
        }
        if (!s.as.empty()) {
            out += " as ";
            out += s.as;
        }
    }
};

}  // namespace

dstd::String to_text(const Expr& expr) {
    Printer p;
    p.expr(expr, Or);
    return std::move(p.out);
}

dstd::String to_text(const Pipeline& pipeline) {
    Printer p;
    p.inline_pipeline(pipeline);
    return std::move(p.out);
}

dstd::String to_text(const Program& query) {
    Printer p;
    p.out += "duql " DFTRACER_UTILS_DUQL_VERSION_STRING "\n";
    if (query.explain != ExplainMode::None)
        p.out += query.explain == ExplainMode::Analyze ? "explain analyze\n"
                                                       : "explain\n";
    for (const Decl& decl : query.decls) {
        if (const auto* let = std::get_if<Let>(&decl)) {
            p.out += "let ";
            p.out += let->name;
            p.out += " = ";
            if (let->pipeline) p.inline_pipeline(*let->pipeline);
            p.out += ";\n";
        } else if (const auto* def = std::get_if<Def>(&decl)) {
            p.def(*def);
            p.out += ";\n";
        } else {
            const auto& src = std::get<SourceDecl>(decl);
            p.out += "source ";
            p.out += src.name;
            p.out += " {\n";
            for (const RowSet& rs : src.rowsets) {
                p.out += "  ";
                p.out += rs.name;
                p.out += " = ";
                if (rs.pipeline) p.inline_pipeline(*rs.pipeline);
                p.out += ";\n";
            }
            for (const Def& d : src.defs) {
                p.out += "  ";
                p.def(d);
                p.out += ";\n";
            }
            p.out += "}\n";
        }
    }
    if (query.pipeline) {
        p.pipeline(*query.pipeline, "\n| ");
        if (!query.pipeline->sources.empty() ||
            !query.pipeline->stages.empty()) {
            p.out += '\n';
        }
    }
    return std::move(p.out);
}

}  // namespace dftracer::utils::duql::syntax

namespace dftracer::utils::duql {

namespace {

bool atomic(const Term& t) {
    if (const auto* c = std::get_if<TConst>(&t.node)) {
        if (const auto* i = std::get_if<std::int64_t>(&c->value))
            return *i >= 0;
        if (const auto* d = std::get_if<double>(&c->value)) return *d >= 0;
        return true;
    }
    return std::holds_alternative<TField>(t.node) ||
           std::holds_alternative<TCall>(t.node) ||
           std::holds_alternative<TQuant>(t.node) ||
           std::holds_alternative<TIndex>(t.node) ||
           std::holds_alternative<TList>(t.node) ||
           std::holds_alternative<TLookup>(t.node);
}

const char* op_text(TermOp op) {
    switch (op) {
        case TermOp::Neg:
            return "-";
        case TermOp::Not:
            return "not ";
        case TermOp::Add:
            return " + ";
        case TermOp::Sub:
            return " - ";
        case TermOp::Mul:
            return " * ";
        case TermOp::Div:
            return " / ";
        case TermOp::Idiv:
            return " // ";
        case TermOp::Mod:
            return " % ";
        case TermOp::Eq:
            return " == ";
        case TermOp::Ne:
            return " != ";
        case TermOp::Lt:
            return " < ";
        case TermOp::Le:
            return " <= ";
        case TermOp::Gt:
            return " > ";
        case TermOp::Ge:
            return " >= ";
        case TermOp::And:
            return " and ";
        case TermOp::Or:
            return " or ";
        case TermOp::Coalesce:
            return " ?? ";
    }
    return " ";
}

const char* match_text(MatchOp op, bool negated) {
    switch (op) {
        case MatchOp::Like:
            return negated ? " not like " : " like ";
        case MatchOp::Ilike:
            return negated ? " not ilike " : " ilike ";
        case MatchOp::Regex:
            return negated ? " !~ " : " ~ ";
        case MatchOp::Iregex:
            return negated ? " !~* " : " ~* ";
        case MatchOp::Icontains:
            break;
    }
    return negated ? " not in " : " in ";
}

void put_term(dstd::String& out, const Term& t);

void put_keys(dstd::String& out, dstd::Span<const TermPtr> keys,
              std::size_t first = 0, std::size_t last = SIZE_MAX);

void put_child(dstd::String& out, const Term& t) {
    if (atomic(t)) {
        put_term(out, t);
        return;
    }
    out += '(';
    put_term(out, t);
    out += ')';
}

// ` on keys, range op bound`: the enclosing row's keys from `first` on.
void put_correlated(dstd::String& out, const TLookup& n, std::size_t first) {
    const std::size_t bounds = (n.low ? 1 : 0) + (n.high ? 1 : 0);
    const std::size_t keys = n.keys.size() - bounds;
    if (first == n.keys.size()) return;
    out += " on ";
    if (keys > first) put_keys(out, n.keys, first, keys);
    std::size_t at = keys;
    for (const auto& op : {n.low, n.high}) {
        if (!op) continue;
        if (at > first) out += ", ";
        out += "range";
        out += op_text(*op);
        put_child(out, *n.keys[at++]);
    }
}

void put_term(dstd::String& out, const Term& t) {
    std::visit(
        [&out](const auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, TConst>) {
                std::visit(
                    [&out](const auto& v) {
                        using V = std::decay_t<decltype(v)>;
                        if constexpr (std::is_same_v<V, TNull>) {
                            out += "null";
                        } else if constexpr (std::is_same_v<V, bool>) {
                            out += v ? "true" : "false";
                        } else if constexpr (std::is_same_v<V, dstd::String>) {
                            syntax::put_string(out, v);
                        } else if constexpr (std::is_same_v<V, double>) {
                            syntax::Literal lit{v, {}};
                            out += syntax::number(lit);
                        } else {
                            out += dstd::int_text(v);
                        }
                    },
                    n.value);
            } else if constexpr (std::is_same_v<T, TField>) {
                if (n.root == FieldRoot::Element) out += '.';
                if (n.root == FieldRoot::Outer) out += "^.";
                syntax::put_steps(out, n.steps);
            } else if constexpr (std::is_same_v<T, TUnary>) {
                out += op_text(n.op);
                put_child(out, *n.operand);
            } else if constexpr (std::is_same_v<T, TBinary>) {
                put_child(out, *n.left);
                out += op_text(n.op);
                put_child(out, *n.right);
            } else if constexpr (std::is_same_v<T, TBetween>) {
                put_child(out, *n.subject);
                out += n.negated ? " not between " : " between ";
                put_child(out, *n.low);
                out += " and ";
                put_child(out, *n.high);
            } else if constexpr (std::is_same_v<T, TIs>) {
                put_child(out, *n.subject);
                out += n.negated ? " is not " : " is ";
                out += n.missing ? "missing" : "null";
            } else if constexpr (std::is_same_v<T, TIn>) {
                put_child(out, *n.subject);
                out += n.negated ? " not in [" : " in [";
                dstd::fmt_append_join<", ">(
                    out, n.list, [](dstd::String& o, const auto& term) {
                        put_term(o, *term);
                    });
                out += ']';
            } else if constexpr (std::is_same_v<T, TCall>) {
                out += n.fn == Fn::Udf ? dstd::StringView(n.udf)
                                       : fn_info(n.fn).name;
                out += '(';
                dstd::fmt_append_join<", ">(
                    out, n.args, [](dstd::String& o, const auto& term) {
                        put_term(o, *term);
                    });
                out += ')';
            } else if constexpr (std::is_same_v<T, TIndex>) {
                put_child(out, *n.array);
                out += '[';
                put_term(out, *n.index);
                out += ']';
            } else if constexpr (std::is_same_v<T, TList>) {
                out += '[';
                dstd::fmt_append_join<", ">(
                    out, n.items, [](dstd::String& o, const auto& term) {
                        put_term(o, *term);
                    });
                out += ']';
            } else if constexpr (std::is_same_v<T, TQuant>) {
                out += n.all ? "all(" : "any(";
                put_term(out, *n.subject);
                out += ", ";
                put_term(out, *n.cond);
                out += ')';
            } else if constexpr (std::is_same_v<T, TLookup>) {
                switch (n.kind) {
                    case LookupKind::In:
                        put_keys(out, n.keys, 0, n.keys.size() - n.correlated);
                        out += n.negated ? " not in (" : " in (";
                        out += n.name;
                        put_correlated(out, n, n.keys.size() - n.correlated);
                        out += ')';
                        break;
                    case LookupKind::Arrow:
                        put_keys(out, n.keys);
                        out += " -> ";
                        out += n.name;
                        if (n.keys.size() == 1)
                            if (const auto* f =
                                    std::get_if<TField>(&n.keys[0]->node);
                                !f || n.target.size() != 1 ||
                                f->base != n.target[0]) {
                                out += '(';
                                out += n.target.empty() ? "" : n.target[0];
                                out += ')';
                            }
                        out += '.';
                        out += n.column;
                        break;
                    case LookupKind::Scalar:
                        out += '(';
                        out += n.name;
                        put_correlated(out, n, 0);
                        out += ')';
                        break;
                }
            } else if constexpr (std::is_same_v<T, TMatch>) {
                if (n.op == MatchOp::Icontains) {
                    syntax::put_string(out, n.pattern);
                    out += match_text(n.op, n.negated);
                    put_child(out, *n.subject);
                } else {
                    put_child(out, *n.subject);
                    out += match_text(n.op, n.negated);
                    syntax::put_string(out, n.pattern);
                    if (n.escape) {
                        out += " escape ";
                        syntax::put_string(out, dstd::String(1, *n.escape));
                    }
                }
            }
        },
        t.node);
}

void put_keys(dstd::String& out, dstd::Span<const TermPtr> keys,
              std::size_t first, std::size_t last) {
    last = std::min(last, keys.size());
    if (last - first == 1) {
        put_child(out, *keys[first]);
        return;
    }
    out += '(';
    for (std::size_t i = first; i < last; ++i) {
        if (i > first) out += ", ";
        put_term(out, *keys[i]);
    }
    out += ')';
}

}  // namespace

dstd::String term_text(const Term& t) {
    dstd::String out;
    put_term(out, t);
    return out;
}

}  // namespace dftracer::utils::duql
