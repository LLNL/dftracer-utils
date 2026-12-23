// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/calendar.h>
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/lookup.h>
#include <dftracer/utils/duql/numbers.h>
#include <dftracer/utils/duql/path_join.h>
#include <dftracer/utils/duql/pattern.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/duql/term.h>
#include <dftracer/utils/json/canonical.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/path_walk.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value_access.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <variant>

namespace dftracer::utils::duql {

namespace {

Truth of(bool b) { return b ? Truth::Yes : Truth::No; }

Truth t_not(Truth t) {
    return t == Truth::Yes  ? Truth::No
           : t == Truth::No ? Truth::Yes
                            : Truth::Unknown;
}

Truth t_and(Truth l, Truth r) {
    if (l == Truth::No || r == Truth::No) return Truth::No;
    return l == Truth::Yes && r == Truth::Yes ? Truth::Yes : Truth::Unknown;
}

Truth t_or(Truth l, Truth r) {
    if (l == Truth::Yes || r == Truth::Yes) return Truth::Yes;
    return l == Truth::No && r == Truth::No ? Truth::No : Truth::Unknown;
}

using dftracer::utils::duql::compare_numbers;
using dftracer::utils::duql::detail::order;

// -1/0/1 for less/equal/greater; nullopt when the types differ.
template <class Json>
dstd::Optional<int> compare_json(const Json& field, const LiteralNode& lit) {
    return std::visit(
        [&field](const auto& v) -> dstd::Optional<int> {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, dstd::String>) {
                if (!field.is_string()) return dstd::nullopt;
                return order(field.template get<dstd::StringView>(),
                             dstd::StringView(v));
            } else if constexpr (std::is_same_v<T, bool>) {
                if (!field.is_bool()) return dstd::nullopt;
                return order(field.template get<bool>(), v);
            } else {
                if (field.is_int())
                    return compare_numbers(field.template get<std::int64_t>(),
                                           v);
                if (field.is_uint())
                    return compare_numbers(field.template get<std::uint64_t>(),
                                           v);
                if (field.is_number())
                    return compare_numbers(field.template get<double>(), v);
                return dstd::nullopt;
            }
        },
        lit.value);
}

dstd::Optional<int> compare(const JsonValue& field, const LiteralNode& lit) {
    return compare_json(field, lit);
}

dstd::Optional<int> compare(const LiteralValue& a, const LiteralNode& lit) {
    return std::visit(
        [](const auto& va, const auto& vb) -> dstd::Optional<int> {
            using A = std::decay_t<decltype(va)>;
            using B = std::decay_t<decltype(vb)>;
            if constexpr (std::is_same_v<A, B>)
                return order(va, vb);
            else if constexpr (std::is_arithmetic_v<A> &&
                               std::is_arithmetic_v<B> &&
                               !std::is_same_v<A, bool> &&
                               !std::is_same_v<B, bool>)
                return compare_numbers(va, vb);
            else
                return dstd::nullopt;
        },
        a, lit.value);
}

dstd::Optional<dstd::StringView> as_string(const JsonValue& v) {
    if (!v.is_string()) return dstd::nullopt;
    return v.get<dstd::StringView>();
}

dstd::Optional<dstd::StringView> as_string(const LiteralValue& v) {
    if (const auto* s = std::get_if<dstd::String>(&v)) return *s;
    return dstd::nullopt;
}

bool plain_string(const JsonValue& v) { return v.is_string(); }
bool plain_string(const LiteralValue& v) {
    return std::holds_alternative<dstd::String>(v);
}

// A scalar read from an on-demand record, with the accessors compare_json
// needs. A container, a null and an unreadable value are kinds of their own.
struct OdLeaf {
    enum class Kind { String, Bool, Int, UInt, Double, Null, Container, Other };
    Kind kind = Kind::Other;
    bool b = false;
    std::int64_t i = 0;
    std::uint64_t u = 0;
    double d = 0;
    dstd::StringView s;

    bool is_string() const { return kind == Kind::String; }
    bool is_bool() const { return kind == Kind::Bool; }
    bool is_int() const { return kind == Kind::Int; }
    bool is_uint() const { return kind == Kind::UInt; }
    bool is_number() const {
        return kind == Kind::Int || kind == Kind::UInt || kind == Kind::Double;
    }
    template <class T>
    T get() const {
        if constexpr (std::is_same_v<T, dstd::StringView>)
            return s;
        else if constexpr (std::is_same_v<T, bool>)
            return b;
        else if constexpr (std::is_same_v<T, std::int64_t>)
            return i;
        else if constexpr (std::is_same_v<T, std::uint64_t>)
            return u;
        else
            return d;
    }
};

dstd::Optional<int> compare(const OdLeaf& field, const LiteralNode& lit) {
    return compare_json(field, lit);
}

dstd::Optional<dstd::StringView> as_string(const OdLeaf& v) {
    if (!v.is_string()) return dstd::nullopt;
    return v.s;
}

bool plain_string(const OdLeaf& v) { return v.is_string(); }

// YES when the value equals an element, NO when it is comparable with some
// element and equals none, UNKNOWN when it is comparable with none.
template <class V>
Truth in_values(const detail::ArrayNode& values, const V& v) {
    if (values.set) {
        if (!plain_string(v)) return Truth::Unknown;
        return of(values.set->values.contains(*as_string(v)));
    }
    bool comparable = false;
    for (const auto& elem : values.elements) {
        const auto c = compare(v, elem);
        if (!c) continue;
        if (*c == 0) return Truth::Yes;
        comparable = true;
    }
    return comparable ? Truth::No : Truth::Unknown;
}

Truth apply(CompareOp op, dstd::Optional<int> c) {
    if (!c) return Truth::Unknown;
    switch (op) {
        case CompareOp::Eq:
            return of(*c == 0);
        case CompareOp::Ne:
            return of(*c != 0);
        case CompareOp::Gt:
            return of(*c > 0);
        case CompareOp::Lt:
            return of(*c < 0);
        case CompareOp::Ge:
            return of(*c >= 0);
        case CompareOp::Le:
            return of(*c <= 0);
    }
    return Truth::Unknown;
}

// A match reaching its work limit is UNKNOWN.
Truth pattern_truth(const CompiledPattern& p, dstd::StringView s) {
    switch (match(p, s)) {
        case MatchResult::Yes:
            return Truth::Yes;
        case MatchResult::No:
            return Truth::No;
        case MatchResult::Limit:
            break;
    }
    return Truth::Unknown;
}

struct VMissing {};
struct VNull {};

// A value during expression evaluation. Strings and containers borrow from
// the record, the term or the scratch arena, and live for one leaf.
using Value = dstd::Variant<VMissing, VNull, bool, std::int64_t, std::uint64_t,
                            double, dstd::StringView, simdjson::dom::element>;

bool absent(const Value& v) {
    return std::holds_alternative<VMissing>(v) ||
           std::holds_alternative<VNull>(v);
}

// Owned strings and parsed containers of one expression leaf.
struct Scratch {
    dstd::Deque<dstd::String> strings;
    dstd::Vector<dstd::UniquePtr<dftracer::utils::json::RecordParser>> parsers;
    std::size_t next_parser = 0;

    dstd::StringView own(dstd::String s) {
        return strings.emplace_back(std::move(s));
    }

    Value parse(dstd::StringView json) {
        if (next_parser == parsers.size())
            parsers.push_back(
                dstd::make_unique<dftracer::utils::json::RecordParser>());
        simdjson::dom::element el;
        if (parsers[next_parser++]->parse(json.data(), json.size()).get(el) !=
            simdjson::SUCCESS)
            return VMissing{};
        return el;
    }

    void reset() {
        strings.clear();
        next_parser = 0;
    }
};

thread_local Scratch t_scratch;

Value of_element(simdjson::dom::element e) {
    using T = simdjson::dom::element_type;
    switch (e.type()) {
        case T::ARRAY:
        case T::OBJECT:
            return e;
        case T::INT64:
            return e.get_int64().value_unsafe();
        case T::UINT64:
            return e.get_uint64().value_unsafe();
        case T::DOUBLE:
            return e.get_double().value_unsafe();
        case T::STRING:
            return e.get_string().value_unsafe();
        case T::BOOL:
            return e.get_bool().value_unsafe();
        case T::NULL_VALUE:
        // An integer past uint64 has no value here; it compares as unknown,
        // as on the literal-leaf path.
        case T::BIGINT:
            return VNull{};
    }
    return VMissing{};
}

Value of_cell(const Cell& c) {
    switch (c.kind) {
        case Cell::Kind::NullValue:
            return VNull{};
        case Cell::Kind::Array:
        case Cell::Kind::Object:
            return t_scratch.parse(std::get<dstd::String>(c.value));
        case Cell::Kind::Value:
            break;
    }
    return std::visit(
        [](const auto& v) -> Value {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, dstd::String>)
                return dstd::StringView(v);
            else
                return v;
        },
        c.value);
}

// Walks the steps of `f` past its base, or every step of an element path.
Value walk(Value v, const TField& f) {
    const bool element = f.root == FieldRoot::Element;
    for (std::size_t i = f.neg_at; i < f.steps.size(); ++i) {
        const auto& step = f.steps[i];
        if ((i != f.neg_at || element) && !step.key.empty()) {
            const auto* el = std::get_if<simdjson::dom::element>(&v);
            simdjson::dom::object obj;
            simdjson::dom::element child;
            if (!el || el->get_object().get(obj) != simdjson::SUCCESS ||
                obj.at_key(step.key).get(child) != simdjson::SUCCESS)
                return VMissing{};
            v = of_element(child);
        }
        if (step.index) {
            const auto* el = std::get_if<simdjson::dom::element>(&v);
            simdjson::dom::array arr;
            if (!el || el->get_array().get(arr) != simdjson::SUCCESS)
                return VMissing{};
            const auto size = static_cast<std::int64_t>(arr.size());
            const std::int64_t at =
                *step.index < 0 ? size + *step.index : *step.index;
            simdjson::dom::element child;
            if (at < 0 || at >= size ||
                arr.at(static_cast<std::size_t>(at)).get(child) !=
                    simdjson::SUCCESS)
                return VMissing{};
            v = of_element(child);
        }
    }
    return v;
}

// -1/0/1, or nullopt across types and for missing, null and containers.
dstd::Optional<int> cmp(const Value& a, const Value& b) {
    return std::visit(
        [](const auto& x, const auto& y) -> dstd::Optional<int> {
            using A = std::decay_t<decltype(x)>;
            using B = std::decay_t<decltype(y)>;
            constexpr bool NUM_A = std::is_same_v<A, std::int64_t> ||
                                   std::is_same_v<A, std::uint64_t> ||
                                   std::is_same_v<A, double>;
            constexpr bool NUM_B = std::is_same_v<B, std::int64_t> ||
                                   std::is_same_v<B, std::uint64_t> ||
                                   std::is_same_v<B, double>;
            if constexpr (NUM_A && NUM_B)
                return compare_numbers(x, y);
            else if constexpr (std::is_same_v<A, B> &&
                               (std::is_same_v<A, bool> ||
                                std::is_same_v<A, dstd::StringView>))
                return order(x, y);
            else
                return dstd::nullopt;
        },
        a, b);
}

Truth truth(const Value& v) {
    if (const auto* b = std::get_if<bool>(&v)) return of(*b);
    return Truth::Unknown;
}

Value of_truth(Truth t) {
    if (t == Truth::Unknown) return VNull{};
    return t == Truth::Yes;
}

// An integer as sign and magnitude, so int64 and uint64 mix without loss.
struct Int {
    bool neg = false;
    std::uint64_t mag = 0;
};

constexpr std::uint64_t U64_MAX = std::numeric_limits<std::uint64_t>::max();
constexpr std::uint64_t I64_MIN_MAG = std::uint64_t{1} << 63;

dstd::Optional<Int> as_int(const Value& v) {
    if (const auto* i = std::get_if<std::int64_t>(&v)) {
        if (*i < 0)
            return Int{true, std::uint64_t{0} - static_cast<std::uint64_t>(*i)};
        return Int{false, static_cast<std::uint64_t>(*i)};
    }
    if (const auto* u = std::get_if<std::uint64_t>(&v)) return Int{false, *u};
    return dstd::nullopt;
}

dstd::Optional<double> as_double(const Value& v) {
    if (const auto* d = std::get_if<double>(&v)) return *d;
    if (const auto* i = std::get_if<std::int64_t>(&v))
        return static_cast<double>(*i);
    if (const auto* u = std::get_if<std::uint64_t>(&v))
        return static_cast<double>(*u);
    return dstd::nullopt;
}

// An arithmetic result outside int64 is unknown, as in a column.
Value of_int(Int x) {
    if (x.mag == 0) return std::int64_t{0};
    if (!x.neg) {
        if (x.mag <= static_cast<std::uint64_t>(
                         std::numeric_limits<std::int64_t>::max()))
            return static_cast<std::int64_t>(x.mag);
        return VNull{};
    }
    if (x.mag > I64_MIN_MAG) return VNull{};
    return static_cast<std::int64_t>(std::uint64_t{0} - x.mag);
}

Value of_double(double d) {
    if (std::isnan(d)) return VNull{};
    return d;
}

dstd::Optional<Int> add(Int a, Int b) {
    if (a.neg == b.neg) {
        if (a.mag > U64_MAX - b.mag) return dstd::nullopt;
        return Int{a.neg, a.mag + b.mag};
    }
    if (a.mag >= b.mag) return Int{a.neg, a.mag - b.mag};
    return Int{b.neg, b.mag - a.mag};
}

dstd::Optional<Int> mul(Int a, Int b) {
    if (a.mag != 0 && b.mag > U64_MAX / a.mag) return dstd::nullopt;
    return Int{a.neg != b.neg, a.mag * b.mag};
}

Value arith(TermOp op, const Value& l, const Value& r) {
    const auto li = as_int(l);
    const auto ri = as_int(r);
    if (li && ri && op != TermOp::Div) {
        const Int a = *li;
        const Int b = *ri;
        dstd::Optional<Int> out;
        switch (op) {
            case TermOp::Add:
                out = add(a, b);
                break;
            case TermOp::Sub:
                out = add(a, Int{!b.neg, b.mag});
                break;
            case TermOp::Mul:
                out = mul(a, b);
                break;
            case TermOp::Idiv: {
                if (b.mag == 0) return VNull{};
                Int q{a.neg != b.neg, a.mag / b.mag};
                if (q.neg && a.mag % b.mag != 0) ++q.mag;
                out = q;
                break;
            }
            case TermOp::Mod: {
                if (b.mag == 0) return VNull{};
                std::uint64_t rem = a.mag % b.mag;
                if (rem != 0 && a.neg != b.neg) rem = b.mag - rem;
                out = Int{b.neg, rem};
                break;
            }
            default:
                break;
        }
        if (!out) return VNull{};
        return of_int(*out);
    }
    const auto a = as_double(l);
    const auto b = as_double(r);
    if (!a || !b) return VNull{};
    switch (op) {
        case TermOp::Add:
            return of_double(*a + *b);
        case TermOp::Sub:
            return of_double(*a - *b);
        case TermOp::Mul:
            return of_double(*a * *b);
        case TermOp::Div:
            if (*b == 0) return VNull{};
            return of_double(*a / *b);
        case TermOp::Idiv:
            if (*b == 0) return VNull{};
            return of_double(std::floor(*a / *b));
        case TermOp::Mod: {
            if (*b == 0) return VNull{};
            double rem = std::fmod(*a, *b);
            if (rem != 0 && (rem < 0) != (*b < 0)) rem += *b;
            return of_double(rem);
        }
        default:
            return VNull{};
    }
}

void append_double(dstd::String& out, double d) {
    char buf[32];
    if (char* end = dstd::to_chars_double(buf, buf + sizeof(buf), d))
        out.append(buf, end);
}

// The text of a present value: strings as they are, containers as canonical
// JSON; `json_strings` also quotes strings and writes null.
dstd::Optional<dstd::String> text_of(const Value& v, bool json_strings) {
    return std::visit(
        [json_strings](const auto& x) -> dstd::Optional<dstd::String> {
            using T = std::decay_t<decltype(x)>;
            dstd::String out;
            if constexpr (std::is_same_v<T, VMissing>) {
                return dstd::nullopt;
            } else if constexpr (std::is_same_v<T, VNull>) {
                if (!json_strings) return dstd::nullopt;
                out = "null";
            } else if constexpr (std::is_same_v<T, bool>) {
                out = x ? "true" : "false";
            } else if constexpr (std::is_same_v<T, double>) {
                append_double(out, x);
            } else if constexpr (std::is_same_v<T, dstd::StringView>) {
                if (json_strings) {
                    out += '"';
                    json::append_json_escaped(out, x);
                    out += '"';
                } else {
                    out = x;
                }
            } else if constexpr (std::is_same_v<T, simdjson::dom::element>) {
                json::append_canonical_json(out, x);
            } else {
                out = dstd::int_text(x);
            }
            return out;
        },
        v);
}

bool is_array(const Value& v, simdjson::dom::array& out) {
    const auto* el = std::get_if<simdjson::dom::element>(&v);
    return el && el->get_array().get(out) == simdjson::SUCCESS;
}

bool continuation(char c) {
    return (static_cast<unsigned char>(c) & 0xC0) == 0x80;
}

std::size_t utf8_size(dstd::StringView s) {
    return static_cast<std::size_t>(std::count_if(
        s.begin(), s.end(), [](char c) { return !continuation(c); }));
}

// Byte offset of code point `n` in `s`, or s.size() past the end.
std::size_t utf8_offset(dstd::StringView s, std::uint64_t n) {
    std::size_t i = 0;
    while (i < s.size() && n > 0) {
        ++i;
        while (i < s.size() && continuation(s[i])) ++i;
        --n;
    }
    return i;
}

dstd::StringView type_name(const Value& v) {
    return std::visit(
        [](const auto& x) -> dstd::StringView {
            using T = std::decay_t<decltype(x)>;
            if constexpr (std::is_same_v<T, VMissing>)
                return "missing";
            else if constexpr (std::is_same_v<T, VNull>)
                return "null";
            else if constexpr (std::is_same_v<T, bool>)
                return "bool";
            else if constexpr (std::is_same_v<T, dstd::StringView>)
                return "string";
            else if constexpr (std::is_same_v<T, simdjson::dom::element>)
                return x.is_array() ? "array" : "object";
            else
                return "number";
        },
        v);
}

template <class V>
dstd::Optional<V> parse_number(dstd::StringView s) {
    V out{};
    std::from_chars_result res{};
    if constexpr (std::is_same_v<V, double>)
        res = dstd::from_chars_double(s, out);
    else
        res = dstd::from_chars(s, out);
    if (res.ec != std::errc{} || res.ptr != s.data() + s.size())
        return dstd::nullopt;
    return out;
}

// An int64, as a column converts; anything outside int64 is unknown.
Value to_int(const Value& v) {
    if (const auto i = as_int(v)) return of_int(*i);
    if (const auto* b = std::get_if<bool>(&v)) return std::int64_t{*b};
    dstd::Optional<double> d;
    if (const auto* x = std::get_if<double>(&v)) d = *x;
    if (const auto* s = std::get_if<dstd::StringView>(&v)) {
        if (auto i = parse_number<std::int64_t>(*s)) return *i;
        d = parse_number<double>(*s);
    }
    if (!d || !std::isfinite(*d)) return VNull{};
    const double t = std::trunc(*d);
    if (t >= -9223372036854775808.0 && t < 9223372036854775808.0)
        return static_cast<std::int64_t>(t);
    return VNull{};
}

Value to_float(const Value& v) {
    if (const auto d = as_double(v)) return *d;
    if (const auto* b = std::get_if<bool>(&v)) return *b ? 1.0 : 0.0;
    if (const auto* s = std::get_if<dstd::StringView>(&v))
        if (auto d = parse_number<double>(*s)) return of_double(*d);
    return VNull{};
}

Value round_to(const Value& v, const Value& digits) {
    const auto d = as_int(digits);
    if (!d) return VNull{};
    if (as_int(v) && !d->neg) return v;
    const auto x = as_double(v);
    if (!x || d->mag > 308) return VNull{};
    const double scale = std::pow(10.0, d->neg ? -static_cast<double>(d->mag)
                                               : static_cast<double>(d->mag));
    const double r = std::round(*x * scale) / scale;
    if (as_int(v)) return to_int(Value{r});
    return of_double(r);
}

Value length(const Value& v) {
    if (const auto* s = std::get_if<dstd::StringView>(&v))
        return static_cast<std::int64_t>(utf8_size(*s));
    if (const auto* el = std::get_if<simdjson::dom::element>(&v)) {
        simdjson::dom::array arr;
        if (el->get_array().get(arr) == simdjson::SUCCESS)
            return static_cast<std::int64_t>(arr.size());
        simdjson::dom::object obj;
        if (el->get_object().get(obj) == simdjson::SUCCESS)
            return static_cast<std::int64_t>(obj.size());
    }
    return VNull{};
}

Value contains(const Value& a, const Value& b) {
    if (absent(b)) return VNull{};
    if (const auto* s = std::get_if<dstd::StringView>(&a)) {
        const auto* p = std::get_if<dstd::StringView>(&b);
        if (!p) return VNull{};
        return s->find(*p) != dstd::StringView::npos;
    }
    simdjson::dom::array arr;
    if (!is_array(a, arr)) return VNull{};
    for (auto el : arr) {
        const auto o = cmp(of_element(el), b);
        if (o && *o == 0) return true;
    }
    return false;
}

Value sum(const Value& v) {
    simdjson::dom::array arr;
    if (!is_array(v, arr)) return VNull{};
    Int total;
    double dtotal = 0;
    bool is_double = false;
    for (auto el : arr) {
        const Value x = of_element(el);
        if (!is_double) {
            if (const auto i = as_int(x)) {
                const auto next = add(total, *i);
                if (!next) return VNull{};
                total = *next;
                continue;
            }
            const auto t = as_double(of_int(total));
            if (!t) return VNull{};
            dtotal = *t;
            is_double = true;
        }
        const auto d = as_double(x);
        if (!d) return VNull{};
        dtotal += *d;
    }
    return is_double ? of_double(dtotal) : of_int(total);
}

// The lookup key of `v`; false for a value with none.
bool value_key(dstd::String& out, const Value& v) {
    return std::visit(
        [&out](const auto& x) {
            using T = std::decay_t<decltype(x)>;
            if constexpr (std::is_same_v<T, std::int64_t>) {
                append_int_key(
                    out, x < 0,
                    x < 0 ? std::uint64_t{0} - static_cast<std::uint64_t>(x)
                          : static_cast<std::uint64_t>(x));
                return true;
            } else if constexpr (std::is_same_v<T, std::uint64_t>) {
                append_int_key(out, false, x);
                return true;
            } else if constexpr (std::is_same_v<T, double>) {
                if (std::isnan(x)) {
                    append_nan_key(out);
                    return true;
                }
                return append_double_key(out, x);
            } else if constexpr (std::is_same_v<T, dstd::StringView>) {
                append_string_key(out, x);
                return true;
            } else if constexpr (std::is_same_v<T, bool>) {
                append_bool_key(out, x);
                return true;
            } else {
                return false;
            }
        },
        v);
}

// `v` as a range value: a scalar other than NaN.
dstd::Optional<Ordered> ordered(const Value& v) {
    return std::visit(
        [](const auto& x) -> dstd::Optional<Ordered> {
            using T = std::decay_t<decltype(x)>;
            if constexpr (std::is_same_v<T, double>) {
                if (std::isnan(x)) return dstd::nullopt;
                return Ordered{x};
            } else if constexpr (std::is_same_v<T, std::int64_t> ||
                                 std::is_same_v<T, std::uint64_t> ||
                                 std::is_same_v<T, dstd::StringView> ||
                                 std::is_same_v<T, bool>) {
                return Ordered{x};
            } else {
                return dstd::nullopt;
            }
        },
        v);
}

// Row `r` of the column `t` reads; the table outlives the leaf. A list or
// object cell records an error for the scan's caller and reads as null.
Value table_value(const TLookup& l, const LookupTable& t, std::int64_t r) {
    const auto& c = t.cells[static_cast<std::size_t>(r)];
    if (!c) {
        l.slot->failure.set(lookup_error(
            dstd::fmt<"View::duql a scan filter reads a list or object "
                      "column of '{}'; read it in a stage after the scan "
                      "filter">(t.name)));
        return VNull{};
    }
    return of_cell(*c);
}

// Rows `a` and `b` of the column `t` reads hold equal values.
bool same_value(const TLookup& l, const LookupTable& t, std::int64_t a,
                std::int64_t b) {
    dstd::String ka;
    dstd::String kb;
    const bool ha = value_key(ka, table_value(l, t, a));
    const bool hb = value_key(kb, table_value(l, t, b));
    return ha == hb && ka == kb;
}

const LookupTable& bound_table(const TLookup& l) {
    if (!l.slot || !l.slot->table)
        dstd::fatal("a lookup was read before its rows were bound",
                    l.name.c_str());
    return *l.slot->table;
}

dstd::Optional<dstd::StringView> str(const Value& v) {
    if (const auto* s = std::get_if<dstd::StringView>(&v)) return *s;
    return dstd::nullopt;
}

// The container `json` spells, parsed into the scratch arena.
Value parsed(dstd::StringView json) {
    const Value v = t_scratch.parse(t_scratch.own(dstd::String(json)));
    if (std::holds_alternative<VMissing>(v)) return VNull{};
    return v;
}

void append_element(dstd::String& out, simdjson::dom::element el) {
    if (out.size() > 1) out += ',';
    json::append_canonical_json(out, el);
}

// A slice index: from the end when negative, clamped to [0, size].
dstd::Optional<std::uint64_t> slice_at(const Value& v, std::uint64_t size) {
    const auto i = as_int(v);
    if (!i) return dstd::nullopt;
    if (!i->neg) return std::min(i->mag, size);
    return i->mag >= size ? 0 : size - i->mag;
}

Value slice(const Value& v, const Value& from,
            const dstd::Optional<Value>& to) {
    simdjson::dom::array arr;
    if (!is_array(v, arr)) return VNull{};
    const std::uint64_t size = arr.size();
    const auto b = slice_at(from, size);
    const auto e = to ? slice_at(*to, size) : dstd::make_optional(size);
    if (!b || !e) return VNull{};
    dstd::String out = "[";
    std::uint64_t i = 0;
    for (auto el : arr) {
        if (i >= *b && i < *e) append_element(out, el);
        ++i;
    }
    out += ']';
    return parsed(out);
}

Value flatten(const Value& v) {
    simdjson::dom::array arr;
    if (!is_array(v, arr)) return VNull{};
    dstd::String out = "[";
    for (auto el : arr) {
        simdjson::dom::array inner;
        if (el.get_array().get(inner) != simdjson::SUCCESS) {
            append_element(out, el);
            continue;
        }
        for (auto x : inner) append_element(out, x);
    }
    out += ']';
    return parsed(out);
}

// The keys or the values of an object, in the byte order of the keys.
Value members(const Value& v, bool keys) {
    const auto* el = std::get_if<simdjson::dom::element>(&v);
    simdjson::dom::object obj;
    if (!el || el->get_object().get(obj) != simdjson::SUCCESS) return VNull{};
    dstd::Vector<dstd::Pair<dstd::StringView, simdjson::dom::element>> fields;
    for (auto f : obj) fields.emplace_back(f.key, f.value);
    dstd::stable_sort(
        fields.begin(), fields.end(),
        [](const auto& a, const auto& b) { return a.first < b.first; });
    dstd::String out = "[";
    for (const auto& [k, x] : fields) {
        if (!keys) {
            append_element(out, x);
            continue;
        }
        if (out.size() > 1) out += ',';
        out += '"';
        json::append_json_escaped(out, k);
        out += '"';
    }
    out += ']';
    return parsed(out);
}

Value parse_json(const Value& v) {
    const auto s = str(v);
    if (!s) return VNull{};
    const Value x = t_scratch.parse(*s);
    if (const auto* el = std::get_if<simdjson::dom::element>(&x))
        return of_element(*el);
    return VNull{};
}

Value split(const Value& v, const Value& sep) {
    const auto s = str(v);
    const auto p = str(sep);
    if (!s || !p || p->empty()) return VNull{};
    dstd::String out = "[";
    std::size_t at = 0;
    for (;;) {
        const std::size_t hit = s->find(*p, at);
        if (out.size() > 1) out += ',';
        out += '"';
        json::append_json_escaped(out, s->substr(at, hit - at));
        out += '"';
        if (hit == dstd::StringView::npos) break;
        at = hit + p->size();
    }
    out += ']';
    return parsed(out);
}

Value index_of(const Value& v, const Value& x) {
    simdjson::dom::array arr;
    if (!is_array(v, arr) || absent(x)) return VNull{};
    std::int64_t i = 0;
    for (auto el : arr) {
        const auto o = cmp(of_element(el), x);
        if (o && *o == 0) return i;
        ++i;
    }
    return VNull{};
}

Value sort_array(const Value& v) {
    simdjson::dom::array arr;
    if (!is_array(v, arr)) return VNull{};
    dstd::Vector<dstd::Pair<Value, simdjson::dom::element>> present;
    for (auto el : arr) {
        Value x = of_element(el);
        if (absent(x)) continue;
        present.emplace_back(std::move(x), el);
    }
    for (std::size_t i = 1; i < present.size(); ++i)
        if (!cmp(present[i].first, present[0].first)) return VNull{};
    dstd::stable_sort(present.begin(), present.end(),
                      [](const auto& a, const auto& b) {
                          return *cmp(a.first, b.first) < 0;
                      });
    dstd::String out = "[";
    for (const auto& p : present) append_element(out, p.second);
    for (std::size_t i = 0; i < arr.size() - present.size(); ++i)
        out += out.size() > 1 ? ",null" : "null";
    out += ']';
    return parsed(out);
}

bool same(simdjson::dom::element a, simdjson::dom::element b) {
    const Value x = of_element(a);
    const Value y = of_element(b);
    if (absent(x) || absent(y)) return absent(x) && absent(y);
    if (const auto o = cmp(x, y)) return *o == 0;
    if (!std::holds_alternative<simdjson::dom::element>(x) ||
        !std::holds_alternative<simdjson::dom::element>(y))
        return false;
    dstd::String ja;
    dstd::String jb;
    json::append_canonical_json(ja, a);
    json::append_canonical_json(jb, b);
    return ja == jb;
}

Value unique(const Value& v) {
    simdjson::dom::array arr;
    if (!is_array(v, arr)) return VNull{};
    dstd::Vector<simdjson::dom::element> kept;
    dstd::String out = "[";
    for (auto el : arr) {
        bool seen = false;
        for (const auto& k : kept)
            if ((seen = same(k, el))) break;
        if (seen) continue;
        kept.push_back(el);
        append_element(out, el);
    }
    out += ']';
    return parsed(out);
}

Value join(const Value& v, const Value& sep) {
    simdjson::dom::array arr;
    const auto s = str(sep);
    if (!is_array(v, arr) || !s) return VNull{};
    dstd::String out;
    bool first = true;
    for (auto el : arr) {
        const Value x = of_element(el);
        if (absent(x)) continue;
        const auto p = str(x);
        if (!p) return VNull{};
        if (!first) out += *s;
        first = false;
        out += *p;
    }
    return t_scratch.own(std::move(out));
}

template <class Record>
class TermEval {
   public:
    explicit TermEval(const Record& rec, const Value* element = nullptr)
        : rec_(rec), element_(element) {}

    Value operator()(const Term& t) const {
        return std::visit([this](const auto& n) { return this->node(n); },
                          t.node);
    }

   private:
    const Record& rec_;
    const Value* element_;

    Value node(const TConst& c) const {
        return std::visit(
            [](const auto& v) -> Value {
                using T = std::decay_t<decltype(v)>;
                if constexpr (std::is_same_v<T, TNull>)
                    return VNull{};
                else if constexpr (std::is_same_v<T, dstd::String>)
                    return dstd::StringView(v);
                else
                    return v;
            },
            c.value);
    }

    Value node(const TField& f) const {
        if (f.root != FieldRoot::Element) return walk(rec_.get(f), f);
        if (!element_) return VMissing{};
        return walk(*element_, f);
    }

    Value node(const TIndex& x) const {
        const Value a = (*this)(*x.array);
        const auto i = as_int((*this)(*x.index));
        simdjson::dom::array arr;
        if (!i || !is_array(a, arr)) return VNull{};
        const std::uint64_t size = arr.size();
        if (i->neg ? i->mag > size : i->mag >= size) return VNull{};
        simdjson::dom::element el;
        if (arr.at(i->neg ? size - i->mag : i->mag).get(el) !=
            simdjson::SUCCESS)
            return VNull{};
        return of_element(el);
    }

    Value node(const TList& l) const {
        dstd::String out = "[";
        for (const auto& item : l.items) {
            if (out.size() > 1) out += ',';
            const auto t = text_of((*this)(*item), true);
            out += t ? *t : "null";
        }
        out += ']';
        return parsed(out);
    }

    // any: YES when some element is YES, NO when every one is NO; all: NO
    // when some element is NO, YES when every one is YES. UNKNOWN otherwise.
    Value node(const TQuant& q) const {
        if (const auto* l = std::get_if<TLookup>(&q.subject->node); l && l->all)
            return matching(*l, q);
        simdjson::dom::array arr;
        if (!is_array((*this)(*q.subject), arr)) return VNull{};
        const Truth stop = q.all ? Truth::No : Truth::Yes;
        Truth out = q.all ? Truth::Yes : Truth::No;
        for (auto el : arr) {
            const Value v = of_element(el);
            const Truth t = truth(TermEval(rec_, &v)(*q.cond));
            if (t == stop) return of_truth(stop);
            if (t == Truth::Unknown) out = Truth::Unknown;
        }
        return of_truth(out);
    }

    // The keys of `l` for this record, or nullopt when a part has none.
    dstd::Optional<dstd::String> key(const TLookup& l) const {
        dstd::String out;
        for (const auto& k : l.keys)
            if (!value_key(out, (*this)(*k))) return dstd::nullopt;
        return out;
    }

    // `q` over the values of the rows of `l`'s table with this record's key:
    // unknown when there is none.
    Value matching(const TLookup& l, const TQuant& q) const {
        const LookupTable& t = bound_table(l);
        const auto k = key(l);
        const auto* hits = k ? t.find(*k) : nullptr;
        if (!hits) return VNull{};
        const Truth stop = q.all ? Truth::No : Truth::Yes;
        Truth out = q.all ? Truth::Yes : Truth::No;
        for (const std::int64_t r : *hits) {
            const Value v = t.value ? table_value(l, t, r) : Value{VMissing{}};
            const Truth x = truth(TermEval(rec_, &v)(*q.cond));
            if (x == stop) return of_truth(stop);
            if (x == Truth::Unknown) out = Truth::Unknown;
        }
        return of_truth(out);
    }

    // A range lookup: the enclosing row's key and bounds, then its answer.
    Value ranged(const TLookup& l, const LookupTable& t) const {
        const std::size_t keyed =
            l.keys.size() - (l.low ? 1 : 0) - (l.high ? 1 : 0);
        dstd::String key;
        std::size_t known = 0;
        while (known < keyed && value_key(key, (*this)(*l.keys[known])))
            ++known;
        if (l.kind == LookupKind::In && known < l.keys.size() - l.correlated)
            return VNull{};
        dstd::Optional<Ordered> low;
        dstd::Optional<Ordered> high;
        std::size_t b = keyed;
        if (l.low) low = ordered((*this)(*l.keys[b++]));
        if (l.high) high = ordered((*this)(*l.keys[b]));
        RangeAnswer a;
        if (known == keyed)
            a = range_answer(l, t, key, low, high);
        else if (l.range == RangeRead::Count ||
                 l.range == RangeRead::CountValues ||
                 l.range == RangeRead::CountIf)
            a.number = Number{std::int64_t{0}};
        if (l.kind == LookupKind::In) return (a.rows > 0) != l.negated;
        if (a.row >= 0) return table_value(l, t, a.row);
        if (a.number)
            return std::visit([](auto x) -> Value { return x; }, *a.number);
        return VNull{};
    }

    Value node(const TLookup& l) const {
        const LookupTable& t = bound_table(l);
        if (l.range != RangeRead::None) return ranged(l, t);
        if (l.kind == LookupKind::Scalar && l.keys.empty()) {
            if (t.cells.empty()) return VNull{};
            return table_value(l, t, 0);
        }
        const auto k = key(l);
        if (l.kind == LookupKind::In) {
            if (!k) {
                dstd::String subject;
                for (std::size_t i = 0; i + l.correlated < l.keys.size(); ++i)
                    if (!value_key(subject, (*this)(*l.keys[i])))
                        return VNull{};
                return l.negated;
            }
            return (t.find(*k) != nullptr) != l.negated;
        }
        const auto* hits = k ? t.find(*k) : nullptr;
        if (!hits || !t.value) return VMissing{};
        const std::int64_t first = hits->front();
        for (std::size_t i = 1; i < hits->size(); ++i)
            if (!same_value(l, t, first, (*hits)[i])) {
                l.slot->failure.set(conflict_error(t, l.column, *k));
                return VMissing{};
            }
        return table_value(l, t, first);
    }

    Value node(const TUnary& u) const {
        const Value v = (*this)(*u.operand);
        if (u.op == TermOp::Not) return of_truth(t_not(truth(v)));
        if (const auto i = as_int(v)) return of_int(Int{!i->neg, i->mag});
        if (const auto* d = std::get_if<double>(&v)) return -*d;
        return VNull{};
    }

    Value node(const TBinary& b) const {
        switch (b.op) {
            case TermOp::And: {
                const Truth l = truth((*this)(*b.left));
                if (l == Truth::No) return false;
                return of_truth(t_and(l, truth((*this)(*b.right))));
            }
            case TermOp::Or: {
                const Truth l = truth((*this)(*b.left));
                if (l == Truth::Yes) return true;
                return of_truth(t_or(l, truth((*this)(*b.right))));
            }
            case TermOp::Coalesce: {
                Value l = (*this)(*b.left);
                if (!absent(l)) return l;
                return (*this)(*b.right);
            }
            case TermOp::Eq:
                return of_truth(apply(CompareOp::Eq, compared(b)));
            case TermOp::Ne:
                return of_truth(apply(CompareOp::Ne, compared(b)));
            case TermOp::Lt:
                return of_truth(apply(CompareOp::Lt, compared(b)));
            case TermOp::Le:
                return of_truth(apply(CompareOp::Le, compared(b)));
            case TermOp::Gt:
                return of_truth(apply(CompareOp::Gt, compared(b)));
            case TermOp::Ge:
                return of_truth(apply(CompareOp::Ge, compared(b)));
            default:
                return arith(b.op, (*this)(*b.left), (*this)(*b.right));
        }
    }

    dstd::Optional<int> compared(const TBinary& b) const {
        return cmp((*this)(*b.left), (*this)(*b.right));
    }

    Value node(const TBetween& b) const {
        const Value v = (*this)(*b.subject);
        const Truth t = t_and(apply(CompareOp::Ge, cmp(v, (*this)(*b.low))),
                              apply(CompareOp::Le, cmp(v, (*this)(*b.high))));
        return of_truth(b.negated ? t_not(t) : t);
    }

    Value node(const TIs& is) const {
        const Value v = (*this)(*is.subject);
        const bool hit = is.missing ? std::holds_alternative<VMissing>(v)
                                    : std::holds_alternative<VNull>(v);
        return hit != is.negated;
    }

    Value node(const TIn& in) const {
        const Value v = (*this)(*in.subject);
        bool comparable = false;
        Truth t = Truth::Unknown;
        for (const auto& item : in.list) {
            const auto c = cmp(v, (*this)(*item));
            if (!c) continue;
            comparable = true;
            if (*c == 0) {
                t = Truth::Yes;
                break;
            }
        }
        if (t != Truth::Yes && comparable) t = Truth::No;
        return of_truth(in.negated ? t_not(t) : t);
    }

    Value node(const TMatch& m) const {
        const Value v = (*this)(*m.subject);
        const auto s = str(v);
        if (!s || !m.compiled) return VNull{};
        const Truth t = pattern_truth(*m.compiled, *s);
        return of_truth(m.negated ? t_not(t) : t);
    }

    Value arg(const TCall& c, std::size_t i) const {
        return (*this)(*c.args[i]);
    }

    Value node(const TCall& c) const {
        switch (c.fn) {
            case Fn::Exists:
                return !std::holds_alternative<VMissing>(arg(c, 0));
            case Fn::Coalesce:
                for (const auto& a : c.args) {
                    Value v = (*this)(*a);
                    if (!absent(v)) return v;
                }
                return VNull{};
            case Fn::If:
                return truth(arg(c, 0)) == Truth::Yes ? arg(c, 1) : arg(c, 2);
            case Fn::Case:
                for (std::size_t i = 0; i + 1 < c.args.size(); i += 2)
                    if (truth(arg(c, i)) == Truth::Yes) return arg(c, i + 1);
                return arg(c, c.args.size() - 1);
            case Fn::Abs: {
                const Value v = arg(c, 0);
                if (const auto i = as_int(v)) return of_int(Int{false, i->mag});
                if (const auto* d = std::get_if<double>(&v))
                    return std::fabs(*d);
                return VNull{};
            }
            case Fn::Floor:
            case Fn::Ceil: {
                const Value v = arg(c, 0);
                if (as_int(v)) return v;
                if (const auto* d = std::get_if<double>(&v))
                    return c.fn == Fn::Floor ? std::floor(*d) : std::ceil(*d);
                return VNull{};
            }
            case Fn::Round:
                return round_to(arg(c, 0), c.args.size() > 1
                                               ? arg(c, 1)
                                               : Value{std::int64_t{0}});
            case Fn::Min:
            case Fn::Max:
                return extreme(c, c.fn == Fn::Min ? -1 : 1);
            case Fn::Log: {
                const auto d = as_double(arg(c, 0));
                if (!d || *d <= 0) return VNull{};
                return std::log(*d);
            }
            case Fn::Exp: {
                const auto d = as_double(arg(c, 0));
                if (!d) return VNull{};
                return std::exp(*d);
            }
            case Fn::Pow: {
                const auto a = as_double(arg(c, 0));
                const auto b = as_double(arg(c, 1));
                if (!a || !b) return VNull{};
                return of_double(std::pow(*a, *b));
            }
            case Fn::Len:
                return length(arg(c, 0));
            case Fn::Concat: {
                dstd::String out;
                for (const auto& a : c.args) {
                    const auto t = text_of((*this)(*a), false);
                    if (!t) return VNull{};
                    out += *t;
                }
                return t_scratch.own(std::move(out));
            }
            case Fn::Lower:
            case Fn::Upper: {
                const auto s = str(arg(c, 0));
                if (!s) return VNull{};
                dstd::String out(*s);
                for (char& ch : out) {
                    ch = c.fn == Fn::Lower ? dstd::to_ascii_lower(ch)
                                           : dstd::to_ascii_upper(ch);
                }
                return t_scratch.own(std::move(out));
            }
            case Fn::Trim: {
                const auto s = str(arg(c, 0));
                if (!s) return VNull{};
                constexpr dstd::StringView WS = " \t\n\r\f\v";
                const auto b = s->find_first_not_of(WS);
                if (b == dstd::StringView::npos) return dstd::StringView{};
                return s->substr(b, s->find_last_not_of(WS) - b + 1);
            }
            case Fn::StartsWith:
            case Fn::EndsWith: {
                const auto s = str(arg(c, 0));
                const auto p = str(arg(c, 1));
                if (!s || !p) return VNull{};
                return c.fn == Fn::StartsWith ? s->starts_with(*p)
                                              : s->ends_with(*p);
            }
            case Fn::Contains:
                return contains(arg(c, 0), arg(c, 1));
            case Fn::Substr:
                return substr(c);
            case Fn::Replace:
                return replace(c);
            case Fn::First:
            case Fn::Last: {
                simdjson::dom::array arr;
                if (!is_array(arg(c, 0), arr) || arr.size() == 0)
                    return VNull{};
                simdjson::dom::element el;
                if (arr.at(c.fn == Fn::First ? 0 : arr.size() - 1).get(el) !=
                    simdjson::SUCCESS)
                    return VNull{};
                return of_element(el);
            }
            case Fn::Sum:
                return sum(arg(c, 0));
            case Fn::Json: {
                auto t = text_of(arg(c, 0), true);
                if (!t) return VNull{};
                return t_scratch.own(std::move(*t));
            }
            case Fn::Type:
                return type_name(arg(c, 0));
            case Fn::Int:
                return to_int(arg(c, 0));
            case Fn::Float:
                return to_float(arg(c, 0));
            case Fn::String: {
                const Value v = arg(c, 0);
                if (str(v)) return v;
                auto t = text_of(v, false);
                if (!t) return VNull{};
                return t_scratch.own(std::move(*t));
            }
            case Fn::Slice:
                return slice(arg(c, 0), arg(c, 1),
                             c.args.size() > 2 ? dstd::make_optional(arg(c, 2))
                                               : dstd::nullopt);
            case Fn::Flatten:
                return flatten(arg(c, 0));
            case Fn::Keys:
            case Fn::Values:
                return members(arg(c, 0), c.fn == Fn::Keys);
            case Fn::ParseJson:
                return parse_json(arg(c, 0));
            case Fn::Split:
                return split(arg(c, 0), arg(c, 1));
            case Fn::IndexOf:
                return index_of(arg(c, 0), arg(c, 1));
            case Fn::Sort:
                return sort_array(arg(c, 0));
            case Fn::Unique:
                return unique(arg(c, 0));
            case Fn::Join:
                return join(arg(c, 0), arg(c, 1));
            case Fn::Udf:
                dstd::fatal("duql: a udf call is evaluated by the engine");
            case Fn::Extract: {
                const auto s = str(arg(c, 0));
                if (!s || !c.pattern) return VNull{};
                std::size_t group = 0;
                if (c.args.size() > 2) {
                    const auto g = as_int(arg(c, 2));
                    if (!g || g->neg) return VNull{};
                    group = static_cast<std::size_t>(g->mag);
                }
                dstd::StringView out;
                if (extract(*c.pattern, *s, group, out) != MatchResult::Yes)
                    return VNull{};
                return out;
            }
            case Fn::RegexReplace: {
                const auto s = str(arg(c, 0));
                if (!s || !c.pattern || !c.substitution) return VNull{};
                dstd::String out;
                const MatchResult r =
                    regex_replace(*c.pattern, *c.substitution, *s, out);
                if (r == MatchResult::Limit) return VNull{};
                if (r == MatchResult::No) return *s;
                return t_scratch.own(std::move(out));
            }
            case Fn::DatePart:
            case Fn::FormatTime: {
                const Value x = arg(c, 0);
                std::int64_t t;
                if (const auto i = as_int(x)) {
                    if (i->neg ? i->mag > I64_MIN_MAG : i->mag >= I64_MIN_MAG)
                        return VNull{};
                    t = static_cast<std::int64_t>(i->neg ? 0 - i->mag : i->mag);
                } else if (const auto* d = std::get_if<double>(&x)) {
                    const double f = std::floor(*d);
                    if (!(f >= -9.2233720368547758e18 &&
                          f < 9.2233720368547758e18))
                        return VNull{};
                    t = static_cast<std::int64_t>(f);
                } else {
                    return VNull{};
                }
                const common::CivilTime ct =
                    common::civil_time(t, c.ns_per_unit);
                if (c.fn == Fn::DatePart)
                    return common::date_part(
                        ct, static_cast<common::DatePart>(c.part));
                const auto* fmt = std::get_if<TConst>(&c.args[1]->node);
                dstd::String out;
                common::format_time(out, ct,
                                    std::get<dstd::String>(fmt->value));
                return t_scratch.own(std::move(out));
            }
        }
        return VNull{};
    }

    Value extreme(const TCall& c, int want) const {
        dstd::Vector<Value> values;
        if (c.args.size() == 1) {
            simdjson::dom::array arr;
            if (!is_array(arg(c, 0), arr)) return VNull{};
            for (auto el : arr) values.push_back(of_element(el));
        } else {
            for (const auto& a : c.args) values.push_back((*this)(*a));
        }
        if (values.empty()) return VNull{};
        Value best = values.front();
        for (const Value& v : values) {
            const auto o = cmp(v, best);
            if (!o) return VNull{};
            if (*o == want) best = v;
        }
        return best;
    }

    Value substr(const TCall& c) const {
        const auto s = str(arg(c, 0));
        const auto start = as_int(arg(c, 1));
        if (!s || !start || start->neg) return VNull{};
        const dstd::StringView rest = s->substr(utf8_offset(*s, start->mag));
        if (c.args.size() < 3) return rest;
        const auto len = as_int(arg(c, 2));
        if (!len || len->neg) return VNull{};
        return rest.substr(0, utf8_offset(rest, len->mag));
    }

    Value replace(const TCall& c) const {
        const auto s = str(arg(c, 0));
        const auto from = str(arg(c, 1));
        const auto to = str(arg(c, 2));
        if (!s || !from || !to) return VNull{};
        if (from->empty()) return *s;
        dstd::String out;
        std::size_t pos = 0;
        for (std::size_t hit = s->find(*from); hit != dstd::StringView::npos;
             hit = s->find(*from, pos)) {
            out.append(s->substr(pos, hit - pos));
            out.append(*to);
            pos = hit + from->size();
        }
        out.append(s->substr(pos));
        return t_scratch.own(std::move(out));
    }
};

// The join a query built for `path`, or one made now for a field built
// without it.
const PathJoin& joined_path(dstd::StringView path, const PathJoin* join) {
    if (join && join->source == path) [[likely]]
        return *join;
    static thread_local PathJoin made;
    fill_path_join(path, made);
    return made;
}

// A JSON record. With `args_fallback`, a bare name absent from the record
// resolves under "args.", where dftracer keeps domain fields; a name present
// as null does not.
struct JsonRecord {
    const JsonValue& event;
    bool args_fallback;

    JsonValue read(const PathJoin::Keys& k) const {
        if (!k.valid) return JsonValue();
        return json::detail::walk_keys(event, k.joined, k.keys);
    }

    JsonValue lookup(dstd::StringView name, const PathJoin* join) const {
        const PathJoin& j = joined_path(name, join);
        JsonValue v = read(j.path);
        if (args_fallback && !v.exists() && !common::has_args_prefix(name))
            v = read(j.args);
        return v;
    }

    template <class Leaf>
    Truth field(const detail::FieldNode& f, Leaf&& leaf) const {
        const JsonValue v = lookup(f.path, f.join.get());
        if (!f.any) {
            if (!v.exists() || v.is_null()) return Truth::Unknown;
            return leaf(v);
        }
        if (!v.is_array()) return Truth::Unknown;
        const simdjson::dom::array arr = v.element().get_array().value_unsafe();
        for (auto el : arr) {
            const JsonValue ev(el);
            if (ev.is_null() || ev.is_object() || ev.is_array()) continue;
            if (leaf(ev) == Truth::Yes) return Truth::Yes;
        }
        return Truth::No;
    }

    Value get(const TField& f) const {
        const JsonValue v = lookup(f.base, f.join.get());
        if (!v.exists()) return VMissing{};
        return of_element(v.element());
    }
};

bool is_position(dstd::StringView digits) {
    return !digits.empty() &&
           std::all_of(digits.begin(), digits.end(), dstd::is_ascii_digit);
}

bool is_position_of(dstd::StringView key, dstd::StringView path) {
    return key.size() > path.size() + 1 && key.starts_with(path) &&
           key[path.size()] == '.' && is_position(key.substr(path.size() + 1));
}

bool scalar(const Cell& c) { return c.kind == Cell::Kind::Value; }

// A flattened record: a field absent from the map is MISSING, and an any()
// field reads its positions `<path>.<k>` (or without "args.", as event args
// are keyed).
struct MapRecord {
    const ValueMap& fields;

    template <class Leaf>
    Truth field(const detail::FieldNode& f, Leaf&& leaf) const {
        if (!f.any) {
            const auto it = fields.find(f.path);
            if (it == fields.end() || !scalar(it->second))
                return Truth::Unknown;
            return leaf(it->second.value);
        }
        const dstd::StringView path = f.path;
        const dstd::StringView bare =
            path.starts_with("args.") ? path.substr(5) : path;
        bool array = false;
        for (const auto& [key, cell] : fields) {
            if (!is_position_of(key, path) && !is_position_of(key, bare))
                continue;
            array = true;
            if (scalar(cell) && leaf(cell.value) == Truth::Yes)
                return Truth::Yes;
        }
        return array ? Truth::No : Truth::Unknown;
    }

    Value get(const TField& f) const {
        const auto it = fields.find(f.base);
        if (it == fields.end()) return VMissing{};
        return of_cell(it->second);
    }
};

}  // namespace

bool unsigned_axis(dstd::StringView path) {
    return path == "pid" || path == "tid" || path == "ts" || path == "dur";
}

Number axis_number(dstd::StringView token, double d) {
    const dstd::Optional<json::detail::WholePart> w =
        json::detail::whole_part(token);
    if (!w) return d;
    if (!w->fraction && !w->saturated) {
        if (!w->negative) {
            if (w->whole <= static_cast<std::uint64_t>(
                                std::numeric_limits<std::int64_t>::max()))
                return static_cast<std::int64_t>(w->whole);
            return w->whole;
        }
        if (w->whole <= std::uint64_t{1} << 63)
            return static_cast<std::int64_t>(0 - w->whole);
        return d;
    }
    // A non-integer whose double is an integer: one step toward its digits.
    const double magnitude = std::fabs(d);
    if (!w->fraction || w->saturated || std::trunc(d) != d ||
        !std::isfinite(d) || magnitude >= 18446744073709551616.0)
        return d;
    const double away = w->negative ? -HUGE_VAL : HUGE_VAL;
    return std::nextafter(
        d, static_cast<double>(w->whole) >= magnitude ? away : -away);
}

namespace {

namespace od {

using OnDemand = simdjson::ondemand::value;

char first_char(OnDemand& v) { return v.raw_json_token().data()[0]; }

// An error other than "not there", "wrong type" or "past the end" leaves the
// iterator unusable, so it marks the line broken: no later read of it counts.
void note(const OnDemandEvent& ev, simdjson::error_code code) {
    if (code != simdjson::SUCCESS && code != simdjson::NO_SUCH_FIELD &&
        code != simdjson::INCORRECT_TYPE &&
        code != simdjson::INDEX_OUT_OF_BOUNDS)
        ev.broken = true;
}

// Finds fields of an on-demand record by the same rules as JsonValue::at.
// Every lookup starts from the rewound document, so a field can be read any
// number of times and in any order. Member names compare decoded, as in the
// DOM. A line without a backslash compares the names as written.
struct Resolver {
    const OnDemandEvent& ev;

    bool resolve(const PathJoin::Keys& k, OnDemand& out) const {
        if (ev.broken || !k.valid) return false;
        static thread_local dstd::Vector<json::detail::PendingMember> pending;
        ev.doc.rewind();
        OnDemand current;
        if (const auto code = ev.doc.get_value().get(current)) {
            note(ev, code);
            return false;
        }
        const bool raw = !ev.escapes;
        auto name = [&](simdjson::ondemand::field& field)
            -> dstd::Optional<dstd::StringView> {
            if (raw) return dstd::StringView(field.escaped_key());
            return json::detail::read_key(field.key(), ev.text, ev.strings);
        };
        json::detail::OnDemandPathWalk walk(k.joined, k.keys, name, pending,
                                            raw && k.quote_free);
        const json::detail::WalkStep step = walk.descend(current, 0, out);
        if (step == json::detail::WalkStep::Error) ev.broken = true;
        return step == json::detail::WalkStep::Found && !ev.broken;
    }
};

// `axis_path`, when given, names the top-level field `v` is, so a number of
// an unsigned axis reads by its digits (axis_number).
OdLeaf read_leaf(const OnDemandEvent& ev, OnDemand& v,
                 dstd::StringView axis_path = {}) {
    OdLeaf out;
    const dstd::StringView head = v.raw_json_token();
    const char c = head.data()[0];
    const dstd::StringView tail(
        head.data(), static_cast<std::size_t>(ev.text.data() + ev.text.size() -
                                              head.data()));
    switch (c) {
        case '{':
        case '[':
            out.kind = OdLeaf::Kind::Container;
            return out;
        case 'n': {
            bool is_null;
            const auto code = v.is_null().get(is_null);
            if (code || !is_null)
                ev.broken = true;
            else
                out.kind = OdLeaf::Kind::Null;
            return out;
        }
        case 't':
        case 'f': {
            bool b;
            const auto code = v.get_bool().get(b);
            if (code) ev.broken = true;
            if (code) return out;
            out.kind = OdLeaf::Kind::Bool;
            out.b = b;
            return out;
        }
        case '"': {
            const auto s = json::detail::read_string(
                json::detail::value_extent(tail), ev.strings);
            if (!s) {
                ev.broken = true;
                return out;
            }
            out.kind = OdLeaf::Kind::String;
            out.s = *s;
            return out;
        }
        default:
            break;
    }
    const dstd::StringView token = json::detail::value_extent(tail);
    simdjson::error_code code;
    if (token.find_first_of(".eE") != dstd::StringView::npos) {
        code = v.get_double().get(out.d);
        if (code == simdjson::NUMBER_ERROR) {
            if (const auto refused = json::detail::refused_number(token)) {
                out.d = *refused;
                code = simdjson::SUCCESS;
            }
        }
        if (code) ev.broken = true;
        if (code) return out;
        out.kind = OdLeaf::Kind::Double;
        if (axis_path.empty() || !unsigned_axis(axis_path)) return out;
        const Number n = axis_number(token, out.d);
        if (const auto* i = std::get_if<std::int64_t>(&n)) {
            out.kind = OdLeaf::Kind::Int;
            out.i = *i;
        } else if (const auto* u = std::get_if<std::uint64_t>(&n)) {
            out.kind = OdLeaf::Kind::UInt;
            out.u = *u;
        } else {
            out.d = std::get<double>(n);
        }
        return out;
    }
    std::int64_t as_i64;
    std::uint64_t as_u64;
    const char* const last = token.data() + token.size();
    const auto i = dstd::from_chars(token, as_i64);
    if (i.ec == std::errc() && i.ptr == last) {
        code = v.get_int64().get(out.i);
        if (code) ev.broken = true;
        if (!code) out.kind = OdLeaf::Kind::Int;
        return out;
    }
    const auto u = dstd::from_chars(token, as_u64);
    if (u.ec == std::errc() && u.ptr == last) {
        code = v.get_uint64().get(out.u);
        if (code) ev.broken = true;
        if (!code) out.kind = OdLeaf::Kind::UInt;
        return out;
    }
    // A run of digits too large for uint64 is a value this engine does not
    // hold, as in the DOM; anything else is not a number.
    const std::size_t digits = token.size() - (token.front() == '-' ? 1 : 0);
    if (digits == 0 ||
        token.find_first_not_of("0123456789", token.front() == '-' ? 1 : 0) !=
            dstd::StringView::npos)
        ev.broken = true;
    return out;
}

}  // namespace od

// A record read on demand from a simdjson document, with the same rules as
// JsonRecord: a bare name the record lacks resolves under "args." when
// `args_fallback` is set, and a name present as null does not.
struct OnDemandRecord {
    const OnDemandEvent& event;
    bool args_fallback;

    // `direct` tells whether `out` is at `path` itself, not a value found
    // under "args." in its place.
    bool lookup(dstd::StringView path, const PathJoin* join, od::OnDemand& out,
                bool& direct) const {
        const od::Resolver resolver{event};
        const PathJoin& j = joined_path(path, join);
        direct = true;
        if (resolver.resolve(j.path, out)) return true;
        direct = false;
        if (!args_fallback || common::has_args_prefix(path)) return false;
        return resolver.resolve(j.args, out);
    }

    template <class Leaf>
    Truth field(const detail::FieldNode& f, Leaf&& leaf) const {
        od::OnDemand v;
        bool direct = false;
        if (!lookup(f.path, f.join.get(), v, direct)) return Truth::Unknown;
        if (!f.any) {
            const OdLeaf l =
                od::read_leaf(event, v, direct ? f.path : dstd::StringView());
            if (l.kind == OdLeaf::Kind::Null) return Truth::Unknown;
            return leaf(l);
        }
        simdjson::ondemand::array arr;
        if (od::first_char(v) != '[') return Truth::Unknown;
        if (const auto code = v.get_array().get(arr)) {
            od::note(event, code);
            return Truth::Unknown;
        }
        for (auto element : arr) {
            od::OnDemand el;
            if (const auto code = element.get(el)) {
                od::note(event, code);
                break;
            }
            const OdLeaf l = od::read_leaf(event, el);
            if (l.kind == OdLeaf::Kind::Null ||
                l.kind == OdLeaf::Kind::Container)
                continue;
            if (leaf(l) == Truth::Yes) return Truth::Yes;
        }
        return Truth::No;
    }

    Value get(const TField& f) const {
        od::OnDemand v;
        bool direct = false;
        if (!lookup(f.base, f.join.get(), v, direct)) return VMissing{};
        const OdLeaf l =
            od::read_leaf(event, v, direct ? f.base : dstd::StringView());
        switch (l.kind) {
            case OdLeaf::Kind::String:
                return l.s;
            case OdLeaf::Kind::Bool:
                return l.b;
            case OdLeaf::Kind::Int:
                return l.i;
            case OdLeaf::Kind::UInt:
                return l.u;
            case OdLeaf::Kind::Double:
                return l.d;
            case OdLeaf::Kind::Container:
                return t_scratch.parse(json::detail::value_extent(
                    dstd::StringView(v.raw_json_token().data(),
                                     static_cast<std::size_t>(
                                         event.text.data() + event.text.size() -
                                         v.raw_json_token().data()))));
            case OdLeaf::Kind::Null:
            case OdLeaf::Kind::Other:
                break;
        }
        return VNull{};
    }
};

template <class Record>
Truth eval(const detail::QueryNode& node, const Record& rec) {
    return std::visit(
        [&rec](const auto& n) -> Truth {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, detail::CompareNode>) {
                return rec.field(n.field, [&](const auto& v) {
                    return apply(n.op, compare(v, n.value));
                });
            } else if constexpr (std::is_same_v<T, detail::InNode>) {
                return rec.field(n.field, [&](const auto& v) {
                    return in_values(n.values, v);
                });
            } else if constexpr (std::is_same_v<T, detail::NotInNode>) {
                return rec.field(n.field, [&](const auto& v) {
                    return t_not(in_values(n.values, v));
                });
            } else if constexpr (std::is_same_v<T, detail::MatchNode>) {
                if (!n.compiled) return Truth::Unknown;
                return rec.field(n.field, [&](const auto& v) {
                    const auto s = as_string(v);
                    if (!s) return Truth::Unknown;
                    const Truth t = pattern_truth(*n.compiled, *s);
                    return n.negated ? t_not(t) : t;
                });
            } else if constexpr (std::is_same_v<T, detail::AndNode>) {
                const Truth l = eval(*n.left, rec);
                if (l == Truth::No) return Truth::No;
                return t_and(l, eval(*n.right, rec));
            } else if constexpr (std::is_same_v<T, detail::OrNode>) {
                const Truth l = eval(*n.left, rec);
                if (l == Truth::Yes) return Truth::Yes;
                return t_or(l, eval(*n.right, rec));
            } else if constexpr (std::is_same_v<T, detail::NotNode>) {
                return t_not(eval(*n.operand, rec));
            } else {
                t_scratch.reset();
                return truth(TermEval<Record>(rec)(*n.term));
            }
        },
        node.data);
}

}  // namespace

Truth evaluate_truth(const detail::QueryNode& node, const JsonValue& event,
                     bool args_fallback) {
    return eval(node, JsonRecord{event, args_fallback});
}

Truth evaluate_truth(const detail::QueryNode& node, const ValueMap& fields) {
    return eval(node, MapRecord{fields});
}

Truth evaluate_truth(const detail::QueryNode& node, const OnDemandEvent& event,
                     bool args_fallback) {
    const Truth t = eval(node, OnDemandRecord{event, args_fallback});
    return event.broken ? Truth::Unknown : t;
}

bool evaluate(const detail::QueryNode& node, const OnDemandEvent& event,
              bool args_fallback) {
    const Truth t = eval(node, OnDemandRecord{event, args_fallback});
    return t == Truth::Yes && !event.broken;
}

bool evaluate(const detail::QueryNode& node, const JsonValue& event,
              bool args_fallback) {
    return evaluate_truth(node, event, args_fallback) == Truth::Yes;
}

bool evaluate(const detail::QueryNode& node, const ValueMap& fields) {
    return evaluate_truth(node, fields) == Truth::Yes;
}

}  // namespace dftracer::utils::duql
