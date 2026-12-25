// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_EVENT_SOURCE_H
#define DFTRACER_UTILS_TRACE_VIEWS_EVENT_SOURCE_H

#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <simdjson.h>

#include <cstdint>
#include <variant>

// Source-agnostic event extraction: the aggregation fold reads through an
// EventSource, so the derived logic (agg_field, group values) is written once
// and a live simdjson element and the fold-fusion POD cannot diverge. The
// concept, satisfied by DomSource here and PodSource later:
//   phase() -> RecordPhase
//   number(field) -> optional<double>       top-level then args, raw
//   append_value(out, field) / value(field) top-level then args, as text
//   for_each_numeric_arg(fn)                 fn(key, number)
// number and append_value use no intermediate string, so the fold stays
// zero-copy.
namespace dftracer::utils::trace::views::detail {

/// EventSource over a live simdjson DOM element. The six fields the fold reads
/// hot (name/cat/pid/tid/ts/dur) plus args are captured in one object walk, so
/// per-field reads do not rescan the object.
class DomSource {
   public:
    explicit DomSource(simdjson::dom::element root) : root_(root) {
        auto obj = root.get_object();
        if (obj.error()) return;
        // The first member of a name is its value.
        const auto take = [](Cached& slot, simdjson::dom::element v) {
            if (!slot.second) slot = {v, true};
        };
        bool args_seen = false;
        for (auto kv : obj.value_unsafe()) {
            dstd::StringView k = kv.key;
            if (k == "name") {
                take(name_, kv.value);
            } else if (k == "cat") {
                take(cat_, kv.value);
            } else if (k == "pid") {
                take(pid_, kv.value);
            } else if (k == "tid") {
                take(tid_, kv.value);
            } else if (k == "ts") {
                take(ts_, kv.value);
            } else if (k == "dur") {
                take(dur_, kv.value);
            } else if (k == "args" && !args_seen) {
                args_seen = true;
                if (kv.value.is_object()) {
                    args_ = kv.value;
                    has_args_ = true;
                }
            }
        }
    }

    RecordPhase phase() const {
        auto p = root_["ph"];
        return p.error() ? RecordPhase::Unknown
                         : read_phase(json::JsonValue(p.value_unsafe()));
    }

    dstd::Optional<double> number(dstd::StringView field) const {
        auto [e, ok] = resolve(field);
        return ok ? as_number(e) : dstd::nullopt;
    }

    dstd::Optional<dftracer::utils::dataframe::FieldNum> number_typed(
        dstd::StringView field) const {
        auto [e, ok] = resolve(field);
        return ok ? as_typed_number(e) : dstd::nullopt;
    }

    void append_value(dstd::String& out, dstd::StringView field) const {
        auto [e, ok] = resolve(field);
        if (ok) append_text(out, e);
    }

    void append_arg(dstd::String& out, dstd::StringView key) const {
        if (!has_args_) return;
        json::JsonValue av =
            json::JsonValue(args_).at_column(common::strip_args_prefix(key));
        if (av.exists()) append_text(out, av.element());
    }

    /// The number of arg `key`, never a root value of that name.
    dstd::Optional<double> arg_number(dstd::StringView key) const {
        if (!has_args_) return dstd::nullopt;
        json::JsonValue av = json::JsonValue(args_).at_column(key);
        return av.exists() ? as_number(av.element()) : dstd::nullopt;
    }

    dstd::String value(dstd::StringView field) const {
        dstd::String s;
        append_value(s, field);
        return s;
    }

    template <class F>
    void for_each_numeric_arg(F&& fn) const {
        if (!has_args_) return;
        simdjson::dom::object members;
        if (args_.get_object().get(members)) return;
        for (auto field : members)
            if (auto n = as_number(field.value)) fn(field.key, *n);
    }

   private:
    using Cached = dstd::Pair<simdjson::dom::element, bool>;

    // Top-level (schema/hot) first so a bare schema name never resolves a
    // same-named arg; then the flat arg key (dotted or not, prefix optional);
    // then a genuinely nested non-args path.
    Cached resolve(dstd::StringView field) const {
        // An escaped name spells another raw key and a bare bracket a list
        // step, so a root walk reads it and stands in for the raw top-level
        // lookup of a one-key name.
        const bool escaped =
            field.find_first_of("\\[") != dstd::StringView::npos;
        if (escaped && common::column_key_end(field) == field.size()) {
            json::JsonValue rv = json::JsonValue(root_).at_column(field);
            if (rv.exists()) return {rv.element(), true};
        } else if (!escaped) {
            if (auto t = top(field); t.second) return t;
        }
        if (has_args_) {
            json::JsonValue av = json::JsonValue(args_).at_column(
                common::strip_args_prefix(field));
            if (av.exists()) return {av.element(), true};
        }
        if (escaped || is_nested_path(field)) {
            json::JsonValue rv = json::JsonValue(root_).at_column(field);
            if (rv.exists()) return {rv.element(), true};
        }
        return {{}, false};
    }

    // The captured element for a hot field, else a live lookup so an uncaptured
    // field still resolves.
    Cached top(dstd::StringView field) const {
        if (field == "name") return name_;
        if (field == "cat") return cat_;
        if (field == "pid") return pid_;
        if (field == "tid") return tid_;
        if (field == "ts") return ts_;
        if (field == "dur") return dur_;
        auto r = root_[field];
        return r.error() ? Cached{{}, false} : Cached{r.value_unsafe(), true};
    }

    static dstd::Optional<double> as_number(simdjson::dom::element e) {
        double d;
        if (e.get_double().get(d) == simdjson::SUCCESS) return d;
        std::int64_t i;
        if (e.get_int64().get(i) == simdjson::SUCCESS)
            return static_cast<double>(i);
        std::uint64_t u;
        if (e.get_uint64().get(u) == simdjson::SUCCESS)
            return static_cast<double>(u);
        return dstd::nullopt;
    }

    // Integer types are tried before double so an integer field keeps its exact
    // domain (a double would round timestamps/durations past 2^53).
    static dstd::Optional<dftracer::utils::dataframe::FieldNum> as_typed_number(
        simdjson::dom::element e) {
        std::int64_t i;
        if (e.get_int64().get(i) == simdjson::SUCCESS)
            return dftracer::utils::dataframe::FieldNum::of(i);
        std::uint64_t u;
        if (e.get_uint64().get(u) == simdjson::SUCCESS)
            return dftracer::utils::dataframe::FieldNum::of(u);
        double d;
        if (e.get_double().get(d) == simdjson::SUCCESS)
            return dftracer::utils::dataframe::FieldNum::of(d);
        return dstd::nullopt;
    }

    // Byte-for-byte the same text the group key and per-group value must agree
    // on: string as-is, integers via to_chars, double via to_string, bool
    // spelled out.
    static void append_text(dstd::String& out, simdjson::dom::element e) {
        dstd::StringView s;
        if (e.get_string().get(s) == simdjson::SUCCESS) {
            out.append(s);
            return;
        }
        char buf[24];
        std::int64_t i;
        if (e.get_int64().get(i) == simdjson::SUCCESS) {
            char* p = dstd::to_chars_i64(buf, buf + sizeof(buf), i);
            out.append(buf, static_cast<std::size_t>(p - buf));
            return;
        }
        std::uint64_t u;
        if (e.get_uint64().get(u) == simdjson::SUCCESS) {
            char* p = dstd::to_chars_u64(buf, buf + sizeof(buf), u);
            out.append(buf, static_cast<std::size_t>(p - buf));
            return;
        }
        double d;
        if (e.get_double().get(d) == simdjson::SUCCESS) {
            out.append(dstd::double_text(d));
            return;
        }
        bool b;
        if (e.get_bool().get(b) == simdjson::SUCCESS)
            out.append(b ? "true" : "false");
    }

    simdjson::dom::element root_;
    simdjson::dom::element args_{};
    Cached name_{{}, false}, cat_{{}, false}, pid_{{}, false}, tid_{{}, false};
    Cached ts_{{}, false}, dur_{{}, false};
    bool has_args_ = false;
};

/// EventSource over an owned interned FoldEvent. Resolves interned ids through
/// the same table the event was built with, so a field read reproduces the
/// bytes the DOM path would have produced. Only the fields the POD captured are
/// visible; a query naming an uncaptured top-level field is the planner's job
/// to keep off this path.
class PodSource {
   public:
    PodSource(const FoldEvent& ev,
              const dftracer::utils::dstd::StringIntern& intern)
        : ev_(ev), intern_(intern) {}

    RecordPhase phase() const { return ev_.phase; }

    dstd::Optional<double> number(dstd::StringView field) const {
        if (ev_.by_path) return as_double(find_arg_by(field));
        if (field == "pid") return static_cast<double>(ev_.pid);
        if (field == "tid") return static_cast<double>(ev_.tid);
        if (field == "ts") return static_cast<double>(ev_.ts);
        if (field == "dur")
            return ev_.has_dur
                       ? dstd::Optional<double>(static_cast<double>(ev_.dur))
                       : dstd::nullopt;
        return as_double(is_schema_field(field) ? find_top(field)
                                                : find_arg(field));
    }

    dstd::Optional<dftracer::utils::dataframe::FieldNum> number_typed(
        dstd::StringView field) const {
        using dftracer::utils::dataframe::FieldNum;
        if (ev_.by_path) return typed_number(find_arg_by(field));
        // Top-level POD scalars are unsigned integers.
        if (field == "pid") return FieldNum::of(ev_.pid);
        if (field == "tid") return FieldNum::of(ev_.tid);
        if (field == "ts") return FieldNum::of(ev_.ts);
        if (field == "dur")
            return ev_.has_dur ? dstd::Optional<FieldNum>(FieldNum::of(ev_.dur))
                               : dstd::nullopt;
        return typed_number(is_schema_field(field) ? find_top(field)
                                                   : find_arg(field));
    }

    /// Appends the text of `field`; false when the event lacks it.
    bool append_value(dstd::String& out, dstd::StringView field) const {
        if (ev_.by_path) return append_found(out, find_arg_by(field));
        if (field == "cat") return append_id(out, ev_.cat_id);
        if (field == "name") return append_id(out, ev_.name_id);
        if (field == "pid") return append_u64(out, ev_.pid);
        if (field == "tid") return append_u64(out, ev_.tid);
        if (field == "ts") return append_u64(out, ev_.ts);
        if (field == "dur") return ev_.has_dur && append_u64(out, ev_.dur);
        // ph/id/type: the top-level value only, never a same-named arg.
        if (is_schema_field(field)) return append_found(out, find_top(field));
        const dstd::StringView bare = common::strip_args_prefix(field);
        if (bare == "fhash" || bare == "hhash") return append_arg(out, bare);
        return append_found(out, find_arg(field));
    }

    /// Appends the text of arg `key`; false when the event lacks it.
    bool append_arg(dstd::String& out, dstd::StringView key) const {
        if (ev_.by_path) return append_found(out, find_arg_by(key));
        const dstd::StringView bare = common::strip_args_prefix(key);
        if (bare == "fhash") return append_id(out, ev_.fhash_id);
        if (bare == "hhash") return append_id(out, ev_.hhash_id);
        return append_found(out, find_arg_only(key));
    }

    /// The number of arg `key`, never a root value of that name.
    dstd::Optional<double> arg_number(dstd::StringView key) const {
        return as_double(find_arg_only(key));
    }

    dstd::String value(dstd::StringView field) const {
        dstd::String s;
        append_value(s, field);
        return s;
    }

    /// Whether the event holds `field`, found the way append_value finds it.
    bool has(dstd::StringView field) const {
        constexpr auto NO_ID = dftracer::utils::dstd::StringIntern::NO_ID;
        if (ev_.by_path) return find_arg_by(field) != nullptr;
        if (field == "cat") return ev_.cat_id != NO_ID;
        if (field == "name") return ev_.name_id != NO_ID;
        if (field == "pid" || field == "tid" || field == "ts") return true;
        if (field == "dur") return ev_.has_dur;
        if (is_schema_field(field)) return find_top(field) != nullptr;
        const dstd::StringView bare = common::strip_args_prefix(field);
        if (bare == "fhash") return ev_.fhash_id != NO_ID;
        if (bare == "hhash") return ev_.hhash_id != NO_ID;
        return find_arg(field) != nullptr;
    }

    /// The null, bool or empty container the event holds at `field`, found the
    /// way append_value finds a field. A nested value captured alone gives
    /// none: container_text reads it.
    const FoldEvent::Special* special(dstd::StringView field) const {
        using Side = FoldEvent::Side;
        if (ev_.specials.empty()) return nullptr;
        if (ev_.by_path || common::has_args_prefix(field))
            return arg_special(field);
        const std::uint32_t id = intern_lookup(field);
        if (const auto* v = find_special(ev_, id, Side::Root))
            return is_nested(*v) ? nullptr : v;
        if (is_schema_field(field) || find_value(ev_.top_fields, id))
            return nullptr;
        return arg_special(field);
    }

    /// special() of arg `key`, never a root value of that name.
    const FoldEvent::Special* arg_special(dstd::StringView key) const {
        using Side = FoldEvent::Side;
        if (ev_.specials.empty()) return nullptr;
        const std::uint32_t id = intern_lookup(below_args(key));
        if (const auto* v = find_special(ev_, id, Side::Args)) return v;
        const auto* v = find_special(ev_, id, Side::ArgCapture);
        return v && is_nested(*v) ? nullptr : v;
    }

    /// The flattened path `field` without the "args." of one that names an arg.
    dstd::StringView below_args(dstd::StringView field) const {
        return ev_.by_path ? field : common::strip_args_prefix(field);
    }

    /// The lists of the event that can hold the items of a container at
    /// `field`: the root's when it holds a value there and `field` names no
    /// arg, else those of the args.
    dstd::Span<const FoldEvent::Side> sides(dstd::StringView field) const {
        using Side = FoldEvent::Side;
        static constexpr Side ALL[] = {Side::Root, Side::Args,
                                       Side::ArgCapture};
        const bool is_root =
            !ev_.by_path && !common::has_args_prefix(field) &&
            holds_flat_key(ev_, intern_lookup(field), Side::Root);
        return is_root ? dstd::Span<const Side>(ALL, 1)
                       : dstd::Span<const Side>(ALL + 1, 2);
    }

    /// Whether `side` captured an object at `field`, whose number keys are no
    /// list items.
    bool is_object(dstd::StringView field, FoldEvent::Side side) const {
        const auto* v =
            find_special(ev_, intern_lookup(below_args(field)), side);
        return v && *v == FoldEvent::Special::JsonObject;
    }

    template <class F>
    void for_each_numeric_arg(F&& fn) const {
        for (const auto& [key_id, v] : ev_.args) {
            if (const auto* d = std::get_if<double>(&v))
                fn(intern_.resolve(key_id), *d);
            else if (const auto* i = std::get_if<std::int64_t>(&v))
                fn(intern_.resolve(key_id), static_cast<double>(*i));
            else if (const auto* u = std::get_if<std::uint64_t>(&v))
                fn(intern_.resolve(key_id), static_cast<double>(*u));
        }
    }

   private:
    static dstd::Optional<dftracer::utils::dataframe::FieldNum> typed_number(
        const FoldEvent::ArgValue* v) {
        using dftracer::utils::dataframe::FieldNum;
        if (v) {
            if (const auto* d = std::get_if<double>(v)) return FieldNum::of(*d);
            if (const auto* i = std::get_if<std::int64_t>(v))
                return FieldNum::of(*i);
            if (const auto* u = std::get_if<std::uint64_t>(v))
                return FieldNum::of(*u);
        }
        return dstd::nullopt;
    }

    static dstd::Optional<double> as_double(const FoldEvent::ArgValue* v) {
        if (v) {
            if (const auto* d = std::get_if<double>(v)) return *d;
            if (const auto* i = std::get_if<std::int64_t>(v))
                return static_cast<double>(*i);
            if (const auto* u = std::get_if<std::uint64_t>(v))
                return static_cast<double>(*u);
        }
        return dstd::nullopt;
    }

    // The value of `field`: of the arg when it names one, else the root's
    // before the arg's.
    const FoldEvent::ArgValue* find_arg(dstd::StringView field) const {
        if (common::has_args_prefix(field)) return find_arg_only(field);
        const std::uint32_t id = intern_lookup(field);
        return find_field(ev_, id, id);
    }

    const FoldEvent::ArgValue* find_arg_only(dstd::StringView key) const {
        const std::uint32_t id = intern_lookup(below_args(key));
        const auto* v = find_value(ev_.args, id);
        return v ? v : find_value(ev_.arg_captures, id);
    }

    const FoldEvent::ArgValue* find_arg_by(dstd::StringView field) const {
        return find_value(ev_.args, intern_lookup(field));
    }

    static bool is_nested(FoldEvent::Special s) {
        return s == FoldEvent::Special::JsonArray ||
               s == FoldEvent::Special::JsonObject;
    }

    const FoldEvent::ArgValue* find_top(dstd::StringView field) const {
        return find_value(ev_.top_fields, intern_lookup(field));
    }

    void append_arg_value(dstd::String& out,
                          const FoldEvent::ArgValue& v) const {
        if (const auto* id = std::get_if<std::uint32_t>(&v))
            out.append(intern_.resolve(*id));
        else if (const auto* i = std::get_if<std::int64_t>(&v))
            append_i64(out, *i);
        else if (const auto* u = std::get_if<std::uint64_t>(&v))
            append_u64(out, *u);
        else
            append_number(out, std::get<double>(v));
    }

    std::uint32_t intern_lookup(dstd::StringView field) const {
        // The event's arg keys are already interned, so resolving a query field
        // to an id is a lookup, not an insert; an unknown field simply misses.
        return const_cast<dftracer::utils::dstd::StringIntern&>(intern_)
            .get_or_insert(field);
    }

    bool append_found(dstd::String& out, const FoldEvent::ArgValue* v) const {
        if (!v) return false;
        append_arg_value(out, *v);
        return true;
    }

    bool append_id(dstd::String& out, std::uint32_t id) const {
        if (id == dftracer::utils::dstd::StringIntern::NO_ID) return false;
        out.append(intern_.resolve(id));
        return true;
    }

    static bool append_u64(dstd::String& out, std::uint64_t v) {
        char buf[24];
        char* p = dstd::to_chars_u64(buf, buf + sizeof(buf), v);
        out.append(buf, static_cast<std::size_t>(p - buf));
        return true;
    }

    static void append_i64(dstd::String& out, std::int64_t v) {
        char buf[24];
        char* p = dstd::to_chars_i64(buf, buf + sizeof(buf), v);
        out.append(buf, static_cast<std::size_t>(p - buf));
    }

    // Doubles that hold an integer must print as an integer to match the DOM
    // path, which never widened them.
    static void append_number(dstd::String& out, double d) {
        auto i = static_cast<std::int64_t>(d);
        if (static_cast<double>(i) == d) {
            char buf[24];
            char* p = dstd::to_chars_i64(buf, buf + sizeof(buf), i);
            out.append(buf, static_cast<std::size_t>(p - buf));
        } else {
            out.append(dstd::double_text(d));
        }
    }

    const FoldEvent& ev_;
    const dftracer::utils::dstd::StringIntern& intern_;
};

/// The JSON text of the array or object at `path`, found the way
/// @ref PodSource::append_value finds a field and rebuilt from the event's
/// flattened keys (`path.0`, `path.key`), not canonical, or nullopt when none
/// lies under it.
dstd::Optional<dstd::String> container_text(
    const FoldEvent& ev, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView path);

/// container_text as a canonical JSON cell.
dstd::Optional<duql::Cell> container_cell(
    const FoldEvent& ev, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView path);

inline duql::Cell special_cell(FoldEvent::Special s) {
    switch (s) {
        case FoldEvent::Special::NullValue:
            return duql::Cell::null();
        case FoldEvent::Special::FalseValue:
            return false;
        case FoldEvent::Special::TrueValue:
            return true;
        case FoldEvent::Special::EmptyArray:
            return duql::Cell::json("[]", true);
        case FoldEvent::Special::EmptyObject:
            return duql::Cell::json("{}", false);
        case FoldEvent::Special::JsonArray:
        case FoldEvent::Special::JsonObject:
            break;
    }
    return duql::Cell::null();
}

/// Evaluate `q` on a parsed event: a field reads as a number when the event
/// holds one, else as its string (an empty string included), and a null, a
/// bool or an array or object as itself; an absent field is left out, so it
/// is missing, as on the JSON path. `scratch` and `keys` are reused across
/// calls.
inline bool pod_matches(const duql::Query& q, const FoldEvent& ev,
                        const dftracer::utils::dstd::StringIntern& intern,
                        duql::ValueMap& scratch, dstd::String& keys) {
    using dftracer::utils::dataframe::FieldStatDomain;
    PodSource src(ev, intern);
    scratch.clear();
    dstd::String& decoded = keys;
    for (dstd::StringView f : q.fields()) {
        // Fields are column names; the event holds the flattened keys.
        const dstd::StringView key = common::flat_key_view(f, decoded);
        if (const auto* sp = src.special(key)) {
            if (*sp == FoldEvent::Special::JsonArray ||
                *sp == FoldEvent::Special::JsonObject)
                scratch[f] = duql::Cell::json(
                    src.value(key), *sp == FoldEvent::Special::JsonArray);
            else
                scratch[f] = special_cell(*sp);
            continue;
        }
        if (!src.has(key)) {
            if (q.has_expressions())
                if (auto c = container_cell(ev, intern, key))
                    scratch[f] = std::move(*c);
            continue;
        }
        if (const auto n = src.number_typed(key)) {
            switch (n->domain) {
                case FieldStatDomain::I64:
                    scratch[f] = n->i;
                    break;
                case FieldStatDomain::U64:
                    scratch[f] = n->u;
                    break;
                case FieldStatDomain::F64:
                    scratch[f] = n->d;
                    break;
            }
        } else {
            scratch[f] = src.value(key);
        }
    }
    // An any() field reads the flattened positions `<path>.<k>`, of the root
    // when it holds a value there and `path` names no arg.
    dstd::String position;
    for (const dstd::String& name : q.any_paths()) {
        const dstd::StringView path = common::flat_key_view(name, decoded);
        const dstd::StringView bare = src.below_args(path);
        // The evaluator reads the positions under the column name.
        const auto at = [&](dstd::StringView held) -> const dstd::String* {
            if (held.size() <= bare.size() || !held.starts_with(bare) ||
                held[bare.size()] != '.')
                return nullptr;
            position.assign(name);
            position.append(held.substr(bare.size()));
            return &position;
        };
        for (const FoldEvent::Side side : src.sides(path)) {
            if (src.is_object(path, side)) continue;
            for (const auto& [key, value] : values_of(ev, side)) {
                const dstd::String* slot = at(intern.resolve(key));
                if (!slot) continue;
                scratch[*slot] = std::visit(
                    [&](auto x) -> duql::LiteralValue {
                        if constexpr (std::is_same_v<decltype(x),
                                                     std::uint32_t>)
                            return dstd::String(intern.resolve(x));
                        else
                            return x;
                    },
                    value);
            }
            for (const auto& s : ev.specials) {
                if (s.side != side || s.kind == FoldEvent::Special::JsonArray ||
                    s.kind == FoldEvent::Special::JsonObject)
                    continue;
                if (const dstd::String* slot = at(intern.resolve(s.key)))
                    scratch[*slot] = special_cell(s.kind);
            }
        }
    }
    return q.evaluate(scratch);
}

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_EVENT_SOURCE_H
