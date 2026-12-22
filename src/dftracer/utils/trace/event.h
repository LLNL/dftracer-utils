// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_EVENT_H
#define DFTRACER_UTILS_TRACE_EVENT_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/parser.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/trace/args_map.h>
#include <dftracer/utils/trace/schema.h>

#include <cmath>
#include <cstdint>

namespace dftracer::utils::trace {

using json::JsonValue;

namespace detail {

/// Append a decimal index straight into the path buffer.
inline void append_index(dstd::String& out, std::size_t v) {
    char buf[20];
    char* p = buf + sizeof(buf);
    do {
        *--p = static_cast<char>('0' + v % 10);
        v /= 10;
    } while (v != 0);
    out.append(p, static_cast<std::size_t>(buf + sizeof(buf) - p));
}

/// The value of a scalar or null arg.
inline ArgsValue scalar_of(const JsonValue& v) {
    if (v.is_string()) return dstd::String(v.get<dstd::StringView>());
    if (v.is_uint()) return v.get<std::uint64_t>();
    if (v.is_int()) return v.get<std::int64_t>();
    if (v.is_number()) return v.get<double>();
    if (v.is_bool()) return v.get<bool>();
    return dstd::Monostate{};
}

/// One bit of a 64-bit filter of member names by first byte and size, which
/// keeps the names of a usual record apart.
inline std::uint64_t name_bit(dstd::StringView name) {
    const unsigned lead =
        name.empty() ? '.' : static_cast<unsigned char>(name[0]);
    return std::uint64_t{1} << ((lead + (name.size() << 3)) & 63u);
}

class FlatArgs;

/// The members of one object of args read now. A name that repeats, and two
/// names that are a name and the same name with more after a dot, as "a" and
/// "a.b", start with the same byte; a filter of first bytes spares the
/// compare of the others.
class ArgNames {
   public:
    /// The object whose members have keys from offset `start` on, read by
    /// `flat`.
    ArgNames(const FlatArgs& flat, std::size_t start);

   private:
    friend class FlatArgs;
    std::size_t first_;
    std::size_t start_;
    std::uint64_t leads_ = 0;
};

/// Fills the flat args of one args object while a decoder walks it. Two paths
/// reach one dotted key only through an object with a member name and the
/// same name with more after a dot. Up to such a member each value goes
/// straight in; from it on the values wait, and finish() keeps at each key the
/// one a path walk reaches, which tries a shorter member name first: of two
/// values, the one whose first differing member has the shorter name, an
/// object or a list too.
class FlatArgs {
   public:
    explicit FlatArgs(ArgsMap& args) : args_(&args) {}
    FlatArgs(const FlatArgs&) = delete;
    FlatArgs& operator=(const FlatArgs&) = delete;

    /// What the walk does with a member: read it, skip it as a repeat, or read
    /// it and the rest of the object in the slow walk.
    enum class Step : std::uint8_t { Read, Skip, Slow };

    /// The member `name` of the object of `names`: Skip when an earlier
    /// member has that name, whose value the first member gives. A walk with
    /// SLOW false gets Slow when the slow walk starts at this member.
    template <bool SLOW>
    DFTRACER_UTILS_ALWAYS_INLINE Step repeats(ArgNames& names,
                                              dstd::StringView name) {
        const std::uint64_t bit =
            std::uint64_t{1}
            << ((name.empty() ? '.' : static_cast<unsigned char>(name[0])) &
                63u);
        if ((names.leads_ & bit) != 0) {
            if (repeats_slow(names, name)) return Step::Skip;
            if constexpr (SLOW)
                return Step::Read;
            else
                return slow_ ? Step::Slow : Step::Read;
        }
        names.leads_ |= bit;
        note(Note{name.data(), static_cast<std::uint32_t>(name.size()),
                  static_cast<std::uint32_t>(names.start_)});
        if constexpr (SLOW) push(name.size());
        return Step::Read;
    }
    /// The element `index` of a list whose elements have keys from offset
    /// `start` on is read next; its name has `digits` digits.
    template <bool SLOW>
    DFTRACER_UTILS_ALWAYS_INLINE void enter_element(std::size_t index,
                                                    std::size_t digits,
                                                    std::size_t start) {
        note(Note{nullptr, static_cast<std::uint32_t>(index),
                  static_cast<std::uint32_t>(start)});
        if constexpr (SLOW) push(digits);
    }
    /// The member or element entered last is read.
    template <bool SLOW>
    DFTRACER_UTILS_ALWAYS_INLINE void leave() {
        if constexpr (SLOW) pop();
    }
    /// A scalar or null at `key`.
    template <bool SLOW, class T>
    DFTRACER_UTILS_ALWAYS_INLINE void scalar(dstd::StringView key, T&& value) {
        if constexpr (SLOW)
            add(key, false, ArgsValue(std::forward<T>(value)));
        else
            args_->insert(key, std::forward<T>(value));
    }
    /// An object or a list at `key`, before its members.
    template <bool SLOW>
    DFTRACER_UTILS_ALWAYS_INLINE void open(dstd::StringView key) {
        if constexpr (SLOW) add(key, true, ArgsValue{});
    }
    /// An object or a list at `key` that has no member.
    template <bool SLOW>
    DFTRACER_UTILS_ALWAYS_INLINE void empty(dstd::StringView key) {
        if constexpr (!SLOW) note_empty(key);
    }

    /// The calls above for a walk that checks for the slow walk at each call.
    DFTRACER_UTILS_ALWAYS_INLINE bool repeats(ArgNames& names,
                                              dstd::StringView name) {
        return (slow_ ? repeats<true>(names, name)
                      : repeats<false>(names, name)) == Step::Skip;
    }
    DFTRACER_UTILS_ALWAYS_INLINE void enter_element(std::size_t index,
                                                    std::size_t digits,
                                                    std::size_t start) {
        if (slow_)
            enter_element<true>(index, digits, start);
        else
            enter_element<false>(index, digits, start);
    }
    DFTRACER_UTILS_ALWAYS_INLINE void leave() {
        if (slow_) leave<true>();
    }
    template <class T>
    DFTRACER_UTILS_ALWAYS_INLINE void scalar(dstd::StringView key, T&& value) {
        if (slow_)
            scalar<true>(key, std::forward<T>(value));
        else
            scalar<false>(key, std::forward<T>(value));
    }
    DFTRACER_UTILS_ALWAYS_INLINE void open(dstd::StringView key) {
        if (slow_) open<true>(key);
    }
    DFTRACER_UTILS_ALWAYS_INLINE void empty(dstd::StringView key) {
        if (!slow_) empty<false>(key);
    }
    /// The args object is read: each waiting key takes its value.
    DFTRACER_UTILS_ALWAYS_INLINE void finish() {
        if (slow_ || spilled_) settle();
    }

    /// A member or element read, in the order of the walk: a member name of
    /// `size` bytes at `data`, or with no data the element `size` of a list,
    /// whose key starts at `start`.
    struct Note {
        const char* data;
        std::uint32_t size;
        std::uint32_t start;
    };

   private:
    friend class ArgNames;
    static constexpr std::size_t LOCAL_NOTES = 16;

    DFTRACER_UTILS_ALWAYS_INLINE void note(Note n) {
        if (count_ < LOCAL_NOTES)
            notes_[count_] = n;
        else
            spill_note(n);
        ++count_;
    }

    DFTRACER_UTILS_NOINLINE bool repeats_slow(ArgNames& names,
                                              dstd::StringView name);
    DFTRACER_UTILS_NOINLINE bool repeats_rest(ArgNames& names,
                                              dstd::StringView name,
                                              bool clash);
    Note note_at(std::size_t i) const;
    void spill_start();
    void spill_note(Note n);
    void engage();
    void push(std::size_t size);
    void pop();
    void add(dstd::StringView key, bool container, ArgsValue&& value);
    void note_empty(dstd::StringView key);
    void name_sizes(dstd::StringView key,
                    dstd::Vector<std::uint32_t>& out) const;
    void put_plain(dstd::StringView key, bool container,
                   ArgsValue&& value) const;
    void settle();

    ArgsMap* args_;
    bool slow_ = false;
    // Whether the thread-local state holds notes or empties of this object.
    bool spilled_ = false;
    std::size_t count_ = 0;
    Note notes_[LOCAL_NOTES];
};

inline ArgNames::ArgNames(const FlatArgs& flat, std::size_t start)
    : first_(flat.count_), start_(start) {}

/// Flatten the object or list `v` at the key `prefix` into dotted/indexed
/// keys: objects contribute "prefix.key", arrays "prefix.<index>". Depth is
/// unbounded, so "tags.0.model.size" round-trips.
inline void flatten_arg(dstd::String& prefix, const JsonValue& v,
                        FlatArgs& flat) {
    flat.open(prefix);
    bool any = false;
    const auto value = [&](const JsonValue& cv) {
        if (cv.is_object() || cv.is_array())
            flatten_arg(prefix, cv, flat);
        else
            flat.scalar(prefix, scalar_of(cv));
        flat.leave();
    };
    if (v.is_object()) {
        ArgNames names(flat, prefix.size() + 1);
        v.for_each_member([&](dstd::StringView k, JsonValue cv) {
            any = true;
            if (flat.repeats(names, k)) return;
            const std::size_t base = prefix.size();
            prefix += '.';
            prefix += k;
            value(cv);
            prefix.resize(base);
        });
    } else {
        auto arr = v.raw().get_array();
        if (!arr.error()) {
            std::size_t i = 0;
            for (auto el : arr.value_unsafe()) {
                any = true;
                const std::size_t base = prefix.size();
                prefix += '.';
                append_index(prefix, i);
                flat.enter_element(i++, prefix.size() - base - 1, base + 1);
                value(JsonValue(el));
                prefix.resize(base);
            }
        }
    }
    if (!any) flat.empty(prefix);
}

/// Read the args object `obj` into `args`.
inline void read_args(const JsonValue& obj, ArgsMap& args) {
    args.set_valid(true);
    FlatArgs flat(args);
    ArgNames names(flat, 0);
    dstd::String prefix;
    obj.for_each_member([&](dstd::StringView k, JsonValue av) {
        if (flat.repeats(names, k)) return;
        if (av.is_object() || av.is_array()) {
            prefix.assign(k.data(), k.size());
            flatten_arg(prefix, av, flat);
        } else {
            flat.scalar(k, scalar_of(av));
        }
        flat.leave();
    });
    flat.finish();
}

/// The fixed top-level members of a DFTracer event, a bit each, for
/// first_member().
enum TopMember : std::uint32_t {
    TopPh = 1u << 0,
    TopId = 1u << 1,
    TopTs = 1u << 2,
    TopPid = 1u << 3,
    TopTid = 1u << 4,
    TopCat = 1u << 5,
    TopDur = 1u << 6,
    TopName = 1u << 7,
    TopType = 1u << 8,
    TopArgs = 1u << 9,
};

/// Whether the top-level member `bit` names comes first in its record, noted
/// in `seen`: the first member of a name is its value.
inline bool first_member(std::uint32_t& seen, std::uint32_t bit) {
    const bool first = (seen & bit) == 0;
    seen |= bit;
    return first;
}

/// Pass the on-demand scalar or null `val` of type `t` to `put` as its
/// value; false on an error or another type.
template <class Put>
DFTRACER_UTILS_ALWAYS_INLINE inline bool read_scalar(
    simdjson::ondemand::value& val, simdjson::ondemand::json_type t,
    Put&& put) {
    switch (t) {
        case simdjson::ondemand::json_type::string: {
            auto r = val.get_string();
            if (r.error()) return false;
            put(dstd::String(r.value_unsafe()));
            return true;
        }
        case simdjson::ondemand::json_type::number: {
            auto ri = val.get_int64();
            if (!ri.error()) {
                const auto v = ri.value_unsafe();
                if (v >= 0)
                    put(static_cast<std::uint64_t>(v));
                else
                    put(v);
                return true;
            }
            auto rd = val.get_double();
            if (rd.error()) return false;
            put(rd.value_unsafe());
            return true;
        }
        case simdjson::ondemand::json_type::boolean: {
            auto r = val.get_bool();
            if (r.error()) return false;
            put(r.value_unsafe());
            return true;
        }
        case simdjson::ondemand::json_type::null:
            put(dstd::Monostate{});
            return true;
        default:
            return false;
    }
}

template <bool SLOW>
bool flatten_arg_ondemand(dstd::String& prefix, simdjson::ondemand::value val,
                          FlatArgs& flat, std::size_t depth);

/// The members of an on-demand object from `it` on, under `prefix`. With SLOW
/// false it stops after the member where the slow walk starts, returns true
/// and leaves `it` at the next member.
template <bool SLOW, class It>
DFTRACER_UTILS_ALWAYS_INLINE inline bool walk_members(
    It& it, const It& end, dstd::String& prefix, ArgNames& names,
    FlatArgs& flat, std::size_t depth, bool& any) {
    for (; it != end; ++it) {
        auto field = *it;
        if (field.error()) continue;
        auto k = field.unescaped_key();
        if (k.error()) continue;
        auto fv = field.value();
        if (fv.error()) continue;
        any = true;
        const FlatArgs::Step step = flat.repeats<SLOW>(names, k.value_unsafe());
        if (step == FlatArgs::Step::Skip) continue;
        const std::size_t base = prefix.size();
        prefix += '.';
        prefix.append(k.value_unsafe());
        bool slow = SLOW;
        if constexpr (SLOW)
            flatten_arg_ondemand<true>(prefix, fv.value_unsafe(), flat,
                                       depth + 1);
        else if (step == FlatArgs::Step::Slow)
            slow = flatten_arg_ondemand<true>(prefix, fv.value_unsafe(), flat,
                                              depth + 1);
        else
            slow = flatten_arg_ondemand<false>(prefix, fv.value_unsafe(), flat,
                                               depth + 1);
        prefix.resize(base);
        if constexpr (SLOW) {
            flat.leave<true>();
        } else if (slow) {
            flat.leave<true>();
            ++it;
            return true;
        }
    }
    return SLOW;
}

/// The elements of an on-demand list from `it` on, as walk_members.
template <bool SLOW, class It>
DFTRACER_UTILS_ALWAYS_INLINE inline bool walk_elements(
    It& it, const It& end, std::size_t& i, dstd::String& prefix, FlatArgs& flat,
    std::size_t depth, bool& any) {
    for (; it != end; ++it) {
        auto el = *it;
        if (el.error()) continue;
        any = true;
        const std::size_t base = prefix.size();
        prefix += '.';
        append_index(prefix, i);
        flat.enter_element<SLOW>(i++, prefix.size() - base - 1, base + 1);
        const bool slow = flatten_arg_ondemand<SLOW>(prefix, el.value_unsafe(),
                                                     flat, depth + 1);
        prefix.resize(base);
        if constexpr (SLOW) {
            flat.leave<true>();
        } else if (slow) {
            flat.leave<true>();
            ++it;
            return true;
        }
    }
    return SLOW;
}

/// On-demand mirror of flatten_arg, for any value at the key `prefix`:
/// consumes the cursor in order. With SLOW false, returns whether the slow
/// walk started in it.
template <bool SLOW>
bool flatten_arg_ondemand(dstd::String& prefix, simdjson::ondemand::value val,
                          FlatArgs& flat, std::size_t depth) {
    auto t = val.type();
    if (t.error()) return SLOW;
    const auto type = t.value_unsafe();
    if (type != simdjson::ondemand::json_type::object &&
        type != simdjson::ondemand::json_type::array) {
        read_scalar(val, type,
                    [&](auto&& v) { flat.scalar<SLOW>(prefix, std::move(v)); });
        return SLOW;
    }
    if (depth >= dftracer::utils::common::constants::reader::MAX_READ_DEPTH) {
        auto text = val.raw_json();
        if (!text.error())
            flat.scalar<SLOW>(prefix, dstd::String(text.value_unsafe()));
        return SLOW;
    }
    flat.open<SLOW>(prefix);
    bool any = false;
    bool slow = SLOW;
    if (type == simdjson::ondemand::json_type::object) {
        auto obj = val.get_object();
        if (obj.error()) return SLOW;
        ArgNames names(flat, prefix.size() + 1);
        auto it = obj.value_unsafe().begin();
        auto end = obj.value_unsafe().end();
        slow = walk_members<SLOW>(it, end, prefix, names, flat, depth, any);
        if constexpr (!SLOW)
            if (slow)
                walk_members<true>(it, end, prefix, names, flat, depth, any);
    } else {
        auto arr = val.get_array();
        if (arr.error()) return SLOW;
        std::size_t i = 0;
        auto it = arr.value_unsafe().begin();
        auto end = arr.value_unsafe().end();
        slow = walk_elements<SLOW>(it, end, i, prefix, flat, depth, any);
        if constexpr (!SLOW)
            if (slow) walk_elements<true>(it, end, i, prefix, flat, depth, any);
    }
    if (!any) {
        if (slow)
            flat.empty<true>(prefix);
        else
            flat.empty<false>(prefix);
    }
    return slow;
}

/// The top-level members of an on-demand args object from `it` on, as
/// walk_members.
template <bool SLOW, class It>
DFTRACER_UTILS_ALWAYS_INLINE inline bool walk_args(It& it, const It& end,
                                                   dstd::String& prefix,
                                                   ArgNames& names,
                                                   FlatArgs& flat) {
    for (; it != end; ++it) {
        auto field = *it;
        if (field.error()) continue;
        auto fkey = field.unescaped_key();
        if (fkey.error()) continue;
        auto fval = field.value();
        if (fval.error()) continue;
        auto jtype = fval.type();
        if (jtype.error()) continue;
        const dstd::StringView k = fkey.value_unsafe();
        const FlatArgs::Step step = flat.repeats<SLOW>(names, k);
        if (step == FlatArgs::Step::Skip) continue;
        bool slow = SLOW || step == FlatArgs::Step::Slow;
        const auto t = jtype.value_unsafe();
        if (t == simdjson::ondemand::json_type::object ||
            t == simdjson::ondemand::json_type::array) {
            prefix.assign(k.data(), k.size());
            if (slow)
                flatten_arg_ondemand<true>(prefix, fval.value_unsafe(), flat,
                                           0);
            else
                slow = flatten_arg_ondemand<false>(prefix, fval.value_unsafe(),
                                                   flat, 0);
        } else if (slow) {
            read_scalar(fval.value_unsafe(), t,
                        [&](auto&& v) { flat.scalar<true>(k, std::move(v)); });
        } else {
            read_scalar(fval.value_unsafe(), t,
                        [&](auto&& v) { flat.scalar<false>(k, std::move(v)); });
        }
        if constexpr (SLOW) {
            flat.leave<true>();
        } else if (slow) {
            flat.leave<true>();
            ++it;
            return true;
        }
    }
    return SLOW;
}

}  // namespace detail

/// A top-level pid, tid, ts or dur whose value is not an unsigned integer,
/// such as 77.5, -5 or "12". The event's field then holds 0. A number that
/// spells an unsigned integer another way, such as 7.7e1 or 77.0, is not
/// loose: it reads as that integer.
enum class LooseAxis : std::uint8_t { Pid = 1, Tid = 2, Ts = 4, Dur = 8 };

/// The unsigned integer `d` equals, as 77 for 7.7e1; false for a fraction, a
/// negative number, a NaN or a value of 2^64 or more.
inline bool whole_unsigned(double d, std::uint64_t& out) {
    if (!(d >= 0.0 && d < 18446744073709551616.0) || std::trunc(d) != d)
        return false;
    out = static_cast<std::uint64_t>(d);
    return true;
}

/// As whole_unsigned for a number an on-demand get_uint64 refused, decided
/// from the token's digits (json::detail::exact_unsigned).
inline bool whole_unsigned(simdjson::ondemand::value& v, std::uint64_t& out) {
    const dstd::Optional<std::uint64_t> u = json::detail::exact_unsigned(
        json::detail::trim_token(v.raw_json_token()));
    if (!u) return false;
    out = *u;
    return true;
}

/// As whole_unsigned for a DOM element that holds no uint64. The DOM keeps a
/// number only as a double, which may round a spelling such as
/// 9007199254740993.0, so a caller with the line's text passes it.
inline bool whole_unsigned(simdjson::dom::element v, std::uint64_t& out) {
    double d;
    return !v.get_double().get(d) && whole_unsigned(d, out);
}

/// As whole_unsigned for a DOM element that holds no uint64, read from its
/// digits: a double with an integer value is read again on demand from
/// `line`, the text the DOM parsed, at its top-level member `key`. With no
/// line, the double decides.
bool whole_unsigned(simdjson::dom::element v, std::uint64_t& out,
                    dstd::StringView line, dstd::StringView key);

inline void mark_loose(std::uint8_t& bits, LooseAxis axis) {
    bits |= static_cast<std::uint8_t>(axis);
}

inline bool is_loose(std::uint8_t bits, LooseAxis axis) {
    return (bits & static_cast<std::uint8_t>(axis)) != 0;
}

struct DFTracerEvent {
    std::uint64_t id = 0;
    dstd::StringView name;
    dstd::StringView cat;
    RecordPhase phase = RecordPhase::Unknown;
    EventType type = EventType::Unknown;
    std::uint64_t pid = 0;
    std::uint64_t tid = 0;
    std::uint64_t ts = 0;
    std::uint64_t dur = 0;
    /// Whether the event holds a "dur" that is an unsigned integer. Duration
    /// statistics count only those events, as the fold does, so this tells a
    /// genuine dur:0 from an absent or loose one.
    bool has_dur = false;
    /// Bits of @ref LooseAxis.
    std::uint8_t loose = 0;
    /// Bits of detail::TopMember: the top-level members the event holds.
    std::uint32_t members = 0;

    ArgsMap args;

    bool is_metadata() const { return phase == RecordPhase::Metadata; }
    bool is_counter() const { return phase == RecordPhase::Counter; }
    bool is_aggregated() const { return phase == RecordPhase::Aggregated; }
    bool is_profile() const {
        return phase == RecordPhase::Counter && cat != "sys";
    }
    bool is_system() const {
        return phase == RecordPhase::Counter && cat == "sys";
    }
    bool is_event() const { return !is_metadata() && !is_counter(); }
    bool is_complete() const { return phase == RecordPhase::Complete; }
    static bool parse(const JsonValue& json, DFTracerEvent& out) {
        simdjson::dom::element unused_args{};
        bool unused_has_args = false;
        return parse(json, out, unused_args, unused_has_args);
    }

    /// Single-pass DOM variant: walks the object once (mirroring parse_scalars)
    /// while populating the args map, and returns the located args element so
    /// callers need not look it up again. Field typing matches the original
    /// per-key JsonValue accessors exactly.
    static bool parse(const JsonValue& json, DFTracerEvent& out,
                      simdjson::dom::element& out_args, bool& out_has_args) {
        out_has_args = false;
        if (!json.is_object()) return false;

        bool has_ph = false;
        std::uint32_t seen = 0;
        json.for_each_member([&](dstd::StringView key, JsonValue v) {
            switch (key.size()) {
                case 2:
                    if (key == "ph") {
                        if (!detail::first_member(seen, detail::TopPh)) return;
                        out.phase = read_phase(v);
                        has_ph = true;
                    } else if (key == "id") {
                        if (!detail::first_member(seen, detail::TopId)) return;
                        out.id = v.get<std::uint64_t>();
                    } else if (key == "ts") {
                        if (!detail::first_member(seen, detail::TopTs)) return;
                        read_axis(v, out.ts, out.loose, LooseAxis::Ts);
                    }
                    break;
                case 3:
                    if (key == "pid") {
                        if (!detail::first_member(seen, detail::TopPid)) return;
                        read_axis(v, out.pid, out.loose, LooseAxis::Pid);
                    } else if (key == "tid") {
                        if (!detail::first_member(seen, detail::TopTid)) return;
                        read_axis(v, out.tid, out.loose, LooseAxis::Tid);
                    } else if (key == "cat") {
                        if (!detail::first_member(seen, detail::TopCat)) return;
                        out.cat = v.get<dstd::StringView>();
                    } else if (key == "dur") {
                        if (!detail::first_member(seen, detail::TopDur)) return;
                        read_axis(v, out.dur, out.loose, LooseAxis::Dur);
                        out.has_dur = !is_loose(out.loose, LooseAxis::Dur);
                    }
                    break;
                case 4:
                    if (key == "name") {
                        if (!detail::first_member(seen, detail::TopName))
                            return;
                        out.name = v.get<dstd::StringView>();
                    } else if (key == "type") {
                        if (!detail::first_member(seen, detail::TopType))
                            return;
                        out.type = read_event_type(v);
                    } else if (key == "args") {
                        if (!detail::first_member(seen, detail::TopArgs))
                            return;
                        if (v.is_object()) {
                            detail::read_args(v, out.args);
                            out_args = v.raw();
                            out_has_args = true;
                        }
                    }
                    break;
                default:
                    break;
            }
        });

        out.members = seen;
        return has_ph;
    }

    /// `line`, when given, is the text `root` was parsed from, so a fixed
    /// field the DOM holds as a double is read by its digits.
    static bool parse_scalars(simdjson::dom::element root, DFTracerEvent& out,
                              simdjson::dom::element& out_args,
                              bool& out_has_args, dstd::StringView line = {}) {
        out_has_args = false;
        if (!root.is_object()) return false;

        bool has_ph = false;
        simdjson::dom::object members;
        if (root.get_object().get(members)) return false;
        std::uint32_t seen = 0;
        for (auto field : members) {
            dstd::StringView key = field.key;
            simdjson::dom::element val = field.value;
            switch (key.size()) {
                case 2:
                    if (key == "ph") {
                        if (!detail::first_member(seen, detail::TopPh))
                            continue;
                        out.phase = read_phase(val);
                        has_ph = true;
                    } else if (key == "id") {
                        if (!detail::first_member(seen, detail::TopId))
                            continue;
                        if (val.is_uint64())
                            out.id = val.get_uint64().value_unsafe();
                    } else if (key == "ts") {
                        if (!detail::first_member(seen, detail::TopTs))
                            continue;
                        if (val.is_uint64())
                            out.ts = val.get_uint64().value_unsafe();
                        else if (!whole_unsigned(val, out.ts, line, key))
                            mark_loose(out.loose, LooseAxis::Ts);
                    }
                    break;
                case 3:
                    if (key == "pid") {
                        if (!detail::first_member(seen, detail::TopPid))
                            continue;
                        if (val.is_uint64())
                            out.pid = val.get_uint64().value_unsafe();
                        else if (!whole_unsigned(val, out.pid, line, key))
                            mark_loose(out.loose, LooseAxis::Pid);
                    } else if (key == "tid") {
                        if (!detail::first_member(seen, detail::TopTid))
                            continue;
                        if (val.is_uint64())
                            out.tid = val.get_uint64().value_unsafe();
                        else if (!whole_unsigned(val, out.tid, line, key))
                            mark_loose(out.loose, LooseAxis::Tid);
                    } else if (key == "cat") {
                        if (!detail::first_member(seen, detail::TopCat))
                            continue;
                        if (val.is_string())
                            out.cat = val.get_string().value_unsafe();
                    } else if (key == "dur") {
                        if (!detail::first_member(seen, detail::TopDur))
                            continue;
                        if (val.is_uint64()) {
                            out.dur = val.get_uint64().value_unsafe();
                            out.has_dur = true;
                        } else if (whole_unsigned(val, out.dur, line, key)) {
                            out.has_dur = true;
                        } else {
                            mark_loose(out.loose, LooseAxis::Dur);
                        }
                    }
                    break;
                case 4:
                    if (key == "name") {
                        if (!detail::first_member(seen, detail::TopName))
                            continue;
                        if (val.is_string())
                            out.name = val.get_string().value_unsafe();
                    } else if (key == "type") {
                        if (!detail::first_member(seen, detail::TopType))
                            continue;
                        out.type = read_event_type(val);
                    } else if (key == "args") {
                        if (!detail::first_member(seen, detail::TopArgs))
                            continue;
                        if (val.is_object()) {
                            out_args = val;
                            out_has_args = true;
                        }
                    }
                    break;
                default:
                    break;
            }
        }
        out.members = seen;
        return has_ph;
    }

    static void read_uint64(simdjson::ondemand::value& val,
                            std::uint64_t& out) {
        auto r = val.get_uint64();
        if (!r.error()) out = r.value_unsafe();
    }

    static void read_axis(simdjson::ondemand::value& val, std::uint64_t& out,
                          std::uint8_t& loose, LooseAxis axis) {
        auto r = val.get_uint64();
        if (!r.error())
            out = r.value_unsafe();
        else if (!whole_unsigned(val, out))
            mark_loose(loose, axis);
    }

    static void read_axis(const JsonValue& v, std::uint64_t& out,
                          std::uint8_t& loose, LooseAxis axis) {
        if (const auto u = v.get_optional<std::uint64_t>()) {
            out = *u;
            return;
        }
        out = 0;
        const auto d = v.get_optional<double>();
        if (!d || !whole_unsigned(*d, out)) mark_loose(loose, axis);
    }

    template <class Text>
    static void read_string(simdjson::ondemand::value& val, Text& out) {
        auto r = val.get_string();
        if (!r.error()) out = r.value_unsafe();
    }

    static bool parse_ondemand(json::JsonParser& parser, DFTracerEvent& out) {
        bool has_ph = false;
        std::uint32_t seen = 0;
        parser.for_each_field(
            [&](dstd::StringView key, simdjson::ondemand::value val) {
                switch (key.size()) {
                    case 2:
                        if (key == "ph") {
                            if (!detail::first_member(seen, detail::TopPh))
                                return;
                            out.phase = read_phase(val);
                            has_ph = true;
                        } else if (key == "id") {
                            if (!detail::first_member(seen, detail::TopId))
                                return;
                            read_uint64(val, out.id);
                        } else if (key == "ts") {
                            if (!detail::first_member(seen, detail::TopTs))
                                return;
                            read_axis(val, out.ts, out.loose, LooseAxis::Ts);
                        }
                        break;
                    case 3:
                        if (key == "pid") {
                            if (!detail::first_member(seen, detail::TopPid))
                                return;
                            read_axis(val, out.pid, out.loose, LooseAxis::Pid);
                        } else if (key == "tid") {
                            if (!detail::first_member(seen, detail::TopTid))
                                return;
                            read_axis(val, out.tid, out.loose, LooseAxis::Tid);
                        } else if (key == "cat") {
                            if (!detail::first_member(seen, detail::TopCat))
                                return;
                            read_string(val, out.cat);
                        } else if (key == "dur") {
                            if (!detail::first_member(seen, detail::TopDur))
                                return;
                            auto r = val.get_uint64();
                            if (!r.error()) {
                                out.dur = r.value_unsafe();
                                out.has_dur = true;
                            } else if (whole_unsigned(val, out.dur)) {
                                out.has_dur = true;
                            } else {
                                mark_loose(out.loose, LooseAxis::Dur);
                            }
                        }
                        break;
                    case 4:
                        if (key == "name") {
                            if (!detail::first_member(seen, detail::TopName))
                                return;
                            read_string(val, out.name);
                        } else if (key == "type") {
                            if (!detail::first_member(seen, detail::TopType))
                                return;
                            out.type = read_event_type(val);
                        } else if (key == "args") {
                            if (!detail::first_member(seen, detail::TopArgs))
                                return;
                            read_args_ondemand(val, out.args);
                        }
                        break;
                    default:
                        break;
                }
            });
        out.members = seen;
        return has_ph;
    }

   private:
    static void read_args_ondemand(simdjson::ondemand::value& val,
                                   ArgsMap& args) {
        auto obj = val.get_object();
        if (obj.error()) return;
        args.set_valid(true);
        detail::FlatArgs flat(args);
        detail::ArgNames names(flat, 0);
        dstd::String prefix;
        auto it = obj.value_unsafe().begin();
        auto end = obj.value_unsafe().end();
        if (detail::walk_args<false>(it, end, prefix, names, flat))
            detail::walk_args<true>(it, end, prefix, names, flat);
        flat.finish();
    }
};

/// A single parsed event plus the buffers that keep its string_views alive.
/// Produced by the fused parse path (parse_buffer) and consumed by the index
/// folds. line_buffer is held shared so `line` can outlive the parse loop.
struct EventRecord {
    const DFTracerEvent& ev;
    const json::JsonValue& json;
    dstd::StringView line;
    dstd::SharedPtr<dstd::String> line_buffer;
    std::size_t checkpoint_idx;
    std::size_t line_number;
    simdjson::dom::element args_dom{};
    bool has_args{false};
};

}  // namespace dftracer::utils::trace

#endif  // DFTRACER_UTILS_TRACE_EVENT_H
