// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/calendar.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/temporal_arith.h>
#include <dftracer/utils/dataframe/internal/tz.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/string_ops.h>
#include <dftracer/utils/dataframe/lazy/column_op_types.h>

#include <cstddef>
#include <cstdint>
#include <initializer_list>

namespace dftracer::utils::dataframe::lazy_internal {

namespace {

// The kinds of column that the kernels read. The kernels treat the types of
// one kind alike, so an entry lists the kinds its op takes, and the rule has an
// answer for those kinds only: the op over no row of any other type fails, and
// so the plan has no type for it.
enum class Kind : std::uint8_t {
    Boolean,
    Signed,
    Unsigned,
    Half,       // Float16
    Single,     // Float32
    Double,     // Float64
    Decimal,    // Decimal128, Decimal256
    Text,       // String, LargeString
    Bytes,      // Binary, LargeBinary
    Fixed,      // FixedSizeBinary
    Date,       // Date32, Date64
    TimeOfDay,  // Time32, Time64
    Stamp,      // Timestamp
    Span,       // Duration
    Nested,     // List, Struct, Map, and kin
    Other,      // any other type
};

// A set of kinds, one bit for each.
template <class... Kinds>
constexpr std::uint32_t kinds(Kinds... each) noexcept {
    return ((1u << static_cast<unsigned>(each)) | ...);
}

constexpr std::uint32_t BOOLEAN = kinds(Kind::Boolean);
constexpr std::uint32_t INTEGER = kinds(Kind::Signed, Kind::Unsigned);
constexpr std::uint32_t REAL = kinds(Kind::Half, Kind::Single, Kind::Double);
constexpr std::uint32_t SPAN = kinds(Kind::Span);
constexpr std::uint32_t CALENDAR =
    kinds(Kind::Date, Kind::TimeOfDay, Kind::Stamp, Kind::Span);
constexpr std::uint32_t EVERY = kinds(Kind::Other) * 2 - 1;

constexpr Kind kind_of(TypeId t) noexcept {
    switch (t) {
        case TypeId::Bool:
            return Kind::Boolean;
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
            return Kind::Signed;
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return Kind::Unsigned;
        case TypeId::Float16:
            return Kind::Half;
        case TypeId::Float32:
            return Kind::Single;
        case TypeId::Float64:
            return Kind::Double;
        case TypeId::Decimal128:
        case TypeId::Decimal256:
            return Kind::Decimal;
        case TypeId::String:
        case TypeId::LargeString:
            return Kind::Text;
        case TypeId::Binary:
        case TypeId::LargeBinary:
            return Kind::Bytes;
        case TypeId::FixedSizeBinary:
            return Kind::Fixed;
        case TypeId::Date32:
        case TypeId::Date64:
            return Kind::Date;
        case TypeId::Time32:
        case TypeId::Time64:
            return Kind::TimeOfDay;
        case TypeId::Timestamp:
            return Kind::Stamp;
        case TypeId::Duration:
            return Kind::Span;
        case TypeId::List:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Struct:
        case TypeId::Map:
            return Kind::Nested;
        default:
            return Kind::Other;
    }
}

// The kinds that each family of ops takes.
// sin, log10, erf
constexpr std::uint32_t MATH = INTEGER | kinds(Kind::Single, Kind::Double);
constexpr std::uint32_t BITS = BOOLEAN | INTEGER;                   // bitwise_*
constexpr std::uint32_t TEXTUAL = kinds(Kind::Text, Kind::Bytes);   // str_*
constexpr std::uint32_t COMPARABLE = EVERY & ~kinds(Kind::Nested);  // sort
constexpr std::uint32_t ORDERED = BOOLEAN | INTEGER | REAL | CALENDAR;
constexpr std::uint32_t MEASURED = ORDERED | kinds(Kind::Decimal);  // rolling
constexpr std::uint32_t PRODUCT = BOOLEAN | INTEGER | REAL;
constexpr std::uint32_t SUMMED = PRODUCT | SPAN;
constexpr std::uint32_t DIFFED = INTEGER | REAL | CALENDAR;
constexpr std::uint32_t RATIO = INTEGER | REAL | SPAN;

// How a built-in column op types its column.
enum class Rule : std::uint8_t {
    Same,        // the column's type
    Fill,        // the column's type, none for a text fill of a float column
    Text,        // String
    Case,        // String, or LargeString for a LargeString or LargeBinary
    Float,       // an integer gives Float64, a float keeps its type
    Int64Out,    // Int64
    BoolOut,     // Bool
    Uint32Out,   // Uint32
    Float64Out,  // Float64
    Cast,        // the type that `a` names, for the pairs the cast runs
    Running,     // a running sum or product: the 64-bit type of the sign
    Diff,        // the difference type; a Duration for a temporal column
    PctChange,   // Float16 and Float32 keep their type, the rest give Float64
    Hash,        // Uint64
    AsUnit,      // a Timestamp or Duration in the unit `a` names, else none
    Round,       // the column's type, none where the op refuses its column
    DtDate,      // Timestamp and Date64 give Date32, else none
    DtTime,      // Timestamp gives the time of day in its unit, else none
    DtFormat,    // Int64 and the date types give String, else none
    DtPart,      // Int64 and the date types give Int64, else none
    StrCount,    // Int64
    Extract,     // String, for a pattern with the capture group `a` names
    Zone,        // a Timestamp in the zone `text` names, else none
    Localize,    // tz_localize: a Zone where the op allows its input, else none
    NumpyScalar,  // numpy's type for a column and a number
    Scale,        // as NumpyScalar, and a Duration times an integer
    NumpyColumn,  // numpy's type for two columns
};

// How the ops of one family type their column. `a` and `b` are the tokens of
// their option scalars, none for no option or for a `SCALAR` token, which the
// rule reads itself. `fill` is set where an op reads its text as one character,
// so that the text is not empty.
struct Family {
    Rule rule;
    std::uint32_t takes;
    dftu_op_tok a = DFTU_TOK_NONE;
    dftu_op_tok b = DFTU_TOK_NONE;
    bool fill = false;
};

struct Entry : Family {
    dstd::StringView op;
};

// The ops that have a rule, sorted by name: a letter's rows are next to each
// other (see Letters).
struct RuleTable {
    Entry rows[128] = {};
    std::size_t size = 0;

    template <class... Ops>
    constexpr void add(const Family& family, Ops... ops) {
        for (const dstd::StringView op : {dstd::StringView(ops)...}) {
            std::size_t at = size++;
            for (; at > 0 && op < rows[at - 1].op; --at)
                rows[at] = rows[at - 1];
            rows[at] = Entry{family, op};
        }
    }
};

constexpr RuleTable make_rules() {
    RuleTable table;
    table.add({Rule::Same, EVERY}, "dftu.series.bfill", "dftu.series.drop_nans",
              "dftu.series.drop_nulls", "dftu.series.ffill",
              "dftu.series.reverse");
    table.add({Rule::Same, ORDERED}, "dftu.series.cummax",
              "dftu.series.cummin");
    table.add({Rule::Same, EVERY, DFTU_TOK_I64}, "dftu.series.shift");
    table.add({Rule::Same, COMPARABLE, DFTU_TOK_I32, DFTU_TOK_I32},
              "dftu.series.sort");
    table.add({Rule::Fill, EVERY}, "dftu.series.fill_nan");
    table.add({Rule::Text, TEXTUAL, DFTU_TOK_I64, DFTU_TOK_NONE, true},
              "dftu.series.str_pad_end", "dftu.series.str_pad_start");
    table.add({Rule::Text, TEXTUAL}, "dftu.series.str_remove_prefix",
              "dftu.series.str_remove_suffix");
    table.add({Rule::Text, TEXTUAL, DFTU_TOK_I64, DFTU_TOK_I64},
              "dftu.series.str_slice_stop");
    table.add({Rule::Text, TEXTUAL, DFTU_TOK_I64}, "dftu.series.str_zfill");
    table.add({Rule::Case, TEXTUAL, DFTU_TOK_I32}, "dftu.series.str_case");
    table.add({Rule::Float, MATH}, "dftu.series.arccos", "dftu.series.arccosh",
              "dftu.series.arcsin", "dftu.series.arcsinh", "dftu.series.arctan",
              "dftu.series.arctanh", "dftu.series.cbrt", "dftu.series.cos",
              "dftu.series.cosh", "dftu.series.cot", "dftu.series.erf",
              "dftu.series.erfc", "dftu.series.log10", "dftu.series.sin",
              "dftu.series.sinh", "dftu.series.tan", "dftu.series.tanh");
    table.add({Rule::Int64Out, COMPARABLE, DFTU_TOK_I32, DFTU_TOK_I32},
              "dftu.series.argsort");
    table.add({Rule::Int64Out, EVERY}, "dftu.series.cum_count");
    table.add({Rule::BoolOut, COMPARABLE}, "dftu.series.is_duplicated",
              "dftu.series.is_unique");
    table.add({Rule::BoolOut, MEASURED}, "dftu.series.is_finite",
              "dftu.series.is_infinite", "dftu.series.is_nan");
    table.add({Rule::Uint32Out, BITS}, "dftu.series.bitwise_count_ones",
              "dftu.series.bitwise_count_zeros",
              "dftu.series.bitwise_leading_ones",
              "dftu.series.bitwise_leading_zeros",
              "dftu.series.bitwise_trailing_ones",
              "dftu.series.bitwise_trailing_zeros");
    table.add({Rule::Float64Out, MEASURED, DFTU_TOK_F64},
              "dftu.series.ewm_mean", "dftu.series.ewm_std");
    table.add({Rule::Float64Out, MEASURED}, "dftu.series.interpolate");
    table.add({Rule::Float64Out, COMPARABLE, DFTU_TOK_RANK, DFTU_TOK_I64},
              "dftu.series.rank");
    table.add({Rule::Float64Out, MEASURED, DFTU_TOK_I64, DFTU_TOK_ROLLING},
              "dftu.series.rolling");
    table.add({Rule::Float64Out, MEASURED, DFTU_TOK_I64},
              "dftu.series.rolling_median", "dftu.series.rolling_std",
              "dftu.series.rolling_var");
    table.add({Rule::Float64Out, MEASURED, DFTU_TOK_I64, DFTU_TOK_F64},
              "dftu.series.rolling_quantile");
    table.add({Rule::Cast, EVERY, DFTU_TOK_DTYPE}, "dftu.series.cast");
    table.add({Rule::Running, PRODUCT}, "dftu.series.cum_prod");
    table.add({Rule::Running, SUMMED}, "dftu.series.cumsum");
    table.add({Rule::Diff, DIFFED}, "dftu.series.diff");
    table.add({Rule::PctChange, RATIO}, "dftu.series.pct_change");
    table.add({Rule::Hash, TEXTUAL}, "dftu.hash.fnv1a");
    table.add({Rule::AsUnit, EVERY, DFTU_TOK_I32, DFTU_TOK_I32},
              "dftu.series.dt_as_unit");
    table.add({Rule::Round, EVERY, DFTU_TOK_I64, DFTU_TOK_I32},
              "dftu.series.dt_round");
    table.add({Rule::DtDate, EVERY}, "dftu.series.dt_date");
    table.add({Rule::DtTime, EVERY}, "dftu.series.dt_time");
    table.add({Rule::DtFormat, EVERY, DFTU_TOK_I32}, "dftu.series.dt_format");
    table.add({Rule::DtPart, EVERY, DFTU_TOK_I32, DFTU_TOK_I32},
              "dftu.series.dt_part");
    table.add({Rule::StrCount, TEXTUAL}, "dftu.series.str_count");
    table.add({Rule::Extract, TEXTUAL, DFTU_TOK_I64},
              "dftu.series.str_extract");
    table.add({Rule::Zone, EVERY}, "dftu.series.with_timezone");
    table.add({Rule::Localize, EVERY, DFTU_TOK_I64}, "dftu.series.tz_localize");
    table.add({Rule::NumpyScalar, EVERY, DFTU_TOK_NONE, DFTU_TOK_I32},
              "dftu.series.floordiv_or_zero_scalar",
              "dftu.series.floordiv_scalar", "dftu.series.mod_or_zero_scalar",
              "dftu.series.mod_scalar", "dftu.series.pow_scalar");
    table.add({Rule::Scale, EVERY}, "dftu.series.mul_scalar");
    table.add({Rule::NumpyColumn, EVERY}, "dftu.series.floordiv",
              "dftu.series.floordiv_or_zero", "dftu.series.mod",
              "dftu.series.mod_or_zero", "dftu.series.pow");
    return table;
}
constexpr RuleTable RULE_TABLE = make_rules();
constexpr const auto& RULES = RULE_TABLE.rows;
constexpr std::size_t RULE_COUNT = RULE_TABLE.size;

constexpr bool names_are_unique() {
    for (std::size_t i = 1; i < RULE_COUNT; ++i)
        if (!(RULES[i - 1].op < RULES[i].op)) return false;
    return true;
}
static_assert(names_are_unique(), "an op has one rule");

constexpr dstd::StringView SERIES = "dftu.series.";

constexpr bool in_series(dstd::StringView op) noexcept {
    return op.size() > SERIES.size() &&
           dstd::StringView(op.data(), SERIES.size()) == SERIES;
}

// The names outside SERIES come first in RULES; the rows of one letter after
// SERIES are next to each other, so a lookup reads only the rows of its letter.
struct Letters {
    std::size_t others = 0;
    std::uint8_t lo[128] = {};
    std::uint8_t hi[128] = {};
};

constexpr Letters make_letters() {
    Letters out;
    for (std::size_t i = 0; i < RULE_COUNT; ++i) {
        const dstd::StringView op = RULES[i].op;
        if (!in_series(op)) {
            out.others = i + 1;
            continue;
        }
        const auto c = static_cast<std::size_t>(op[SERIES.size()] & 0x7F);
        if (out.hi[c] == out.lo[c]) out.lo[c] = static_cast<std::uint8_t>(i);
        out.hi[c] = static_cast<std::uint8_t>(i + 1);
    }
    return out;
}
constexpr Letters LETTERS = make_letters();

constexpr bool letters_hold() {
    for (std::size_t i = 0; i < RULE_COUNT; ++i)
        if (in_series(RULES[i].op) != (i >= LETTERS.others)) return false;
    return RULE_COUNT < 255;
}
static_assert(letters_hold(), "RULES keeps the names outside SERIES first");

const Entry* find_rule(dstd::StringView op) noexcept {
    if (in_series(op)) {
        const auto c = static_cast<std::size_t>(op[SERIES.size()] & 0x7F);
        for (std::size_t i = LETTERS.lo[c]; i < LETTERS.hi[c]; ++i)
            if (RULES[i].op == op) return &RULES[i];
        return nullptr;
    }
    for (std::size_t i = 0; i < LETTERS.others; ++i)
        if (RULES[i].op == op) return &RULES[i];
    return nullptr;
}

constexpr bool is_integer(TypeId t) noexcept {
    return is_signed_int_id(t) || is_unsigned_int_id(t);
}

constexpr bool is_numeric_operand(TypeId t) noexcept {
    return t == TypeId::Bool || is_integer(t) || is_float_id(t) ||
           t == TypeId::Decimal128 || t == TypeId::Decimal256;
}

constexpr bool is_number(const dftu_scalar& s) noexcept {
    return s.kind == DFTU_SCALAR_TAG_I64 || s.kind == DFTU_SCALAR_TAG_U64 ||
           s.kind == DFTU_SCALAR_TAG_F64;
}

// The scalar ops refuse a scalar that is not a number, except mul_scalar,
// which reads one as zero (`any_scalar`).
dstd::Optional<DataType> numpy_scalar(const DataType& x, const dftu_scalar& a,
                                      bool any_scalar = false) {
    const TypeId t = x.id;
    if (!is_numeric_operand(t) || !(any_scalar || is_number(a)))
        return dstd::nullopt;
    const TypeId col = numpy_result_type(t, t);
    if (a.kind == DFTU_SCALAR_TAG_F64)
        return scalar(is_float_id(col) ? col : TypeId::Float64);
    return scalar(col == TypeId::Bool ? TypeId::Int64 : col);
}

dstd::Optional<DataType> numpy_column(const DataType& x, const DataType* y) {
    if (!y || !is_numeric_operand(x.id) || !is_numeric_operand(y->id))
        return dstd::nullopt;
    const TypeId out = numpy_result_type(x.id, y->id);
    return scalar(out == TypeId::Bool ? TypeId::Int8 : out);
}

// Whether str_extract takes the pattern and the capture group `a` names. The
// pattern that this thread was last given and the group it took are kept, so
// a deep plan of one extract does not compile its pattern at each op.
bool extract_accepts(const dftu_scalar& a, dstd::StringView pattern) {
    const auto group = option_i64(a);
    if (!group) return false;
    static thread_local dstd::String t_pattern;
    static thread_local std::int64_t t_group = -1;
    if (*group >= 0 && *group <= t_group &&
        pattern == dstd::StringView(t_pattern))
        return true;
    if (!str_extract_accepts(pattern, *group)) return false;
    t_pattern.assign(pattern);
    t_group = *group;
    return true;
}

// A zone that the database held when this thread last asked. The database
// keeps every zone it loads, so a zone found once is found again, and a deep
// plan of zone ops does not take the database's lock at each op.
bool zone_held(dstd::StringView name) {
    static thread_local dstd::String t_held;
    if (name == dstd::StringView(t_held)) return true;
    if (!tz::zone(name)) return false;
    t_held.assign(name);
    return true;
}

// A Timestamp in a zone that the database does not hold: the ops that read the
// zone of their column refuse it before they read a row. A column of no zone,
// and the zone that this thread found last, are known from the id of the
// zone, with no lock.
bool zone_missing(const DataType& x) {
    const std::uint32_t zone = x.timezone_id();
    if (zone == 0) return false;
    static thread_local std::uint32_t t_held = 0;
    if (zone == t_held) return false;
    if (!tz::zone(x.timezone())) return true;
    t_held = zone;
    return false;
}

// Whether the executor reads the options of the op (see fill_args): each
// through read_option, so the rule and the step accept the same values.
bool options_read(const Entry& entry, const dftu_scalar& a,
                  const dftu_scalar& b, dstd::StringView text) {
    dftu_op_val v{};
    if (entry.a != DFTU_TOK_NONE && !read_option(entry.a, a, v)) return false;
    if (entry.b != DFTU_TOK_NONE && !read_option(entry.b, b, v)) return false;
    return !entry.fill || !text.empty();
}

// An integer option that the executor reads (see fill_args) and that lies in
// [low, high]: text, a float, null and an out of range integer are refused.
bool option_in(const dftu_scalar& s, std::int32_t low, std::int32_t high) {
    const auto n = option_i32(s);
    return n && *n >= low && *n <= high;
}

bool is_time_unit_option(const dftu_scalar& s) {
    return option_in(s, DFTU_TIME_UNIT_SECOND, DFTU_TIME_UNIT_NANO);
}

// What dftu_series_tz_localize_opts refuses before it reads a row: an option
// that is not an integer or is out of range, a shift that is not a whole tick
// of the column, a column in a zone that the database does not hold, a zone
// given to a column that has one, and a zone that the database does not hold.
// A type check interns no text of its own, so the zone name is set only after
// the database holds it.
dstd::Optional<DataType> localize(const DataType& x, const dftu_scalar& a,
                                  dstd::StringView text) {
    const auto packed = option_i64(a);
    if (!packed) return dstd::nullopt;
    const std::int64_t options = *packed;
    // An arithmetic shift keeps the sign of the nanosecond shift.
    if ((options & 0xff) > DFTU_TZ_AMBIGUOUS_INFER ||
        ((options >> 8) & 0xff) > DFTU_TZ_NONEXISTENT_SHIFT ||
        (options >> 16) % nanos_per_unit(x.time_unit()) != 0)
        return dstd::nullopt;
    if (x.timezone_id() != 0 && (!text.empty() || zone_missing(x)))
        return dstd::nullopt;
    if (!text.empty() && !zone_held(text)) return dstd::nullopt;
    DataType out = x;
    out.set_timezone(text);
    return out;
}

}  // namespace

dstd::Optional<DataType> column_op_type(
    dstd::StringView op, const DataType& first, const DataType* second,
    const dftu_scalar& a, const dftu_scalar& b, dstd::StringView text) {
    const Entry* entry = find_rule(op);
    if (!entry) return dstd::nullopt;
    const DataType& x = first;
    const TypeId t = x.id;
    if (x.is_json() || (entry->takes & kinds(kind_of(t))) == 0 ||
        !options_read(*entry, a, b, text))
        return dstd::nullopt;
    const bool temporal = t == TypeId::Timestamp || t == TypeId::Duration ||
                          t == TypeId::Date32 || t == TypeId::Date64;
    switch (entry->rule) {
        case Rule::Same:
            return x;
        case Rule::Fill:
            if ((kinds(kind_of(t)) & REAL) != 0 &&
                (a.kind == DFTU_SCALAR_TAG_STR ||
                 a.kind == DFTU_SCALAR_TAG_ERR))
                return dstd::nullopt;
            return x;
        case Rule::Text:
            return scalar(TypeId::String);
        case Rule::Case:
            if (!option_in(a, DFTU_STR_CAPITALIZE, DFTU_STR_SWAPCASE))
                return dstd::nullopt;
            return scalar(t == TypeId::LargeString || t == TypeId::LargeBinary
                              ? TypeId::LargeString
                              : TypeId::String);
        case Rule::Float:
            if (is_integer(t)) return scalar(TypeId::Float64);
            return x;
        case Rule::Int64Out:
        case Rule::StrCount:
            return scalar(TypeId::Int64);
        case Rule::BoolOut:
            return scalar(TypeId::Bool);
        case Rule::Float64Out:
            return scalar(TypeId::Float64);
        case Rule::Uint32Out:
            return scalar(TypeId::Uint32);
        case Rule::Hash:
            return scalar(TypeId::Uint64);
        case Rule::Cast: {
            const auto to = static_cast<TypeId>(*option_i32(a));
            if (!cast_supported(t, to)) return dstd::nullopt;
            if (to == t) return x;
            // A List and a LargeList differ in their offsets, not their items.
            if (!x.fields.empty()) {
                DataType out = x;
                out.id = to;
                return out;
            }
            return scalar(to);
        }
        case Rule::Running:
            if (t == TypeId::Bool) return scalar(TypeId::Int64);
            if (running_type(t) == t) return x;
            return scalar(running_type(t));
        case Rule::Diff:
            if (temporal || t == TypeId::Time32 || t == TypeId::Time64)
                return duration_of(date_diff_unit(t, x.time_unit()));
            return scalar(diff_type(t));
        case Rule::PctChange:
            return scalar(t == TypeId::Float16 || t == TypeId::Float32
                              ? t
                              : TypeId::Float64);
        case Rule::AsUnit: {
            if ((t != TypeId::Timestamp && t != TypeId::Duration) ||
                !is_time_unit_option(a) ||
                !option_in(b, DFTU_DT_UNIT_FLOOR, DFTU_DT_UNIT_POLARS))
                return dstd::nullopt;
            DataType out = x;
            out.set_time_unit(static_cast<TimeUnit>(*option_i32(a)));
            return out;
        }
        case Rule::Round:
            if ((t != TypeId::Int64 && t != TypeId::Timestamp &&
                 t != TypeId::Duration && t != TypeId::Date64) ||
                zone_missing(x))
                return dstd::nullopt;
            if (const auto every = option_i64(a); !every || *every <= 0)
                return dstd::nullopt;
            if (!option_in(b, DFTU_DT_FLOOR, DFTU_DT_ROUND))
                return dstd::nullopt;
            return x;
        case Rule::DtDate:
            if ((t != TypeId::Timestamp && t != TypeId::Date64) ||
                zone_missing(x))
                return dstd::nullopt;
            return scalar(TypeId::Date32);
        case Rule::DtTime:
            if (t != TypeId::Timestamp || zone_missing(x)) return dstd::nullopt;
            return time_of(x.time_unit());
        case Rule::DtFormat:
            if ((t != TypeId::Int64 && !temporal) || zone_missing(x) ||
                !is_time_unit_option(a) ||
                !common::invalid_time_format(text).empty())
                return dstd::nullopt;
            return scalar(TypeId::String);
        case Rule::DtPart:
            if ((t != TypeId::Int64 && !temporal) || zone_missing(x) ||
                !option_in(a, DFTU_DT_YEAR, DFTU_DT_EPOCH_DAYS) ||
                !is_time_unit_option(b))
                return dstd::nullopt;
            return scalar(TypeId::Int64);
        case Rule::Extract:
            if (!extract_accepts(a, text)) return dstd::nullopt;
            return scalar(TypeId::String);
        case Rule::Zone: {
            if (t != TypeId::Timestamp) return dstd::nullopt;
            // A zone that the op would refuse is not typed, and a type check
            // never interns text of its own.
            if (!text.empty() && !zone_held(text)) return dstd::nullopt;
            DataType out = x;
            out.set_timezone(text);
            return out;
        }
        case Rule::Localize:
            if (t != TypeId::Timestamp) return dstd::nullopt;
            return localize(x, a, text);
        case Rule::NumpyScalar:
            return numpy_scalar(x, a);
        case Rule::Scale:
            if (t == TypeId::Duration)
                return a.kind == DFTU_SCALAR_TAG_F64
                           ? dstd::nullopt
                           : dstd::Optional<DataType>(x);
            return numpy_scalar(x, a, true);
        case Rule::NumpyColumn:
            return numpy_column(x, second);
    }
    return dstd::nullopt;
}

std::size_t column_op_rule_count() noexcept { return RULE_COUNT; }

dstd::StringView column_op_rule_name(std::size_t index) noexcept {
    return RULES[index].op;
}

}  // namespace dftracer::utils::dataframe::lazy_internal
