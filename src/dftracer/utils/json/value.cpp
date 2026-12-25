// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <simdjson.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <new>
#include <type_traits>
#include <utility>

namespace dftracer::utils::json {

namespace detail {

struct DocumentState {
    simdjson::ondemand::parser parser;
    dstd::String buffer;
    // The line being read: the private buffer, or text the caller owns.
    const char* text = nullptr;
    std::size_t length = 0;
    // Bytes readable from `text`, at least `length` plus the simdjson padding.
    std::size_t capacity = 0;
    simdjson::ondemand::document doc;
    dstd::StringArena strings;
    bool broken = false;
    // A value below the root has read since the root last did: the root's
    // iterator no longer sits where its next read expects.
    bool disturbed = false;
    // The bytes of the line before this one are known to hold no backslash.
    const char* clean_to = nullptr;
    // Callbacks of for_each_member and for_each_element that are running.
    int walking = 0;
    dstd::UniquePtr<simdjson::ondemand::parser> child_parser;
    simdjson::ondemand::document child_doc;

    const char* end() const { return text + length; }
};

}  // namespace detail

namespace {

using OnDemand = simdjson::ondemand::value;
using Access = detail::ValueAccess;

constexpr std::uint8_t FRESH = 0;
constexpr std::uint8_t PROBED = 1;
constexpr std::uint8_t SPENT = 2;

// A read error other than "no such field", "wrong type" or "past the end"
// leaves simdjson's iterator unusable: the line is marked broken and every
// later read of it comes back empty.
bool note(detail::DocumentState& st, simdjson::error_code code) {
    if (code != simdjson::SUCCESS && code != simdjson::NO_SUCH_FIELD &&
        code != simdjson::INCORRECT_TYPE &&
        code != simdjson::INDEX_OUT_OF_BOUNDS)
        st.broken = true;
    return code == simdjson::SUCCESS;
}

struct Walk {
    detail::DocumentState& st;
    explicit Walk(detail::DocumentState& s) : st(s) { ++st.walking; }
    ~Walk() { --st.walking; }
};

// A skip over a malformed part can abandon the iterator without an error
// reaching a read, and any use of the dead iterator crashes.
bool usable(detail::DocumentState& st) {
    if (st.broken) return false;
    if (!st.doc.is_alive()) st.broken = true;
    return !st.broken;
}

simdjson::error_code open_document(detail::DocumentState& st,
                                   simdjson::ondemand::value& root) {
    auto parsed = st.parser.iterate(st.text, st.length, st.capacity);
    if (parsed.error()) return parsed.error();
    st.doc = std::move(parsed.value_unsafe());
    return st.doc.get_value().get(root);
}

dstd::Unexpected<dstd::Error> parse_error(simdjson::error_code code) {
    return common::make_error<"invalid JSON: {}">(
        common::ErrorCode::Parse, simdjson::error_message(code));
}

bool is_space(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

// The bytes of the string that starts at `rest`, its closing quote included, or
// all of `rest` when it never closes.
std::size_t skip_string(dstd::StringView rest) {
    const char* q = rest.data() + 1;
    const char* const end = rest.data() + rest.size();
    while (q < end && *q != '"') {
        if (*q == '\\') ++q;
        ++q;
    }
    return q < end ? static_cast<std::size_t>(q + 1 - rest.data())
                   : rest.size();
}

int hex_digit(char c) {
    if (dstd::is_ascii_digit(c)) return c - '0';
    if (dstd::is_ascii_xdigit(c)) return dstd::to_ascii_lower(c) - 'a' + 10;
    return -1;
}

bool read_hex4(dstd::StringView text, unsigned& out) {
    if (text.size() < 4) return false;
    unsigned v = 0;
    for (int i = 0; i < 4; ++i) {
        const int d = hex_digit(text[i]);
        if (d < 0) return false;
        v = (v << 4) | static_cast<unsigned>(d);
    }
    out = v;
    return true;
}

// The decoded text is never longer than the escaped text, so `dst` needs
// text.size() bytes.
bool unescape(dstd::StringView text, char* dst, std::size_t& length) {
    const char* p = text.data();
    const char* const end = p + text.size();
    char* out = dst;
    while (p < end) {
        if (*p != '\\') {
            *out++ = *p++;
            continue;
        }
        if (++p == end) return false;
        switch (*p++) {
            case '"':
                *out++ = '"';
                break;
            case '\\':
                *out++ = '\\';
                break;
            case '/':
                *out++ = '/';
                break;
            case 'b':
                *out++ = '\b';
                break;
            case 'f':
                *out++ = '\f';
                break;
            case 'n':
                *out++ = '\n';
                break;
            case 'r':
                *out++ = '\r';
                break;
            case 't':
                *out++ = '\t';
                break;
            case 'u': {
                unsigned cp;
                if (!read_hex4(dstd::StringView(p, end - p), cp)) return false;
                p += 4;
                if (cp >= 0xD800 && cp < 0xDC00) {
                    unsigned low;
                    if (end - p < 6 || p[0] != '\\' || p[1] != 'u' ||
                        !read_hex4(dstd::StringView(p + 2, end - p - 2), low) ||
                        low < 0xDC00 || low > 0xDFFF)
                        return false;
                    p += 6;
                    cp = 0x10000 + ((cp - 0xD800) << 10) + (low - 0xDC00);
                } else if (cp >= 0xDC00 && cp <= 0xDFFF) {
                    return false;
                }
                dstd::utf8_encode(cp, [&](char b) { *out++ = b; });
                break;
            }
            default:
                return false;
        }
    }
    length = static_cast<std::size_t>(out - dst);
    return true;
}

}  // namespace

namespace detail {

dstd::StringView value_extent(dstd::StringView rest) {
    const char* const start = rest.data();
    const char* const end = start + rest.size();
    const char* q = start;
    if (q >= end) return {};
    if (*q == '{' || *q == '[') {
        int depth = 0;
        for (; q < end; ++q) {
            const char c = *q;
            if (c == '"') {
                q += skip_string(dstd::StringView(q, end - q)) - 1;
            } else if (c == '{' || c == '[') {
                ++depth;
            } else if (c == '}' || c == ']') {
                if (--depth == 0) {
                    ++q;
                    break;
                }
            }
        }
    } else if (*q == '"') {
        q += skip_string(dstd::StringView(q, end - q));
    } else {
        while (q < end && !is_space(*q) && *q != ',' && *q != '}' && *q != ']')
            ++q;
    }
    q = std::min(q, end);
    return {start, static_cast<std::size_t>(q - start)};
}

dstd::Optional<dstd::StringView> decode_string(dstd::StringView text,
                                               dstd::StringArena& arena) {
    if (!std::memchr(text.data(), '\\', text.size())) return text;
    // Reserve the whole escaped length: the decoded text is never longer.
    const dstd::StringView room = arena.push(text);
    char* dst = const_cast<char*>(room.data());
    std::size_t length;
    // The copy in the arena is the source, so decode over it in place: a
    // decoded byte is never written ahead of the byte being read.
    if (!unescape(room, dst, length)) return text;
    return dstd::StringView(dst, length);
}

dstd::Optional<dstd::StringView> read_string(dstd::StringView token,
                                             dstd::StringArena& arena) {
    if (token.size() < 2 || token.front() != '"' || token.back() != '"')
        return dstd::nullopt;
    return decode_string(token.substr(1, token.size() - 2), arena);
}

dstd::Optional<dstd::StringView> read_key(
    simdjson::ondemand::raw_json_string key, dstd::StringView line,
    dstd::StringArena& arena) {
    const char* begin = key.raw();
    const char* const end = line.data() + line.size();
    const char* q = begin;
    while (q < end && *q != '"') {
        if (*q == '\\') ++q;
        ++q;
    }
    if (q >= end) return dstd::nullopt;
    return decode_string(
        dstd::StringView(begin, static_cast<std::size_t>(q - begin)), arena);
}

dstd::Optional<double> refused_number(dstd::StringView token) {
    constexpr long EXPONENT_CAP = 100000000;
    const char* p = token.data();
    const char* const end = p + token.size();
    const bool negative = p < end && *p == '-';
    if (negative) ++p;
    if (p == end || !dstd::is_ascii_digit(*p)) return dstd::nullopt;
    const char* const int_begin = p;
    if (*p == '0') {
        ++p;
    } else {
        while (p < end && dstd::is_ascii_digit(*p)) ++p;
    }
    const char* const int_end = p;
    const char* frac_begin = p;
    const char* frac_end = p;
    if (p < end && *p == '.') {
        frac_begin = ++p;
        while (p < end && dstd::is_ascii_digit(*p)) ++p;
        frac_end = p;
        if (frac_end == frac_begin) return dstd::nullopt;
    }
    long exponent = 0;
    if (p < end && (*p == 'e' || *p == 'E')) {
        ++p;
        bool exponent_negative = false;
        if (p < end && (*p == '+' || *p == '-'))
            exponent_negative = *p++ == '-';
        const char* const digits = p;
        for (; p < end && dstd::is_ascii_digit(*p); ++p)
            if (exponent < EXPONENT_CAP) exponent = exponent * 10 + (*p - '0');
        if (p == digits) return dstd::nullopt;
        if (exponent_negative) exponent = -exponent;
    }
    if (p != end) return dstd::nullopt;
    long leading_zeros = 0;
    bool nonzero = false;
    for (const char* d = int_begin; d < int_end && !nonzero; ++d) {
        if (*d == '0')
            ++leading_zeros;
        else
            nonzero = true;
    }
    for (const char* d = frac_begin; d < frac_end && !nonzero; ++d) {
        if (*d == '0')
            ++leading_zeros;
        else
            nonzero = true;
    }
    const double sign = negative ? -1.0 : 1.0;
    if (!nonzero) return sign * 0.0;
    // The decimal exponent of the first nonzero digit.
    const long magnitude =
        static_cast<long>(int_end - int_begin) - 1 - leading_zeros + exponent;
    if (magnitude >= 308) return sign * std::numeric_limits<double>::infinity();
    if (magnitude < -330) return sign * 0.0;
    return dstd::nullopt;
}

dstd::Optional<dstd::StringView> raw_string(simdjson::ondemand::value& value) {
    const dstd::StringView token = trim_token(value.raw_json_token());
    if (token.size() < 2 || token.front() != '"' || token.back() != '"')
        return dstd::nullopt;
    return token.substr(1, token.size() - 2);
}

dstd::StringView raw_key(simdjson::ondemand::raw_json_string key) {
    const char* const begin = key.raw();
    const char* q = begin;
    while (*q != '"') {
        if (*q == '\\') ++q;
        ++q;
    }
    return dstd::StringView(begin, static_cast<std::size_t>(q - begin));
}

void repair_line(char* data, std::size_t size) {
    bool in_string = false;
    bool escaped = false;
    for (std::size_t i = 0; i < size; ++i) {
        const unsigned char c = static_cast<unsigned char>(data[i]);
        if (!in_string) {
            in_string = c == '"';
            continue;
        }
        if (!escaped) {
            if (c == '"') {
                in_string = false;
                continue;
            }
            if (c == '\\') {
                escaped = true;
                continue;
            }
        }
        const bool after_backslash = escaped;
        escaped = false;
        if (c < 0x20) {
            data[i] = '?';
            if (after_backslash) data[i - 1] = '?';
        } else if (c >= 0x80) {
            const std::size_t length = dstd::utf8_sequence_size(
                reinterpret_cast<const unsigned char*>(data) + i, size - i);
            if (length == 0) {
                data[i] = '?';
                if (after_backslash) data[i - 1] = '?';
            } else {
                i += length - 1;
            }
        }
    }
}

bool is_integer_number(dstd::StringView token) {
    std::size_t i = 0;
    if (i < token.size() && token[i] == '-') ++i;
    if (i == token.size()) return false;
    if (token[i] == '0') return i + 1 == token.size();
    if (token[i] < '1' || token[i] > '9') return false;
    for (++i; i < token.size(); ++i)
        if (token[i] < '0' || token[i] > '9') return false;
    return true;
}

dstd::Optional<WholePart> whole_part(dstd::StringView token) {
    const std::size_t n = token.size();
    const auto digit = [&](std::size_t at) {
        return at < n && token[at] >= '0' && token[at] <= '9';
    };
    WholePart out;
    std::size_t i = 0;
    out.negative = i < n && token[i] == '-';
    if (out.negative) ++i;
    if (!digit(i)) return dstd::nullopt;
    const std::size_t int_begin = i;
    while (digit(i)) ++i;
    const std::size_t int_end = i;
    std::size_t frac_begin = i, frac_end = i;
    if (i < n && token[i] == '.') {
        frac_begin = ++i;
        if (!digit(i)) return dstd::nullopt;
        while (digit(i)) ++i;
        frac_end = i;
    }
    // A power of ten past any that can matter, so the sums below cannot wrap.
    constexpr std::int64_t EXP_CAP = 100000;
    std::int64_t exp10 = 0;
    if (i < n && (token[i] == 'e' || token[i] == 'E')) {
        ++i;
        const bool down = i < n && token[i] == '-';
        if (i < n && (token[i] == '-' || token[i] == '+')) ++i;
        if (!digit(i)) return dstd::nullopt;
        for (; digit(i); ++i)
            if (exp10 < EXP_CAP) exp10 = exp10 * 10 + (token[i] - '0');
        if (down) exp10 = -exp10;
    }
    if (i != n) return dstd::nullopt;
    // The digits as one run, int part then fraction, at position p.
    const std::size_t int_n = int_end - int_begin;
    const std::size_t total = int_n + (frac_end - frac_begin);
    const auto at = [&](std::size_t p) {
        return token[p < int_n ? int_begin + p : frac_begin + (p - int_n)];
    };
    std::size_t lead = 0;
    while (lead < total && at(lead) == '0') ++lead;
    if (lead == total) return out;
    std::size_t end = total;
    while (at(end - 1) == '0') --end;
    // The value is digits [lead, end) times 10^scale, with no zero at the end.
    const std::int64_t scale =
        exp10 - static_cast<std::int64_t>(frac_end - frac_begin) +
        static_cast<std::int64_t>(total - end);
    out.fraction = scale < 0;
    const std::int64_t int_digits =
        static_cast<std::int64_t>(end - lead) + scale;
    if (int_digits <= 0) return out;
    if (int_digits > 20) {
        out.saturated = true;
        out.whole = std::numeric_limits<std::uint64_t>::max();
        return out;
    }
    constexpr std::uint64_t TEN = 10;
    const std::size_t stop =
        scale < 0 ? lead + static_cast<std::size_t>(int_digits) : end;
    std::uint64_t v = 0;
    bool wide = false;
    for (std::size_t p = lead; p < stop && !wide; ++p)
        wide = dstd::bits::mul_overflow(v, TEN, &v) ||
               dstd::bits::add_overflow(
                   v, static_cast<std::uint64_t>(at(p) - '0'), &v);
    for (std::int64_t e = 0; e < scale && !wide; ++e)
        wide = dstd::bits::mul_overflow(v, TEN, &v);
    out.saturated = wide;
    out.whole = wide ? std::numeric_limits<std::uint64_t>::max() : v;
    return out;
}

dstd::Optional<std::uint64_t> exact_unsigned(dstd::StringView token) {
    const dstd::Optional<WholePart> w = whole_part(token);
    if (!w || w->fraction || w->saturated || (w->negative && w->whole != 0))
        return dstd::nullopt;
    return w->whole;
}

Value ValueAccess::make(DocumentState* owner, OnDemand v, bool root) {
    static_assert(
        sizeof(OnDemand) <= Value::STORAGE_SIZE && alignof(OnDemand) <= 8,
        "Value::storage_ must hold an on-demand value");
    static_assert(std::is_trivially_copyable_v<OnDemand> &&
                      std::is_trivially_destructible_v<OnDemand>,
                  "Value moves its on-demand value as bytes");
    Value out;
    ::new (static_cast<void*>(out.storage_)) OnDemand(v);
    out.owner_ = owner;
    out.root_ = root;
    out.start_ = v.raw_json_token().data();
    return out;
}

OnDemand& ValueAccess::inner(Value& v) {
    return *std::launder(reinterpret_cast<OnDemand*>(v.storage_));
}

const OnDemand& ValueAccess::inner(const Value& v) {
    return *std::launder(reinterpret_cast<const OnDemand*>(v.storage_));
}

bool ValueAccess::broken(const Value& v) {
    return v.owner_ && v.owner_->broken;
}

void ValueAccess::mark_broken(const Value& v) {
    if (v.owner_) v.owner_->broken = true;
}

bool ValueAccess::event(const Value& v, EventView& out) {
    if (!v.owner_ || !v.start_ || !usable(*v.owner_)) return false;
    DocumentState& st = *v.owner_;
    out.strings = &st.strings;
    if (v.root_) {
        if (st.walking > 0) return false;
        v.state_ = SPENT;
        out.doc = &st.doc;
        out.text = dstd::StringView(st.text, st.length);
        return true;
    }
    const dstd::StringView text = value_extent(dstd::StringView(
        v.start_, static_cast<std::size_t>(st.end() - v.start_)));
    if (!st.child_parser)
        st.child_parser = dstd::make_unique<simdjson::ondemand::parser>();
    const char* const limit = st.text + st.capacity;
    if (st.child_parser
            ->iterate(text.data(), text.size(),
                      static_cast<std::size_t>(limit - text.data()))
            .get(st.child_doc))
        return false;
    out.doc = &st.child_doc;
    out.text = text;
    return true;
}

bool ValueAccess::begin_object(Value& v, ObjectWalk& out) {
    if (!v.owner_ || !v.start_ || *v.start_ != '{' || !v.fresh_for_read())
        return false;
    if (!note(*v.owner_, inner(v).get_object().get(out.object))) return false;
    v.state_ = SPENT;
    out.rest = dstd::StringView(
        v.start_, static_cast<std::size_t>(v.owner_->end() - v.start_));
    out.strings = &v.owner_->strings;
    return true;
}

bool ValueAccess::begin_value(Value& v, ValueWalk& out) {
    if (!v.owner_ || !v.start_ || !v.fresh_for_read()) return false;
    out.value = inner(v);
    v.state_ = SPENT;
    out.rest = dstd::StringView(
        v.start_, static_cast<std::size_t>(v.owner_->end() - v.start_));
    out.strings = &v.owner_->strings;
    return true;
}

bool ValueAccess::end_object(const Value& v) {
    return v.owner_ && usable(*v.owner_);
}

void ValueAccess::rewind(Value& v) {
    if (v.root_ && (v.state_ != FRESH || v.owner_->disturbed)) v.restart_root();
}

}  // namespace detail

Document::Document() : state_(dstd::make_unique<detail::DocumentState>()) {}

Document::~Document() = default;
Document::Document(Document&&) noexcept = default;
Document& Document::operator=(Document&&) noexcept = default;

namespace {

dstd::Result<Value> open_line(detail::DocumentState& st) {
    st.strings.clear();
    st.broken = false;
    st.disturbed = false;
    OnDemand root;
    simdjson::error_code code = open_document(st, root);
    if (detail::is_repairable(code)) {
        if (st.text != st.buffer.data()) {
            st.buffer.assign(st.text, st.length);
            st.buffer.resize(st.length + simdjson::SIMDJSON_PADDING);
            st.text = st.buffer.data();
            st.capacity = st.buffer.size();
        }
        detail::repair_line(st.buffer.data(), st.length);
        code = open_document(st, root);
    }
    // After the repair, which can move the text to the document's buffer.
    st.clean_to = st.text;
    if (code) return parse_error(code);
    return Access::make(&st, root, true);
}

}  // namespace

dstd::Result<Value> Document::parse(dstd::StringView line) {
    detail::DocumentState& st = *state_;
    st.buffer.assign(line.data() ? line.data() : "", line.size());
    st.buffer.resize(line.size() + simdjson::SIMDJSON_PADDING);
    st.text = st.buffer.data();
    st.length = line.size();
    st.capacity = st.buffer.size();
    return open_line(st);
}

dstd::Result<Value> Document::parse_in_place(dstd::StringView line,
                                             std::size_t capacity) {
    detail::DocumentState& st = *state_;
    st.text = line.data();
    st.length = line.size();
    st.capacity = capacity;
    return open_line(st);
}

std::size_t Document::capacity() const { return state_->parser.capacity(); }

std::size_t Document::text_bytes() const {
    std::size_t bytes = state_->buffer.capacity();
    for (const auto& block : state_->strings.blocks) bytes += block.size;
    return bytes;
}

Value::Type Value::type() {
    switch (*start_) {
        case '{':
            return Type::Object;
        case '[':
            return Type::Array;
        case '"':
            return Type::String;
        case 't':
        case 'f':
            return Type::Bool;
        case 'n':
            return Type::Null;
        default:
            break;
    }
    const dstd::StringView token = detail::value_extent(dstd::StringView(
        start_, static_cast<std::size_t>(owner_->end() - start_)));
    if (token.empty()) return Type::Null;
    bool integer = true;
    for (char c : token) {
        if (c == '.' || c == 'e' || c == 'E' || c == '+') {
            integer = false;
        } else if (c != '-' && (c < '0' || c > '9')) {
            return Type::Null;
        }
    }
    if (!integer) return Type::Double;
    std::int64_t ignored;
    const auto r = dstd::from_chars(token, ignored);
    return r.ec == std::errc() && r.ptr == token.data() + token.size()
               ? Type::Int
               : Type::Double;
}

dstd::StringView Value::raw() {
    return detail::value_extent(dstd::StringView(
        start_, static_cast<std::size_t>(owner_->end() - start_)));
}

dstd::Optional<Value> Value::find(dstd::StringView key) {
    if (*start_ != '{' || !usable(*owner_)) return dstd::nullopt;
    if (!root_) {
        if (state_ == SPENT) return dstd::nullopt;
        owner_->disturbed = true;
    } else if (state_ == SPENT || owner_->disturbed) {
        if (!restart_root()) return dstd::nullopt;
    }
    OnDemand child;
    const bool found = note(
        *owner_, Access::inner(*this).find_field_unordered(key).get(child));
    state_ = PROBED;
    if (!found) return dstd::nullopt;
    return Access::make(owner_, child, false);
}

namespace {

// Whether the bytes of `span` hold a backslash. A line that holds none reads
// no member under an escaped name, so a plain name found there is the first
// of its kind.
bool has_backslash(dstd::StringView span) {
    return std::memchr(span.data(), '\\', span.size()) != nullptr;
}

}  // namespace

dstd::Optional<Value> Value::find_first(dstd::StringView key) {
    if (*start_ != '{' || !usable(*owner_)) return dstd::nullopt;
    // A lookup resumes where the last one stopped; the first member of a name
    // is found from the start of the object.
    if (root_ && (state_ != FRESH || owner_->disturbed) && !restart_root())
        return dstd::nullopt;
    const bool again = root_ || state_ == FRESH;
    auto hit = find(key);
    // The bytes checked once are not checked again.
    const char* const upto = hit ? hit->start_ : owner_->end();
    if (upto <= owner_->clean_to) return hit;
    if (!has_backslash(dstd::StringView(
            owner_->clean_to,
            static_cast<std::size_t>(upto - owner_->clean_to)))) {
        owner_->clean_to = upto;
        return hit;
    }
    if (!again || !fresh_for_read()) return hit;
    simdjson::ondemand::object object;
    if (!note(*owner_, Access::inner(*this).get_object().get(object)))
        return dstd::nullopt;
    state_ = SPENT;
    for (auto field_result : object) {
        simdjson::ondemand::field field;
        if (!note(*owner_, std::move(field_result).get(field))) break;
        const auto name = detail::read_key(
            field.key(), dstd::StringView(owner_->text, owner_->length),
            owner_->strings);
        if (!name || *name != key) continue;
        return Access::make(owner_, field.value(), false);
    }
    return dstd::nullopt;
}

void Value::for_each_member(
    dstd::FunctionRef<void(dstd::StringView, Value)> fn) {
    walk_members([&](dstd::StringView name, Value value) {
        fn(name, std::move(value));
        return true;
    });
}

void Value::for_each_member_while(
    dstd::FunctionRef<bool(dstd::StringView, Value)> fn) {
    walk_members(fn);
}

template <class Fn>
void Value::walk_members(Fn&& fn) {
    if (*start_ != '{' || !fresh_for_read()) return;
    simdjson::ondemand::object object;
    if (!note(*owner_, Access::inner(*this).get_object().get(object))) return;
    state_ = SPENT;
    const Walk walk(*owner_);
    for (auto field_result : object) {
        simdjson::ondemand::field field;
        if (!note(*owner_, std::move(field_result).get(field))) break;
        const auto name = detail::read_key(
            field.key(), dstd::StringView(owner_->text, owner_->length),
            owner_->strings);
        const OnDemand member = field.value();
        if (!name) continue;
        if (!fn(*name, Access::make(owner_, member, false))) return;
    }
}

void Value::for_each_element(dstd::FunctionRef<void(Value)> fn) {
    walk_elements([&](Value item) {
        fn(std::move(item));
        return true;
    });
}

void Value::for_each_element_while(dstd::FunctionRef<bool(Value)> fn) {
    walk_elements(fn);
}

template <class Fn>
void Value::walk_elements(Fn&& fn) {
    if (*start_ != '[' || !fresh_for_read()) return;
    simdjson::ondemand::array array;
    if (!note(*owner_, Access::inner(*this).get_array().get(array))) return;
    state_ = SPENT;
    const Walk walk(*owner_);
    for (auto element : array) {
        OnDemand item;
        if (!note(*owner_, element.get(item))) break;
        if (!fn(Access::make(owner_, item, false))) return;
    }
}

dstd::Optional<std::int64_t> Value::as_int() {
    const char c = *start_;
    if ((c != '-' && (c < '0' || c > '9')) || !fresh_for_read())
        return dstd::nullopt;
    // A number outside int64 or in double form is not an int; asking the
    // parser would only raise an error.
    const dstd::StringView token = raw();
    std::int64_t out;
    const auto parsed = dstd::from_chars(token, out);
    if (parsed.ec != std::errc() || parsed.ptr != token.data() + token.size())
        return dstd::nullopt;
    if (Access::inner(*this).get_int64().get(out)) {
        owner_->broken = true;
        return dstd::nullopt;
    }
    state_ = SPENT;
    return out;
}

dstd::Optional<double> Value::as_double() {
    const char c = *start_;
    if ((c != '-' && (c < '0' || c > '9')) || !fresh_for_read())
        return dstd::nullopt;
    double out;
    const simdjson::error_code code =
        Access::inner(*this).get_double().get(out);
    if (code == simdjson::NUMBER_ERROR) {
        if (const auto refused = detail::refused_number(raw())) {
            state_ = SPENT;
            return refused;
        }
    }
    if (code) {
        owner_->broken = true;
        return dstd::nullopt;
    }
    state_ = SPENT;
    return out;
}

dstd::Optional<dstd::StringView> Value::as_string() {
    if (*start_ != '"') return dstd::nullopt;
    const auto out = detail::read_string(
        detail::value_extent(dstd::StringView(
            start_, static_cast<std::size_t>(owner_->end() - start_))),
        owner_->strings);
    if (!out) owner_->broken = true;
    return out;
}

dstd::Optional<bool> Value::as_bool() {
    if ((*start_ != 't' && *start_ != 'f') || !fresh_for_read())
        return dstd::nullopt;
    bool out;
    if (Access::inner(*this).get_bool().get(out)) {
        owner_->broken = true;
        return dstd::nullopt;
    }
    state_ = SPENT;
    return out;
}

bool Value::fresh_for_read() {
    if (!usable(*owner_)) return false;
    if (!root_) {
        owner_->disturbed = true;
        return state_ == FRESH;
    }
    if (state_ == FRESH && !owner_->disturbed) return true;
    return restart_root();
}

bool Value::restart_root() {
    if (!usable(*owner_) || owner_->walking > 0) return false;
    owner_->doc.rewind();
    OnDemand root;
    if (!note(*owner_, owner_->doc.get_value().get(root))) return false;
    ::new (static_cast<void*>(storage_)) OnDemand(root);
    owner_->disturbed = false;
    state_ = FRESH;
    return true;
}

}  // namespace dftracer::utils::json
