// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dstd/to_chars.h>

#include <cstddef>

namespace dftracer::utils::common {

namespace {

// The JSON escape of a NUL, and the same text without its backslash.
constexpr dstd::StringView ESCAPED_NUL = "\\u0000";
constexpr dstd::StringView NUL_TAIL = ESCAPED_NUL.substr(1);

std::size_t backslash_run(dstd::StringView s) {
    std::size_t n = 0;
    while (n < s.size() && s[n] == '\\') ++n;
    return n;
}

bool is_bracket(dstd::StringView s) {
    return s.starts_with('[') || s.starts_with(']');
}

}  // namespace

void append_column_key(dstd::String& out, dstd::StringView key) {
    for (std::size_t i = 0; i < key.size(); ++i) {
        const char c = key[i];
        if (c == '\\') {
            const std::size_t n = backslash_run(key.substr(i));
            const dstd::StringView rest = key.substr(i + n);
            const bool doubled = rest.starts_with('\0') ||
                                 rest.starts_with(NUL_TAIL) || is_bracket(rest);
            out.append(doubled ? 2 * n : n, '\\');
            i += n - 1;
        } else if (c == '\0') {
            out.append(ESCAPED_NUL);
        } else if (c == '[' || c == ']') {
            out += '\\';
            out += c;
        } else {
            out += c;
        }
    }
}

void append_decoded_key(dstd::String& out, dstd::StringView name, bool index) {
    for (std::size_t i = 0; i < name.size(); ++i) {
        const char c = name[i];
        if (c == '\\') {
            const std::size_t n = backslash_run(name.substr(i));
            const dstd::StringView rest = name.substr(i + n);
            const bool nul = rest.starts_with(NUL_TAIL);
            const bool escape = nul || is_bracket(rest);
            out.append(escape ? n / 2 : n, '\\');
            if (escape && n % 2 == 1) {
                out += nul ? '\0' : rest[0];
                i += nul ? NUL_TAIL.size() : 1;
            }
            i += n - 1;
        } else if (index && c == '[') {
            out += '.';
        } else if (!index || c != ']') {
            out += c;
        }
    }
}

dstd::String decode_column_key(dstd::StringView name, bool index) {
    dstd::String out;
    out.reserve(name.size());
    append_decoded_key(out, name, index);
    return out;
}

dstd::StringView column_name_view(dstd::StringView key, dstd::String& scratch) {
    constexpr dstd::StringView SPECIAL("\\[]\0", 4);
    if (key.find_first_of(SPECIAL) == dstd::StringView::npos) return key;
    scratch.clear();
    append_column_key(scratch, key);
    return scratch;
}

dstd::StringView column_key_view(dstd::StringView name, dstd::String& scratch) {
    return column_key_view(name, name.size(), scratch);
}

dstd::StringView column_key_view(dstd::StringView path, std::size_t end,
                                 dstd::String& scratch) {
    const dstd::StringView key = path.substr(0, end);
    if (key.find('\\') == dstd::StringView::npos) return key;
    const bool before_index = end < path.size() && path[end] == '[';
    scratch.clear();
    append_decoded_key(scratch, path.substr(0, end + (before_index ? 1 : 0)),
                       false);
    if (before_index) scratch.pop_back();
    return scratch;
}

dstd::StringView flat_key_view(dstd::StringView name, dstd::String& scratch) {
    if (name.find_first_of("\\[]") == dstd::StringView::npos) return name;
    scratch.clear();
    append_decoded_key(scratch, name, true);
    return scratch;
}

void append_column_index(dstd::String& out, std::size_t index) {
    std::size_t n = 0;
    while (n < out.size() && out[out.size() - 1 - n] == '\\') ++n;
    out.append(n, '\\');
    out += '[';
    out += dstd::int_text(index);
    out += ']';
}

std::size_t column_key_end(dstd::StringView path) {
    for (std::size_t i = 0; i < path.size(); ++i) {
        if (path[i] == '.') return i;
        if (path[i] == '[') return i;
        if (path[i] == '\\') {
            const std::size_t n = backslash_run(path.substr(i));
            i += n - 1;
            if (n % 2 == 1 && is_bracket(path.substr(i + 1))) ++i;
        }
    }
    return path.size();
}

}  // namespace dftracer::utils::common
