// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_PARSE_INFLATED_H
#define DFTRACER_UTILS_TRACE_PARSE_INFLATED_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json.h>
#include <dftracer/utils/trace/event.h>
#include <simdjson.h>

#include <cstddef>
#include <cstring>
#include <type_traits>
#include <utility>

namespace dftracer::utils::trace {

/// Replace "[\n" / "]\n" delimiter lines with spaces in-place so parse_buffer
/// can consume the stripped buffer with parse_many. Public so the
/// direct-organize path can reuse it on inflated buffers it accumulates itself.
inline void strip_array_delimiters(char* buf, std::size_t len) {
    for (std::size_t i = 0; i < len;) {
        std::size_t line_start = i;
        const void* nl = std::memchr(buf + i, '\n', len - i);
        std::size_t line_end =
            nl ? static_cast<std::size_t>(static_cast<const char*>(nl) - buf)
               : len;

        bool has_bracket = false;
        for (std::size_t j = line_start; j < line_end; ++j) {
            char c = buf[j];
            if (c == ' ' || c == '\t' || c == '\r') continue;
            if ((c == '[' || c == ']') && !has_bracket) {
                has_bracket = true;
            } else {
                has_bracket = false;
                break;
            }
        }

        if (has_bracket) {
            for (std::size_t j = line_start; j < line_end; ++j) buf[j] = ' ';
        }

        i = (line_end < len) ? line_end + 1 : len;
    }
}

/// Bytes of lines one parse_many batch covers. The parser's capacity follows
/// the batch, not the buffer. A line longer than half of it is parsed alone.
inline constexpr std::size_t PARSE_BATCH_BYTES = std::size_t{128} << 10;

/// Stands for a refused-line callback that does nothing, so a caller that
/// wants none pays for none.
struct NoRefused {
    void operator()(dstd::StringView, std::size_t) const {}
};

/// The end of the record in `buf[begin, end)`: without the blanks after it
/// and the comma a JSON-array trace ends a record with, as a trace scan reads
/// a line.
inline std::size_t record_end(dstd::StringView buf, std::size_t begin,
                              std::size_t end) {
    while (end > begin && (buf[end - 1] == ' ' || buf[end - 1] == '\t' ||
                           buf[end - 1] == '\r'))
        --end;
    if (end > begin && buf[end - 1] == ',') --end;
    return end;
}

/// The start of the record in `buf[begin, end)`: past the blanks before it
/// and the comma a JSON-array trace may start a record with instead of ending
/// the one before with it.
inline std::size_t record_start(dstd::StringView buf, std::size_t begin,
                                std::size_t end) {
    const auto blank = [&](std::size_t at) {
        return buf[at] == ' ' || buf[at] == '\t' || buf[at] == '\r';
    };
    while (begin < end && blank(begin)) ++begin;
    if (begin < end && buf[begin] == ',') {
        ++begin;
        while (begin < end && blank(begin)) ++begin;
    }
    return begin;
}

/// Hands the line `buf[begin, end)`, trimmed of blanks and its comma, to
/// `refused(line, capacity)` when it starts with '{'; `capacity` is the bytes
/// readable from the line in a buffer of `buf.size()` bytes plus the simdjson
/// padding.
template <typename Refused>
void hand_over_refused(dstd::StringView buf, std::size_t begin, std::size_t end,
                       Refused& refused) {
    const char* const base = buf.data();
    const std::size_t len = buf.size();
    begin = record_start(buf, begin, end);
    end = record_end(buf, begin, end);
    if (end > begin && base[begin] == '{')
        refused(dstd::StringView(base + begin, end - begin),
                len + simdjson::SIMDJSON_PADDING - begin);
}

/// Calls `emit(root, source)` for every JSON document on the complete lines
/// of `buf`, with parse_buffer's batch-then-line-by-line recovery.
/// Returns the bytes after the last newline, which the caller carries.
/// Documents are read in batches of PARSE_BATCH_BYTES on the calling thread,
/// so a buffer of any size grows the parser by at most its longest line.
/// `buf.data()` needs `simdjson::SIMDJSON_PADDING` readable bytes after
/// `buf.size()`.
///
/// A line the DOM parser refuses, with a number too large for a double, an
/// invalid escape, a bad byte or a nesting past its limit, goes to
/// `refused(line, capacity)` instead of being dropped, in its place among the
/// documents handed to `emit`. `line` is the text of the line without the
/// blanks around it and starts with '{'; `capacity` is the bytes readable from
/// it, including the padding. A line that parses is read once, by the DOM
/// parser, and never reaches `refused`. Two records on one line are two
/// documents and a record over two lines is one, as parse_many reads them.
template <typename Emit, typename Refused>
std::size_t parse_lines(simdjson::dom::parser& parser, dstd::StringView buf,
                        Emit&& emit, Refused&& refused) {
    const char* const base = buf.data();
    const std::size_t len = buf.size();
    constexpr bool HAS_REFUSED =
        !std::is_same_v<std::decay_t<Refused>, NoRefused>;
    std::size_t parse_size = 0;
    for (std::size_t i = len; i-- > 0;) {
        if (base[i] == '\n') {
            parse_size = i + 1;
            break;
        }
    }
    // A record longer than the whole chunk: carry it to the next.
    if (parse_size == 0) return len;

    parser.threaded = false;
    // `pos` is the start of the lines not yet delivered.
    std::size_t pos = 0;
    while (pos < parse_size) {
        std::size_t covered = pos;
        {
            simdjson::dom::document_stream stream;
            auto err =
                parser
                    .parse_many(base + pos, parse_size - pos, PARSE_BATCH_BYTES)
                    .get(stream);
            if (!err) {
                for (auto it = stream.begin(); it != stream.end(); ++it) {
                    if ((*it).error()) continue;
                    dstd::StringView src = it.source();
                    emit((*it).value_unsafe(), src);
                    covered = static_cast<std::size_t>(src.data() - base) +
                              src.size();
                }
            }
        }
        if (covered >= parse_size) break;

        // A bad record can desync the structural scan of the batch and
        // swallow the rest of it as one rejected document.
        std::size_t start = covered;
        if (start > pos) {  // resume at the line after the last record parsed
            std::size_t rest = start;
            while (start < parse_size && base[start] != '\n') ++start;
            if constexpr (HAS_REFUSED) {
                // More records after the last one parsed, on its line.
                while (rest < start &&
                       (base[rest] == ' ' || base[rest] == '\t' ||
                        base[rest] == '\r' || base[rest] == ','))
                    ++rest;
                if (rest < start) hand_over_refused(buf, rest, start, refused);
            }
            if (start < parse_size) ++start;
        }
        std::size_t end = start;
        while (end < parse_size && base[end] != '\n') ++end;
        const bool long_line = end - start > PARSE_BATCH_BYTES / 2;
        if (long_line) {
            const std::size_t first = record_start(buf, start, end);
            const std::size_t last = record_end(buf, first, end);
            if (last > first) {
                auto r = parser.parse(base + first, last - first);
                if (!r.error())
                    emit(r.value_unsafe(),
                         dstd::StringView(base + first, last - first));
                else if constexpr (HAS_REFUSED)
                    hand_over_refused(buf, start, end, refused);
            }
            pos = end + 1;
            continue;
        }
        // Re-parse whatever it did not reach, line by line, so a malformed
        // record drops only itself.
        for (std::size_t at = start; at < parse_size;) {
            std::size_t stop = at;
            while (stop < parse_size && base[stop] != '\n') ++stop;
            const std::size_t first = record_start(buf, at, stop);
            const std::size_t last = record_end(buf, first, stop);
            if (last > first) {
                auto r = parser.parse(base + first, last - first);
                if (!r.error())
                    emit(r.value_unsafe(),
                         dstd::StringView(base + first, last - first));
                else if constexpr (HAS_REFUSED)
                    hand_over_refused(buf, at, stop, refused);
            }
            at = stop + 1;
        }
        break;
    }

    return len - parse_size;
}

template <typename Emit>
std::size_t parse_lines(simdjson::dom::parser& parser, dstd::StringView buf,
                        Emit&& emit) {
    return parse_lines(parser, buf, std::forward<Emit>(emit), NoRefused{});
}

/// Iterate parsed dftracer events from one inflated buffer (NDJSON plus
/// simdjson padding; the caller strips any "[" / "]" delimiter lines).
/// `chunk_buffer` is held shared so an @ref EventRecord's string_view can
/// outlive the loop. Args stay in the record's DOM element. Returns the
/// trailing incomplete line for the caller to carry into the next buffer.
///
/// Parsed only through the last newline, not by parse_many's own truncation
/// (which reads zero when a chunk is cut mid-string, leaving the next chunk to
/// start mid-string and be rejected whole). parse_many derives all boundaries
/// from one scan of the batch, so a single unescaped character in a string
/// collapses it into one rejected document; on that (nothing delivered) the
/// chunk is re-parsed line by line so a bad record drops only itself.
///
/// A line the DOM parser refuses, such as one with a number too large for a
/// double, is written as a line it accepts by @ref json::dom_form and
/// delivered in its place; for it `src` is that text, which lasts until `cb`
/// returns. A line that still cannot be read is added to `*dropped` when given.
template <typename Cb>
std::size_t parse_buffer(simdjson::dom::parser& parser,
                         dstd::SharedPtr<dstd::String> chunk_buffer,
                         std::size_t len, std::size_t checkpoint_idx,
                         std::size_t& line_number, Cb&& cb,
                         std::size_t* dropped = nullptr) {
    if (!chunk_buffer || len == 0) return 0;
    auto deliver = [&](simdjson::dom::element root, dstd::StringView src) {
        if (!root.is_object()) return;
        json::JsonValue json(root);
        DFTracerEvent ev;
        simdjson::dom::element args_dom{};
        bool has_args = false;
        if (!DFTracerEvent::parse_scalars(root, ev, args_dom, has_args, src))
            return;
        std::size_t ln = line_number++;
        EventRecord record{ev, json,     src,     chunk_buffer, checkpoint_idx,
                           ln, args_dom, has_args};
        cb(record);
    };
    return parse_lines(parser, dstd::StringView(chunk_buffer->data(), len),
                       deliver, [&](dstd::StringView line, std::size_t) {
                           dstd::String form;
                           if (!json::dom_form(line, form)) {
                               if (dropped) ++*dropped;
                               return;
                           }
                           auto parsed = parser.parse(form.data(), form.size());
                           if (parsed.error()) {
                               if (dropped) ++*dropped;
                               return;
                           }
                           deliver(parsed.value_unsafe(),
                                   dstd::StringView(form));
                       });
}

}  // namespace dftracer::utils::trace

#endif  // DFTRACER_UTILS_TRACE_PARSE_INFLATED_H
