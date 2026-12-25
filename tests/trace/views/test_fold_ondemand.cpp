// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/parser.h>
#include <dftracer/utils/json/path_index.h>
#include <dftracer/utils/json/path_walk.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/internal/parse_walks.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/typed_rows.h>
#include <doctest/doctest.h>
#include <duql/filter_corpus.h>
#include <trace/views/fold_shapes.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace fold_shapes;

namespace {

using dftracer::utils::trace::views::detail::decode_record_into;
using dftracer::utils::trace::views::detail::DecodeHints;
using dftracer::utils::trace::views::detail::extract_fold_event_into;
using json::detail::ValueAccess;

String describe_reset() {
    StringIntern intern;
    return describe(FoldEvent{}, intern);
}

String nested(std::size_t depth, bool object) {
    String text;
    text.reserve(depth * 6 + 8);
    for (std::size_t i = 0; i < depth; ++i) text += object ? "{\"a\":" : "[";
    text += "1";
    for (std::size_t i = 0; i < depth; ++i) text += object ? "}" : "]";
    return text;
}

constexpr std::size_t SMALL_STACK = 512 * 1024;

struct DeepRead {
    bool parsed = false;
    bool broken = false;
    bool fields_ok = false;
    bool kept_text = false;
};

// The longest string arg is a piece of `line` that closes as `line` does.
bool is_tail_of(StringView text, StringView line, StringView closing) {
    return text.size() > 1000 && line.find(text) != StringView::npos &&
           text.ends_with(closing);
}

// where: 0 args of the dftracer reader, 1 a top-level capture, 2 the path
// reader with a nested field, 3 the path reader with a root array, 4 the
// args of DFTracerEvent::parse_ondemand.
DeepRead read_deep_event(StringView line, StringView closing) {
    DeepRead out;
    json::JsonParser parser;
    if (!parser.parse(line)) return out;
    out.parsed = true;
    dftracer::utils::trace::DFTracerEvent ev;
    dftracer::utils::trace::DFTracerEvent::parse_ondemand(parser, ev);
    out.fields_ok = ev.name == "x" && ev.pid == 1 && ev.tid == 2 &&
                    ev.ts == 3 && ev.dur == 4;
    ev.args.for_each_member([&](StringView, const auto& value) {
        const auto text = value.template get_optional<String>();
        if (text && is_tail_of(*text, line, closing)) out.kept_text = true;
    });
    return out;
}

DeepRead read_deep(StringView line, int where, StringView closing) {
    if (where == 4) return read_deep_event(line, closing);
    DeepRead out;
    json::Document doc;
    auto value = doc.parse(line);
    if (!value) return out;
    out.parsed = true;
    StringIntern intern;
    dstd::InternCache cache(intern);
    FoldEvent ev;
    if (where == 0 || where == 1) {
        const dstd::Vector<String> captures{"deep"};
        extract_fold_event_into(ev, *value, intern, true, &cache,
                                where == 1 ? &captures : nullptr);
        out.fields_ok = intern.resolve(ev.name_id) == "x" && ev.pid == 1 &&
                        ev.tid == 2 && ev.ts == 3 && ev.dur == 4;
    } else {
        decode_record_into(ev, *value, intern, {}, &cache);
        bool id = where == 3;
        for (const auto& [key, v] : ev.args)
            if (intern.resolve(key) == "id" && v.index() == 1 &&
                std::get<1>(v) == 7)
                id = true;
        out.fields_ok = id;
    }
    out.broken = ValueAccess::broken(*value);
    for (const auto* values : {&ev.args, &ev.top_fields, &ev.arg_captures})
        for (const auto& [key, v] : *values)
            if (v.index() == 2 &&
                is_tail_of(intern.resolve(std::get<2>(v)), line, closing))
                out.kept_text = true;
    return out;
}

DeepRead read_deep_small_stack(std::size_t depth, bool object, int where) {
    const String deep = nested(depth, object);
    String line;
    if (where == 0)
        line =
            R"({"ph":1,"name":"x","cat":"c","pid":1,"tid":2,"ts":3,"dur":4,"args":{"k":)" +
            deep + "}}";
    else if (where == 1)
        line =
            R"({"ph":1,"name":"x","cat":"c","pid":1,"tid":2,"ts":3,"dur":4,"deep":)" +
            deep + "}";
    else if (where == 2)
        line = R"({"id":7,"v":)" + deep + "}";
    else if (where == 3)
        line = "[" + deep + "]";
    else
        line =
            R"({"ph":1,"name":"x","cat":"c","pid":1,"tid":2,"ts":3,"dur":4,"args":{"k":)" +
            deep + "}}";
    const StringView closing = object ? "}}" : "]]";
    DeepRead out;
    dstd::Thread worker([&] { out = read_deep(line, where, closing); },
                        "deep-read", SMALL_STACK);
    worker.join();
    return out;
}

void check_deep(int where) {
    for (const std::size_t depth :
         {std::size_t{100000}, std::size_t{1000000}}) {
        for (const bool object : {true, false}) {
            CAPTURE(depth);
            CAPTURE(object);
            const DeepRead got = read_deep_small_stack(depth, object, where);
            CHECK(got.parsed);
            CHECK_FALSE(got.broken);
            CHECK(got.fields_ok);
            CHECK(got.kept_text);
        }
    }
}

struct DepthRead {
    bool parsed = false;
    bool leaf = false;
    bool as_text = false;
};

DepthRead read_depth(int where, std::size_t levels, bool object = true) {
    const String deep = nested(levels, object);
    const char opener = object ? '{' : '[';
    DepthRead out;
    if (where == 4) {
        const String line =
            R"({"ph":1,"name":"x","cat":"c","pid":1,"tid":2,"ts":3,"dur":4,"args":{"k":)" +
            deep + "}}";
        json::JsonParser parser;
        if (!parser.parse(line)) return out;
        out.parsed = true;
        dftracer::utils::trace::DFTracerEvent ev;
        dftracer::utils::trace::DFTracerEvent::parse_ondemand(parser, ev);
        ev.args.for_each_member([&](StringView, const auto& value) {
            const auto number = value.template get_optional<std::int64_t>();
            if (number && *number == 1) out.leaf = true;
            const auto text = value.template get_optional<String>();
            if (text && !text->empty() && (*text)[0] == opener)
                out.as_text = true;
        });
        return out;
    }
    const String line =
        where == 0
            ? R"({"ph":1,"name":"x","cat":"c","pid":1,"tid":2,"ts":3,"dur":4,"args":{"k":)" +
                  deep + "}}"
            : R"({"id":7,"v":)" + deep + "}";
    json::Document doc;
    auto value = doc.parse(line);
    if (!value) return out;
    out.parsed = true;
    StringIntern intern;
    FoldEvent ev;
    if (where == 0)
        extract_fold_event_into(ev, *value, intern, true);
    else
        decode_record_into(ev, *value, intern);
    for (const auto& [key, v] : ev.args) {
        if (v.index() == 1 && std::get<1>(v) == 1) out.leaf = true;
        if (v.index() == 2) {
            const StringView text = intern.resolve(std::get<2>(v));
            if (!text.empty() && text[0] == opener) out.as_text = true;
        }
    }
    return out;
}

struct OnDemandRead {
    String text;
    bool parsed = false;
    bool broken = false;
};

OnDemandRead read_on_demand(json::Document& doc, StringView line,
                            bool needs_args, bool with_cache = false) {
    OnDemandRead out;
    auto value = doc.parse(line);
    if (!value) return out;
    out.parsed = true;
    StringIntern intern;
    dstd::InternCache cache(intern);
    FoldEvent ev;
    extract_fold_event_into(ev, *value, intern, needs_args,
                            with_cache ? &cache : nullptr);
    out.broken = ValueAccess::broken(*value);
    out.text = describe(ev, intern);
    return out;
}

OnDemandRead check_on_demand_line(json::Document& doc, StringView line,
                                  StringView expected, bool needs_args) {
    const OnDemandRead got = read_on_demand(doc, line, needs_args);
    REQUIRE(got.parsed);
    CHECK_FALSE(got.broken);
    if (needs_args || line.find("\"args\"") == StringView::npos)
        CHECK(got.text == expected);
    OnDemandRead next =
        read_on_demand(doc, R"j({"ph":1,"ts":9,"name":"z"})j", needs_args);
    CHECK_FALSE(next.broken);
    return next;
}

// Whether the DOM parser takes `line`, with its root in `root`.
bool dom_parses(StringView line, simdjson::dom::element& root) {
    static thread_local json::RecordParser parser;
    const simdjson::padded_string padded(line.data(), line.size());
    return !parser.parse(padded).get(root);
}

// The two readers agree on `line`. A line the DOM parser rejects is one the
// on-demand reader drops as broken when it reaches the bad part, which the
// walk with args always does; without args, a bad part inside args is not
// reached.
void check_line(json::Document& doc, StringView line,
                dstd::StringView expected) {
    CAPTURE(line);
    for (const bool needs_args : {true, false}) {
        for (const bool with_cache : {false, true}) {
            CAPTURE(needs_args);
            CAPTURE(with_cache);
            StringIntern dom_intern;
            FoldEvent dom_ev;
            const bool dom_ok = read_dom(line, dom_ev, dom_intern, needs_args);
            const OnDemandRead got =
                read_on_demand(doc, line, needs_args, with_cache);
            if (!got.parsed) {
                CHECK_FALSE(dom_ok);
                continue;
            }
            if (dom_ok) {
                CHECK_FALSE(got.broken);
                CHECK(got.text == describe(dom_ev, dom_intern));
                if (needs_args && !expected.empty())
                    CHECK(got.text == expected);
            } else {
                if (needs_args) CHECK(got.broken);
                if (got.broken) CHECK(got.text == describe_reset());
            }
        }
    }
}

std::uint64_t next_random(std::uint64_t& state) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return state;
}

// Lines shaped like the ones dftracer_gen_fake_trace writes, with the extra
// args a real trace carries.
dstd::Vector<String> generated_lines(std::size_t count) {
    static const char* const NAMES[] = {"read",  "write",    "open64",
                                        "fsync", "H5Dwrite", "MPI_Send"};
    static const char* const CATS[] = {"POSIX", "STDIO", "MPI", "HDF5"};
    static const char* const EXTRAS[] = {
        R"("fname":"/p/lustre/data/a.h5","size":4096)",
        R"("ret":-1,"errno":2)",
        R"("offset":9223372036854775807,"flags":[1,2,3])",
        R"("io":{"off":1.5,"len":[1,{"k":"v"}]},"e":{},"f":[],"n":null)",
        R"("msg":"a\"bé","ok":true)",
        R"("big":18446744073709551615,"huge":123456789012345678901234567890)",
        R"("a.b":1,"a":{"b":2})",
    };
    dstd::Vector<String> lines;
    std::uint64_t state = dstd::hash::GOLDEN_RATIO;
    for (std::size_t i = 0; i < count; ++i) {
        const std::uint64_t r = next_random(state);
        String line = dstd::fmt<
            "{\"id\":{},\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},\"tid\":{},"
            "\"ts\":{},\"dur\":{},\"ph\":{},\"type\":{},\"args\":{\"hhash\":"
            "\"h{}\",\"level\":{}">(
            i, NAMES[r % 6], CATS[(r >> 8) % 4], 1000 + (r >> 16) % 8,
            10000 + (r >> 20) % 64, 1000000000 + i * 100, (r >> 24) % 5000,
            1 + (r >> 40) % 3, 1 + (r >> 44) % 9, (r >> 48) % 4, (r >> 52) % 4);
        if ((r >> 56) & 1) dstd::fmt_append<",\"fhash\":\"f{}\"">(line, r % 16);
        if ((r >> 57) & 1) dstd::fmt_append<",{}">(line, EXTRAS[(r >> 58) % 7]);
        if ((r >> 61) & 1) dstd::fmt_append<",{}">(line, EXTRAS[(r >> 3) % 7]);
        line += "}}";
        lines.push_back(std::move(line));
    }
    return lines;
}

String describe_path_reset() {
    StringIntern intern;
    return describe_path(FoldEvent{}, intern);
}

// The on-demand path reader on `line` with `o`. `parsed` is false when the
// document refuses the line.
struct PathRead {
    String text;
    bool parsed = false;
    bool broken = false;
};

PathRead read_path_on_demand(json::Document& doc, StringView line,
                             const PathOptions& o, FoldEvent& ev,
                             StringIntern& intern, DecodeHints& hints,
                             dstd::InternCache* cache) {
    PathRead out;
    auto value = doc.parse(line);
    if (!value) return out;
    out.parsed = true;
    dstd::Vector<const trace::index::FieldSpec*> fields;
    decode_record_into(ev, *value, intern, decode_options(o, fields, hints),
                       cache);
    out.broken = ValueAccess::broken(*value);
    out.text = describe_path(ev, intern);
    return out;
}

// `ev` as the path readers write it, cut to the keys at or under `paths` when
// there are any. The count of unconverted values is left out then, since the
// reference counts the ones outside `paths` too.
String describe_under_paths(const FoldEvent& ev, const StringIntern& intern,
                            dstd::Span<const String> paths) {
    if (paths.empty()) return describe_path(ev, intern);
    const auto wanted = [&](std::uint32_t id) {
        const StringView key = intern.resolve(id);
        for (const String& path : paths) {
            if (key == StringView(path)) return true;
            if (key.size() > path.size() && key[path.size()] == '.' &&
                key.starts_with(StringView(path)))
                return true;
        }
        return false;
    };
    FoldEvent cut;
    for (const auto& a : ev.args)
        if (wanted(a.first)) cut.args.push_back(a);
    for (const auto& a : ev.top_fields)
        if (wanted(a.first)) cut.top_fields.push_back(a);
    for (const auto& a : ev.arg_captures)
        if (wanted(a.first)) cut.arg_captures.push_back(a);
    for (const auto& sp : ev.specials)
        if (wanted(sp.key)) cut.specials.push_back(sp);
    for (const auto& leaf : ev.schema_leaves)
        if (wanted(leaf.first)) cut.schema_leaves.push_back(leaf);
    cut.by_path = ev.by_path;
    return describe_path(cut, intern);
}

// The two path readers agree on every line, for every way to call them, with
// and without an intern cache. Hints and the intern table live across the
// lines of a run, as in a scan. A line the DOM parser rejects is not compared:
// the explicit shapes below pin what the on-demand reader does with those.
void check_path_lines(dstd::Span<const StringView> lines) {
    for (const PathOptions& o : path_option_sets()) {
        for (const bool with_cache : {false, true}) {
            CAPTURE(o.name);
            CAPTURE(with_cache);
            json::Document doc;
            StringIntern dom_intern;
            StringIntern od_intern;
            dstd::InternCache cache(od_intern);
            DecodeHints dom_hints;
            DecodeHints od_hints;
            FoldEvent dom_ev;
            FoldEvent od_ev;
            for (StringView line : lines) {
                CAPTURE(line);
                const bool dom_ok =
                    read_dom_path(line, dom_ev, dom_intern, o, dom_hints);
                const PathRead got = read_path_on_demand(
                    doc, line, o, od_ev, od_intern, od_hints,
                    with_cache ? &cache : nullptr);
                if (!got.parsed) {
                    CHECK_FALSE(dom_ok);
                    continue;
                }
                if (dom_ok) {
                    CHECK_FALSE(got.broken);
                    CHECK(got.text == describe_path(dom_ev, dom_intern));
                } else if (got.broken) {
                    CHECK(got.text == describe_path_reset());
                }
            }
        }
    }
}

dstd::Vector<StringView> views_of(dstd::Span<const String> lines) {
    dstd::Vector<StringView> out;
    for (const String& line : lines) out.emplace_back(line);
    return out;
}

dstd::Vector<String> capture_names(std::size_t from, std::size_t count) {
    dstd::Vector<String> names;
    const std::size_t all = sizeof(CAPTURE_NAMES) / sizeof(CAPTURE_NAMES[0]);
    for (std::size_t i = from; i < from + count && i < all; ++i)
        names.emplace_back(CAPTURE_NAMES[i]);
    return names;
}

// The captures of the DOM form and the on-demand form agree on `line` for the
// given names, with and without args.
void check_captures(json::Document& doc, StringView line,
                    dstd::Vector<String> names) {
    for (const bool needs_args : {true, false}) {
        for (const bool with_cache : {false, true}) {
            CAPTURE(line);
            CAPTURE(needs_args);
            CAPTURE(with_cache);
            StringIntern dom_intern;
            FoldEvent dom_ev;
            const bool dom_ok =
                read_dom_captures(line, dom_ev, dom_intern, needs_args, &names);
            auto value = doc.parse(line);
            if (!value) {
                CHECK_FALSE(dom_ok);
                continue;
            }
            StringIntern intern;
            dstd::InternCache cache(intern);
            FoldEvent ev;
            extract_fold_event_into(ev, *value, intern, needs_args,
                                    with_cache ? &cache : nullptr, &names);
            const bool broken = ValueAccess::broken(*value);
            if (dom_ok) {
                CHECK_FALSE(broken);
                CHECK(describe(ev, intern) == describe(dom_ev, dom_intern));
            } else if (broken) {
                CHECK(describe(ev, intern) == describe_reset());
            }
        }
    }
}

using dftracer::utils::trace::views::detail::append_dftracer_record;
using dftracer::utils::trace::views::detail::FoldEventBuffer;

// Records with top-level leaves of every kind around args and the other axis
// keys, where the order of the schema leaves could differ between readers.
const char* const SCHEMA_LINES[] = {
    R"j({"id":1,"name":"read","cat":"POSIX","pid":1,"tid":2,"ts":3,"dur":4,"ph":1,"args":{"fhash":"f","hhash":"h","size":5,"io":{"off":1,"len":[1,{"k":"v"}],"e":{}},"flag":true,"nul":null,"neg":-5,"big":9223372036854775808,"d":2.5,"s":"x"}})j",
    R"j({"ph":1,"args":{"a":1},"extra":7,"tail":"t","z":[1,2,3],"obj":{"p":{"q":[1,2,{"r":"z"}]},"e":[]}})j",
    R"j({"extra":7,"obj":{"p":1},"ph":1,"args":{"a":1},"after":null})j",
    R"j({"ph":1,"args":{},"extra":1})j",
    R"j({"ph":1,"args":5,"extra":1})j",
    R"j({"ph":1,"args":[1,2,{"a":1}],"extra":1})j",
    R"j({"ph":1,"args":{"a":1},"args":{"b":{"c":2}},"x":1})j",
    R"j({"ph":1,"args":3,"args":{"a":1},"x":1})j",
    R"j({"ph":1,"args":{"a":1},"args":3,"x":1})j",
    R"j({"ph":1,"args":{"a":1},"x":1,"x":"two","x":[1]})j",
    R"j({"ph":1,"":1,"o":{"":2,"y":3},"e":[],"f":{}})j",
    R"j({"ph":1,"":{"a":1,"":[2]},"args":{"":{"b":1},".c":2}})j",
    R"j({"ph":1,"args":{"fhash":{"a":1},"hhash":[1,2],"c":1}})j",
    R"j({"ph":1,"args":{"fhash":5,"hhash":null,"c":[]}})j",
    R"j({"ph":1,"name":"n","cat":"c","args":{"k":"v"},"cat":"d","name":"m"})j",
    R"j({"args":{"a":1},"name":"n","cat":"c","ph":1})j",
    R"j({"name":"n","args":{"a":{"b":{"c":1}}},"ph":1,"cat":"c"})j",
    R"j({"ph":1,"args":{"big":123456789012345678901234567890,"u":18446744073709551615,"m":-9223372036854775808}})j",
    R"j({"ph":1,"t":18446744073709551615,"b":-9223372036854775809,"f":1.5e3,"i":-3})j",
    R"j({"ph":4,"name":"FH","args":{"name":"/a","value":"fh1"}})j",
    R"j({"ph":1,"args":{"a.b":1,"a":{"b":2},"l":[[1,2],[3]]},"a.b":4,"a":{"b":{"c":5}}})j",
};

// The DOM reader and the on-demand reader give the same event, schema leaves
// in the same order, for every way to call them. The hints and the intern
// table live across the lines of a run, as in a scan.
void check_schema_lines(dstd::Span<const StringView> lines) {
    for (const bool needs_args : {true, false}) {
        for (const bool with_hints : {false, true}) {
            for (const bool with_cache : {false, true}) {
                CAPTURE(needs_args);
                CAPTURE(with_hints);
                CAPTURE(with_cache);
                json::Document doc;
                StringIntern dom_intern;
                StringIntern od_intern;
                dstd::InternCache cache(od_intern);
                DecodeHints dom_hints;
                DecodeHints od_hints;
                FoldEvent dom_ev;
                FoldEvent od_ev;
                for (StringView line : lines) {
                    CAPTURE(line);
                    simdjson::dom::element root;
                    const bool dom_ok = dom_parses(line, root);
                    auto value = doc.parse(line);
                    if (!value) {
                        CHECK_FALSE(dom_ok);
                        continue;
                    }
                    if (!dom_ok) continue;
                    extract_fold_event_into(dom_ev, root, dom_intern,
                                            needs_args, nullptr, true,
                                            with_hints ? &dom_hints : nullptr);
                    extract_fold_event_into(
                        od_ev, *value, od_intern, needs_args,
                        with_cache ? &cache : nullptr, nullptr, true,
                        with_hints ? &od_hints : nullptr);
                    CHECK_FALSE(ValueAccess::broken(*value));
                    CHECK(describe_path(od_ev, od_intern) ==
                          describe_path(dom_ev, dom_intern));
                }
            }
        }
    }
}

// append_dftracer_record in its two forms keeps the same events.
void check_append_lines(dstd::Span<const StringView> lines) {
    for (const bool needs_args : {true, false}) {
        for (const bool capture_schema : {true, false}) {
            CAPTURE(needs_args);
            CAPTURE(capture_schema);
            json::Document doc;
            StringIntern dom_intern;
            StringIntern od_intern;
            dstd::InternCache dom_cache(dom_intern);
            dstd::InternCache od_cache(od_intern);
            DecodeHints dom_hints;
            DecodeHints od_hints;
            FoldEventBuffer dom_batch;
            FoldEventBuffer od_batch;
            for (StringView line : lines) {
                CAPTURE(line);
                simdjson::dom::element root;
                const bool dom_ok = dom_parses(line, root);
                auto value = doc.parse(line);
                if (!value) {
                    CHECK_FALSE(dom_ok);
                    continue;
                }
                if (!dom_ok) continue;
                const bool dom_kept = append_dftracer_record(
                    dom_batch, root, dom_intern, needs_args, capture_schema,
                    dom_hints, &dom_cache);
                const bool od_kept = append_dftracer_record(
                    od_batch, *value, od_intern, needs_args, capture_schema,
                    od_hints, &od_cache);
                CHECK(od_kept == dom_kept);
                if (dom_kept && od_kept)
                    CHECK(describe_path(od_batch.back(), od_intern) ==
                          describe_path(dom_batch.back(), dom_intern));
            }
            CHECK(od_batch.size() == dom_batch.size());
        }
    }
}

// append_dftracer_record given the line skips the guard on a line with no
// dotted name, and keeps the events of the walk that always guards.
void check_line_gate(dstd::Span<const StringView> lines) {
    for (const bool needs_args : {true, false}) {
        for (const bool capture_schema : {true, false}) {
            CAPTURE(needs_args);
            CAPTURE(capture_schema);
            StringIntern guarded_intern;
            StringIntern gated_intern;
            DecodeHints guarded_hints;
            DecodeHints gated_hints;
            FoldEventBuffer guarded_batch;
            FoldEventBuffer gated_batch;
            for (StringView line : lines) {
                CAPTURE(line);
                simdjson::dom::element root;
                if (!dom_parses(line, root)) continue;
                const bool guarded_kept = append_dftracer_record(
                    guarded_batch, root, guarded_intern, needs_args,
                    capture_schema, guarded_hints, nullptr);
                const bool gated_kept = append_dftracer_record(
                    gated_batch, root, gated_intern, needs_args, capture_schema,
                    gated_hints, nullptr, line);
                REQUIRE(gated_kept == guarded_kept);
                if (gated_kept)
                    CHECK(describe_path(gated_batch.back(), gated_intern) ==
                          describe_path(guarded_batch.back(), guarded_intern));
            }
        }
    }
}

// Lines whose dotted name, escaped dot or dotted value sits at each offset of
// a 16- or 32-byte block.
dstd::Vector<String> gate_lines() {
    dstd::Vector<String> lines;
    const char* const fixed[] = {
        R"j({"ph":1,"args":{"a\u002eb":1,"a":{"b":2}}})j",
        R"j({"ph":1,"args":{"a":{"b":2},"a\u002eb":1}})j",
        R"j({"ph":1,"args":{"a.b" :1,"a":{"b":2}}})j",
        R"j({"ph":1,"args":{"a.b"
:1,"a":{"b":2}}})j",
        R"j({"ph":1,"args":{"f":"/x/y.h5","n":1.5,"a":{"b":2},"a.b":3}})j",
        R"j({"ph":1,"args":{"n":1.5,": ":1,"a":{"b":2},"a.b":3}})j",
        R"j({"ph":1,"args":{"n":1.5,"m":"x.y","a":{"b":2}}})j",
        R"j({"ph":1,"a.b":1,"a":{"b":2}})j",
        R"j({"ph":1,"x.y":"z.w"})j",
        R"j({"ph":1,"args":{"a.":1,"a":{"":2}}})j",
        R"j({"ph":1,"args":{"a":{"":2},"a.":1}})j",
        R"j({"ph":1,"args":{".a":1,"":{"a":2}}})j",
        R"j({"ph":1,"args":{"":{"a":2},".a":1}})j",
        R"j({"ph":1,"a.":1,"a":{"":2}})j",
        R"j({"ph":1,".a":1,"":{"a":2}})j",
    };
    for (const char* line : fixed) lines.emplace_back(line);
    for (std::size_t pad = 0; pad < 72; ++pad) {
        const auto around = [&](StringView head, StringView tail) {
            String line(head);
            line.append(pad, 'p');
            line.append(tail);
            lines.push_back(std::move(line));
        };
        around(R"j({"ph":1,"args":{"p":")j", R"j(","a":{"b":2},"a.b":3}})j");
        around(R"j({"ph":1,"args":{"a.b":3,"p":")j", R"j(","a":{"b":2}}})j");
        around(R"j({"ph":1,"args":{"p":")j", R"j(.","a":{"b":2},"q":1.5}})j");
        around(R"j({"ph":1,"args":{"p":")j",
               R"j(","a":{"b":2},"a\u002eb":3}})j");
        around(R"j({"ph":1,"a":{"b":2},"p":")j", R"j(","a.b":3})j");
        around(R"j({"ph":1,"args":{"p":")j", R"j(","a":{"":2},"a.":3}})j");
        around(R"j({"ph":1,"args":{"p":")j", R"j(","":{"a":2},".a":3}})j");
        around(R"j({"ph":1,"args":{"a.":3,"p":")j", R"j(","a":{"":2}}})j");
        around(R"j({"ph":1,"args":{".a":3,"p":")j", R"j(","":{"a":2}}})j");
        // A dot that makes the scan skip its string, then what comes after.
        around(R"j({"ph":1,"args":{"p":"x.)j", R"j(","a":{"b":2},"a.b":3}})j");
        around(R"j({"ph":1,"args":{"p":"x.)j",
               R"j(\"","a":{"b":2},"a.b":3}})j");
        around(R"j({"ph":1,"args":{"p":"x.)j",
               R"j(\\","a":{"b":2},"a.b":3}})j");
        around(R"j({"ph":1,"args":{"p":"x.)j", R"j(\":","a":{"b":2}}})j");
        // A dotted name with an escaped quote, which ends the skip early.
        const String key = String(pad, 'p') + R"j(\"b)j";
        lines.push_back(R"j({"ph":1,"args":{"a.)j" + key + R"j(":3,"a":{")j" +
                        key + R"j(":2}}})j");
        lines.push_back(R"j({"ph":1,"args":{"a":{")j" + key + R"j(":2},"a.)j" +
                        key + R"j(":3}})j");
    }
    return lines;
}

dstd::Vector<StringView> schema_corpus(dstd::Span<const String> generated) {
    dstd::Vector<StringView> lines;
    for (const char* line : SCHEMA_LINES) lines.emplace_back(line);
    for (const Shape& shape : SHAPES) lines.emplace_back(shape.line);
    for (const char* line : CAPTURE_LINES) lines.emplace_back(line);
    for (const char* line : EVENTS) lines.emplace_back(line);
    for (const String& line : generated) lines.emplace_back(line);
    return lines;
}
}  // namespace

TEST_SUITE("FoldOnDemand") {
    TEST_CASE("the on-demand reader equals the DOM reader on every shape") {
        json::Document doc;
        for (const Shape& shape : SHAPES) {
            CAPTURE(shape.name);
            check_line(
                doc, shape.line,
                shape.expected ? StringView(shape.expected) : StringView());
        }
    }

    TEST_CASE("the on-demand reader equals the DOM reader on the corpus") {
        json::Document doc;
        for (const char* line : EVENTS) check_line(doc, line, StringView());
    }

    TEST_CASE("whitespace after a value matches the DOM reader") {
        json::Document doc;
        const char* const lines[] = {
            "{\"ph\":1  ,\"name\":\"a\" ,\"cat\" : \"b\"\t,\"ts\":1 "
            ",\"dur\":2\n}",
            "{ \"ph\" : 1 , \"args\" : { \"s\" : \"v\" , \"fhash\" : "
            "\"f\"\r\n, \"n\" : 3 } }",
            "{\"ph\":1   }",
            "{\"ph\":1,\"args\":{\"esc\":\"a\\\"b\"  ,\"tail\":\"c\\\\\" }}",
        };
        for (const char* line : lines) check_line(doc, line, StringView());
    }

    TEST_CASE("the on-demand reader equals the DOM reader on trace lines") {
        json::Document doc;
        for (const String& line : generated_lines(3000))
            check_line(doc, line, StringView());
    }

    TEST_CASE("a part that is not reached is not checked") {
        json::Document doc;
        // The DOM parser rejects these lines. The reader does not read `id`,
        // an atom in a field it only type-checks, or args when it wants none.
        const OnDemandRead id =
            read_on_demand(doc, R"({"ph":1,"id":tru,"ts":5})", true);
        CHECK(id.parsed);
        CHECK_FALSE(id.broken);
        CHECK(id.text.find("ts=5") != String::npos);
        const OnDemandRead args =
            read_on_demand(doc, R"({"ph":1,"args":{"a":01},"ts":5})", false);
        CHECK_FALSE(args.broken);
        CHECK(args.text.find("ts=5") != String::npos);
        const OnDemandRead atom =
            read_on_demand(doc, R"({"ph":1,"cat":nul,"ts":5})", true);
        CHECK_FALSE(atom.broken);
        CHECK(atom.text.find("ts=5") != String::npos);
        StringIntern intern;
        FoldEvent ev;
        CHECK_FALSE(read_dom(R"({"ph":1,"id":tru,"ts":5})", ev, intern, true));
        CHECK_FALSE(read_dom(R"({"ph":1,"cat":nul,"ts":5})", ev, intern, true));
        CHECK_FALSE(
            read_dom(R"({"ph":1,"args":{"a":01},"ts":5})", ev, intern, false));
    }

    TEST_CASE("a broken line leaves the event reset and the next line clean") {
        json::Document doc;
        auto bad = doc.parse(R"({"ph":1,"ts":5,"args":{"a":01}})");
        REQUIRE(bad.has_value());
        StringIntern intern;
        FoldEvent ev;
        extract_fold_event_into(ev, *bad, intern, true);
        CHECK(ValueAccess::broken(*bad));
        CHECK(describe(ev, intern) == describe_reset());

        auto good = doc.parse(R"({"ph":1,"ts":6,"args":{"a":2}})");
        REQUIRE(good.has_value());
        extract_fold_event_into(ev, *good, intern, true);
        CHECK_FALSE(ValueAccess::broken(*good));
        CHECK(describe(ev, intern) ==
              "ph=1 pid=0 tid=0 ts=6 dur=- cat=- name=- fh=- hh=- "
              "args{\"a\"=i2} top{} sp{}");
    }

    TEST_CASE("a value that is not an object reads as a reset event") {
        json::Document doc;
        auto list = doc.parse(R"([{"ph":1}])");
        REQUIRE(list.has_value());
        StringIntern intern;
        FoldEvent ev;
        extract_fold_event_into(ev, *list, intern, true);
        CHECK_FALSE(ValueAccess::broken(*list));
        CHECK(describe(ev, intern) == describe_reset());
    }

    TEST_CASE("the reader leaves the line readable for the next consumer") {
        json::Document doc;
        const char* line =
            R"({"name":"read","ph":1,"ts":7,"args":{"fhash":"f","a":2}})";
        auto value = doc.parse(line);
        REQUIRE(value.has_value());
        const duql::Query query =
            *duql::Query::from_string(R"(name == "read")");
        StringIntern intern;
        FoldEvent first;
        FoldEvent second;
        FoldEvent third;
        // As the branch driver runs a line: a predicate, then each consumer
        // from the start of the event.
        CHECK(query.matches(*value));
        ValueAccess::rewind(*value);
        extract_fold_event_into(first, *value, intern, true);
        ValueAccess::rewind(*value);
        extract_fold_event_into(second, *value, intern, true);
        CHECK(query.matches(*value));
        ValueAccess::rewind(*value);
        extract_fold_event_into(third, *value, intern, false);
        CHECK_FALSE(ValueAccess::broken(*value));
        CHECK(describe(first, intern) == describe(second, intern));
        CHECK(describe(first, intern) ==
              "ph=1 pid=0 tid=0 ts=7 dur=- cat=- name=\"read\" fh=\"f\" hh=- "
              "args{\"a\"=i2} top{} sp{}");
        CHECK(describe(third, intern) ==
              "ph=1 pid=0 tid=0 ts=7 dur=- cat=- name=\"read\" fh=\"f\" hh=- "
              "args{} top{} sp{}");
    }

    TEST_CASE("a reused event slot carries nothing from the last line") {
        json::Document doc;
        StringIntern intern;
        FoldEvent ev;
        auto first = doc.parse(
            R"({"ph":1,"name":"n","ts":9,"args":{"fhash":"f","a":1,"b":[]}})");
        REQUIRE(first.has_value());
        extract_fold_event_into(ev, *first, intern, true);
        auto second = doc.parse(R"({"ph":2,"args":{"c":3}})");
        REQUIRE(second.has_value());
        extract_fold_event_into(ev, *second, intern, true);
        CHECK(describe(ev, intern) ==
              "ph=2 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
              "args{\"c\"=i3} top{} sp{}");
    }

    TEST_CASE(
        "a number too large for a double and a string with an invalid "
        "escape keep the line") {
        // The DOM parser rejects each of these lines, so the expected event is
        // written out here.
        struct OddShape {
            const char* name;
            const char* line;
            const char* expected;
        };
        const OddShape shapes[] = {
            {"args_plus_overflow", R"j({"ph":1,"args":{"a":1e400,"x":1}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=dinf \"x\"=i1} top{} sp{}"},
            {"args_minus_overflow", R"j({"ph":1,"args":{"a":-1e400,"x":1}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=d-inf \"x\"=i1} top{} sp{}"},
            {"args_big_exponent", R"j({"ph":1,"args":{"a":1.5E+999,"x":1}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=dinf \"x\"=i1} top{} sp{}"},
            {"args_underflow_still_reads",
             R"j({"ph":1,"args":{"a":1e-400,"x":1}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=d0 \"x\"=i1} top{} sp{}"},
            {"args_overflow_nested",
             R"j({"ph":1,"args":{"l":[1,1e400,-1e400],"o":{"k":1e400}}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"l.0\"=i1 \"l.1\"=dinf \"l.2\"=d-inf \"o.k\"=dinf} top{} "
             "sp{}"},
            {"ts_overflow", R"j({"ph":1,"ts":1e400,"name":"n"})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=\"n\" fh=- hh=- args{} "
             "top{} sp{}"},
            {"dur_overflow", R"j({"ph":1,"dur":-1e400,"ts":5})j",
             "ph=1 pid=0 tid=0 ts=5 dur=- cat=- name=- fh=- hh=- args{} top{} "
             "sp{}"},
            {"ph_overflow", R"j({"ph":1e400,"ts":5})j",
             "ph=0 pid=0 tid=0 ts=5 dur=- cat=- name=- fh=- hh=- args{} top{} "
             "sp{}"},
            {"bad_escape_name", R"j({"ph":1,"name":"a\qb"})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=\"a\\\\qb\" fh=- hh=- "
             "args{} top{} sp{}"},
            {"bad_escape_cat", R"j({"ph":1,"cat":"\q"})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=\"\\\\q\" name=- fh=- hh=- "
             "args{} top{} sp{}"},
            {"bad_escape_arg", R"j({"ph":1,"args":{"a":"x\qy","b":2}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=s\"x\\\\qy\" \"b\"=i2} top{} sp{}"},
            {"lone_high_surrogate", R"j({"ph":1,"args":{"a":"\ud800"}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=s\"\\\\ud800\"} top{} sp{}"},
            {"lone_low_surrogate", R"j({"ph":1,"args":{"a":"\udc00"}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=s\"\\\\udc00\"} top{} sp{}"},
            {"short_unicode_escape", R"j({"ph":1,"args":{"a":"\u12"}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=s\"\\\\u12\"} top{} sp{}"},
            {"bad_escape_key", R"j({"ph":1,"args":{"k\q":1,"b":2}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"k\\\\q\"=i1 \"b\"=i2} top{} sp{}"},
            {"bad_escape_nested_key", R"j({"ph":1,"args":{"o":{"k\q":1}}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"o.k\\\\q\"=i1} top{} sp{}"},
            {"bad_escape_top_key", R"j({"k\q":1,"ph":1,"ts":5})j",
             "ph=1 pid=0 tid=0 ts=5 dur=- cat=- name=- fh=- hh=- args{} top{} "
             "sp{}"},
            {"bad_escape_fhash", R"j({"ph":1,"args":{"fhash":"a\qb"}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=\"a\\\\qb\" hh=- "
             "args{} top{} sp{}"},
            {"ts_above_uint64", R"j({"ph":1,"ts":18446744073709551616})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- args{} top{} "
             "sp{}"},
            {"ts_20_nines",
             R"j({"ph":1,"ts":99999999999999999999,"name":"n"})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=\"n\" fh=- hh=- args{} "
             "top{} sp{}"},
            {"args_bigint_20_over",
             R"j({"ph":1,"args":{"a":18446744073709551616,"x":1}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=s\"18446744073709551616\" \"x\"=i1} top{} sp{}"},
            {"args_bigint_20_nines",
             R"j({"ph":1,"args":{"a":99999999999999999999,"x":1}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=s\"99999999999999999999\" \"x\"=i1} top{} sp{}"},
            {"args_bigint_20_nested",
             R"j({"ph":1,"args":{"l":[18446744073709551616,1],"o":{"k":99999999999999999999}}})j",
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"l.0\"=s\"18446744073709551616\" \"l.1\"=i1 "
             "\"o.k\"=s\"99999999999999999999\"} top{} sp{}"},
            {"bad_escape_ph", R"j({"ph":"\q"})j",
             "ph=0 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- args{} top{} "
             "sp{}"},
        };
        json::Document doc;
        for (const OddShape& shape : shapes) {
            INFO(String(shape.name) << " " << shape.line);
            StringIntern dom_intern;
            FoldEvent dom_ev;
            const bool dom_ok = read_dom(shape.line, dom_ev, dom_intern, true);
            if (StringView(shape.name) != "args_underflow_still_reads")
                CHECK_FALSE(dom_ok);
            for (const bool needs_args : {true, false}) {
                CAPTURE(needs_args);
                const OnDemandRead next = check_on_demand_line(
                    doc, shape.line, shape.expected, needs_args);
                CHECK(next.text ==
                      "ph=1 pid=0 tid=0 ts=9 dur=- cat=- name=\"z\" fh=- "
                      "hh=- args{} top{} sp{}");
            }
        }
    }

    TEST_CASE(
        "text that is not a number or a closed string is still an error") {
        json::Document doc;
        const char* const bad_args[] = {"tru", "01",  "1x",  "-",
                                        "1.",  "+1",  ".5",  "NaN",
                                        "1e",  "1e+", "0x1", "1e400x"};
        for (const char* token : bad_args) {
            INFO(String("token ") << token);
            const String line =
                dstd::fmt<"{\"ph\":1,\"ts\":5,\"args\":{\"a\":{},\"b\":2}}">(
                    token);
            const OnDemandRead got = read_on_demand(doc, line, true);
            CHECK_FALSE((got.parsed && !got.broken));
            // A field the reader only type-checks never looks at an atom that
            // starts like no number.
            if (token[0] < '0' || token[0] > '9') continue;
            const String top =
                dstd::fmt<"{\"ph\":1,\"ts\":{},\"name\":\"n\"}">(token);
            const OnDemandRead top_got = read_on_demand(doc, top, true);
            CHECK_FALSE((top_got.parsed && !top_got.broken));
        }
        const char* const cropped[] = {
            R"j({"ph":1,"args":{"a":"x)j", R"j({"ph":1,"args":{"a":"x\q)j",
            R"j({"ph":1,"args":{"a":"x\)j", R"j({"ph":1,"args":{"a":)j",
            R"j({"ph":1,"args":{"k\q":)j"};
        for (const char* line : cropped) {
            INFO(String("line ") << line);
            const OnDemandRead got = read_on_demand(doc, line, true);
            CHECK_FALSE((got.parsed && !got.broken));
        }
    }

    TEST_CASE("bad UTF-8 and raw control bytes in a string keep the line") {
        struct Repaired {
            String line;
            const char* expected;
        };
        const Repaired shapes[] = {
            {String("{\"ph\":1,\"name\":\"a\xff"
                    "b\"}"),
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=\"a?b\" fh=- hh=- args{} "
             "top{} sp{}"},
            {String("{\"ph\":1,\"cat\":\"\xe2\x82\",\"ts\":5}"),
             "ph=1 pid=0 tid=0 ts=5 dur=- cat=\"??\" name=- fh=- hh=- args{} "
             "top{} sp{}"},
            {String("{\"ph\":1,\"args\":{\"a\":\"x\ty\",\"b\":2}}"),
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"a\"=s\"x?y\" \"b\"=i2} top{} sp{}"},
            {String("{\"ph\":1,\"args\":{\"k\tq\":1,\"b\":2}}"),
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
             "args{\"k?q\"=i1 \"b\"=i2} top{} sp{}"},
            {String("{\"ph\":1,\"args\":{\"fhash\":\"f\x01\"}}"),
             "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=\"f?\" hh=- args{} "
             "top{} sp{}"},
            {String("{\"\xff\":1,\"ph\":1,\"ts\":7}"),
             "ph=1 pid=0 tid=0 ts=7 dur=- cat=- name=- fh=- hh=- args{} top{} "
             "sp{}"},
        };
        json::Document doc;
        for (const Repaired& shape : shapes) {
            INFO(shape.line);
            StringIntern dom_intern;
            FoldEvent dom_ev;
            CHECK_FALSE(read_dom(shape.line, dom_ev, dom_intern, true));
            for (const bool needs_args : {true, false}) {
                const OnDemandRead next = check_on_demand_line(
                    doc, shape.line, shape.expected, needs_args);
            }
        }
        for (const String& broken : {String("{\"ph\":1,\x01\"ts\":5}"),
                                     String("{\"ph\":1,\xff\"ts\":5}"),
                                     String("{\"ph\":1,\"name\":\"a\tb"),
                                     String("{\"ph\":1,\"ts\":\x01 5}")}) {
            INFO(broken);
            const OnDemandRead got = read_on_demand(doc, broken, true);
            CHECK_FALSE((got.parsed && !got.broken));
        }
    }

    TEST_CASE(
        "the on-demand path reader equals the DOM reader on every shape") {
        dstd::Vector<StringView> lines;
        for (const Shape& shape : SHAPES) lines.emplace_back(shape.line);
        for (const char* line : EVENTS) lines.emplace_back(line);
        for (const char* line : PATH_LINES) lines.emplace_back(line);
        for (const char* line : CAPTURE_LINES) lines.emplace_back(line);
        check_path_lines(lines);
    }

    TEST_CASE(
        "the on-demand path reader equals the DOM reader on trace lines") {
        const dstd::Vector<String> generated = generated_lines(300);
        check_path_lines(views_of(generated));
    }

    TEST_CASE(
        "the path readers agree when the lines come in a different order") {
        dstd::Vector<StringView> lines;
        for (const char* line : PATH_LINES) lines.emplace_back(line);
        for (const Shape& shape : SHAPES) lines.emplace_back(shape.line);
        std::reverse(lines.begin(), lines.end());
        check_path_lines(lines);
    }

    TEST_CASE("the on-demand captures equal the DOM captures on every shape") {
        json::Document doc;
        const std::size_t all =
            sizeof(CAPTURE_NAMES) / sizeof(CAPTURE_NAMES[0]);
        const dstd::Vector<String> every = capture_names(0, all);
        dstd::Vector<String> reversed = every;
        std::reverse(reversed.begin(), reversed.end());
        dstd::Vector<StringView> lines;
        for (const char* line : CAPTURE_LINES) lines.emplace_back(line);
        for (const Shape& shape : SHAPES) lines.emplace_back(shape.line);
        for (const char* line : EVENTS) lines.emplace_back(line);
        for (StringView line : lines) {
            check_captures(doc, line, every);
            check_captures(doc, line, reversed);
        }
    }

    TEST_CASE("more captures than one walk holds equal the DOM captures") {
        json::Document doc;
        const dstd::Vector<String> names = many_capture_names();
        for (const char* line : CAPTURE_LINES) check_captures(doc, line, names);
        for (const String& line : generated_lines(50))
            check_captures(doc, line, names);
    }

    TEST_CASE("each capture alone equals the DOM capture") {
        json::Document doc;
        const std::size_t all =
            sizeof(CAPTURE_NAMES) / sizeof(CAPTURE_NAMES[0]);
        for (std::size_t i = 0; i < all; ++i) {
            CAPTURE(CAPTURE_NAMES[i]);
            const dstd::Vector<String> one = capture_names(i, 1);
            const dstd::Vector<String> twice{one[0], one[0]};
            for (const char* line : CAPTURE_LINES) {
                check_captures(doc, line, one);
                check_captures(doc, line, twice);
            }
        }
    }

    TEST_CASE("the on-demand captures equal the DOM captures on trace lines") {
        json::Document doc;
        const dstd::Vector<String> names = capture_names(0, 12);
        for (const String& line : generated_lines(300))
            check_captures(doc, line, names);
    }

    TEST_CASE("a capture leaves the line readable for the next consumer") {
        json::Document doc;
        const char* line =
            R"({"name":"read","ph":1,"ts":7,"args":{"fhash":"f","io":{"off":3}}})";
        auto value = doc.parse(line);
        REQUIRE(value.has_value());
        StringIntern intern;
        FoldEvent first;
        FoldEvent second;
        const dstd::Vector<String> names{"io.off", "args.io.off", "type"};
        extract_fold_event_into(first, *value, intern, true, nullptr, &names);
        ValueAccess::rewind(*value);
        extract_fold_event_into(second, *value, intern, true, nullptr, &names);
        CHECK_FALSE(ValueAccess::broken(*value));
        CHECK(describe(first, intern) == describe(second, intern));
        CHECK(describe(first, intern) ==
              "ph=1 pid=0 tid=0 ts=7 dur=- cat=- name=\"read\" fh=\"f\" hh=- "
              "args{\"io.off\"=i3} top{} sp{}");
    }

    TEST_CASE("a capture of a broken part marks the line broken") {
        json::Document doc;
        auto value = doc.parse(R"({"ph":1,"args":{"a":1},"x":{"y":01}})");
        REQUIRE(value.has_value());
        StringIntern intern;
        FoldEvent ev;
        const dstd::Vector<String> names{"x.y"};
        extract_fold_event_into(ev, *value, intern, true, nullptr, &names);
        CHECK(ValueAccess::broken(*value));
        CHECK(describe(ev, intern) == describe_reset());
    }

    TEST_CASE("the on-demand path reader keeps what the DOM parser refuses") {
        struct Odd {
            const char* name;
            String line;
            String expected;
            bool dom_reads;
        };
        // A path event has the Complete phase and no fixed fields.
        const auto event = [](dstd::StringView tail) {
            return String(
                       "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- ") +
                   String(tail) + " unc=0 bp=1";
        };
        const Odd shapes[] = {
            {"plus_overflow", R"j({"k":1,"x":1e400})j",
             event("args{\"k\"=i1 \"x\"=dinf} top{} sp{} lv{k:2 x:4}"), false},
            {"minus_overflow", R"j({"x":-1e400,"k":2})j",
             event("args{\"x\"=d-inf \"k\"=i2} top{} sp{} lv{x:4 k:2}"), false},
            {"exponent_overflow", R"j({"o":{"a":1.5E+999}})j",
             event("args{\"o.a\"=dinf} top{} sp{} lv{o.a:4}"), false},
            {"overflow_in_array", R"j({"l":[1,1e400,-1e400]})j",
             event("args{\"l.0\"=i1 \"l.1\"=dinf \"l.2\"=d-inf} top{} sp{} "
                   "lv{l.0:2 l.1:4 l.2:4}"),
             false},
            {"bad_escape_value", R"j({"s":"a\qb","k":1})j",
             event("args{\"s\"=s\"a\\\\qb\" \"k\"=i1} top{} sp{} "
                   "lv{s:5 k:2}"),
             false},
            {"bad_escape_key", R"j({"k\q":1,"o":{"p\q":2}})j",
             event("args{\"k\\\\q\"=i1 \"o.p\\\\q\"=i2} top{} sp{} "
                   "lv{k\\q:2 o.p\\q:2}"),
             false},
            {"lone_surrogate", R"j({"s":"\ud800"})j",
             event("args{\"s\"=s\"\\\\ud800\"} top{} sp{} lv{s:5}"), false},
            {"bigint_30", R"j({"b":123456789012345678901234567890,"k":1})j",
             event("args{\"b\"=s\"123456789012345678901234567890\" \"k\"=i1} "
                   "top{} sp{} lv{b:0 k:2}"),
             true},
            {"bigint_neg_20", R"j({"l":[-18446744073709551616]})j",
             event("args{\"l.0\"=s\"-18446744073709551616\"} top{} sp{} "
                   "lv{l.0:0}"),
             true},
            {"uint64_20_over", R"j({"b":18446744073709551616})j",
             event("args{\"b\"=s\"18446744073709551616\"} top{} sp{} lv{b:0}"),
             false},
            {"bad_utf8_value",
             String("{\"s\":\"a\xff"
                    "b\",\"k\":1}"),
             event("args{\"s\"=s\"a?b\" \"k\"=i1} top{} sp{} lv{s:5 k:2}"),
             false},
            {"bad_utf8_key", String("{\"\xff\":1,\"k\":2}"),
             event("args{\"?\"=i1 \"k\"=i2} top{} sp{} lv{?:2 k:2}"), false},
            {"control_byte", String("{\"s\":\"x\ty\",\"o\":{\"k\t\":1}}"),
             event("args{\"s\"=s\"x?y\" \"o.k?\"=i1} top{} sp{} "
                   "lv{s:5 o.k?:2}"),
             false},
            {"root_array", R"j([1e400,"a\q"])j",
             event("args{\"0\"=dinf \"1\"=s\"a\\\\q\"} top{} sp{} "
                   "lv{0:4 1:5}"),
             false},
        };
        json::Document doc;
        const PathOptions plain("plain");
        const StringView next_line = R"j({"k":9})j";
        for (const Odd& shape : shapes) {
            INFO(shape.name << " " << shape.line);
            StringIntern dom_intern;
            FoldEvent dom_ev;
            DecodeHints dom_hints;
            CHECK(read_dom_path(shape.line, dom_ev, dom_intern, plain,
                                dom_hints) == shape.dom_reads);
            for (const PathOptions& o : path_option_sets()) {
                // The reference reads the same lines with the same options
                // and no paths.
                PathOptions whole = o;
                whole.paths.clear();
                for (const bool with_cache : {false, true}) {
                    CAPTURE(o.name);
                    CAPTURE(with_cache);
                    StringIntern ref_intern;
                    dstd::InternCache ref_cache(ref_intern);
                    FoldEvent ref_ev;
                    DecodeHints ref_hints;
                    StringIntern intern;
                    dstd::InternCache cache(intern);
                    FoldEvent ev;
                    DecodeHints hints;
                    const StringView lines[] = {shape.line, next_line};
                    for (const StringView line : lines) {
                        CAPTURE(line);
                        const PathRead ref = read_path_on_demand(
                            doc, line, whole, ref_ev, ref_intern, ref_hints,
                            with_cache ? &ref_cache : nullptr);
                        const PathRead got =
                            read_path_on_demand(doc, line, o, ev, intern, hints,
                                                with_cache ? &cache : nullptr);
                        REQUIRE(got.parsed);
                        CHECK_FALSE(got.broken);
                        CHECK_FALSE(ref.broken);
                        CHECK(
                            describe_under_paths(ev, intern, o.paths) ==
                            describe_under_paths(ref_ev, ref_intern, o.paths));
                        if (line.data() == shape.line.data() && !o.typed &&
                            !o.skip_never && !o.max_children &&
                            o.capture_schema && o.paths.empty())
                            CHECK(got.text == shape.expected);
                    }
                }
            }
        }
    }

    TEST_CASE("the path readers keep a refused line in a declared field") {
        // The DOM parser refuses each line; the typed reader still binds the
        // declared fields it reads and keeps the rest by path.
        const PathOptions typed = [] {
            PathOptions o("typed");
            o.typed = true;
            return o;
        }();
        json::Document doc;
        StringIntern intern;
        FoldEvent ev;
        DecodeHints hints;
        const PathRead got =
            read_path_on_demand(doc, R"j({"k":1,"f":1e400,"s":"a\qb","ts":5})j",
                                typed, ev, intern, hints, nullptr);
        REQUIRE(got.parsed);
        CHECK_FALSE(got.broken);
        CHECK(got.text ==
              "ph=1 pid=0 tid=0 ts=5 dur=- cat=- name=- fh=- hh=- "
              "args{\"k\"=i1 \"f\"=dinf \"s\"=s\"a\\\\qb\" \"ts\"=i5} top{} "
              "sp{} lv{k:2 f:4 s:5 ts:2} unc=0 bp=1");
    }

    TEST_CASE("a scalar overflow keeps its written token in a text field") {
        const PathOptions typed = [] {
            PathOptions o("typed");
            o.typed = true;
            return o;
        }();
        json::Document doc;
        StringIntern intern;
        FoldEvent ev;
        DecodeHints hints;
        const PathRead got =
            read_path_on_demand(doc, R"j({"s":1e400,"o":-1E+999,"l":[2e400]})j",
                                typed, ev, intern, hints, nullptr);
        REQUIRE(got.parsed);
        CHECK_FALSE(got.broken);
        CHECK(got.text ==
              "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
              "args{\"s\"=s\"1e400\" \"o\"=s\"-1E+999\" \"l\"=s\"[2e400]\" "
              "\"l.0\"=dinf} top{} sp{\"l\":5} lv{s:4 o:4 l.0:4} unc=0 bp=1");
    }

    TEST_CASE("the on-demand captures keep what the DOM parser refuses") {
        json::Document doc;
        StringIntern intern;
        FoldEvent ev;
        const dstd::Vector<String> names{"x.y", "x.z", "x.w"};
        const String line =
            R"j({"ph":1,"x":{"y":1e400,"z":"a\qb","w":123456789012345678901234567890}})j";
        auto value = doc.parse(line);
        REQUIRE(value.has_value());
        extract_fold_event_into(ev, *value, intern, true, nullptr, &names);
        CHECK_FALSE(ValueAccess::broken(*value));
        CHECK(describe(ev, intern) ==
              "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
              "args{} top{\"x.y\"=dinf \"x.z\"=s\"a\\\\qb\" "
              "\"x.w\"=s\"123456789012345678901234567890\"} sp{}");
        const String repaired = String(
            "{\"ph\":1,\"x\":{\"y\":\"p\xff"
            "q\"}}");
        value = doc.parse(repaired);
        REQUIRE(value.has_value());
        const dstd::Vector<String> one{"x.y"};
        extract_fold_event_into(ev, *value, intern, true, nullptr, &one);
        CHECK_FALSE(ValueAccess::broken(*value));
        CHECK(describe(ev, intern) ==
              "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
              "args{} top{\"x.y\"=s\"p?q\"} sp{}");
    }

    TEST_CASE("the on-demand schema leaves equal the DOM leaves in order") {
        const dstd::Vector<String> generated = generated_lines(2000);
        check_schema_lines(schema_corpus(generated));
    }

    TEST_CASE("the on-demand append equals the DOM append") {
        const dstd::Vector<String> generated = generated_lines(2000);
        check_append_lines(schema_corpus(generated));
    }

    TEST_CASE("a DOM append given its line equals one that guards it") {
        const dstd::Vector<String> generated = generated_lines(2000);
        dstd::Vector<StringView> lines = schema_corpus(generated);
        const dstd::Vector<String> gate = gate_lines();
        for (const String& line : gate) lines.emplace_back(line);
        check_line_gate(lines);
    }

    TEST_CASE("top-level names that meet give the DOM leaves and events") {
        // o and o.z meet at the root, in both orders, near and past the 64
        // members whose names a walk keeps.
        dstd::Vector<String> lines{
            R"({"ph":1,"o":{"z":1},"o.z":5})",
            R"({"ph":1,"o.z":5,"o":{"z":1}})",
            R"({"ph":1,"o":{"z":{"w":1}},"o.z.w":5,"args":{"a":1}})",
            R"({"ph":1,"o.z":{"w":5},"o":{"z.w":1},"args":{"o":1}})",
            R"({"ph":1,"o":1,"o":{"z":2}})",
            R"({"ph":1,"o.z":1,"o.z":2,"o":{"z":3}})",
        };
        String many = R"({"ph":1,"o":{"z":1})";
        for (int i = 0; i < 70; ++i) many += dstd::fmt<",\"k{}\":{}">(i, i);
        lines.push_back(many + R"(,"o.z":5})");
        String first = R"({"ph":1,"o.z":5)";
        for (int i = 0; i < 70; ++i) first += dstd::fmt<",\"k{}\":{}">(i, i);
        lines.push_back(first + R"(,"o":{"z":1}})");
        const dstd::Vector<StringView> views = views_of(lines);
        check_schema_lines(views);
        check_append_lines(views);
        check_line_gate(views);
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a dotted capture joins its path once, not once a record") {
        const StringView line =
            R"j({"ph":1,"args":{"io":{"off":1,"len":[1,{"k":"v"}]}},"obj":{"p":{"q":[1,2,{"r":"z"}]}}})j";
        const dstd::Vector<String> names{"args.io.off", "io.len[1].k",
                                         "obj.p.q[2].r"};
        json::Document doc;
        StringIntern intern;
        dstd::InternCache cache(intern);
        const std::uint64_t before = json::detail::g_path_joins.load();
        for (int i = 0; i < 100; ++i) {
            auto value = doc.parse(line);
            REQUIRE(value);
            FoldEvent ev;
            extract_fold_event_into(ev, *value, intern, true, &cache, &names);
            REQUIRE_FALSE(ValueAccess::broken(*value));
        }
        // One join a path and a form at most (a whole path, or the tail
        // after its first key).
        CHECK(json::detail::g_path_joins.load() - before <= 2 * names.size());
    }

    TEST_CASE("many dotted captures join each path once, not once a record") {
        String line = R"({"ph":1,"obj":{)";
        dstd::Vector<String> names;
        for (int i = 0; i < 100; ++i) {
            line += dstd::fmt<"{}\"k{}\":{}">(i == 0 ? "" : ",", i, i);
            names.push_back(dstd::fmt<"obj.k{}">(i));
        }
        line += "}}";
        json::Document doc;
        StringIntern intern;
        dstd::InternCache cache(intern);
        const std::uint64_t before = json::detail::g_path_joins.load();
        for (int i = 0; i < 100; ++i) {
            auto value = doc.parse(line);
            REQUIRE(value);
            FoldEvent ev;
            extract_fold_event_into(ev, *value, intern, true, &cache, &names);
            REQUIRE_FALSE(ValueAccess::broken(*value));
            REQUIRE(ev.top_fields.size() == names.size());
        }
        CHECK(json::detail::g_path_joins.load() - before <= 2 * names.size());
    }

    TEST_CASE("the DOM append tests member names for a dot, never values") {
        const auto repeat = [](StringView part, std::size_t times) {
            String out;
            for (std::size_t i = 0; i < times; ++i) out.append(part);
            return out;
        };
        const String floats = repeat("0.5,", 16384);
        const dstd::Vector<String> lines{
            String(R"j({"ph":1,"args":{"v":")j") + repeat("abcdefg.", 8192) +
                R"j("}})j",
            String(R"j({"ph":1,"args":{"v":")j") + repeat(".", 65536) +
                R"j("}})j",
            String(R"j({"ph":1,"args":{"v":[)j") + floats + R"j(0.5]}})j",
            String(R"j({"ph":1,"args":{"v":[)j") + floats +
                R"j(0.5],"w":"x"}})j",
            String(R"j({"ph":1,"args":{"v":")j") + repeat("a.", 32768) +
                R"j(","a":{"b":2},"a.b":3}})j",
        };
        for (const String& line : lines) {
            CAPTURE(line.size());
            simdjson::dom::element root;
            REQUIRE(dom_parses(line, root));
            StringIntern intern;
            DecodeHints hints;
            FoldEventBuffer batch;
            trace::internal::parse_walks::g_name_reads = 0;
            trace::internal::parse_walks::g_count = true;
            append_dftracer_record(batch, root, intern, true, true, hints,
                                   nullptr, line);
            trace::internal::parse_walks::g_count = false;
            // The names v, w, a, b and a.b hold 7 bytes; the values hold the
            // rest of the line.
            CHECK(trace::internal::parse_walks::g_name_reads.load() > 0);
            CHECK(trace::internal::parse_walks::g_name_reads.load() <= 7);
        }
    }

    TEST_CASE("an object of more than 64 members takes the guard on a clash") {
        // The names past 64 hold no repeat and no meet, a repeat of k3 or a
        // dotted name that meets o.
        String head = R"j({"ph":1,"args":{"o":{"z":1},"d.x":1)j";
        for (int i = 0; i < 70; ++i) head += dstd::fmt<",\"k{}\":{}">(i, i);
        const String clean = head + "}}";
        const String repeat = head + R"j(,"k3":{"z":1}}})j";
        const String meet = head + R"j(,"o.z":5}})j";
        const struct {
            const String* line;
            bool clash;
        } cases[] = {{&clean, false}, {&repeat, true}, {&meet, true}};
        const dstd::Vector<String> paths{"args.k3.z", "args.o.z"};
        auto& walks = trace::internal::parse_walks::g_guard_walks;
        const auto guards = [&](auto&& read) {
            walks = 0;
            trace::internal::parse_walks::g_count = true;
            read();
            trace::internal::parse_walks::g_count = false;
            return walks.load();
        };
        json::Document doc;
        for (const auto& c : cases) {
            CAPTURE(*c.line);
            simdjson::dom::element root;
            REQUIRE(dom_parses(*c.line, root));
            for (int route = 0; route < 7; ++route) {
                CAPTURE(route);
                StringIntern intern;
                DecodeHints hints;
                FoldEvent ev;
                FoldEventBuffer batch;
                trace::views::detail::DecodeOptions options;
                options.hints = route % 2 == 0 ? &hints : nullptr;
                if (route >= 4) {
                    options.paths = &paths;
                    options.capture_schema = false;
                }
                const auto got = guards([&] {
                    auto value = doc.parse(*c.line);
                    REQUIRE(value);
                    switch (route) {
                        case 0:
                        case 1:
                            extract_fold_event_into(ev, *value, intern, true,
                                                    nullptr, nullptr, true,
                                                    options.hints);
                            break;
                        case 2:
                            append_dftracer_record(batch, root, intern, true,
                                                   true, hints, nullptr,
                                                   *c.line);
                            break;
                        case 3:
                        case 5:
                            decode_record_into(ev, *value, intern, options);
                            break;
                        default:
                            decode_record_into(ev, root, intern, options);
                            break;
                    }
                });
                if (c.clash)
                    CHECK(got > 0);
                else
                    CHECK(got == 0);
            }
        }
    }
#endif

    TEST_CASE("the walkers descend exactly MAX_READ_DEPTH levels") {
        constexpr std::size_t LIMIT =
            dftracer::utils::common::constants::reader::MAX_READ_DEPTH;
        for (const int where : {0, 2, 4}) {
            for (const bool object : {true, false}) {
                CAPTURE(where);
                CAPTURE(object);
                const DepthRead at = read_depth(where, LIMIT, object);
                REQUIRE(at.parsed);
                CHECK(at.leaf);
                CHECK_FALSE(at.as_text);
                const DepthRead past = read_depth(where, LIMIT + 1, object);
                REQUIRE(past.parsed);
                CHECK_FALSE(past.leaf);
                CHECK(past.as_text);
            }
        }
    }

    TEST_CASE("the path reader collapses at the limit as written") {
        constexpr std::size_t LIMIT =
            dftracer::utils::common::constants::reader::MAX_READ_DEPTH;
        const auto read_text = [](std::size_t levels) {
            String line = R"({"id":7,"v":)";
            for (std::size_t i = 1; i < levels; ++i) line += "{\"a\":";
            line += R"({"p": 1, "q": 2})";
            for (std::size_t i = 1; i < levels; ++i) line += "}";
            line += "}";
            json::Document doc;
            auto value = doc.parse(line);
            REQUIRE(value.has_value());
            StringIntern intern;
            dstd::InternCache cache(intern);
            FoldEvent ev;
            decode_record_into(ev, *value, intern, {.max_children = 1}, &cache);
            String text;
            for (const auto& [key, v] : ev.args)
                if (v.index() == 2 && intern.resolve(std::get<2>(v))[0] == '{')
                    text = String(intern.resolve(std::get<2>(v)));
            return text;
        };
        CHECK(read_text(LIMIT) == R"({"p":1,"q":2})");
        CHECK(read_text(LIMIT + 1) == R"({"p": 1, "q": 2})");
    }

    TEST_CASE("args nested past the depth limit stay as text") {
        check_deep(0);
    }

    TEST_CASE("a top-level capture nested past the depth limit stays as text") {
        check_deep(1);
    }

    TEST_CASE(
        "a path-decoded field nested past the depth limit stays as text") {
        check_deep(2);
    }

    TEST_CASE(
        "a path-decoded root array nested past the depth limit stays as text") {
        check_deep(3);
    }

    TEST_CASE("event args nested past the depth limit stay as text") {
        check_deep(4);
    }

    TEST_CASE("a value nested under the depth limit is still walked") {
        const String line =
            R"({"ph":1,"name":"x","args":{"k":)" + nested(100, true) + "}}";
        json::Document doc;
        auto value = doc.parse(line);
        REQUIRE(value.has_value());
        StringIntern intern;
        FoldEvent ev;
        extract_fold_event_into(ev, *value, intern, true);
        CHECK_FALSE(ValueAccess::broken(*value));
        bool leaf = false;
        for (const auto& [key, v] : ev.args)
            if (v.index() == 1 && std::get<1>(v) == 1) leaf = true;
        CHECK(leaf);
    }

    TEST_CASE("every reader gives the nested value of a flattened key") {
        // Each record holds 5 at the key its path names; a dotted member name
        // beside a nested value holds 1.
        struct Case {
            const char* args;
            const char* path;
            const char* key;
        };
        const Case cases[] = {
            {R"({"a.0":5})", "a[0]", "a.0"},
            {R"({"a":{"0":5}})", "a[0]", "a.0"},
            {R"({"a.0":1,"a":[5]})", "a[0]", "a.0"},
            {R"({"a":[5],"a.0":1})", "a.0", "a.0"},
            {R"({"a.b":5,"a":{"c":1}})", "a.b", "a.b"},
            {R"({"a":{"c":1},"a.b":5})", "a.b", "a.b"},
            {R"({"a.b":1,"a":{"b":5}})", "a.b", "a.b"},
            {R"({"x":{"a.b.c":1,"a.b":{"c":1},"a":{"b.c":5}}})", "x.a.b.c",
             "x.a.b.c"},
            {R"({"x":{"a":{"b.c":5},"a.b":{"c":1},"a.b.c":1}})", "x.a.b.c",
             "x.a.b.c"},
            {R"({"a..b":1,"a":{"":{"b":5}}})", "a..b", "a..b"},
            {R"({"a":{"":{"b":5}},"a..b":1})", "a..b", "a..b"},
            {R"({"a":[1],"a.00":5})", "a.00", "a.00"},
            {R"({"a.00":5,"a":[1]})", "a.00", "a.00"},
            {R"({"a":{"1":1,"01":5}})", "a.01", "a.01"},
            {R"({"a":[1],"a.18446744073709551616":5})",
             "a.18446744073709551616", "a.18446744073709551616"},
            {R"({"a":{"b":5},"a":{"b":1,"c":2}})", "a.b", "a.b"},
            {R"({"":{"a":5},"a":1})", ".a", ".a"},
            {R"({"a":1,"":{"a":5}})", ".a", ".a"},
            {R"({".a":5,"a":1})", ".a", ".a"},
            {R"({"a":{"b.c":5},"a":{"b":{"c":1}}})", "a.b.c", "a.b.c"},
            {R"({"a.b":{"a.b":{"c":5}},"a.b":{"a":{"b.c":1}}})", "a.b.a.b.c",
             "a.b.a.b.c"},
            {R"({"a":{"x":1},"a.b":{"c":5},"a":{"b":{"c":1}}})", "a.b.c",
             "a.b.c"},
            {R"({"a":{"b":{"c.d":5}},"a":{"b.c":{"d":1}}})", "a.b.c.d",
             "a.b.c.d"},
        };
        const auto values = [](const FoldEvent& ev, const StringIntern& intern,
                               StringView key) {
            dstd::Vector<std::int64_t> out;
            for (const auto* list : {&ev.args, &ev.arg_captures})
                for (const auto& [k, v] : *list)
                    if (intern.resolve(k) == key)
                        out.push_back(std::get<std::int64_t>(v));
            return out;
        };
        const dstd::Vector<std::int64_t> five{5};
        json::Document doc;
        for (const Case& c : cases) {
            const StringView args_text(c.args);
            CAPTURE(args_text);
            // DUQL reads an empty member name only as a quoted key.
            const StringView path(c.path);
            const String term =
                path.find("..") == StringView::npos && !path.starts_with('.')
                    ? String(path)
                    : dstd::fmt<"`{}`">(path);
            const auto hit = duql::Query::from_string(term + " == 5");
            const auto miss = duql::Query::from_string(term + " == 1");
            REQUIRE(hit.has_value());
            REQUIRE(miss.has_value());
            dstd::Vector<String> names{String(c.path)};
            String event = R"({"ph":"X","name":"r","args":)";
            event += c.args;
            event += "}";
            for (const int mode : {0, 1, 2, 3}) {
                const bool on_demand = mode & 1;
                const bool needs_args = mode & 2;
                CAPTURE(on_demand);
                CAPTURE(needs_args);
                StringIntern intern;
                FoldEvent ev;
                if (on_demand) {
                    auto value = doc.parse(event);
                    REQUIRE(value.has_value());
                    extract_fold_event_into(ev, *value, intern, needs_args,
                                            nullptr, &names);
                } else {
                    REQUIRE(read_dom_captures(event, ev, intern, needs_args,
                                              &names));
                }
                duql::ValueMap scratch;
                String keys;
                CHECK(trace::views::detail::pod_matches(*hit, ev, intern,
                                                        scratch, keys));
                CHECK_FALSE(trace::views::detail::pod_matches(*miss, ev, intern,
                                                              scratch, keys));
                CHECK(values(ev, intern, c.key) == five);
            }
            for (const bool on_demand : {false, true}) {
                CAPTURE(on_demand);
                StringIntern intern;
                FoldEvent ev;
                PathOptions o{"plain"};
                DecodeHints hints;
                if (on_demand) {
                    auto value = doc.parse(c.args);
                    REQUIRE(value.has_value());
                    decode_record_into(ev, *value, intern);
                } else {
                    REQUIRE(read_dom_path(c.args, ev, intern, o, hints));
                }
                CHECK(values(ev, intern, c.key) == five);
            }
            simdjson::dom::parser parser;
            const StringView text(c.args);
            const simdjson::padded_string padded(text.data(), text.size());
            const json::JsonValue root(parser.parse(padded).value());
            CHECK(root.at_column(c.path).get<std::int64_t>() == 5);
            auto line = doc.parse(event);
            REQUIRE(line.has_value());
            CHECK(hit->matches(*line));
            CHECK_FALSE(miss->matches(*line));
        }
    }

    TEST_CASE("a typed row reads each field by its raw keys") {
        struct Raw {
            trace::index::Field<dstd::Optional<std::int64_t>, "a.b"> dotted;
            trace::index::Field<dstd::Optional<std::int64_t>, ".a"> empty;
            trace::index::Field<dstd::Optional<std::int64_t>, "a.00"> padded;
            trace::index::Field<dstd::Optional<std::int64_t>, "c.d"> nested;
        };
        const StringView line =
            R"({"a.b":1,".a":2,"":{"a":3},"a":[4],"a.00":5,"c.d":"x",)"
            R"("c":{"d":6}})";
        json::Document doc;
        auto value = doc.parse(line);
        REQUIRE(value.has_value());
        const Raw row = trace::views::decode_row<Raw>(*value);
        using Int = dstd::Optional<std::int64_t>;
        CHECK(row.dotted.value == Int(1));
        CHECK(row.empty.value == Int(3));
        CHECK(row.padded.value == Int(5));
        CHECK(row.nested.value == Int(6));
        simdjson::dom::parser parser;
        const simdjson::padded_string padded(line.data(), line.size());
        const json::JsonValue root(parser.parse(padded).value());
        String scratch;
        for (const auto& [path, want] :
             {dstd::Pair<StringView, std::int64_t>{"a.b", 1},
              {".a", 3},
              {"a.00", 5},
              {"c.d", 6}}) {
            CAPTURE(path);
            CHECK(root.at_column(common::column_name_view(path, scratch))
                      .get<std::int64_t>() == want);
        }
    }

    TEST_CASE("only canonical list indexes rebuild an array") {
        struct Case {
            dstd::Vector<dstd::Pair<const char*, std::int64_t>> args;
            const char* text;
            bool array;
        };
        const Case cases[] = {
            {{{"a.0", 1}, {"a.1", 2}}, "[1,2]", true},
            {{{"a.1", 2}, {"a.01", 3}}, R"({"01":3,"1":2})", false},
            {{{"a.0", 2}, {"a.00", 3}}, R"({"0":2,"00":3})", false},
            {{{"a.0.0", 22}, {"a.0.00", 49}}, R"([{"0":22,"00":49}])", true},
            {{{"a.18446744073709551616", 1}},
             R"({"18446744073709551616":1})",
             false},
        };
        for (const Case& c : cases) {
            CAPTURE(c.text);
            StringIntern intern;
            FoldEvent ev;
            for (const auto& [key, value] : c.args)
                ev.args.emplace_back(intern.get_or_insert(key), value);
            const auto cell =
                trace::views::detail::container_cell(ev, intern, "a");
            REQUIRE(cell.has_value());
            CHECK(cell->kind == (c.array ? duql::Cell::Kind::Array
                                         : duql::Cell::Kind::Object));
            CHECK(std::get<String>(cell->value) == c.text);
        }
    }

    TEST_CASE("a list index is canonical and fits in a size_t") {
        std::size_t index = 7;
        CHECK(json::detail::read_digit_key("0", index));
        CHECK(index == 0);
        CHECK(json::detail::read_digit_key("18446744073709551615", index));
        CHECK(index == 18446744073709551615ULL);
        for (const char* key : {"", "00", "01", "1a", "-1", "+1",
                                "18446744073709551616", "99999999999999999999"})
            CHECK_FALSE(json::detail::read_digit_key(key, index));
    }

    TEST_CASE("a nested container drops the dotted member that spells it") {
        // A dotted member holds 1 where a nested list or object sits.
        const char* const cases[] = {
            R"({"a.b":1,"a":{"b":{"c":2}}})", R"({"a":{"b":{"c":2}},"a.b":1})",
            R"({"a.b":1,"a":{"b":[]}})",      R"({"a":{"b":[]},"a.b":1})",
            R"({"a.b":1,"a":{"b":{}}})",      R"({"a":{"b":{}},"a.b":1})",
        };
        const auto ones = [](const FoldEvent& ev, const StringIntern& intern) {
            std::size_t n = 0;
            for (const auto& [k, v] : ev.args)
                if (intern.resolve(k) == "a.b" && v.index() == 1 &&
                    std::get<1>(v) == 1)
                    ++n;
            return n;
        };
        const auto miss = duql::Query::from_string("a.b == 1");
        REQUIRE(miss.has_value());
        dstd::Vector<String> names{String("a.b")};
        json::Document doc;
        for (const char* args : cases) {
            CAPTURE(args);
            String event = R"({"ph":"X","name":"r","args":)";
            event += args;
            event += "}";
            for (const int mode : {0, 1, 2, 3}) {
                const bool on_demand = mode & 1;
                const bool needs_args = mode & 2;
                CAPTURE(on_demand);
                CAPTURE(needs_args);
                StringIntern intern;
                FoldEvent ev;
                if (on_demand) {
                    auto value = doc.parse(event);
                    REQUIRE(value.has_value());
                    extract_fold_event_into(ev, *value, intern, needs_args,
                                            nullptr, &names);
                } else {
                    REQUIRE(read_dom_captures(event, ev, intern, needs_args,
                                              &names));
                }
                duql::ValueMap scratch;
                String keys;
                CHECK_FALSE(trace::views::detail::pod_matches(*miss, ev, intern,
                                                              scratch, keys));
                CHECK(ones(ev, intern) == 0);
            }
            for (const bool on_demand : {false, true}) {
                CAPTURE(on_demand);
                StringIntern intern;
                FoldEvent ev;
                PathOptions o{"plain"};
                DecodeHints hints;
                if (on_demand) {
                    auto value = doc.parse(args);
                    REQUIRE(value.has_value());
                    decode_record_into(ev, *value, intern);
                } else {
                    REQUIRE(read_dom_path(args, ev, intern, o, hints));
                }
                CHECK(ones(ev, intern) == 0);
            }
            simdjson::dom::parser parser;
            const StringView text(args);
            const simdjson::padded_string padded(text.data(), text.size());
            const json::JsonValue root(parser.parse(padded).value());
            CHECK_FALSE(root.at_column("a.b").is_number());
        }
    }

    TEST_CASE("a dotted member past the 64th dot loses to the nested value") {
        // 66 nested `k` hold 5; the last two as one member `k.k` hold 1.
        String args;
        String path = "k";
        for (int i = 0; i < 64; ++i) {
            args += R"({"k":)";
            path += ".k";
        }
        args += R"({"k":{"k":5},"k.k":1})";
        path += ".k";
        for (int i = 0; i < 64; ++i) args += "}";
        const auto values = [&](const FoldEvent& ev,
                                const StringIntern& intern) {
            dstd::Vector<std::int64_t> out;
            for (const auto& [k, v] : ev.args)
                if (intern.resolve(k) == path)
                    out.push_back(std::get<std::int64_t>(v));
            return out;
        };
        const dstd::Vector<std::int64_t> five{5};
        const String event = R"({"ph":"X","name":"r","args":)" + args + "}";
        json::Document doc;
        for (const bool on_demand : {false, true}) {
            CAPTURE(on_demand);
            StringIntern intern;
            FoldEvent ev;
            if (on_demand) {
                auto value = doc.parse(event);
                REQUIRE(value.has_value());
                extract_fold_event_into(ev, *value, intern, true);
            } else {
                REQUIRE(read_dom_captures(event, ev, intern, true, nullptr));
            }
            CHECK(values(ev, intern) == five);
        }
        for (const bool on_demand : {false, true}) {
            CAPTURE(on_demand);
            StringIntern intern;
            FoldEvent ev;
            PathOptions o{"plain"};
            DecodeHints hints;
            if (on_demand) {
                auto value = doc.parse(args);
                REQUIRE(value.has_value());
                decode_record_into(ev, *value, intern);
            } else {
                REQUIRE(read_dom_path(args, ev, intern, o, hints));
            }
            CHECK(values(ev, intern) == five);
        }
    }

    TEST_CASE("a capture of a decoded arg adds no second copy") {
        // With another root member the names are looked for at the root.
        json::Document doc;
        for (const char* more : {"", R"("t":1,)"}) {
            const String line = dstd::fmt<R"({"ph":1,{}"args":{})">(
                more, R"({"o":{"x":1,"n":null},"b":2}})");
            CAPTURE(line);
            const dstd::Vector<String> names{"o", "o.x", "b"};
            check_captures(doc, line, names);
            StringIntern intern;
            FoldEvent ev;
            REQUIRE(read_dom_captures(line, ev, intern, true, &names));
            CHECK(describe(ev, intern) ==
                  "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
                  "args{\"o.x\"=i1 \"b\"=i2} top{} sp{\"o.n\":0}");
        }
    }

    TEST_CASE("a capture of a bracket key and of a list item stay apart") {
        // `a[0]` names the key, a[0] the first list item.
        const char* line =
            R"({"ph":"X","name":"r","pid":1,"tid":1,"ts":1,"dur":1,)"
            R"("args":{"a":[7,[8]],"a[0]":11}})";
        const dstd::Pair<const char*, bool> cases[] = {
            {"`a[0]` == 11 and a[0] == 7", true},
            {"a[0] == 7 and `a[0]` == 11", true},
            {"`a[0]` == 7", false},
            {"a[0] == 11", false},
            {"any(a[1]) == 8", true},
            {"any(a[1]) == 7", false},
        };
        json::Document doc;
        for (const auto& [text, want] : cases) {
            const StringView where(text);
            CAPTURE(where);
            const auto query = duql::Query::from_string(text);
            REQUIRE(query.has_value());
            dstd::Vector<String> names(query->fields().begin(),
                                       query->fields().end());
            for (const String& path : query->any_paths()) names.push_back(path);
            for (const int mode : {0, 1, 2, 3}) {
                const bool on_demand = mode & 1;
                const bool needs_args = mode & 2;
                CAPTURE(on_demand);
                CAPTURE(needs_args);
                StringIntern intern;
                FoldEvent ev;
                if (on_demand) {
                    auto value = doc.parse(line);
                    REQUIRE(value.has_value());
                    extract_fold_event_into(ev, *value, intern, needs_args,
                                            nullptr, &names);
                } else {
                    REQUIRE(read_dom_captures(line, ev, intern, needs_args,
                                              &names));
                }
                duql::ValueMap scratch;
                String keys;
                CHECK(trace::views::detail::pod_matches(*query, ev, intern,
                                                        scratch, keys) == want);
            }
        }
    }

    TEST_CASE("a capture of an escaped column name reads its raw key") {
        // A column name escapes the brackets of a key, so `meta.a\[0\]b`
        // reaches the key a[0]b and not an item of a list a.
        const char* line =
            R"j({"ph":1,"meta":{"a[0]b":11,"a":[5]},"args":{"a[0]b":12,"]":13}})j";
        json::Document doc;
        const dstd::Vector<String> names{"meta.a\\[0\\]b", "args.a\\[0\\]b",
                                         "\\]"};
        check_captures(doc, line, names);
        StringIntern intern;
        FoldEvent ev;
        auto value = doc.parse(line);
        REQUIRE(value.has_value());
        extract_fold_event_into(ev, *value, intern, false, nullptr, &names);
        CHECK(describe(ev, intern) ==
              "ph=1 pid=0 tid=0 ts=0 dur=- cat=- name=- fh=- hh=- "
              "args{} top{\"meta.a[0]b\"=i11} "
              "cap{\"a[0]b\"=i12 \"]\"=i13} sp{}");
    }
}

namespace {

using dftracer::utils::trace::views::detail::FlatKeyGuard;

// A member of a record the guard tests walk: an object when it has members,
// else a scalar.
struct Member {
    String name;
    dstd::Vector<Member> members;
};

struct Record {
    dstd::Vector<Member> members;
    // A key a value holds before the walk, put there without the guard.
    const char* present = nullptr;
};

dstd::Vector<Member> random_members(std::uint64_t& state, std::size_t depth) {
    static const char* const NAMES[] = {"a",   "b", "a.b",  "b.a",
                                        "a.a", "x", "a.b.a"};
    dstd::Vector<Member> out;
    const std::size_t n = 1 + next_random(state) % 4;
    for (std::size_t i = 0; i < n; ++i) {
        Member m;
        m.name = NAMES[next_random(state) % 7];
        if (depth < 2 && next_random(state) % 3 == 0)
            m.members = random_members(state, depth + 1);
        out.push_back(std::move(m));
    }
    return out;
}

// Walks `members` as a decoder fills a record: each scalar goes in, with
// the next of `value`, when the guard admits it.
void walk_members(FlatKeyGuard& keys, FoldEvent& ev, StringIntern& intern,
                  String& path, dstd::Span<const Member> members,
                  std::int64_t& value, FlatKeyGuard::Keys mode,
                  String& admits) {
    for (const Member& m : members) {
        const std::size_t base = path.size();
        if (base) path.push_back('.');
        path.append(m.name);
        const std::size_t mark = keys.enter(path, m.name.size());
        if (!m.members.empty()) {
            walk_members(keys, ev, intern, path, m.members, value, mode,
                         admits);
        } else {
            const std::uint32_t id = intern.get_or_insert(path);
            const std::int64_t v = value++;
            const bool in = keys.admit(ev, id);
            admits.push_back(in ? '1' : '0');
            if (in && mode != FlatKeyGuard::Keys::Leaves)
                ev.args.emplace_back(id, FoldEvent::ArgValue(v));
            if (in && mode != FlatKeyGuard::Keys::Values) {
                keys.note_leaf(ev.schema_leaves.size());
                ev.schema_leaves.emplace_back(
                    id, static_cast<std::uint8_t>(v & 0x7f));
            }
        }
        keys.leave(mark);
        path.resize(base);
    }
}

// The admits, values and leaves a guard gives for `record`.
String guarded(FlatKeyGuard& keys, StringIntern& intern, const Record& record,
               FlatKeyGuard::Keys mode, std::int64_t first) {
    FoldEvent ev;
    keys.clear(intern, mode, &ev);
    if (record.present) {
        const std::uint32_t id = intern.get_or_insert(record.present);
        if (mode != FlatKeyGuard::Keys::Leaves)
            ev.args.emplace_back(id, FoldEvent::ArgValue(std::int64_t{-1}));
        if (mode != FlatKeyGuard::Keys::Values)
            ev.schema_leaves.emplace_back(id, std::uint8_t{0x7f});
    }
    String path;
    String out;
    std::int64_t value = first;
    walk_members(keys, ev, intern, path, record.members, value, mode, out);
    keys.finish(ev);
    out.push_back('|');
    for (const auto& [id, v] : ev.args)
        out += dstd::fmt<"{}={};">(intern.resolve(id), std::get<1>(v));
    out.push_back('|');
    for (const auto& [id, tag] : ev.schema_leaves)
        out += dstd::fmt<"{}:{};">(intern.resolve(id), tag);
    return out;
}

Member scalar(StringView name) { return Member{String(name), {}}; }

Member object(StringView name, dstd::Vector<Member> members) {
    return Member{String(name), std::move(members)};
}

}  // namespace

TEST_SUITE("FlatKeyGuard") {
    TEST_CASE("a guard kept across records decides as a fresh one") {
        // A record that repeats the last kept record skips the tracking, so
        // records that share a start and then differ must still decide as a
        // guard that saw no record before.
        const Record clean{{scalar("a.b"), scalar("x"), scalar("b.a")}};
        const Record clash{{scalar("a.b"), scalar("x"), scalar("b.a"),
                            object("a", {scalar("b")})}};
        const Record clash_early{
            {scalar("a.b"), object("a", {scalar("b")}), scalar("b.a")}};
        const Record shorter{{scalar("a.b"), scalar("x")}};
        const Record present{{scalar("a.b"), scalar("x"), scalar("b.a")},
                             "a.b"};
        const Record container{
            {object("a", {scalar("b.a")}), scalar("a.b"), scalar("a.b.a")}};
        dstd::Vector<Record> records = {
            clean,       clean,     clash,     clean, clean,    clash, clean,
            clash_early, clean,     shorter,   clean, present,  clean, present,
            present,     container, container, clean, container};
        std::uint64_t state = dstd::hash::GOLDEN_RATIO;
        dstd::Vector<Record> pool;
        for (std::size_t i = 0; i < 24; ++i) {
            Record r{random_members(state, 0)};
            if (next_random(state) % 5 == 0) r.present = "a.b";
            pool.push_back(std::move(r));
        }
        for (std::size_t i = 0; i < 3000; ++i) {
            if (next_random(state) % 2 == 0 && !records.empty()) {
                records.push_back(records.back());
                continue;
            }
            Record r = pool[next_random(state) % pool.size()];
            if (next_random(state) % 4 == 0) {
                Record grown = r;
                grown.members.push_back(next_random(state) % 2 == 0
                                            ? object("a", {scalar("b")})
                                            : scalar("x"));
                records.push_back(r);
                r = std::move(grown);
            }
            records.push_back(std::move(r));
        }
        for (const auto mode :
             {FlatKeyGuard::Keys::Values, FlatKeyGuard::Keys::Leaves,
              FlatKeyGuard::Keys::Both}) {
            CAPTURE(static_cast<int>(mode));
            StringIntern intern;
            FlatKeyGuard kept;
            for (std::size_t i = 0; i < records.size(); ++i) {
                CAPTURE(i);
                const auto first = static_cast<std::int64_t>(i * 100);
                FlatKeyGuard fresh;
                const String want =
                    guarded(fresh, intern, records[i], mode, first);
                CHECK(guarded(kept, intern, records[i], mode, first) == want);
            }
        }
    }

    TEST_CASE("a guard kept across records compares keys, not only shapes") {
        // The second record walks members of the same sizes as the first,
        // but its keys clash: the container "a.b" of a.b.c takes the key of
        // the value a.b.
        const Record first{
            {scalar("x.y"), object("p", {object("q", {scalar("r")})})}};
        const Record second{
            {scalar("a.b"), object("a", {object("b", {scalar("c")})})}};
        StringIntern intern;
        for (const auto mode :
             {FlatKeyGuard::Keys::Values, FlatKeyGuard::Keys::Leaves}) {
            FlatKeyGuard kept;
            FlatKeyGuard fresh;
            (void)guarded(kept, intern, first, mode, 0);
            const String got = guarded(kept, intern, second, mode, 10);
            CHECK(got == guarded(fresh, intern, second, mode, 10));
            CHECK(got.find("a.b=10;") == String::npos);
            CHECK(got.find("a.b:10;") == String::npos);
        }
    }

    TEST_CASE("a guard kept across interns takes no decision of the old one") {
        // Both records walk keys of the same sizes and members, and each
        // intern gives its two keys the same ids, but only the second
        // record holds a container ("a.b" of a.b.c) at the key of a value.
        const Record first{
            {scalar("x.y"), object("p", {object("q", {scalar("r")})})}};
        const Record second{
            {scalar("a.b"), object("a", {object("b", {scalar("c")})})}};
        StringIntern one;
        StringIntern two;
        CHECK(one.get_or_insert("x.y") == two.get_or_insert("a.b"));
        CHECK(one.get_or_insert("p.q.r") == two.get_or_insert("a.b.c"));
        for (const auto mode :
             {FlatKeyGuard::Keys::Values, FlatKeyGuard::Keys::Leaves}) {
            FlatKeyGuard kept;
            FlatKeyGuard fresh;
            (void)guarded(kept, one, first, mode, 0);
            const String got = guarded(kept, two, second, mode, 10);
            CHECK(got == guarded(fresh, two, second, mode, 10));
            CHECK(got.find("a.b=10;") == String::npos);
            CHECK(got.find("a.b:10;") == String::npos);
        }
        // An intern made where the last one was has its address too.
        for (const auto mode :
             {FlatKeyGuard::Keys::Values, FlatKeyGuard::Keys::Leaves}) {
            FlatKeyGuard kept;
            FlatKeyGuard fresh;
            dstd::Optional<StringIntern> slot;
            slot.emplace();
            const std::uint32_t x_y = slot->get_or_insert("x.y");
            const std::uint32_t p_q_r = slot->get_or_insert("p.q.r");
            (void)guarded(kept, *slot, first, mode, 0);
            const StringIntern* const before = &*slot;
            slot.reset();
            slot.emplace();
            CHECK(&*slot == before);
            CHECK(slot->get_or_insert("a.b") == x_y);
            CHECK(slot->get_or_insert("a.b.c") == p_q_r);
            const String got = guarded(kept, *slot, second, mode, 10);
            CHECK(got == guarded(fresh, *slot, second, mode, 10));
            CHECK(got.find("a.b=10;") == String::npos);
            CHECK(got.find("a.b:10;") == String::npos);
        }
    }
}
