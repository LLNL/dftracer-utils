// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/simd.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/lookup.h>
#include <dftracer/utils/json/json.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/json/value_path.h>
#include <dftracer/utils/trace/index/plan/prefilter.h>
#include <dftracer/utils/trace/reader/file_process_types.h>
#include <dftracer/utils/trace/reader/indexed_file_reader_utility.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <dftracer/utils/trace/reader/internal/trace_reader_shared.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>
#include <simdjson.h>

#include <cstring>

namespace dftracer::utils::trace::views {

using dftracer::utils::json::JsonValue;

namespace {

// Whether a data record at `ts` lasting `dur` is kept by the view's time
// window; a record without a numeric ts is outside any window.
bool in_window(bool has_ts, double ts, double dur, const ViewDefinition& view) {
    if (!view.window) return true;
    if (!has_ts) return false;
    const auto [begin, end] = *view.window;
    // A zero-duration event overlaps only where it starts.
    if (!view.window_overlap || dur <= 0) return begin <= ts && ts < end;
    return ts < end && ts + dur > begin;
}

// The time a schema time field holds, in microseconds; empty when it holds
// no number and no ISO-8601 text.
dstd::Optional<double> role_time(simdjson::dom::element t,
                                 const ViewDefinition& view) {
    double ts = 0;
    if (t.get_double().get(ts) == simdjson::SUCCESS)
        return ts * view.time_factor;
    dstd::StringView text;
    if (t.get_string().get(text) != simdjson::SUCCESS) return dstd::nullopt;
    const auto us = dftracer::utils::trace::index::iso8601_micros(text);
    if (!us) return dstd::nullopt;
    return static_cast<double>(*us);
}

// The value the raw keys of a schema path reach, as has_path reads them.
JsonValue at_raw_path(simdjson::dom::element root, dstd::StringView path) {
    static thread_local dstd::String scratch;
    return JsonValue(root).at_column(
        dftracer::utils::common::column_name_view(path, scratch));
}

// The window test for a schema's time field, in its unit.
bool in_role_window(simdjson::dom::element root, const ViewDefinition& view) {
    const JsonValue t = at_raw_path(root, view.time_path);
    if (!t.exists()) return false;
    const auto ts = role_time(t.raw(), view);
    if (!ts) return false;
    double dur = 0;
    if (view.window_overlap && !view.duration_path.empty()) {
        const JsonValue d = at_raw_path(root, view.duration_path);
        double v = 0;
        if (d.exists() && d.raw().get_double().get(v) == simdjson::SUCCESS)
            dur = v * view.duration_factor;
    }
    return in_window(true, *ts, dur, view);
}

bool in_window(simdjson::dom::element root, const ViewDefinition& view) {
    if (!view.window) return true;
    if (!view.time_path.empty()) return in_role_window(root, view);
    double ts = 0, dur = 0;
    const bool has_ts = root["ts"].get_double().get(ts) == simdjson::SUCCESS;
    if (view.window_overlap &&
        root["dur"].get_double().get(dur) != simdjson::SUCCESS)
        dur = 0;
    return in_window(has_ts, ts, dur, view);
}

// `line` from its record on: past the comma a JSON-array trace may put
// before a record instead of after the one before.
dstd::StringView past_lead_comma(dstd::StringView line) {
    if (!line.empty() && line[0] == '{') return line;
    std::size_t at = 0;
    while (at < line.size() &&
           (line[at] == ' ' || line[at] == '\t' || line[at] == '\r'))
        ++at;
    return at < line.size() && line[at] == ',' ? line.substr(at + 1) : line;
}

// The length of the record on a line: without trailing blanks and the comma
// a JSON-array trace ends records with; 0 for the array's "[" and "]" lines.
std::size_t record_size(dstd::StringView text) {
    const char* const line = text.data();
    std::size_t len = text.size();
    while (len > 0 && (line[len - 1] == ' ' || line[len - 1] == '\t' ||
                       line[len - 1] == '\r'))
        --len;
    if (len > 0 && line[len - 1] == ',') --len;
    const dstd::StringView record(line, len);
    return record == "[" || record == "]" ? 0 : len;
}

// What a by-path view decodes of a record. With `schema` every leaf is needed,
// so there is no projection.
detail::DecodeOptions by_path_options(const ViewScannerInput& input,
                                      bool schema, detail::DecodeHints& hints) {
    return {.capture_schema = schema,
            .paths = schema || input.view.paths.empty() ? nullptr
                                                        : &input.view.paths,
            .record_schema = input.view.record_schema,
            .path_fields = &input.view.path_fields,
            .max_children = schema ? detail::INDEX_MAX_CHILDREN : 0,
            .hints = &hints,
            .skip_never_indexed = schema && input.fold_skip_never_indexed};
}

// Decode a parsed record into `ev`, with the view's decoder. A fold that
// captures schema needs every leaf, so it gets no projection.
void decode_into(detail::FoldEvent& ev, simdjson::dom::element root,
                 const ViewScannerInput& input, bool schema,
                 detail::DecodeHints& hints, dstd::StringView line) {
    if (input.view.by_path) {
        detail::decode_record_into(ev, root, *input.fold_intern,
                                   by_path_options(input, schema, hints));
        return;
    }
    detail::extract_fold_event_into(
        ev, root, *input.fold_intern, input.fold_needs_args,
        input.fold_extra_fields, schema, &hints, line);
}

// As decode_into, reading the record on demand, for a line the DOM parser
// refuses. `schema` is whether a dftracer event enumerates its schema leaves.
void decode_into(detail::FoldEvent& ev, json::Value& record,
                 const ViewScannerInput& input, bool schema,
                 detail::DecodeHints& hints,
                 dftracer::utils::dstd::InternCache* cache) {
    if (input.view.by_path) {
        detail::decode_record_into(
            ev, record, *input.fold_intern,
            by_path_options(input, input.fold_capture_schema, hints), cache);
        return;
    }
    detail::extract_fold_event_into(ev, record, *input.fold_intern,
                                    input.fold_needs_args, cache,
                                    input.fold_extra_fields, schema, &hints);
}

dstd::Optional<double> number_of(json::Value& v) {
    const json::Value::Type type = v.type();
    if (type != json::Value::Type::Int && type != json::Value::Type::Double)
        return dstd::nullopt;
    return v.as_double();
}

bool in_role_window(json::Value& root, const ViewDefinition& view) {
    auto time = [&](json::Value& t) -> dstd::Optional<double> {
        if (t.type() == json::Value::Type::String) {
            const auto text = t.as_string();
            const auto us =
                text ? dftracer::utils::trace::index::iso8601_micros(*text)
                     : dstd::nullopt;
            if (!us) return dstd::nullopt;
            return static_cast<double>(*us);
        }
        const auto d = number_of(t);
        if (!d) return dstd::nullopt;
        return *d * view.time_factor;
    };
    const auto ts = json::at_raw_path(root, view.time_path, time);
    if (!ts || !*ts) return false;
    double dur = 0;
    if (view.window_overlap && !view.duration_path.empty()) {
        auto number = [](json::Value& d) { return number_of(d); };
        const auto d = json::at_raw_path(root, view.duration_path, number);
        if (d && *d) dur = **d * view.duration_factor;
    }
    return in_window(true, **ts, dur, view);
}

// The number member `key` of a record: the first member of that name, also
// when its name is written with an escape ("ts").
// `plain` is true for a line known to hold no backslash.
dstd::Optional<double> number_member(json::Value& root, dstd::StringView key,
                                     bool plain) {
    // A plain lookup resumes where the last one stopped, so it starts over.
    if (plain) json::detail::ValueAccess::rewind(root);
    if (auto t = plain ? root.find(key) : root.find_first(key))
        return t->as_double();
    return dstd::nullopt;
}

bool in_window(json::Value& root, const ViewDefinition& view, bool plain) {
    if (!view.window) return true;
    if (!view.time_path.empty()) return in_role_window(root, view);
    double ts = 0, dur = 0;
    bool has_ts = false;
    if (const auto d = number_member(root, "ts", plain)) {
        ts = *d;
        has_ts = true;
    }
    if (view.window_overlap)
        if (const auto d = number_member(root, "dur", plain)) dur = *d;
    return in_window(has_ts, ts, dur, view);
}

}  // namespace

bool query_matches(json::Value& event, const duql::Query& query,
                   bool args_fallback) {
    json::detail::EventView view;
    if (!json::detail::ValueAccess::event(event, view)) return false;
    const duql::OnDemandEvent line(*view.doc, view.text, *view.strings);
    const bool kept = duql::evaluate(duql::detail::QueryAccess::root(query),
                                     line, args_fallback);
    if (line.broken) json::detail::ValueAccess::mark_broken(event);
    return kept;
}

namespace {

// A lookup that failed on a record left its error in its slot, since the
// evaluator returns one value per record; the scan raises it between chunks.
dstd::Result<void> check_lookups(const duql::Query& query) {
    if (const auto failure =
            duql::lookup_failure(duql::detail::QueryAccess::root(query)))
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  failure->message);
    return {};
}

struct LineScan {
    const ViewScannerInput& input;
    const dstd::Optional<duql::Query>* query;
    bool use_query;
    ViewScannerBatch& batch;
    detail::FoldEventBuffer& pool;
    detail::DecodeHints& hints;
    dftracer::utils::dstd::InternCache* cache;
    json::Document& document;
    dftracer::utils::json::RecordParser& parser;
    // Whether the line may hold a backslash, so a name written with an escape.
    bool escaped = true;
};

void emit_event(LineScan& ls, dstd::StringView line) {
    ls.batch.events.emplace_back(line);
}

// Without a query or args, the decode's own walk reads ph, ts and dur, so the
// phase and the window are checked on the decoded event. A ts of 0 or a missing
// dur may be a value the decode does not keep, such as a fraction, so those
// lines check the window on the text.
void scan_decoded(LineScan& ls, json::Value& event, dstd::StringView line) {
    const ViewScannerInput& input = ls.input;
    const ViewDefinition& view = input.view;
    ViewScannerBatch& batch = ls.batch;
    detail::FoldEvent& ev = ls.pool.append();
    decode_into(ev, event, input, false, ls.hints, ls.cache);
    if (json::detail::ValueAccess::broken(event)) {
        ls.pool.discard_last();
        ++batch.lines_invalid;
        return;
    }
    bool match;
    if (ev.phase == RecordPhase::Metadata) {
        match = view.include_metadata;
    } else {
        batch.events_scanned++;
        if (!view.window) {
            match = true;
        } else if (ev.ts == 0 || (view.window_overlap && !ev.has_dur)) {
            json::detail::ValueAccess::rewind(event);
            match = in_window(event, view, !ls.escaped);
        } else {
            match = in_window(true, static_cast<double>(ev.ts),
                              static_cast<double>(ev.dur), view);
        }
    }
    if (!match) {
        ls.pool.discard_last();
        return;
    }
    batch.values_unconverted += ev.unconverted;
    if (input.fold_keep_raw) emit_event(ls, line);
    batch.events_matched++;
}

// One line read on demand: the window, the query and the fold decode all
// read the same parse, which a syntax error in a part they reach drops.
void scan_line(LineScan& ls, dstd::StringView line) {
    const ViewScannerInput& input = ls.input;
    ViewScannerBatch& batch = ls.batch;
    auto parsed = ls.document.parse(line);
    if (!parsed || parsed->type() != json::Value::Type::Object) {
        ++batch.lines_invalid;
        return;
    }
    json::Value& event = *parsed;
    if (input.fold_intern && !input.fold_needs_args && !ls.use_query &&
        !input.view.by_path && input.view.time_path.empty() &&
        !input.fold_capture_schema) {
        scan_decoded(ls, event, line);
        return;
    }
    const RecordPhase phase = input.view.by_path ? RecordPhase::Unknown
                              : ls.escaped
                                  ? trace::event_phase(event)
                                  : trace::event_phase_of_plain_line(event);
    const bool metadata = phase == RecordPhase::Metadata;
    bool match;
    if (metadata) {
        match = input.view.include_metadata &&
                (!ls.use_query ||
                 !(input.view.filter_metadata || input.view.metadata_records) ||
                 query_matches(event, **ls.query, input.view.args_fallback));
    } else {
        match = in_window(event, input.view, !ls.escaped) &&
                (!ls.use_query ||
                 query_matches(event, **ls.query, input.view.args_fallback));
    }
    if (json::detail::ValueAccess::broken(event)) {
        ++batch.lines_invalid;
        return;
    }
    if (!metadata) batch.events_scanned++;
    if (!match) return;
    if (input.fold_intern) {
        json::detail::ValueAccess::rewind(event);
        decode_into(ls.pool.append(), event, input,
                    !metadata && input.fold_capture_schema, ls.hints, ls.cache);
        if (json::detail::ValueAccess::broken(event)) {
            ls.pool.discard_last();
            ++batch.lines_invalid;
            return;
        }
        batch.values_unconverted += ls.pool.back().unconverted;
        if (input.fold_keep_raw) emit_event(ls, line);
    } else {
        emit_event(ls, line);
    }
    batch.events_matched++;
}

// One line read through the DOM, for a dftracer fold that captures schema. A
// line the DOM parser refuses goes to scan_line.
void scan_dom_line(LineScan& ls, dstd::StringView line) {
    const ViewScannerInput& input = ls.input;
    ViewScannerBatch& batch = ls.batch;
    auto result = ls.parser.parse(line.data(), line.size());
    if (result.error()) {
        // A line the DOM parser refuses is read on demand.
        scan_line(ls, line);
        return;
    }
    if (!result.value_unsafe().is_object()) {
        ++batch.lines_invalid;
        return;
    }
    auto root = result.value_unsafe();
    JsonValue json(root);
    const RecordPhase phase = read_phase(json["ph"]);
    const bool metadata = phase == RecordPhase::Metadata;
    bool match;
    if (metadata) {
        // Metadata records bypass the event query unless they are rows the
        // query filters.
        match = input.view.include_metadata &&
                (!ls.use_query ||
                 !(input.view.filter_metadata || input.view.metadata_records) ||
                 duql::evaluate(duql::detail::QueryAccess::root(**ls.query),
                                json, input.view.args_fallback));
    } else {
        batch.events_scanned++;
        match = in_window(root, input.view) &&
                (!ls.use_query ||
                 duql::evaluate(duql::detail::QueryAccess::root(**ls.query),
                                json, input.view.args_fallback));
    }
    if (!match) return;
    decode_into(ls.pool.append(), root, input,
                !metadata && input.fold_capture_schema, ls.hints, line);
    batch.values_unconverted += ls.pool.back().unconverted;
    if (input.fold_keep_raw) emit_event(ls, line);
    batch.events_matched++;
}

}  // namespace

void ScanCounts::add_to(ExportStats& st) const {
    st.events_matched += events_matched;
    st.events_scanned += events_scanned;
    st.lines_invalid += lines_invalid;
    st.values_unconverted += values_unconverted;
}

ViewScannerInput& ViewScannerInput::with_file_path(dstd::Path path) {
    file_path = std::move(path);
    return *this;
}

ViewScannerInput& ViewScannerInput::with_index_path(dstd::Path path) {
    index_path = std::move(path);
    return *this;
}

ViewScannerInput& ViewScannerInput::with_checkpoint_size(std::size_t sz) {
    checkpoint_size = sz;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_byte_range(std::size_t start,
                                                    std::size_t end) {
    start_byte = start;
    end_byte = end;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_checkpoint_idx(std::uint64_t idx) {
    checkpoint_idx = idx;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_batch_size(std::size_t sz) {
    batch_size = sz;
    return *this;
}

ViewScannerInput& ViewScannerInput::with_view(const ViewDefinition& v) {
    view = v;
    return *this;
}

// The top-level "ph" phase, or Unknown if absent. Uses simdjson On-Demand: SIMD
// structural indexing without building the full DOM the reader would otherwise
// pay for on every event, so the no-query/no-metadata path can drop metadata
// records cheaply. The padded buffer is required by On-Demand and reused across
// calls.
// A record's phase, and with a window its ts and dur, read without a DOM.
struct EventProbe {
    RecordPhase phase = RecordPhase::Unknown;
    bool has_ts = false;
    double ts = 0;
    double dur = 0;
};

static EventProbe probe_event(dstd::StringView text, const ViewDefinition& view,
                              bool escaped) {
    const char* const data = text.data();
    const std::size_t n = text.size();
    thread_local simdjson::ondemand::parser parser;
    thread_local dstd::String padbuf;
    padbuf.assign(data, n);
    padbuf.resize(n + simdjson::SIMDJSON_PADDING);
    EventProbe p;
    simdjson::ondemand::document doc;
    simdjson::error_code code =
        parser.iterate(padbuf.data(), n, padbuf.size()).get(doc);
    if (json::detail::is_repairable(code)) {
        json::detail::repair_line(padbuf.data(), n);
        code = parser.iterate(padbuf.data(), n, padbuf.size()).get(doc);
    }
    if (code) return p;
    // A key written with an escape ("ph") is the same key; the lookups
    // below compare the written bytes, so such a line reads its keys decoded.
    if (escaped) {
        simdjson::ondemand::object obj;
        if (doc.get_object().get(obj)) return p;
        // The first member of a name wins, whatever its spelling.
        bool got_ph = false, got_ts = false, got_dur = false;
        for (auto field : obj) {
            dstd::StringView key;
            if (field.unescaped_key().get(key)) continue;
            if (key == "ph" && !got_ph) {
                got_ph = true;
                auto v = field.value();
                if (!v.error()) p.phase = read_phase(v.value_unsafe());
            } else if (view.window && key == "ts" && !got_ts) {
                got_ts = true;
                p.has_ts =
                    field.value().get_double().get(p.ts) == simdjson::SUCCESS;
            } else if (view.window && view.window_overlap && key == "dur" &&
                       !got_dur) {
                got_dur = true;
                if (field.value().get_double().get(p.dur) != simdjson::SUCCESS)
                    p.dur = 0;
            }
            if (got_ph && (!view.window || got_ts) &&
                (!(view.window && view.window_overlap) || got_dur))
                break;
        }
        return p;
    }
    // Each lookup starts from the first member: a lookup resumes where the
    // last one stopped, and would find a later copy of a repeated name.
    auto f = doc.find_field_unordered("ph");
    if (!f.error()) p.phase = read_phase(f.value_unsafe());
    if (!view.window) return p;
    doc.rewind();
    p.has_ts = doc.find_field_unordered("ts").get_double().get(p.ts) ==
               simdjson::SUCCESS;
    if (view.window_overlap) {
        doc.rewind();
        if (doc.find_field_unordered("dur").get_double().get(p.dur) !=
            simdjson::SUCCESS)
            p.dur = 0;
    }
    return p;
}

coro::AsyncGenerator<dstd::Result<ViewScannerBatch>>
ViewScannerUtility::operator()(const ViewScannerInput& input) {
    DFTRACER_UTILS_TRACE_SCOPE("read view");
    const dstd::Optional<duql::Query>* query_src =
        input.query ? &input.query : &input.view.query;

    const auto& query = *query_src;
    bool use_query = query.has_value();

    // Metadata lines bypass the query, so only a scan returning none may drop
    // lines unparsed.
    dstd::Optional<trace::index::plan::Prefilter> prefilter;
    if (use_query && input.view.prefilter && !input.view.include_metadata)
        prefilter.emplace(*query);
    dstd::Optional<trace::index::plan::Prefilter::Gate> gate;
    if (prefilter && !prefilter->empty()) gate.emplace(*prefilter);

    auto reader_input =
        trace::reader::IndexedReadInput::from_file(input.file_path)
            .with_index(input.index_path);
    if (input.checkpoint_size > 0) {
        reader_input.with_checkpoint_size(input.checkpoint_size);
    }
    dstd::SharedPtr<trace::reader::internal::Reader> reader;
    if (input.indexer) {
        auto made =
            trace::reader::internal::ReaderFactory::create(input.indexer);
        if (!made) {
            co_yield dstd::Result<ViewScannerBatch>(made.error());
            co_return;
        }
        reader = std::move(*made);
    } else {
        trace::reader::IndexedFileReaderUtility reader_utility;
        auto made = co_await reader_utility(reader_input);
        if (!made) {
            co_yield dstd::Result<ViewScannerBatch>(made.error());
            co_return;
        }
        reader = std::move(*made);
    }

    // Candidates are gzip-member-aligned byte ranges. A member's last event has
    // its content in this member but its terminating '\n' as the first byte of
    // the next member, and member-anchored seeking cannot look back past the
    // member start to reclaim it. Extend each range to the next newline so the
    // straddling event is read here; the next member then opens on that '\n'
    // and skips the resulting empty leading line, so nothing is dropped or
    // doubled.
    auto opened = reader->stream(
        trace::reader::internal::StreamConfig()
            .stream_type(trace::reader::internal::StreamType::MultiLinesBytes)
            .range_type(trace::reader::internal::RangeType::ByteRange)
            .buffer_size(input.batch_size)
            .extend_to_line_boundary(true)
            .from(input.start_byte)
            .to(input.end_byte));
    if (!opened) {
        co_yield dstd::Result<ViewScannerBatch>(opened.error());
        co_return;
    }
    auto stream = std::move(*opened);

    ViewScannerBatch batch;
    detail::FoldEventBuffer local_pool;
    detail::FoldEventBuffer& pool =
        input.fold_buffer ? *input.fold_buffer : local_pool;

    dftracer::utils::json::RecordParser parser;
    dftracer::utils::json::Document document;
    detail::DecodeHints hints;
    dstd::Optional<dftracer::utils::dstd::InternCache> local_cache;
    dftracer::utils::dstd::InternCache* cache = input.fold_cache;
    if (!cache && input.fold_intern) {
        local_cache.emplace(*input.fold_intern);
        cache = &*local_cache;
    }
    // A dftracer event that also enumerates its schema leaves has no on-demand
    // form.
    const bool dom_decode =
        input.fold_intern && !input.view.by_path && input.fold_capture_schema;
    LineScan scan{input, query_src, use_query, batch, pool,
                  hints, cache,     document,  parser};
    const bool whole_lines = reader->has_damage();
    simdjson::dom::parser whole_parser;
    json::Document whole_document;

    while (!stream->done()) {
        auto read = co_await stream->read_async();
        if (!read) {
            co_yield dstd::Result<ViewScannerBatch>(read.error());
            co_return;
        }
        const auto chunk = *read;
        if (chunk.empty()) break;

        const char* data = chunk.data();
        std::size_t bytes_read = chunk.size();
        std::size_t pos = 0;

        // A schema's time field needs the parsed record for the window test.
        const bool probe_lines =
            !use_query && !input.view.include_metadata &&
            input.fold_intern == nullptr &&
            (!input.view.window || input.view.time_path.empty());
        while (pos < bytes_read) {
            const char* line_start = data + pos;
            // Chunks end on a line boundary; bytes after the last newline
            // are the file's last line, which has none.
            const char* const newline =
                data +
                dstd::simd::find_line_end(dstd::StringView(data, bytes_read),
                                          pos, scan.escaped);
            const dstd::StringView raw = past_lead_comma(dstd::StringView(
                line_start, static_cast<std::size_t>(newline - line_start)));
            const std::size_t line_size = raw.size();

            if (whole_lines) {
                const std::size_t record = record_size(raw);
                if (record > 0 &&
                    !trace::reader::internal::is_whole_record(
                        whole_parser, whole_document, raw.substr(0, record))) {
                    ++batch.lines_invalid;
                    pos = (newline - data) + 1;
                    continue;
                }
            }

            // Fast path: with no query and no metadata records, the only
            // decision is to drop "ph":4 records and emit the rest, so a
            // targeted phase probe replaces the full DOM parse. Fold mode needs
            // the full parse to build the FoldEvent, so it skips this.
            if (line_size > 0 && probe_lines) {
                const char* s = raw.data();
                const char* e = raw.data() + line_size;
                while (s < e &&
                       (*s == ' ' || *s == '\t' || *s == '\r' || *s == '\n'))
                    ++s;
                if (s < e && *s == '{') {
                    const EventProbe p =
                        probe_event(raw, input.view, scan.escaped);
                    if (input.view.by_path ||
                        p.phase != RecordPhase::Metadata) {
                        batch.events_scanned++;
                        if (in_window(p.has_ts, p.ts, p.dur, input.view)) {
                            batch.events.emplace_back(
                                raw.substr(0, record_size(raw)));
                            batch.events_matched++;
                        }
                    }
                }
                pos = (newline - data) + 1;
                continue;
            }

            if (line_size > 0 && gate && !gate->may_match(raw)) {
                batch.events_scanned++;
                pos = (newline - data) + 1;
                continue;
            }

            const std::size_t json_size = record_size(raw);
            if (json_size > 0) {
                if (dom_decode)
                    scan_dom_line(scan, raw.substr(0, json_size));
                else
                    scan_line(scan, raw.substr(0, json_size));
            }

            pos = (newline - data) + 1;
        }

        if (use_query)
            if (auto looked_up = check_lookups(*query); !looked_up) {
                co_yield dstd::Result<ViewScannerBatch>(looked_up.error());
                co_return;
            }

        // Yield at end of each chunk, string_view events point into
        // chunk data which is valid until the next co_await read_async().
        if (!batch.events.empty() || !pool.empty() || batch.lines_invalid > 0) {
            batch.fold_events = pool.events();
            co_yield dstd::Result<ViewScannerBatch>(std::move(batch));
            batch = ViewScannerBatch{};
            pool.clear();
        }
    }

    // Final batch: normally empty since batches are yielded per chunk above.
    if (!batch.events.empty() || !pool.empty() || batch.lines_invalid > 0) {
        batch.fold_events = pool.events();
        co_yield dstd::Result<ViewScannerBatch>(std::move(batch));
    }
}

}  // namespace dftracer::utils::trace::views
