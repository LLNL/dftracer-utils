// SPDX-License-Identifier: MIT
// Benchmark: reading one event line into a FoldEvent, the DOM reader against
// the on-demand reader, parse included, on a file of JSON lines. Rows:
//
//   dom/args         DOM parse of each line + extract_fold_event_into, args
//   ondemand/args    json::Document::parse + the on-demand reader, args
//   batch/args       DOM parse_many through trace::parse_lines + the DOM reader
//   dom/noargs       as dom/args, no args
//   ondemand/noargs  as ondemand/args, no args
//   cached/args      as ondemand/args, interning through dstd::InternCache
//   cached/noargs    as ondemand/noargs, interning through dstd::InternCache
// clang-format off
//   dom/path         DOM parse of each line + decode_record_into, every leaf by path
//   ondemand/path    json::Document::parse + the on-demand decode_record_into
//   dom/capture      DOM parse of each line + extract_fold_event_into, no args and
//                    two captures (the nested "o.x" and the bare "size")
//   ondemand/capture json::Document::parse + the on-demand reader, same captures
//   cached/path      as ondemand/path, interning through dstd::InternCache
//   cached/capture   as ondemand/capture, interning through dstd::InternCache
//   index/dom        the index build's parse of a batch of lines: DOM
//                    parse_many through trace::parse_lines + the DOM
//                    append_dftracer_record, args and schema leaves
//   index/refused    the same batch of a copy of the file where 1 line in 1000
//                    is refused by the DOM parser (it ends in a number too large
//                    for a double): trace::parse_lines with its refused-line
//                    callback, which reads that line on demand
//   index/dropped    the copy of index/refused through trace::parse_lines with no
//                    refused-line callback, which drops those lines
//   scan/schema      the view scan's schema capture of a line: DOM parse of each
//                    line + extract_fold_event_into, args and schema leaves
//   scan/refused     as scan/schema on the copy of index/refused, a line the DOM
//                    parser refuses read on demand
//   index/refod      the copy of index/refused read line by line on demand
//                    through json::Document::parse + the on-demand
//                    append_dftracer_record; the checksum reference of
//                    index/refused
// clang-format on
//
// Each row reuses one parser and one intern table. The rows alternate inside
// every round, and the order flips on odd rounds. The table shows the median
// ns per line over the rounds and the ratio to the DOM row of its kind.
// The checksum is taken once per row outside the timed loop, over the events
// with every intern id resolved to text; rows of one kind must match.
// A line a reader rejects adds no event to the checksum. row_mask, a bit per
// row in the order above, limits the run to some rows, for profiling.
//
// Built only with DFTRACER_UTILS_BUILD_BENCHMARKS=ON and run manually.
//
//   fold_read_bench FILE [rounds] [max_lines] [row_mask]
//   fold_read_bench --smoke

#include <bench_stats.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/trace/parse_inflated.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <simdjson.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

using namespace dftracer::utils;
using trace::views::detail::FoldEvent;

namespace {

using dftu::bench::median;

constexpr const char* SMOKE_LINES =
    R"({"id":1,"name":"read","cat":"POSIX","pid":1,"tid":2,"ts":10,"dur":5,"ph":1,"args":{"hhash":"a","fhash":"b","size":4096,"o":{"x":1.5}}}
{"name":"HH","ph":4,"type":1,"args":{"hhash":"e696ebc2","name":"node-0"}}
{"name":"write","cat":"POSIX","pid":1,"tid":2,"ts":20,"ph":1,"args":{"fname":"/a/b","l":[1,2,null,true]}}
)";

struct Hash {
    std::uint64_t value = dstd::hash::FNV1A_OFFSET_BASIS_LEGACY;
    void bytes(const void* data, std::size_t n) {
        const auto* p = static_cast<const unsigned char*>(data);
        for (std::size_t i = 0; i < n; ++i) {
            value ^= p[i];
            value *= dstd::hash::FNV1A_PRIME;
        }
    }
    template <class T>
    void add(const T& v) {
        bytes(&v, sizeof v);
    }
    void text(dstd::StringView s) {
        add(s.size());
        bytes(s.data(), s.size());
    }
};

void hash_event(Hash& h, const FoldEvent& ev,
                const dstd::StringIntern& intern) {
    constexpr std::uint32_t NO_ID = dstd::StringIntern::NO_ID;
    const auto id = [&](std::uint32_t i) {
        h.text(i == NO_ID ? dstd::StringView("-") : intern.resolve(i));
    };
    h.add(ev.phase);
    h.add(ev.pid);
    h.add(ev.tid);
    h.add(ev.ts);
    h.add(ev.dur);
    h.add(ev.has_dur);
    h.add(ev.by_path);
    id(ev.cat_id);
    id(ev.name_id);
    id(ev.fhash_id);
    id(ev.hhash_id);
    for (const auto* list : {&ev.args, &ev.top_fields, &ev.arg_captures}) {
        h.add(list->size());
        for (const auto& [key, value] : *list) {
            id(key);
            h.add(value.index());
            switch (value.index()) {
                case 0:
                    h.add(std::get<0>(value));
                    break;
                case 1:
                    h.add(std::get<1>(value));
                    break;
                case 2:
                    id(std::get<2>(value));
                    break;
                default:
                    h.add(std::get<3>(value));
                    break;
            }
        }
    }
    for (const auto& s : ev.specials) {
        id(s.key);
        h.add(s.kind);
        h.add(s.side);
    }
    h.add(ev.schema_leaves.size());
    for (const auto& [leaf, tag] : ev.schema_leaves) {
        id(leaf);
        h.add(tag);
    }
}

struct Acc {
    std::uint64_t events = 0;
    std::uint64_t sink = 0;
    Hash hash;
};

// A timed pass touches the event cheaply; a checksum pass hashes it fully.
template <bool Check>
void account(Acc& acc, const FoldEvent& ev, const dstd::StringIntern& intern) {
    ++acc.events;
    if constexpr (Check)
        hash_event(acc.hash, ev, intern);
    else
        acc.sink += ev.args.size() + ev.specials.size() + ev.ts + ev.name_id;
}

struct Input {
    // The whole file with the "[" and "]" lines blanked and simdjson padding
    // after it.
    dstd::String text;
    // The bytes up to the end of the last line used, all of them without a
    // line limit.
    std::size_t length = 0;
    dstd::Vector<dstd::StringView> lines;
};

void load(Input& in, dstd::String raw, std::size_t max_lines) {
    in.text = std::move(raw);
    std::size_t size = in.text.size();
    if (size == 0 || in.text[size - 1] != '\n') {
        in.text.push_back('\n');
        ++size;
    }
    trace::strip_array_delimiters(in.text.data(), size);
    in.text.resize(size + simdjson::SIMDJSON_PADDING);
    std::size_t at = 0;
    for (; at < size && in.lines.size() < max_lines;) {
        const char* base = in.text.data();
        std::size_t end = at;
        while (base[end] != '\n') ++end;
        std::size_t first = at;
        while (first < end && (base[first] == ' ' || base[first] == '\r'))
            ++first;
        if (first < end) in.lines.emplace_back(base + first, end - first);
        at = end + 1;
    }
    in.length = at;
}

// Parses a padded copy of one line with the DOM parser.
class DomLine {
   public:
    DomLine() { buf_.resize(simdjson::SIMDJSON_PADDING); }
    bool parse(dstd::StringView line, simdjson::dom::element& root) {
        buf_.assign(line.data(), line.size());
        buf_.resize(line.size() + simdjson::SIMDJSON_PADDING);
        return !parser_.parse(buf_.data(), line.size(), false).get(root);
    }

   private:
    json::RecordParser parser_;
    dstd::String buf_;
};

// One event for each line the DOM parser accepts; `decode` fills it.
template <class Decode>
class DomRow {
   public:
    DomRow(const Input& in, Decode decode) : in_(in), decode_(decode) {}
    template <bool Check>
    void run(Acc& acc) {
        for (dstd::StringView line : in_.lines) {
            simdjson::dom::element root;
            if (!dom_.parse(line, root)) continue;
            decode_(ev_, root, intern_);
            account<Check>(acc, ev_, intern_);
        }
    }

   private:
    const Input& in_;
    Decode decode_;
    DomLine dom_;
    dstd::StringIntern intern_;
    FoldEvent ev_;
};

// As DomRow with the on-demand reader; `decode` also gets the intern cache of
// the row, or null when the row interns without one.
template <class Decode>
class OnDemandRow {
   public:
    OnDemandRow(const Input& in, Decode decode, bool use_cache = false)
        : in_(in), decode_(decode), use_cache_(use_cache) {}
    template <bool Check>
    void run(Acc& acc) {
        for (dstd::StringView line : in_.lines) {
            auto value = doc_.parse(line);
            if (!value) continue;
            decode_(ev_, *value, intern_, use_cache_ ? &cache_ : nullptr);
            if (json::detail::ValueAccess::broken(*value)) continue;
            account<Check>(acc, ev_, intern_);
        }
    }

   private:
    const Input& in_;
    Decode decode_;
    bool use_cache_;
    json::Document doc_;
    dstd::StringIntern intern_;
    dstd::InternCache cache_{intern_};
    FoldEvent ev_;
};

// The names the capture rows capture: one nested and one bare.
const dstd::Vector<dstd::String>& capture_names() {
    static const dstd::Vector<dstd::String> names{"o.x", "size"};
    return names;
}

auto dom_event(bool needs_args) {
    return [needs_args](FoldEvent& ev, auto& root, dstd::StringIntern& intern) {
        trace::views::detail::extract_fold_event_into(ev, root, intern,
                                                      needs_args);
    };
}

auto od_event(bool needs_args) {
    return [needs_args](FoldEvent& ev, auto& value, dstd::StringIntern& intern,
                        dstd::InternCache* cache) {
        trace::views::detail::extract_fold_event_into(ev, value, intern,
                                                      needs_args, cache);
    };
}

const auto dom_by_path = [](FoldEvent& ev, auto& root,
                            dstd::StringIntern& intern) {
    trace::views::detail::decode_record_into(ev, root, intern,
                                             {.capture_schema = false});
};

const auto od_by_path = [](FoldEvent& ev, auto& value,
                           dstd::StringIntern& intern,
                           dstd::InternCache* cache) {
    trace::views::detail::decode_record_into(ev, value, intern,
                                             {.capture_schema = false}, cache);
};

const auto dom_captured = [](FoldEvent& ev, auto& root,
                             dstd::StringIntern& intern) {
    trace::views::detail::extract_fold_event_into(ev, root, intern, false,
                                                  &capture_names());
};

const auto od_captured = [](FoldEvent& ev, auto& value,
                            dstd::StringIntern& intern,
                            dstd::InternCache* cache) {
    trace::views::detail::extract_fold_event_into(ev, value, intern, false,
                                                  cache, &capture_names());
};

class BatchRow {
   public:
    explicit BatchRow(const Input& in) : in_(in) {}
    template <bool Check>
    void run(Acc& acc) {
        trace::parse_lines(parser_,
                           dstd::StringView(in_.text.data(), in_.length),
                           [&](simdjson::dom::element root, dstd::StringView) {
                               trace::views::detail::extract_fold_event_into(
                                   ev_, root, intern_, true);
                               account<Check>(acc, ev_, intern_);
                           });
    }

   private:
    const Input& in_;
    json::RecordParser parser_;
    dstd::StringIntern intern_;
    FoldEvent ev_;
};

// The events a batch of the index build holds are kept for the next batch to
// reuse, and dropped at the size of a piece.
constexpr std::size_t PIECE_EVENTS = 8192;

// What the rows that parse as the index build does keep between records.
class IndexState {
   protected:
    explicit IndexState(const Input& in) : in_(in) {}

    // Appends the record to the batch and counts the event it makes.
    template <bool Check, class Record>
    void append(Acc& acc, Record& record,
                trace::views::detail::DecodeHints& hints) {
        if (!trace::views::detail::append_dftracer_record(
                batch_, record, intern_, true, true, hints, &cache_))
            return;
        account<Check>(acc, batch_.back(), intern_);
        if (batch_.size() == PIECE_EVENTS) batch_.clear();
    }

    // Parses the lines as one batch with the DOM parser. `refused`, when given,
    // gets each line that the parser refuses.
    template <bool Check, class Parser, class... Refused>
    void parse_batch(Acc& acc, Parser& parser, Refused&&... refused) {
        trace::parse_lines(
            parser, dstd::StringView(in_.text.data(), in_.length),
            [&](simdjson::dom::element root, dstd::StringView) {
                this->template append<Check>(acc, root, hints_);
            },
            refused...);
        batch_.clear();
    }

    const Input& in_;
    dstd::StringIntern intern_;
    dstd::InternCache cache_{intern_};
    trace::views::detail::DecodeHints hints_;
    trace::views::detail::FoldEventBuffer batch_;
};

template <class Parser>
class IndexParseRow : private IndexState {
   public:
    explicit IndexParseRow(const Input& in) : IndexState(in) {}
    template <bool Check>
    void run(Acc& acc) {
        this->template parse_batch<Check>(acc, parser_);
    }

   private:
    Parser parser_;
};

using IndexDomRow = IndexParseRow<json::RecordParser>;
using IndexDroppedRow = IndexParseRow<simdjson::dom::parser>;

constexpr std::size_t REFUSED_EVERY = 1000;

// The file with one line in REFUSED_EVERY, at least the last, given an arg the
// DOM parser refuses.
void load_refused(Input& out, const Input& in) {
    const std::size_t every = std::min(REFUSED_EVERY, in.lines.size());
    dstd::String raw;
    for (std::size_t i = 0; i < in.lines.size(); ++i) {
        dstd::StringView line = in.lines[i];
        if (i % every == every - 1) {
            const std::size_t last = line.rfind('}');
            if (last != dstd::StringView::npos) {
                raw.append(line.data(), last);
                raw.append(R"(,"zz":1e400})");
                raw.append(line.data() + last + 1, line.size() - last - 1);
                raw.push_back('\n');
                continue;
            }
        }
        raw.append(line.data(), line.size());
        raw.push_back('\n');
    }
    load(out, std::move(raw), static_cast<std::size_t>(-1));
}

class IndexRefusedRow : private IndexState {
   public:
    explicit IndexRefusedRow(const Input& in) : IndexState(in) {}
    template <bool Check>
    void run(Acc& acc) {
        this->template parse_batch<Check>(
            acc, parser_, [&](dstd::StringView line, std::size_t capacity) {
                auto parsed = doc_.parse_in_place(line, capacity);
                if (!parsed) return;
                this->template append<Check>(acc, *parsed, refused_hints_);
            });
    }

   private:
    simdjson::dom::parser parser_;
    json::Document doc_;
    trace::views::detail::DecodeHints refused_hints_;
};

class ScanSchemaRow {
   public:
    ScanSchemaRow(const Input& in, bool on_demand_fallback)
        : in_(in), fallback_(on_demand_fallback) {}
    template <bool Check>
    void run(Acc& acc) {
        for (dstd::StringView line : in_.lines) {
            simdjson::dom::element root;
            if (dom_.parse(line, root)) {
                trace::views::detail::extract_fold_event_into(
                    ev_, root, intern_, true, nullptr, true, &hints_);
                account<Check>(acc, ev_, intern_);
                continue;
            }
            if (!fallback_) continue;
            auto value = doc_.parse(line);
            if (!value) continue;
            trace::views::detail::extract_fold_event_into(
                ev_, *value, intern_, true, &cache_, nullptr, true, &hints_);
            if (json::detail::ValueAccess::broken(*value)) continue;
            account<Check>(acc, ev_, intern_);
        }
    }

   private:
    const Input& in_;
    bool fallback_;
    DomLine dom_;
    json::Document doc_;
    dstd::StringIntern intern_;
    dstd::InternCache cache_{intern_};
    trace::views::detail::DecodeHints hints_;
    FoldEvent ev_;
};

class IndexRefOnDemandRow : private IndexState {
   public:
    explicit IndexRefOnDemandRow(const Input& in) : IndexState(in) {}
    template <bool Check>
    void run(Acc& acc) {
        for (dstd::StringView line : in_.lines) {
            auto parsed = doc_.parse(line);
            if (!parsed) continue;
            this->template append<Check>(acc, *parsed, hints_);
        }
        batch_.clear();
    }

   private:
    json::Document doc_;
};

struct Result {
    const char* name;
    int reference;  // index of the row this one is compared with, or -1
    double median_ns = 0;
    std::uint64_t events = 0;
    std::uint64_t checksum = 0;
};

template <class Row>
double timed(Row& row, Acc& acc, std::size_t lines) {
    const auto start = dstd::steady_now();
    row.template run<false>(acc);
    const auto stop = dstd::steady_now();
    return std::chrono::duration<double, std::nano>(stop - start).count() /
           static_cast<double>(lines);
}

}  // namespace

int main(int argc, char** argv) {
    const bool smoke = argc == 2 && dstd::StringView(argv[1]) == "--smoke";
    if (argc < 2) {
        std::fprintf(stderr,
                     "usage: fold_read_bench FILE [rounds] [max_lines]\n"
                     "       fold_read_bench --smoke\n");
        return 2;
    }
    dstd::String raw;
    if (smoke) {
        raw = SMOKE_LINES;
    } else {
        auto file = dstd::fs::read_file(argv[1]);
        if (!file) {
            std::fprintf(stderr, "cannot read %s\n", argv[1]);
            return 2;
        }
        raw = std::move(*file);
    }
    const int rounds = smoke ? 1 : (argc > 2 ? std::atoi(argv[2]) : 7);
    const std::size_t max_lines =
        argc > 3 ? static_cast<std::size_t>(std::atoll(argv[3]))
                 : static_cast<std::size_t>(-1);
    const unsigned row_mask =
        argc > 4 ? static_cast<unsigned>(std::strtoul(argv[4], nullptr, 0))
                 : 0x7FFFFu;
    Input in;
    load(in, std::move(raw), max_lines);
    if (in.lines.empty()) {
        std::fprintf(stderr, "no lines\n");
        return 2;
    }

    DomRow dom_args(in, dom_event(true));
    OnDemandRow od_args(in, od_event(true));
    BatchRow batch_args(in);
    DomRow dom_noargs(in, dom_event(false));
    OnDemandRow od_noargs(in, od_event(false));
    OnDemandRow cached_args(in, od_event(true), true);
    OnDemandRow cached_noargs(in, od_event(false), true);
    DomRow dom_path(in, dom_by_path);
    OnDemandRow od_path(in, od_by_path);
    DomRow dom_capture(in, dom_captured);
    OnDemandRow od_capture(in, od_captured);
    OnDemandRow cached_path(in, od_by_path, true);
    OnDemandRow cached_capture(in, od_captured, true);
    IndexDomRow index_dom(in);
    Input refused_in;
    load_refused(refused_in, in);
    IndexRefusedRow index_refused(refused_in);
    IndexRefOnDemandRow index_refod(refused_in);
    IndexDroppedRow index_dropped(refused_in);
    ScanSchemaRow scan_schema(in, false);
    ScanSchemaRow scan_refused(refused_in, true);

    Result results[] = {
        {"dom/args", -1},      {"ondemand/args", 0},    {"batch/args", 0},
        {"dom/noargs", -1},    {"ondemand/noargs", 3},  {"cached/args", 0},
        {"cached/noargs", 3},  {"dom/path", -1},        {"ondemand/path", 7},
        {"dom/capture", -1},   {"ondemand/capture", 9}, {"cached/path", 7},
        {"cached/capture", 9}, {"index/dom", -1},       {"index/refused", 15},
        {"index/refod", -1},   {"index/dropped", -1},   {"scan/schema", 13},
        {"scan/refused", 14}};
    constexpr int ROWS = sizeof(results) / sizeof(results[0]);
    const auto check = [&](int row, auto& r) {
        Acc acc;
        r.template run<true>(acc);
        results[row].events = acc.events;
        results[row].checksum = acc.hash.value;
    };
    const auto wanted = [&](int row) { return (row_mask >> row & 1u) != 0; };
    // Calls fn with the row of that index, in the order of `results`.
    const auto with_row = [&](int row, auto&& fn) {
        int at = 0;
        const auto pick = [&](auto&... rows) {
            ((at++ == row ? fn(rows) : void()), ...);
        };
        pick(dom_args, od_args, batch_args, dom_noargs, od_noargs, cached_args,
             cached_noargs, dom_path, od_path, dom_capture, od_capture,
             cached_path, cached_capture, index_dom, index_refused, index_refod,
             index_dropped, scan_schema, scan_refused);
    };
    for (int row = 0; row < ROWS; ++row) {
        if (wanted(row)) with_row(row, [&](auto& r) { check(row, r); });
    }

    dstd::Vector<double> samples[ROWS];
    Acc acc;
    for (int round = 0; round < rounds; ++round) {
        for (int k = 0; k < ROWS; ++k) {
            const int row = round % 2 == 0 ? k : ROWS - 1 - k;
            if (!wanted(row)) continue;
            double ns = 0;
            with_row(row,
                     [&](auto& r) { ns = timed(r, acc, in.lines.size()); });
            samples[row].push_back(ns);
        }
    }

    std::printf("lines %zu, bytes %zu, rounds %d\n", in.lines.size(), in.length,
                rounds);
    std::printf("%-17s %10s %8s %9s %18s\n", "row", "ns/line", "ratio",
                "events", "checksum");
    bool match = true;
    for (int i = 0; i < ROWS; ++i)
        if (wanted(i)) results[i].median_ns = median(samples[i]);
    for (int i = 0; i < ROWS; ++i) {
        if (!wanted(i)) continue;
        const int against = results[i].reference;
        const Result& ref =
            results[against >= 0 && wanted(against) ? against : i];
        match = match && results[i].checksum == ref.checksum &&
                results[i].events == ref.events;
        std::printf("%-17s %10.1f %8.3f %9llu %016llx\n", results[i].name,
                    results[i].median_ns, results[i].median_ns / ref.median_ns,
                    static_cast<unsigned long long>(results[i].events),
                    static_cast<unsigned long long>(results[i].checksum));
    }
    if (wanted(13) && wanted(14))
        std::printf("index/refused vs index/dom: %.3f\n",
                    results[14].median_ns / results[13].median_ns);
    std::printf("checksums %s\n", match ? "match" : "DIFFER");
    return acc.sink == 1 ? 3 : (match ? 0 : 1);
}
