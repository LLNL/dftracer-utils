// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_DENSITY_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_DENSITY_H

// Density and counter per-event primitives: the DensityMap fold, the I/O
// CounterAcc fold, and the ph=2 counter-series fold, plus group-value
// extraction and containment-depth assignment. Internal to the server.

#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/json/value_path.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/reserved_args.h>
#include <simdjson.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <iterator>
#include <limits>
#include <mutex>
#include <string_view>
#include <utility>

namespace dftracer::utils::domains::server {

using json::json_number;

// Sub-pixel events are bucketed by (pid, tid, pixel-column) instead of dropped,
// so zoomed-out views still show where activity is. The live path also assigns
// each bucket a containment depth (see assign_view_depths) so blocks stack
// under their enclosing events instead of collapsing to row 0.
struct DensityKey {
    std::int64_t pid;
    std::int64_t tid;
    std::int64_t col;
    dstd::String group;  // group_by value; "" when grouping is off or missing
    bool operator==(const DensityKey& o) const {
        return pid == o.pid && tid == o.tid && col == o.col && group == o.group;
    }
};

struct DensityKeyHash {
    std::uint64_t operator()(const DensityKey& k) const noexcept {
        std::uint64_t h =
            dftracer::utils::dstd::hash::FNV1A_OFFSET_BASIS_LEGACY;
        auto mix = [&](std::uint64_t v) {
            h ^= v;
            h *= dftracer::utils::dstd::hash::FNV1A_PRIME;
        };
        mix(static_cast<std::uint64_t>(k.pid));
        mix(static_cast<std::uint64_t>(k.tid));
        mix(static_cast<std::uint64_t>(k.col));
        mix(dstd::Hash<dstd::String>{}(k.group));
        return h;
    }
};

struct DensityAgg {
    std::uint32_t count = 0;
    double total = 0;
    double max_dur = -1;
    std::uint32_t depth = 0;  // containment depth, set by assign_view_depths
    dstd::String
        name;  // representative: name of the longest event in the bucket
    // ph=2 counter aggregation: a bucket carries the summed sample value
    // (mean = value_sum / count) so the block can surface the reading on hover.
    bool counter = false;
    double value_sum = 0;
    void merge_from(const DensityAgg& o) {
        count += o.count;
        total += o.total;
        value_sum += o.value_sum;
        counter = counter || o.counter;
        if (o.max_dur > max_dur) {
            max_dur = o.max_dur;
            name = o.name;
        }
    }
};

using DensityMap = dstd::HashMap<DensityKey, DensityAgg, DensityKeyHash>;

// Composite group-value separator: joins the per-column values of a multi-key
// group_by ("cat,fhash") into one lane key. Never appears in field values.
static constexpr char GROUP_SEP = '\x1f';

// A scalar as display text; "" for null, objects and arrays. An integer past
// int64 keeps its digits.
inline dstd::String scalar_text(json::Value& v) {
    switch (v.type()) {
        case json::Value::Type::String: {
            const auto s = v.as_string();
            return s ? dstd::String(*s) : dstd::String();
        }
        case json::Value::Type::Int: {
            const auto i = v.as_int();
            return i ? dstd::to_string(*i) : dstd::String();
        }
        case json::Value::Type::Double: {
            const dstd::StringView token = v.raw();
            if (!token.empty() && token.front() != '-' &&
                token.find_first_of(".eE") == dstd::StringView::npos)
                return dstd::String(token);
            const auto d = v.as_double();
            return d ? js_number_text(*d) : dstd::String();
        }
        case json::Value::Type::Bool: {
            const auto b = v.as_bool();
            return b && *b ? "true" : "false";
        }
        default:
            return "";
    }
}

// The group of the value at `path` below `node`, absent when nothing is there.
inline dstd::Optional<dstd::String> text_at(simdjson::dom::element node,
                                            dstd::StringView path) {
    if (auto v = find_path(node, path)) return scalar_text(*v);
    return dstd::nullopt;
}

inline dstd::Optional<dstd::String> text_at(json::Value& node,
                                            dstd::StringView path) {
    if (path.find('.') != dstd::StringView::npos)
        return json::at_raw_path(node, path,
                                 [](json::Value& v) { return scalar_text(v); });
    if (auto v = node.find(path)) return scalar_text(*v);
    return dstd::nullopt;
}

inline auto find_args(simdjson::dom::element root) {
    return find_path(root, "args");
}
inline auto find_args(json::Value& root) { return root.find("args"); }

// Value of `col` in the event for group_by, as a display string. "args.x" is
// the arg only; any other name is the event's own field, else the arg.
// Anything missing or non-scalar yields "" so events are never dropped - the
// client renders those under "(none)".
template <typename Root>
inline dstd::String extract_one_group_value(Root&& root, dstd::StringView col) {
    if (col.empty()) return "";
    if (!common::has_args_prefix(col))
        if (auto text = text_at(root, col)) return std::move(*text);
    if (auto args = find_args(root))
        if (auto text = text_at(*args, common::strip_args_prefix(col)))
            return std::move(*text);
    return "";
}

// Group value for one or more columns. A comma-separated `col` ("cat,fhash")
// yields the per-column values joined by GROUP_SEP so lanes split by the tuple;
// each component keeps its raw value (hashes stay hashes) for client-side
// resolution.
template <typename Root>
inline dstd::String extract_group_value(Root&& root, dstd::StringView col) {
    if (col.find(',') == dstd::StringView::npos)
        return extract_one_group_value(root, col);
    dstd::String out;
    std::size_t start = 0;
    bool first = true;
    while (start <= col.size()) {
        auto comma = col.find(',', start);
        auto part = col.substr(start, comma == dstd::StringView::npos
                                          ? col.size() - start
                                          : comma - start);
        if (!first) out.push_back(GROUP_SEP);
        first = false;
        out += extract_one_group_value(root, part);
        if (comma == dstd::StringView::npos) break;
        start = comma + 1;
    }
    return out;
}

inline dstd::String extract_group_from_line(dstd::StringView event,
                                            dstd::StringView col) {
    thread_local dftracer::utils::json::RecordParser parser;
    thread_local dstd::String buf;
    buf.assign(event);
    auto res = parse_string(parser, buf);
    if (res.error()) res = json::parse_refused(parser, event);
    if (res.error()) return "";
    auto root = res.value_unsafe();
    if (!root.is_object()) return "";
    return extract_group_value(root, col);
}

// Aggregate one event (its scalars read, with its duration) into the density
// bucket for its (pid, tid, pixel-column, group). Used both by fold_density for
// sub-threshold events and to demote a dense window's overflow individuals.
inline void add_to_density(const EventScalars& s, double dur, double threshold,
                           double begin, DensityMap& dens, dstd::String group) {
    std::int64_t col = static_cast<std::int64_t>((s.ts - begin) / threshold);
    DensityKey k{s.pid, s.tid, col, std::move(group)};
    auto it = dens.find(k);
    if (it == dens.end()) it = dens.emplace(std::move(k), DensityAgg{}).first;
    auto& a = it->second;
    a.count += 1;
    a.total += dur;
    if (dur > a.max_dur) {
        a.max_dur = dur;
        a.name.assign(s.name);
    }
}

enum class DensityFold : std::uint8_t { Folded, Individual, Broken };

// Fold a sub-threshold event into the density map. Individual (the caller
// keeps it as an individual event) when it has no duration or is at/above
// `threshold`. Broken, with nothing added, when a read hit a syntax error.
inline DensityFold fold_density(json::Value& root, double threshold,
                                double begin, DensityMap& dens,
                                double* out_dur = nullptr,
                                dstd::StringView group_col = {}) {
    EventScalars s;
    if (!parse_event_scalars(root, s))
        return json::detail::ValueAccess::broken(root)
                   ? DensityFold::Broken
                   : DensityFold::Individual;
    if (!s.has_dur) return DensityFold::Individual;
    if (out_dur) *out_dur = s.dur;
    if (threshold <= 0 || s.dur >= threshold) return DensityFold::Individual;

    dstd::String group;
    if (!group_col.empty()) {
        group = extract_group_value(root, group_col);
        if (json::detail::ValueAccess::broken(root)) return DensityFold::Broken;
    }
    add_to_density(s, s.dur, threshold, begin, dens, std::move(group));
    return DensityFold::Folded;
}

// Fold one individual event, already parsed, into the density map as if it
// were sub-threshold.
inline void fold_individual(json::Value& root, double dur, double threshold,
                            double begin, DensityMap& dens,
                            dstd::StringView group_col) {
    // An empty view has no columns to fold into.
    if (!(threshold > 0)) return;
    EventScalars s;
    if (!parse_event_scalars(root, s)) return;
    dstd::String group;
    if (!group_col.empty()) {
        group = extract_group_value(root, group_col);
        if (json::detail::ValueAccess::broken(root)) return;
    }
    add_to_density(s, dur, threshold, begin, dens, std::move(group));
}

// Demote a set of individual events (indices into `big`, already kept whole
// because dur >= threshold) into density blocks. Lets a dense window cap its
// individual-event count without dropping any activity from the view.
inline void fold_overflow_events(dstd::Span<const dstd::String> big,
                                 dstd::Span<const double> big_dur,
                                 dstd::Span<const std::uint32_t> overflow,
                                 double threshold, double begin,
                                 DensityMap& dens, dstd::StringView group_col) {
    json::Document document;
    for (std::uint32_t i : overflow) {
        auto parsed = document.parse(big[i]);
        if (!parsed) continue;
        fold_individual(*parsed, big_dur[i], threshold, begin, dens, group_col);
    }
}

// Thin out FH/HH hash-declaration records: keep every one an event in this
// response refers to, plus a small carry of the rest so the client keeps
// building its hash map. A trace with millions of files emits these constantly
// and in a dense window they outweigh the drawable events several times over.
static constexpr std::size_t MAX_UNREFERENCED_HASH_RECORDS = 500;

inline void drop_unreferenced_hash_records(dstd::Vector<dstd::String>& big) {
    thread_local dftracer::utils::json::RecordParser parser;
    thread_local dstd::String buf;
    dstd::HashSet<dstd::String> referenced;
    dstd::Vector<bool> is_decl(big.size(), false);

    for (std::size_t i = 0; i < big.size(); ++i) {
        buf.assign(big[i]);
        auto res = parse_string(parser, buf);
        if (res.error()) res = json::parse_refused(parser, big[i]);
        if (res.error()) continue;
        auto root = res.value_unsafe();
        if (!root.is_object()) continue;
        auto nr = root["name"];
        dstd::StringView name;
        if (!nr.error() && nr.is_string())
            name = nr.get_string().value_unsafe();
        auto args = root["args"];
        if (args.error() || !args.is_object()) continue;
        if (name == "FH" || name == "HH") {
            is_decl[i] = true;
            continue;
        }
        for (const char* key : {"fhash", "hhash"}) {
            auto v = args[key];
            if (!v.error() && v.is_string())
                referenced.emplace(v.get_string().value_unsafe());
        }
    }

    std::size_t out = 0;
    std::size_t carried = 0;
    for (std::size_t i = 0; i < big.size(); ++i) {
        if (is_decl[i]) {
            buf.assign(big[i]);
            auto res = parse_string(parser, buf);
            if (res.error()) res = json::parse_refused(parser, big[i]);
            bool keep = false;
            if (!res.error()) {
                auto v = res.value_unsafe()["args"]["value"];
                if (!v.error() && v.is_string())
                    keep = referenced.count(dstd::String(
                               v.get_string().value_unsafe())) != 0;
            }
            if (!keep) {
                if (carried >= MAX_UNREFERENCED_HASH_RECORDS) continue;
                ++carried;
            }
        }
        if (out != i) big[out] = std::move(big[i]);
        ++out;
    }
    big.resize(out);
}

// Read just the ts and dur of an event. Returns false for metadata/instant
// events that lack either field, and for a record whose read failed.
inline bool parse_ts_dur(json::Value& event, double& ts, double& dur) {
    EventScalars s;
    if (!parse_event_scalars(event, s) || !s.has_ts || !s.has_dur) return false;
    ts = s.ts;
    dur = s.dur;
    return true;
}

// Parse pid, tid, ts, dur of an event. Returns false for metadata/instant
// events that lack ts or dur.
inline bool parse_lane_ts_dur(dstd::StringView event, std::int64_t& pid,
                              std::int64_t& tid, double& ts, double& dur) {
    EventScalars s;
    if (!parse_event_scalars(event, s) || !s.has_ts || !s.has_dur) return false;
    ts = s.ts;
    dur = s.dur;
    pid = s.pid;
    tid = s.tid;
    return true;
}

// Containment depth per event/block, stable across zoom because an event's
// ancestors are always longer and so survive any threshold that kept it. A
// block is nested only under big events that fully cover its bucket interval
// [ts, ts+threshold]; a bucket-sized sibling that merely overlaps it is not an
// ancestor, so folded events stay on their sibling's row.
inline dstd::Vector<std::uint32_t> assign_view_depths(
    dstd::Span<const dstd::String> big, DensityMap& dens, double begin,
    double threshold) {
    dstd::Vector<std::uint32_t> depth(big.size(), 0);

    struct Item {
        double ts;          // interval start (big) or bucket left edge (block)
        double end;         // big end, or bucket right edge for a block query
        int big_idx;        // index into `big`, or -1 for a density query
        DensityAgg* block;  // set for a density query, null for a big event
        bool est = false;   // extrapolated aggregate event: peek, do not occupy
    };
    dstd::HashMap<PidTid, dstd::Vector<Item>, PidTidHash> lanes;

    for (std::size_t i = 0; i < big.size(); ++i) {
        std::int64_t pid = 0, tid = 0;
        double ts = 0, dur = 0;
        if (!parse_lane_ts_dur(big[i], pid, tid, ts, dur)) continue;
        double end = ts + (dur > 0 ? dur : 0);
        bool est = big[i].find("\"est\":true") != dstd::String::npos;
        lanes[PidTid{pid, tid}].push_back(
            Item{ts, end, static_cast<int>(i), nullptr, est});
    }
    if (threshold > 0) {
        for (auto& kv : dens) {
            double lo = begin + static_cast<double>(kv.first.col) * threshold;
            lanes[PidTid{kv.first.pid, kv.first.tid}].push_back(
                Item{lo, lo + threshold, -1, &kv.second});
        }
    }

    for (auto& kv : lanes) {
        auto& items = kv.second;
        // Opens sort before queries at equal ts so a block sitting exactly at a
        // parent's start counts that parent as an ancestor.
        std::sort(items.begin(), items.end(), [](const Item& a, const Item& b) {
            if (a.ts != b.ts) return a.ts < b.ts;
            return (a.block == nullptr) && (b.block != nullptr);
        });
        // Greedy lowest-free-row packing: staggered overlapping spans reuse
        // rows (real concurrency) instead of one row each, while nested events
        // still cascade.
        dstd::Vector<double> row_end;  // end time occupying each row
        for (auto& it : items) {
            if (it.block || it.est) {
                // Peek at the lowest row free at this time without occupying
                // it: aggregated/density marks sit right under the active call
                // stack and never add rows of their own.
                std::size_t r = 0;
                while (r < row_end.size() && row_end[r] > it.end) ++r;
                if (it.block)
                    it.block->depth = static_cast<std::uint32_t>(r);
                else
                    depth[static_cast<std::size_t>(it.big_idx)] =
                        static_cast<std::uint32_t>(r);
            } else {
                std::size_t r = 0;
                while (r < row_end.size() && row_end[r] > it.ts) ++r;
                if (r == row_end.size())
                    row_end.push_back(it.end);
                else
                    row_end[r] = it.end;
                depth[static_cast<std::size_t>(it.big_idx)] =
                    static_cast<std::uint32_t>(r);
            }
        }
    }
    return depth;
}

// Give each ph=2 counter series its own row, stacked above the events already
// occupying its (pid, tid) lane. assign_view_depths cannot: it treats density
// blocks as non-row-reserving (one per pid/tid/col), but a lane can hold many
// counter series at the same column, and a counter can share a real thread
// lane. Stable row order by series name so rows do not swap between
// requests/zooms.
inline void assign_counter_depths(dstd::Span<const dstd::String> big,
                                  dstd::Span<const std::uint32_t> big_depth,
                                  DensityMap& dens) {
    auto lane_of = [](std::int64_t pid, std::int64_t tid) {
        return (pid << 20) ^ tid;
    };
    dstd::HashMap<std::int64_t, std::uint32_t> lane_max;
    auto bump = [&](std::int64_t lane, std::uint32_t depth) {
        auto& m = lane_max[lane];
        if (depth + 1 > m) m = depth + 1;
    };
    for (std::size_t i = 0; i < big.size(); ++i) {
        std::int64_t pid = 0, tid = 0;
        double ts = 0, dur = 0;
        if (!parse_lane_ts_dur(big[i], pid, tid, ts, dur)) continue;
        bump(lane_of(pid, tid), i < big_depth.size() ? big_depth[i] : 0);
    }
    for (const auto& [k, a] : dens)
        if (!a.counter) bump(lane_of(k.pid, k.tid), a.depth);

    dstd::Map<std::int64_t, dstd::Map<dstd::String, std::uint32_t>> rows;
    for (const auto& [k, a] : dens)
        if (a.counter) rows[lane_of(k.pid, k.tid)][k.group];
    for (auto& [lane, groups] : rows) {
        auto it = lane_max.find(lane);
        std::uint32_t d = it == lane_max.end() ? 0 : it->second;
        for (auto& [g, depth] : groups) depth = d++;
    }
    for (auto& [k, a] : dens)
        if (a.counter) a.depth = rows[lane_of(k.pid, k.tid)][k.group];
}

// --- Counters (bandwidth / IOPS over time) ---
// Per-bucket read/write bytes and I/O op counts, aggregated from POSIX/STDIO/IO
// events (bytes come from args.ret).
struct CounterAcc {
    dstd::Vector<double> read_bytes;
    dstd::Vector<double> write_bytes;
    dstd::Vector<double> ops;
    void init(std::size_t n) {
        read_bytes.assign(n, 0.0);
        write_bytes.assign(n, 0.0);
        ops.assign(n, 0.0);
    }
    void merge_from(const CounterAcc& o) {
        for (std::size_t i = 0; i < ops.size(); ++i) {
            read_bytes[i] += o.read_bytes[i];
            write_bytes[i] += o.write_bytes[i];
            ops[i] += o.ops[i];
        }
    }
};

inline void fold_counter(dstd::StringView event, double begin, double bucket_us,
                         std::size_t buckets, CounterAcc& acc) {
    thread_local dftracer::utils::json::RecordParser parser;
    thread_local dstd::String buf;
    buf.assign(event);
    auto res = parse_string(parser, buf);
    if (res.error()) res = json::parse_refused(parser, event);
    if (res.error()) return;
    auto root = res.value_unsafe();

    EventScalars s;
    if (!parse_event_scalars(root, s) || !s.has_ts) return;
    if (s.cat != "POSIX" && s.cat != "STDIO" && s.cat != "IO") return;

    long col = static_cast<long>((s.ts - begin) / bucket_us);
    if (col < 0 || col >= static_cast<long>(buckets)) return;

    acc.ops[col] += 1.0;

    double bytes = 0;
    auto args = root["args"];
    if (!args.error() && args.is_object()) {
        auto ret = args["ret"];
        if (!ret.error()) bytes = json_number(ret.value_unsafe());
    }
    if (bytes <= 0) return;
    if (s.name.find("write") != dstd::StringView::npos)
        acc.write_bytes[col] += bytes;
    else if (s.name.find("read") != dstd::StringView::npos)
        acc.read_bytes[col] += bytes;
}

// --- Real ph=2 counters as aggregated density blocks ----------------------
// A counter event carries one or more numeric args; each (name, arg-key) is a
// series. Aggregation is aggregation of normal events, so a counter folds into
// the SAME density map: one block per (series, pid, tid, column) spanning the
// bucket. The series identity lives in the density key's `group` so distinct
// counters at the same pid/tid/column stay separate blocks (and lane/stack like
// normal events). value_sum/count gives the mean reading for hover.

// Add one counter sample of `value` for `series` (a "name.arg" identity) at
// (pid, tid, col) into the density map.
inline void add_counter_bucket(DensityMap& dens, std::int64_t pid,
                               std::int64_t tid, std::int64_t col,
                               dstd::StringView series, double value_sum,
                               std::uint32_t count) {
    if (count == 0) return;
    DensityKey k{pid, tid, col, dstd::String(series)};
    auto it = dens.find(k);
    if (it == dens.end()) it = dens.emplace(std::move(k), DensityAgg{}).first;
    auto& a = it->second;
    a.count += count;
    a.value_sum += value_sum;
    a.counter = true;
    if (a.name.empty()) a.name.assign(series);
}

// Fold one ph=2 event into the density map at its column, one block per
// numeric arg. Reads the event the partition already holds. Adds nothing when
// a read hit a syntax error.
inline void fold_counter_density(json::Value& root, double begin,
                                 double threshold, std::size_t ncols,
                                 DensityMap& dens) {
    if (threshold <= 0 || ncols == 0) return;
    EventScalars s;
    if (!parse_event_scalars(root, s) || !s.has_ts) return;
    long col = static_cast<long>((s.ts - begin) / threshold);
    if (col < 0 || col >= static_cast<long>(ncols)) return;

    auto args = root.find("args");
    if (!args || args->type() != json::Value::Type::Object) return;
    dstd::Vector<dstd::Pair<dstd::String, double>> samples;
    args->for_each_member([&](dstd::StringView key, json::Value v) {
        double val = 0;
        switch (v.type()) {
            case json::Value::Type::Int:
            case json::Value::Type::Double:
                val = value_number(v);
                break;
            default:
                return;  // non-numeric arg: not a counter sample
        }
        // Mirror the aggregator's track_default_args arg selection so we match
        // it exactly: skip metadata (hhash/fhash/dur/ret/offset/dftu_cnt) and
        // the pre-aggregated *_sum/_min/_max fields an already-aggregated trace
        // carries. Keeps junk lanes (dftu_cnt, ts, ...) out.
        if (trace::index::schemas::dft::agg::is_reserved_arg(key) ||
            trace::index::schemas::dft::agg::is_preagg_suffix(key))
            return;
        dstd::String series(s.name);
        series.push_back('.');
        series.append(key);
        samples.emplace_back(std::move(series), val);
    });
    if (json::detail::ValueAccess::broken(root)) return;
    for (const auto& [series, val] : samples)
        add_counter_bucket(dens, s.pid, s.tid, col, series, val, 1);
}

// A ph=3 SELECTIVE-aggregation record kept whole (so selection keeps every
// arg), plus the fields needed to place it: lane and name for a stable row, ts
// for window inference.
struct AggRec {
    dstd::String raw;
    double ts;  // window start, native time units
    std::int64_t pid;
    std::int64_t tid;
    dstd::String name;
    dstd::String cat;
    std::uint32_t count;  // dftu_cnt
    double total;         // dur_sum, native units
    std::uint64_t key;    // hash of raw, the sample order
};

/// The most ph=3 records one density request keeps. It is also the synthetic
/// event budget, so a larger sample would not show more.
inline constexpr std::size_t AGG_SAMPLE_SIZE = 40000;

/// The `cap` records of a scan that rank first by `Order::before`.
/// All scan workers share one, so memory does not grow with the record count
/// or the thread count, and the kept set does not depend on how the scan was
/// split. A worker offers records in batches. Thread safe.
///
/// `Order` gives the default `CAP`, `before(a, b)` (a ranks ahead of b), the
/// cutoff `OPEN` that admits every rank, the rank `Bar`
/// of a record, `bar(rec)` and `may_enter(rank, bar)`, which is true when a
/// record of that rank may rank ahead of the last kept one.
template <class Rec, class Order>
class SharedTopK {
   public:
    using Bar = typename Order::Bar;

    explicit SharedTopK(std::size_t cap = Order::CAP)
        : cap_(cap > 0 ? cap : 1) {}

    /// False when a record of rank @p rank cannot enter the full set. Needs
    /// no lock.
    bool admits(Bar rank) const {
        // Acquire pairs with the release in add_all, so a full set is seen
        // with its cutoff. A later cutoff is only tighter, so a stale one
        // just sends the record through the lock.
        return !full_.load(std::memory_order_acquire) ||
               Order::may_enter(rank, bar_.load(std::memory_order_relaxed));
    }

    /// Offer @p batch under one lock and leave it empty. The records that do
    /// not stay go to @p dropped when it is given.
    void add_all(dstd::Vector<Rec>& batch,
                 dstd::Vector<Rec>* dropped = nullptr) {
        std::lock_guard<std::mutex> lock(mu_);
        for (Rec& r : batch) {
            if (recs_.size() >= cap_ && !Order::before(r, recs_.front())) {
                if (dropped) dropped->push_back(std::move(r));
                continue;
            }
            recs_.push_back(std::move(r));
            std::push_heap(recs_.begin(), recs_.end(), Order::before);
            if (recs_.size() > cap_) {
                std::pop_heap(recs_.begin(), recs_.end(), Order::before);
                if (dropped) dropped->push_back(std::move(recs_.back()));
                recs_.pop_back();
            }
        }
        batch.clear();
        if (recs_.size() >= cap_ && !recs_.empty()) {
            bar_.store(Order::bar(recs_.front()), std::memory_order_relaxed);
            full_.store(true, std::memory_order_release);
        }
    }

    /// The kept records in no set order. Leaves the set empty.
    dstd::Vector<Rec> take() {
        std::lock_guard<std::mutex> lock(mu_);
        full_.store(false, std::memory_order_relaxed);
        bar_.store(Order::OPEN, std::memory_order_relaxed);
        return std::exchange(recs_, {});
    }

   private:
    std::size_t cap_;
    std::mutex mu_;
    dstd::Vector<Rec> recs_;  // heap, last-ranked record at the front
    std::atomic<Bar> bar_{Order::OPEN};
    std::atomic<bool> full_{false};
};

/// Keeps the AGG_SAMPLE_SIZE ph=3 records with the smallest (hash, line) of
/// their raw line. Once the sample is full a key must beat the cutoff, so a
/// record tied with it skips the lock; only a 64-bit hash collision can see
/// that.
struct AggOrder {
    using Bar = std::uint64_t;
    static constexpr Bar OPEN = std::numeric_limits<Bar>::max();
    static constexpr std::size_t CAP = AGG_SAMPLE_SIZE;
    static bool before(const AggRec& a, const AggRec& b) {
        return a.key != b.key ? a.key < b.key : a.raw < b.raw;
    }
    static Bar bar(const AggRec& r) { return r.key; }
    static bool may_enter(Bar key, Bar bar) { return key < bar; }
};

/// The ph=3 records of a density scan.
using AggSampler = SharedTopK<AggRec, AggOrder>;

/// The most individual events a density response keeps whole. The rest fold
/// into density blocks.
inline constexpr std::size_t MAX_DENSITY_EVENTS = 30000;

/// An event at least one pixel wide, kept whole while it ranks among the
/// longest.
struct BigRec {
    dstd::String raw;
    double dur;
    std::uint64_t key;  // hash of raw, breaks duration ties
};

/// Keeps the longest events, ties by (hash, line).
struct BigOrder {
    using Bar = double;
    static constexpr Bar OPEN = -std::numeric_limits<Bar>::infinity();
    static constexpr std::size_t CAP = MAX_DENSITY_EVENTS;
    static bool before(const BigRec& a, const BigRec& b) {
        if (a.dur != b.dur) return a.dur > b.dur;
        return a.key != b.key ? a.key < b.key : a.raw < b.raw;
    }
    static Bar bar(const BigRec& r) { return r.dur; }
    static bool may_enter(Bar dur, Bar bar) { return dur >= bar; }
};

/// The individual events of a density scan.
using BigSampler = SharedTopK<BigRec, BigOrder>;

/// Fold @p dropped individual events into @p dens and leave it empty.
inline void fold_dropped_events(dstd::Vector<BigRec>& dropped, double threshold,
                                double begin, DensityMap& dens,
                                dstd::StringView group_col) {
    json::Document document;
    for (const BigRec& r : dropped) {
        auto parsed = document.parse(r.raw);
        if (!parsed) continue;
        fold_individual(*parsed, r.dur, threshold, begin, dens, group_col);
    }
    dropped.clear();
}

/// The distinct ph=3 window starts of a scan worker: the AGG_SAMPLE_SIZE with
/// the smallest hash of their value. Repeated records cannot crowd it, and
/// the merge of two is the sample of their union, so the window inferred from
/// it does not depend on how the scan was split. Up to AGG_SAMPLE_SIZE
/// windows it holds them all.
struct AggTimes {
    dstd::Map<std::uint64_t, double> by_hash;
    /// True once a window start was left out, so the smallest gap may be a
    /// multiple of the window.
    bool partial = false;

    void note(double ts) {
        const std::uint64_t key = dstd::hash::xxh3_64(&ts, sizeof ts);
        if (by_hash.size() == AGG_SAMPLE_SIZE &&
            key >= std::prev(by_hash.end())->first) {
            partial = partial || by_hash.find(key) == by_hash.end();
            return;
        }
        by_hash.try_emplace(key, ts);
        if (by_hash.size() > AGG_SAMPLE_SIZE) {
            by_hash.erase(std::prev(by_hash.end()));
            partial = true;
        }
    }

    void merge_from(const AggTimes& o) {
        partial = partial || o.partial;
        for (const auto& [key, ts] : o.by_hash) note(ts);
    }

    dstd::Vector<double> values() const {
        dstd::Vector<double> out;
        out.reserve(by_hash.size());
        for (const auto& kv : by_hash) out.push_back(kv.second);
        return out;
    }
};

/// Records a scan worker holds before it offers them to the shared sample
/// under one lock.
inline constexpr std::size_t AGG_FLUSH_SIZE = 256;

/// One scan worker's ph=3 state: its window starts and the records it has
/// not offered to the sample yet.
struct AggPart {
    AggTimes times;
    dstd::Vector<AggRec> pending;

    void merge_from(AggPart& o) {
        times.merge_from(o.times);
        for (AggRec& r : o.pending) pending.push_back(std::move(r));
        o.pending.clear();
    }
};

/// The aggregation window of each process, in native units. A process that
/// declares no window takes `fallback`.
struct AggWindows {
    double fallback = 0;
    dstd::Map<std::int64_t, double> by_pid;

    double of(std::int64_t pid) const {
        const auto it = by_pid.find(pid);
        return it != by_pid.end() ? it->second : fallback;
    }

    double widest() const {
        double w = fallback;
        for (const auto& kv : by_pid) w = std::max(w, kv.second);
        return w;
    }
};

/// The windows of @p summary in @p index's native unit, with @p fallback
/// (native) for a process that declares none. No summary gives only the
/// fallback.
inline AggWindows agg_windows_of(const TraceIndex& index,
                                 const VizSummary* summary, double fallback) {
    AggWindows windows;
    windows.fallback = fallback;
    if (fallback <= 0 || summary == nullptr) return windows;
    for (const auto& [pid, us] : summary->agg_interval_by_pid) {
        const double native = us_to_native_value(index, us);
        if (native > 0 && std::isfinite(native))
            windows.by_pid.insert_or_assign(pid, native);
    }
    return windows;
}

/// Lays the windows that the `end` records of the ?file= file declare over
/// @p windows, so a pid that two files declare with two windows takes the
/// window of the file in view. Does nothing without ?file= or a fallback
/// window. The index's result cache keeps the windows of each file.
coro::CoroTask<dstd::Result<void>> apply_file_agg_windows(
    const HttpRequest& req, const QueryParams& params, TraceIndex& index,
    AggWindows& windows);

/// The indices [@p i_lo, @p i_hi] of the synthetic events of an aggregate at
/// @p ts with @p count events over @p interval that fall in [@p begin,
/// @p end]. False when none does.
inline bool agg_visible(double ts, std::uint32_t count, double interval,
                        double begin, double end, std::int64_t& i_lo,
                        std::int64_t& i_hi) {
    if (count == 0 || !(interval > 0) || !std::isfinite(interval) ||
        !std::isfinite(ts) || !(begin <= end))
        return false;
    const double spacing = interval / static_cast<double>(count);
    if (!(spacing > 0)) return false;
    // Clamp as doubles; begin and end come from the request, and a cast of a
    // value past the int64 range is undefined.
    const double last = static_cast<double>(count) - 1;
    const double lo = std::max(0.0, std::ceil((begin - ts) / spacing));
    const double hi = std::min(last, std::floor((end - ts) / spacing));
    if (!(lo <= hi)) return false;
    i_lo = static_cast<std::int64_t>(lo);
    i_hi = static_cast<std::int64_t>(hi);
    return true;
}

/// Note a ph=3 record in @p part and offer it to @p out when its ts is in
/// [@p lo, @p hi] and, with @p windows, one of its synthetic events over its
/// process's window is in [@p draw_begin, @p draw_end]. The caller offers what
/// is left in part.pending at the end. True when the record went to
/// part.pending.
inline bool collect_aggregated(
    json::Value& root, dstd::StringView raw, AggSampler& out, AggPart& part,
    double lo = -std::numeric_limits<double>::infinity(),
    double hi = std::numeric_limits<double>::infinity(),
    const AggWindows* windows = nullptr, double draw_begin = 0,
    double draw_end = 0) {
    EventScalars s;
    if (!parse_event_scalars(root, s) || !s.has_ts || s.ts < lo || s.ts > hi ||
        json::detail::ValueAccess::broken(root))
        return false;
    part.times.note(s.ts);
    // Skip a record the sample cannot keep before its args or any copy.
    const std::uint64_t hash = dstd::hash::xxh3_64(raw.data(), raw.size());
    if (!out.admits(hash)) return false;

    std::uint32_t count = 1;
    double total = 0;
    auto args = root.find("args");
    if (args && args->type() == json::Value::Type::Object) {
        bool has_cnt = false, has_dur_sum = false, has_dur = false;
        double cnt = 0, dur_sum = 0, dur = 0;
        args->for_each_member([&](dstd::StringView key, json::Value v) {
            if (key == "dftu_cnt") {
                if (has_cnt) return;
                cnt = value_number(v);
                has_cnt = true;
            } else if (key == "dur_sum") {
                if (has_dur_sum) return;
                dur_sum = value_number(v);
                has_dur_sum = true;
            } else if (key == "dur") {
                if (has_dur) return;
                dur = value_number(v);
                has_dur = true;
            }
        });
        if (has_cnt)
            count = !(cnt > 0) || !std::isfinite(cnt) ? 1
                    : cnt >= static_cast<double>(
                                 std::numeric_limits<std::uint32_t>::max())
                        ? std::numeric_limits<std::uint32_t>::max()
                        : static_cast<std::uint32_t>(cnt);
        if (has_dur_sum)
            total = dur_sum;
        else if (has_dur)
            total = dur;
    }
    if (json::detail::ValueAccess::broken(root)) return false;
    // A record that draws nothing in the view must not take a sample slot.
    std::int64_t first = 0, last = 0;
    if (windows != nullptr && !agg_visible(s.ts, count, windows->of(s.pid),
                                           draw_begin, draw_end, first, last))
        return false;
    part.pending.push_back(AggRec{dstd::String(raw), s.ts, s.pid, s.tid,
                                  dstd::String(s.name), dstd::String(s.cat),
                                  count, total, hash});
    if (part.pending.size() >= AGG_FLUSH_SIZE) out.add_all(part.pending);
    return true;
}

// Split an aggregate into uniformly-spaced synthetic events that fall inside
// [begin, end], emitting each as a complete (ph=1) event so it nests by
// containment like a real event. Positions are estimated (marked "est":true),
// not real timings. Bounded by `cap` per aggregate: denser aggregates subsample
// so a 5s window of millions never floods the response.
inline void extrapolate_aggregate(const AggRec& r, double interval,
                                  double begin, double end, std::size_t cap,
                                  dstd::Vector<dstd::String>& big,
                                  dstd::Vector<double>& big_dur) {
    std::int64_t i_lo = 0, i_hi = 0;
    if (!agg_visible(r.ts, r.count, interval, begin, end, i_lo, i_hi)) return;
    const double spacing = interval / static_cast<double>(r.count);
    double ev_dur = r.total / static_cast<double>(r.count);

    std::int64_t visible = i_hi - i_lo + 1;
    std::int64_t step = 1;
    if (cap > 0 && visible > static_cast<std::int64_t>(cap))
        step = (visible + static_cast<std::int64_t>(cap) - 1) /
               static_cast<std::int64_t>(cap);

    // Each synthetic event is the aggregate's own record with ts moved to the
    // estimated position and a mean dur added, so selection keeps every arg
    // (dftu_cnt, dur_sum, tag_min, ...). The record's ts is its window start;
    // we rewrite that one occurrence.
    const dstd::String ts_key =
        dstd::fmt<"\"ts\":{}">(static_cast<long long>(r.ts));
    const bool has_dur = std::isfinite(ev_dur);
    const dstd::String tail =
        has_dur ? dstd::fmt<",\"dur\":{:f},\"est\":true}">(ev_dur)
                : dstd::String(",\"est\":true}");
    for (std::int64_t i = i_lo; i <= i_hi; i += step) {
        double ts_i = r.ts + static_cast<double>(i) * spacing;
        dstd::String e = r.raw;
        auto pos = e.find(ts_key);
        if (pos != dstd::String::npos)
            e.replace(pos, ts_key.size(),
                      dstd::fmt<"\"ts\":{}">(static_cast<long long>(ts_i)));
        if (e.empty() || e.back() != '}') continue;
        e.pop_back();
        e += tail;
        big.push_back(std::move(e));
        big_dur.push_back(has_dur ? ev_dur : 0.0);
    }
}

// Smallest positive gap between distinct aggregate (ph=3) timestamps. Records
// are emitted on trace_interval_ms boundaries, so this recovers that window.
// Returns 0 when fewer than two distinct timestamps are present.
inline double infer_agg_interval(dstd::Vector<double> ts) {
    if (ts.size() < 2) return 0;
    std::sort(ts.begin(), ts.end());
    double best = 0;
    for (std::size_t i = 1; i < ts.size(); ++i) {
        double d = ts[i] - ts[i - 1];
        if (d > 0 && (best == 0 || d < best)) best = d;
    }
    return best;
}

/// The aggregation window from the window starts of @p times, else @p cfg.
/// When @p times left starts out, its smallest gap may span several windows,
/// so a declared @p cfg that is clearly smaller wins.
inline double choose_agg_interval(const AggTimes& times, double cfg) {
    if (!std::isfinite(cfg)) cfg = 0;
    const double inferred = infer_agg_interval(times.values());
    if (inferred <= 0) return cfg;
    if (times.partial && cfg > 0 && inferred > 1.5 * cfg) return cfg;
    return inferred;
}

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_DENSITY_H
