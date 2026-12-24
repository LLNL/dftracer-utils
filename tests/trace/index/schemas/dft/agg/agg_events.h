// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_SCHEMAS_DFT_AGG_AGG_EVENTS_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_SCHEMAS_DFT_AGG_AGG_EVENTS_H

// Generated events, the accessor the aggregation reads them through and the
// per-event truth the aggregation tests compare their results to.

#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_metrics.h>
#include <doctest/doctest.h>
#include <mmix_lcg.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>

namespace agg_events {

struct Ev {
    bool counter = false;
    bool aggregated = false;
    dftracer::utils::dstd::String cat;
    dftracer::utils::dstd::String name;
    std::uint64_t pid = 0;
    std::uint64_t tid = 0;
    std::uint64_t ts = 0;
    std::uint64_t dur = 0;
    bool has_dur = true;
    dftracer::utils::dstd::String fhash;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Pair<
        dftracer::utils::dstd::String, std::uint64_t>>
        args;
};

class Acc {
   public:
    explicit Acc(const Ev& e) : e_(e) {}

    bool has_phase() const { return true; }
    bool is_metadata() const { return false; }
    bool is_counter() const { return e_.counter; }
    bool is_aggregated() const { return e_.aggregated; }
    bool is_profile() const { return e_.counter && e_.cat != "sys"; }
    bool is_system() const { return e_.counter && e_.cat == "sys"; }
    dftracer::utils::dstd::StringView name() const { return e_.name; }
    dftracer::utils::dstd::StringView cat() const { return e_.cat; }
    std::uint64_t pid() const { return e_.pid; }
    std::uint64_t tid() const { return e_.tid; }
    std::uint64_t ts() const { return e_.ts; }
    std::uint64_t dur() const { return e_.dur; }
    bool has_dur() const { return e_.has_dur; }

    bool arg_is_number(dftracer::utils::dstd::StringView k) const {
        return k != "fhash" && find(k) != nullptr;
    }
    dftracer::utils::dstd::StringView arg_string(
        dftracer::utils::dstd::StringView k) const {
        return k == "fhash" ? dftracer::utils::dstd::StringView(e_.fhash)
                            : dftracer::utils::dstd::StringView{};
    }
    void append_arg(dftracer::utils::dstd::StringView k,
                    dftracer::utils::dstd::String& out) const {
        if (const auto* v = k == "fhash" ? nullptr : find(k))
            out.append(dftracer::utils::dstd::to_string(*v));
        else
            out.append(arg_string(k));
    }
    void metric_args(
        dftracer::utils::trace::index::schemas::dft::agg::MetricArgs& m) const {
        for (const auto& [name, v] : e_.args) {
            for (std::size_t i = 0; i < dftracer::utils::trace::index::schemas::
                                            dft::agg::METRIC_ARG_COUNT;
                 ++i)
                if (name == dftracer::utils::trace::index::schemas::dft::agg::
                                METRIC_ARG_NAMES[i]) {
                    m.add(static_cast<dftracer::utils::trace::index::schemas::
                                          dft::agg::MetricArg>(i),
                          v);
                    break;
                }
        }
    }

   private:
    const std::uint64_t* find(dftracer::utils::dstd::StringView k) const {
        for (const auto& [name, v] : e_.args)
            if (name == k) return &v;
        return nullptr;
    }
    const Ev& e_;
};

inline std::uint64_t next(std::uint64_t& s) {
    s = mmix_lcg_step(s);
    return s >> 17;
}

// The cat and name of event `i`: every 75th is "rare", else `pick` (0..9)
// chooses among the POSIX, STDIO and app kinds.
inline void set_kind(Ev& e, std::size_t i, std::uint64_t pick) {
    struct Kind {
        std::uint64_t below;
        const char* cat;
        const char* name;
    };
    static const Kind KINDS[] = {
        {3, "POSIX", "read"},  {5, "POSIX", "write"},  {6, "POSIX", "open"},
        {7, "STDIO", "fread"}, {8, "STDIO", "fwrite"}, {10, "app", "compute"}};
    if (i % 75 == 0) {
        e.cat = "app";
        e.name = "rare";
        return;
    }
    for (const auto& kind : KINDS)
        if (pick < kind.below) {
            e.cat = kind.cat;
            e.name = kind.name;
            return;
        }
}

// Whether `e` is named like a transfer, and the file hash `r` picks.
inline bool has_transfer_name(const Ev& e) {
    return e.name == "read" || e.name == "write" || e.name == "fread" ||
           e.name == "fwrite";
}

inline const char* file_hash_for(std::uint64_t r) {
    static const char* const FILE_HASHES[] = {
        "1a2b3c4d", "deadbeef", "0badf00d", "cafe1234",
        "feed5678", "abcdef01", "13572468"};
    return FILE_HASHES[r % 7];
}

// Gives `e` its args by its name. Every 17th POSIX transfer becomes a
// pre-aggregated counter, whose dur is zeroed when `zero_counter_dur`.
inline void add_event_args(Ev& e, std::uint64_t& s, std::size_t i,
                           bool transfer, bool zero_counter_dur) {
    if (transfer && e.cat == "POSIX" && i % 17 == 0) {
        e.counter = true;
        if (zero_counter_dur) e.dur = 0;
        const std::uint64_t cnt = 1 + next(s) % 20;
        const std::uint64_t d = 50 + next(s) % 500;
        e.args = {{"dftu_cnt", cnt},         {"dur_sum", d * cnt},
                  {"dur_min", d / 2},        {"dur_max", d * 2},
                  {"ret_sum", 4096 * cnt},   {"ret_min", 512},
                  {"ret_max", 65536},        {"offset_sum", 8192 * cnt},
                  {"offset_min", 0},         {"offset_max", 1 << 20},
                  {"flops_sum", 1000 * cnt}, {"flops_min", 10},
                  {"flops_max", 5000}};
        return;
    }
    if (transfer) {
        e.args.emplace_back("ret", 1 + next(s) % (1 << 20));
        e.args.emplace_back("offset", next(s) % (1 << 20));
        if (next(s) % 3 != 0) e.args.emplace_back("level", next(s) % 4);
    } else if (e.name == "open") {
        e.args.emplace_back("ret", 3 + next(s) % 100);
    } else {
        e.args.emplace_back("iter", static_cast<std::uint64_t>(i));
    }
    if (next(s) % 2 == 0) e.args.emplace_back("flops", next(s) % 100000);
}

inline dftracer::utils::dstd::String lower(dftracer::utils::dstd::String s) {
    for (char& c : s) c = dftracer::utils::dstd::to_ascii_lower(c);
    return s;
}

inline bool is_transfer(const Ev& e) {
    const dftracer::utils::dstd::String c = lower(e.cat);
    return (c == "posix" || c == "stdio") &&
           (e.name == "read" || e.name == "write" || e.name == "fread" ||
            e.name == "fwrite");
}

// Adds the extent of `e` to its pid's span and, for a plain event, its values.
template <class Truth>
void add_extent_and_values(Truth& t, const Ev& e, std::uint64_t interval_us) {
    const std::uint64_t end = e.ts + (e.counter ? interval_us : e.dur);
    auto [it, fresh] = t.spans.try_emplace(e.pid, e.ts, end);
    if (!fresh) {
        it->second.first = std::min(it->second.first, e.ts);
        it->second.second = std::max(it->second.second, end);
    }
    if (e.counter) return;
    t.dur.push_back(static_cast<double>(e.dur));
    for (const auto& [k, v] : e.args) {
        if (k == "ret" && is_transfer(e))
            t.size.push_back(static_cast<double>(v));
        if (k == "offset") t.off.push_back(static_cast<double>(v));
    }
}

template <class Got, class Spans>
void check_pid_spans(const Got& got, const Spans& spans) {
    REQUIRE(got.size() == spans.size());
    std::size_t at = 0;
    for (const auto& [pid, span] : spans) {
        CHECK(got[at].pid == pid);
        CHECK(got[at].first == span.first);
        CHECK(got[at].last == span.second);
        ++at;
    }
}

inline bool near(double a, double b, double scale, double tol) {
    return std::abs(a - b) <= tol * std::max(scale, 1e-300);
}

// The second to fourth central moments of two stats agree within `tol`.
template <class Stat>
void check_central_moments(const Stat& a, const Stat& b, double tol) {
    const double s2 = std::max(std::abs(a.cm2), std::abs(b.cm2));
    CHECK(near(a.cm2, b.cm2, s2, tol));
    CHECK(near(a.cm3, b.cm3, std::pow(s2, 1.5), tol));
    CHECK(near(a.cm4, b.cm4, s2 * s2, tol));
}

}  // namespace agg_events

#endif
