// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/analysis/statistics/detail_stats_view.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/trace/args_map.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <simdjson.h>

#include <charconv>

using dftracer::utils::json::JsonValue;
using dftracer::utils::trace::DFTracerEvent;
using dftracer::utils::trace::LooseAxis;

namespace dftracer::utils::domains::analysis::statistics {

inline constexpr dstd::StringView GLOBAL_GROUP_KEY = "__global__";

static bool is_io_event(dstd::StringView name) {
    using namespace dftracer::utils::trace::internal;
    for (auto op : posix_ops::FILE_READ)
        if (op == name) return true;
    for (auto op : posix_ops::FILE_WRITE)
        if (op == name) return true;
    return false;
}

template <class Int>
static void append_id(dstd::String& key, Int v) {
    char buf[32];
    auto [ptr, ec] = dstd::to_chars(buf, buf + sizeof(buf), v);
    if (ec == std::errc()) key.append(buf, ptr - buf);
}

// An absent or loose pid or tid has no value, as the fold makes it null.
static void append_axis(dstd::String& key, const DFTracerEvent& ev,
                        LooseAxis axis, std::uint32_t member, std::uint64_t v) {
    if ((ev.members & member) != 0 && !is_loose(ev.loose, axis))
        append_id(key, v);
}

static void build_group_key(dstd::String& key,
                            dstd::Span<const dstd::String> group_by,
                            const DFTracerEvent& ev) {
    key.clear();
    for (std::size_t i = 0; i < group_by.size(); ++i) {
        if (i > 0) key.push_back('|');
        const auto& dim = group_by[i];
        if (dim == "name") {
            key += ev.name;
        } else if (dim == "cat") {
            key += ev.cat;
        } else if (dim == "pid") {
            append_axis(key, ev, LooseAxis::Pid, trace::detail::TopPid, ev.pid);
        } else if (dim == "tid") {
            append_axis(key, ev, LooseAxis::Tid, trace::detail::TopTid, ev.tid);
        } else if (dim == "pid_tid") {
            append_axis(key, ev, LooseAxis::Pid, trace::detail::TopPid, ev.pid);
            key.push_back(':');
            append_axis(key, ev, LooseAxis::Tid, trace::detail::TopTid, ev.tid);
        } else if (dim == "fhash" || dim == "hhash") {
            if (ev.args.exists()) key += ev.args[dim].get<dstd::StringView>();
        }
    }
}

static void update_event(DetailedStatistics& acc, const DFTracerEvent& ev,
                         const dstd::Vector<dstd::String>* group_by,
                         const dstd::HashSet<dstd::StringView>& name_filter,
                         const dstd::HashSet<dstd::StringView>& cat_filter,
                         dstd::String& group_key_buf) {
    static const dstd::String global_key{GLOBAL_GROUP_KEY};

    if (ev.is_metadata()) return;
    if (!name_filter.empty() && name_filter.find(ev.name) == name_filter.end())
        return;
    if (!cat_filter.empty() && cat_filter.find(ev.cat) == cat_filter.end())
        return;

    const double dur = static_cast<double>(ev.dur);
    if (ev.has_dur) acc.duration.update(dur);

    const bool has_grouping = group_by && !group_by->empty();
    const dstd::String* io_key_ptr;
    if (has_grouping) {
        build_group_key(group_key_buf, *group_by, ev);
        auto& grouped = acc.grouped_duration[group_key_buf];
        if (ev.has_dur) grouped.update(dur);
        acc.group_key_category.try_emplace(group_key_buf, ev.cat);
        io_key_ptr = &group_key_buf;
    } else {
        io_key_ptr = &global_key;
    }

    if (is_io_event(ev.name) && ev.args.exists()) {
        auto ret_opt = ev.args["ret"].get_optional<std::int64_t>();
        if (ret_opt.has_value() && ret_opt.value() > 0) {
            const double ret = static_cast<double>(ret_opt.value());
            auto& io = acc.grouped_io[*io_key_ptr];
            io.size.update(ret);
            if (ev.has_dur) {
                io.duration.update(dur);
                if (dur > 0) io.bandwidth.update(ret * 1e6 / dur);
            }
            auto offset_opt = ev.args["offset"].get_optional<std::uint64_t>();
            if (offset_opt.has_value())
                io.offset.update(static_cast<double>(offset_opt.value()));
        }
    }

    acc.events_scanned++;
}

coro::CoroTask<dstd::Result<DetailedStatistics>> DetailStatsView::collect(
    const DetailNeeds& needs) const {
    dstd::HashSet<dstd::StringView> name_filter;
    dstd::HashSet<dstd::StringView> cat_filter;
    if (needs.filter_names)
        for (const auto& n : *needs.filter_names) name_filter.insert(n);
    if (needs.filter_categories)
        for (const auto& c : *needs.filter_categories) cat_filter.insert(c);

    const dstd::Vector<dstd::String>* group_by = needs.group_by;
    std::size_t slots = needs.slot_count ? needs.slot_count : 4;

    auto fold = [group_by, &name_filter, &cat_filter](
                    DetailedStatistics& acc,
                    dstd::Span<const dstd::StringView> lines) {
        dftracer::utils::json::RecordParser parser;
        dstd::String group_key_buf;
        group_key_buf.reserve(128);
        for (dstd::StringView line : lines) {
            auto result = parser.parse(line.data(), line.size());
            if (result.error()) result = json::parse_refused(parser, line);
            if (result.error()) continue;
            auto root = result.value_unsafe();
            if (!root.is_object()) continue;
            JsonValue json(root);
            DFTracerEvent ev;
            if (!DFTracerEvent::parse(json, ev)) continue;
            update_event(acc, ev, group_by, name_filter, cat_filter,
                         group_key_buf);
        }
    };
    auto combine = [](DetailedStatistics&& a,
                      DetailedStatistics&& b) -> DetailedStatistics {
        a.merge(b);
        return std::move(a);
    };

    trace::views::View v = view();
    if (needs.query) v = v.filter(*needs.query);
    auto scanned = co_await v.map_batches<DetailedStatistics>(
        std::move(fold), std::move(combine), slots);
    if (!scanned) co_return scanned.error();
    scanned->value.chunks_scanned = scanned->stats.chunks_scanned;
    scanned->value.chunks_skipped = scanned->stats.chunks_skipped;
    co_return std::move(scanned->value);
}

}  // namespace dftracer::utils::domains::analysis::statistics
