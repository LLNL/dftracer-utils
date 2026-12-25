// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/extensions/json_feeder.h>
#include <dftracer/utils/trace/views/fold_event.h>

#include <atomic>
#include <cmath>
#include <variant>

namespace dftracer::utils::trace::index::extensions {

namespace {

using BV = trace::index::schemas::dft::BloomCore;
constexpr std::uint32_t NO_ID = dftracer::utils::dstd::StringIntern::NO_ID;

dstd::StringView resolve_or_empty(
    const dftracer::utils::dstd::StringIntern& intern, std::uint32_t id) {
    return id == NO_ID ? dstd::StringView{} : intern.resolve(id);
}

// Whether `e` keeps a whole array or object, past the decode's child limit,
// at a path that holds `key` below it, so the value of `key` is not decoded.
bool held_whole(const dftracer::utils::dstd::StringIntern& intern,
                const trace::views::detail::FoldEvent& e, std::uint32_t key) {
    using Special = trace::views::detail::FoldEvent::Special;
    for (const auto& s : e.specials) {
        if (s.top ||
            (s.kind != Special::JsonObject && s.kind != Special::JsonArray))
            continue;
        const dstd::StringView whole = intern.resolve(s.key);
        const dstd::StringView k = intern.resolve(key);
        if (k.size() > whole.size() && k[whole.size()] == '.' &&
            k.starts_with(whole))
            return true;
    }
    return false;
}

// A number no other event, on any thread, gets. Each thread takes a block of
// them at a time, so an event costs no atomic.
std::uint64_t next_event_stamp() {
    constexpr std::uint64_t BLOCK = std::uint64_t{1} << 20;
    static std::atomic<std::uint64_t> blocks{0};
    thread_local std::uint64_t next = 0;
    thread_local std::uint64_t end = 0;
    if (next == end) {
        next = blocks.fetch_add(BLOCK, std::memory_order_relaxed) + 1;
        end = next + BLOCK - 1;
    }
    return next++;
}

}  // namespace

JsonFeeder::JsonFeeder(dftracer::utils::dstd::StringIntern& intern,
                       const BloomCore::ChunkIndexerConfig& config,
                       bool captures_nested)
    : intern_(&intern), config_(&config) {
    extra_keys_.reserve(config.extra_dimensions.size());
    // A nested dimension is captured under its flattened args key.
    for (const dstd::String& dim : config.extra_dimensions)
        extra_keys_.push_back(intern_->get_or_insert(
            captures_nested && build::is_nested_dimension(dim)
                ? dstd::fmt<"args.{}">(dim)
                : dim));
    auto_skip_.insert(extra_keys_.begin(), extra_keys_.end());
    for (const dstd::String& dim : config.extra_dimensions)
        auto_skip_.insert(intern_->get_or_insert(dim));
    auto_skip_.insert(intern_->get_or_insert("cmd_hash"));
    auto_skip_.insert(intern_->get_or_insert("exec_hash"));
    // An args key named like a fixed dimension would be written under the
    // fixed dimension's path and replace its data.
    if (config.fixed_dimensions)
        for (dstd::StringView dim : BV::fixed_dimension_names())
            auto_skip_.insert(intern_->get_or_insert(dim));
    dur_key_ = intern_->get_or_insert("dur");
}

void JsonFeeder::feed_auto(AutoChunk& chunk,
                           const trace::views::detail::FoldEvent& e) const {
    // Two args can share one flattened key; the event counts once.
    const std::uint64_t stamp = next_event_stamp();
    for (const auto& [k, v] : e.args) {
        if (auto_skip_.count(k)) continue;
        AutoField& f = chunk[k];
        if (f.stamp == stamp) --f.stats.present;
        f.stamp = stamp;
        if (const auto* i = std::get_if<std::int64_t>(&v)) {
            BV::observe_value(f.stats, *i);
        } else if (const auto* u = std::get_if<std::uint64_t>(&v)) {
            BV::observe_value(f.stats, *u);
        } else if (const auto* d = std::get_if<double>(&v)) {
            BV::observe_value(f.stats, *d);
        } else {
            const std::uint32_t id = std::get<std::uint32_t>(v);
            BV::observe_value(f.stats, intern_->resolve(id));
            if (!f.overflow) {
                f.values.insert(id);
                if (f.values.size() + f.texts.size() >
                    config_->auto_max_distinct) {
                    f.overflow = true;
                    f.values.clear();
                    f.texts = {};
                }
            }
        }
    }
}

void JsonFeeder::observe_arg_dur(
    ChunkState& chunk, const trace::views::detail::FoldEvent& e) const {
    auto& ds = chunk.fixed_dim_stats[BV::FdDur];
    for (const auto& [k, v] : e.args) {
        if (k != dur_key_) continue;
        // The zone holds unsigned integers.
        constexpr double TOP = 18446744073709551616.0;  // 2^64
        if (const auto* i = std::get_if<std::int64_t>(&v); i && *i >= 0) {
            ds.observe_range_only(static_cast<std::uint64_t>(*i));
        } else if (const auto* u = std::get_if<std::uint64_t>(&v)) {
            ds.observe_range_only(*u);
        } else if (const auto* d = std::get_if<double>(&v);
                   d && *d >= 0 && std::ceil(*d) < TOP) {
            ds.observe_range_only(static_cast<std::uint64_t>(std::floor(*d)));
            ds.observe_range_only(static_cast<std::uint64_t>(std::ceil(*d)));
        } else if (std::holds_alternative<std::uint32_t>(v)) {
            // A text is in no range, and not every value is in one.
            if (ds.zoned) ds.zone.bounds().add_nulls(1);
        } else {
            ds.opaque = true;
        }
        return;
    }
}

void JsonFeeder::feed(ChunkState& chunk, AutoChunk& auto_chunk,
                      const trace::views::detail::FoldBatch& batch) const {
    // A parse never suspends, so no two feeds share a thread's cache.
    thread_local BV::EventCache cache;
    cache.clear();

    for (const auto& e : batch.events) {
        if (e.phase == trace::RecordPhase::Metadata) {
            BV::observe_metadata(chunk, resolve_or_empty(*intern_, e.name_id));
            for (const char* p : {"name", "ph", "pid", "tid", "ts"})
                BV::observe_metadata_path(chunk, p);
            if (e.has_dur) BV::observe_metadata_path(chunk, "dur");
            if (e.cat_id != NO_ID) BV::observe_metadata_path(chunk, "cat");
            // A hash arg is parsed into its own field, off e.args.
            if (e.fhash_id != NO_ID) BV::observe_metadata_path(chunk, "fhash");
            if (e.hhash_id != NO_ID) BV::observe_metadata_path(chunk, "hhash");
            for (const auto& [k, v] : e.args)
                BV::observe_metadata_path(
                    chunk, "args." + dstd::String(intern_->resolve(k)));
            continue;
        }

        const dstd::StringView name = resolve_or_empty(*intern_, e.name_id);
        const dstd::StringView cat = resolve_or_empty(*intern_, e.cat_id);
        const dstd::StringView hhash = resolve_or_empty(*intern_, e.hhash_id);
        const dstd::StringView fhash = resolve_or_empty(*intern_, e.fhash_id);

        dstd::StringView shash;
        for (const auto& [k, v] : e.args) {
            const auto* id = std::get_if<std::uint32_t>(&v);
            if (!id) continue;
            const auto key = intern_->resolve(k);
            if (key == "cmd_hash") {
                shash = intern_->resolve(*id);
                break;
            }
            if (key == "exec_hash" && shash.empty())
                shash = intern_->resolve(*id);
        }

        if (config_->fixed_dimensions) {
            BV::observe_data(chunk, cache, e.name_id, e.cat_id, name, cat,
                             e.pid, e.tid, e.ts, e.dur, e.has_dur, hhash, fhash,
                             shash);
            if (e.loose != 0) BV::observe_loose(chunk, e.loose);
            // A record without a top-level dur (an aggregated one) matches
            // `dur` on args.dur, so the dur zone covers it too.
            if (!e.has_dur) observe_arg_dur(chunk, e);
        } else
            ++chunk.statistics.total_events;

        // A dotted key and a list item can share one flattened key, so
        // every value under it widens the stats; the event counts once.
        for (std::size_t x = 0; x < extra_keys_.size(); ++x) {
            bool seen = false;
            for (const auto& [k, v] : e.args) {
                if (k != extra_keys_[x]) continue;
                if (seen) --chunk.extra_dim_stats[x].present;
                seen = true;
                if (const auto* i = std::get_if<std::int64_t>(&v))
                    BV::observe_extra(chunk, x, *i);
                else if (const auto* u = std::get_if<std::uint64_t>(&v))
                    BV::observe_extra(chunk, x, *u);
                else if (const auto* d = std::get_if<double>(&v))
                    BV::observe_extra(chunk, x, *d);
                else
                    BV::observe_extra(
                        chunk, x, intern_->resolve(std::get<std::uint32_t>(v)));
            }
            if (!e.specials.empty() &&
                held_whole(*intern_, e, extra_keys_[x])) {
                auto& ds = chunk.extra_dim_stats[x];
                if (!seen) ++ds.present;
                ds.opaque = true;
            }
        }
        feed_auto(auto_chunk, e);
    }
}

}  // namespace dftracer::utils::trace::index::extensions
