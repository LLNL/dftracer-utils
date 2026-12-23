// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/extent_codec.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/io_fault.h>
#include <dftracer/utils/store/record.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/writer.h>
#include <doctest/doctest.h>
#include <store/test_support.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <mutex>
#include <random>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

constexpr std::uint32_t EXTENT_BYTES = 4 * 1024;
constexpr std::uint64_t COMMIT_BYTES = 4 * 1024;
constexpr std::chrono::milliseconds COMMIT_INTERVAL{20};
constexpr std::uint64_t EXTENT_QUOTA_BYTES = 4ULL * EXTENT_BYTES;
constexpr int COROUTINES = 16;
constexpr int ROUNDS = 20;
/// A durable batch in every fourth round: the rounds between two durable ones
/// are one unsynced window with several whole commits in it.
constexpr int DURABLE_EVERY = 4;
/// More than CHECKPOINT_INTERVAL commits after the last durable sync, so
/// however the rounds batch, a checkpoint summary names a record that is still
/// unsynced.
constexpr int TAIL_COMMITS = 70;
constexpr std::size_t RAW_KEYS = 1;
constexpr std::size_t RAW_VALUE_BYTES = 1000;
/// A raw value longer than the format's big-value bound: its segment holds a
/// reference and the bytes go to a range of their own, so a lost big value is a
/// loss the reader has to answer for without its extent.
constexpr std::size_t BIG_VALUE_LENGTH = store::engine::BIG_VALUE_BYTES + 1;
constexpr std::size_t FOLD_KEYS = 1;
constexpr int RETRY_ATTEMPTS = 4000;
constexpr std::chrono::seconds TASK_LIMIT{120};
/// Images per kill point of the lost and the reordered variants.
constexpr std::size_t LOST_SEEDS = 3;
constexpr std::size_t REORDER_SEEDS = 2;
/// A torn write keeps a prefix: a whole number of 512-byte units for an extent,
/// a record or a tail, and any prefix up to the end of the tail fields for a
/// header, the one write that changes bytes of an earlier write in place.
constexpr std::uint64_t TEAR_UNIT = 512;
/// The header crc field: bytes [12, 16) of a data file header.
constexpr std::uint64_t HEADER_CRC_BYTES = 16;
/// Reference R_m carries the header of its m-th commit, so an extent of the log
/// that no applied record names cannot change a dump.
constexpr std::size_t FAILURE_REPORTS = 4;
/// Threads that check images at most: past these the disk is the limit.
constexpr std::size_t MAX_CHECKERS = 8;

#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
constexpr bool SANITIZED = true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
constexpr bool SANITIZED = true;
#else
constexpr bool SANITIZED = false;
#endif
#else
constexpr bool SANITIZED = false;
#endif

void write_bytes(dstd::PathView path, dstd::StringView bytes) {
    dftu_utils_test::FileOut out(path);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

dstd::String read_bytes(dstd::PathView path) {
    return dftu_utils_test::read_text(path);
}

std::uint64_t seed_of(std::size_t kill, std::size_t variant,
                      std::size_t index) {
    std::uint64_t seed =
        dstd::hash::splitmix64(dstd::hash::GOLDEN_RATIO ^ kill);
    seed = dstd::hash::splitmix64(seed ^ variant);
    return dstd::hash::splitmix64(seed ^ index);
}

template <class Handle>
void await_handle(Handle& handle, std::chrono::seconds limit) {
    REQUIRE(handle.future.wait_for(limit) == std::future_status::ready);
    dftu_utils_test::ok(handle.wait());
}

struct Namespaces {
    store::engine::NamespaceId sums;
    store::engine::NamespaceId durable;
    store::engine::NamespaceId raw;
    store::engine::NamespaceId big;
};

dstd::String scope_path(int index) {
    return dstd::fmt<"/data/crash-{}.dft">(index);
}

dstd::String fail_path(int index) {
    return dstd::fmt<"/data/crash-failed-{}.dft">(index);
}

dstd::String big_path() { return "/data/crash-big.dft"; }

dstd::String fold_key(int index, std::size_t k) {
    return dstd::fmt<"c{}-f{}">(index, k);
}

dstd::String raw_key(int index, int round, std::size_t k) {
    return dstd::fmt<"c{}-r{}-k{}">(index, round, k);
}

dstd::String raw_value(int index, int round, std::size_t k) {
    return dstd::fmt<"v{}-{}-{}">(index, round, k);
}

coro::CoroTask<void> write_coroutine(store::engine::Writer& writer,
                                     Namespaces ids, std::atomic<int>& errors,
                                     int index, int first_round,
                                     int last_round) {
    const store::ScopeKey scope = file_scope(scope_path(index));
    for (int round = first_round; round < last_round; ++round) {
        store::Batch sums = writer.batch(ids.sums, scope, 0);
        for (std::size_t k = 0; k < FOLD_KEYS; ++k) {
            const dstd::String key = fold_key(index, k);
            const dstd::String value =
                i64_bytes(static_cast<std::int64_t>(index) + 1);
            sums.fold(view_of(key), view_of(value));
        }
        auto sums_done =
            co_await commit_retrying(writer, std::move(sums), RETRY_ATTEMPTS);
        if (!sums_done.has_value()) {
            errors.fetch_add(1, std::memory_order_relaxed);
            co_return;
        }

        store::Batch rows = writer.batch(ids.raw, scope, 0);
        for (std::size_t k = 0; k < RAW_KEYS; ++k) {
            const dstd::String key = raw_key(index, round, k);
            const dstd::String value =
                padded(raw_value(index, round, k), RAW_VALUE_BYTES);
            rows.put(view_of(key), view_of(value));
        }
        auto rows_done =
            co_await commit_retrying(writer, std::move(rows), RETRY_ATTEMPTS);
        if (!rows_done.has_value()) {
            errors.fetch_add(1, std::memory_order_relaxed);
            co_return;
        }

        if (index == 0 && round % DURABLE_EVERY == 0) {
            store::Batch durable = writer.batch(ids.durable, scope, 0);
            for (std::size_t k = 0; k < RAW_KEYS; ++k) {
                const dstd::String key =
                    dstd::fmt<"d{}">(raw_key(index, round, k));
                const dstd::String value =
                    padded(raw_value(index, round, k), RAW_VALUE_BYTES);
                durable.put(view_of(key), view_of(value));
            }
            auto durable_done = co_await commit_retrying(
                writer, std::move(durable), RETRY_ATTEMPTS);
            if (!durable_done.has_value()) {
                errors.fetch_add(1, std::memory_order_relaxed);
                co_return;
            }
        }

        if (index == 0 && round == 1) {
            // One big value, in a round with no durable commit, so the writes
            // that carry it fall in an unsynced window of their own.
            store::Batch big = writer.batch(ids.big, file_scope(big_path()), 0);
            const dstd::String value = padded("big", BIG_VALUE_LENGTH);
            big.put(view_of(dstd::String("big-key")), view_of(value));
            auto big_done = co_await commit_retrying(writer, std::move(big),
                                                     RETRY_ATTEMPTS);
            if (!big_done.has_value()) {
                errors.fetch_add(1, std::memory_order_relaxed);
                co_return;
            }
        }
        if (round != first_round) continue;
        if (index == 0) {
            auto dropped =
                writer.drop(ids.raw, scope, view_of(raw_key(index, round, 0)),
                            view_of(raw_key(index, round, 1)));
            if (!dropped.has_value()) {
                errors.fetch_add(1, std::memory_order_relaxed);
                co_return;
            }
        } else if (index == 1) {
            auto failed = writer.fail(ids.raw, file_scope(fail_path(index)), 0);
            if (!failed.has_value()) {
                errors.fetch_add(1, std::memory_order_relaxed);
                co_return;
            }
        }
    }
    co_return;
}

/// A canonical dump: every row of every namespace the workload wrote, and the
/// state and generation of every scope the snapshot knows, both in dstd::Map
/// order and length-prefixed, so two dumps compare as text.
struct Dump {
    dstd::Map<dstd::String, dstd::String> rows;
    dstd::Map<dstd::String, dstd::String> row_group;
    dstd::Map<dstd::String, dstd::String> scopes;

    dstd::String text() const { return text_without({}); }

    /// The dump a reader makes when every copy of every group in `blank` reads
    /// Bad: no rows of the group, and a Bad state for it. A group the snapshot
    /// does not know stays unknown.
    dstd::String text_without(const dstd::Set<dstd::String>& blank) const {
        dstd::String out;
        std::size_t kept = 0;
        for (const auto& entry : rows) {
            if (blank.count(row_group.at(entry.first)) == 0) ++kept;
        }
        put(out, dstd::fmt<"rows={}">(kept));
        for (const auto& entry : rows) {
            if (blank.count(row_group.at(entry.first)) != 0) continue;
            put(out, entry.first);
            put(out, entry.second);
        }
        put(out, dstd::fmt<"scopes={}">(scopes.size()));
        for (const auto& entry : scopes) {
            put(out, entry.first);
            if (blank.count(entry.first) == 0) {
                put(out, entry.second);
                continue;
            }
            dstd::String state = entry.second;
            const std::size_t slash = state.find('/');
            state.resize(slash == dstd::String::npos ? 0 : slash + 1);
            state += dstd::to_string(static_cast<int>(store::ScopeState::Bad));
            put(out, state);
        }
        return out;
    }

    static void put(dstd::String& out, dstd::StringView field) {
        out += dstd::to_string(field.size());
        out += ':';
        out.append(field);
    }
};

dstd::String scope_text(const store::ScopeKey& scope) {
    dstd::String out = dstd::to_string(static_cast<int>(scope.kind));
    out += '/';
    out += dstd::to_string(scope.paths.size());
    for (const dstd::String& path : scope.paths) {
        out += '/';
        out += dstd::to_string(path.size());
        out += ':';
        out.append(path.data(), path.size());
    }
    return out;
}

dstd::String group_text(dstd::StringView space, const store::ScopeKey& scope) {
    dstd::String key(space);
    Dump::put(key, scope_text(scope));
    return key;
}

/// The dump of one image, or why the reader refused it: a scan of a copy whose
/// extent or big value is gone may fail instead of reading Bad.
struct Dumped {
    bool ok = false;
    dstd::String error;
    std::size_t skipped = 0;
    Dump dump;

    dstd::String text() const {
        return ok ? dump.text() : dstd::fmt<"error:{}">(error);
    }
};

Dumped dump_snapshot(const store::engine::Snapshot& snapshot,
                     dstd::Span<const store::NamespaceSpec> specs) {
    Dumped out;
    out.skipped = snapshot.skipped().size();
    for (const store::NamespaceSpec& spec : specs) {
        store::engine::ScanCursor cursor = snapshot.scan_all(spec, {}, {});
        const dstd::String space = dstd::String(spec.name);
        while (!cursor.at_end()) {
            auto value = cursor.value();
            if (!value.has_value()) {
                out.error = dstd::fmt<"scan {} of {}">(
                    static_cast<int>(value.error().condition()), space);
                return out;
            }
            dstd::String group = group_text(space, cursor.scope());
            dstd::String key = group;
            Dump::put(key, to_std(cursor.key()));
            out.dump.rows[key] = to_std(*value);
            out.dump.row_group[key] = group;
            cursor.next();
        }
        if (cursor.error()) {
            out.error = dstd::fmt<"scan_all {} of {}">(
                static_cast<int>(cursor.error()->condition()), space);
            return out;
        }
    }
    auto generations = snapshot.generations();
    if (!generations) {
        out.error = dstd::fmt<"generations {}">(
            static_cast<int>(generations.error().condition()));
        return out;
    }
    for (const store::engine::ScopeGeneration& generation : *generations) {
        store::NamespaceSpec spec;
        spec.name = generation.namespace_name;
        spec.format_version = generation.format_version;
        dstd::String key = group_text(dstd::String(generation.namespace_name),
                                      generation.scope);
        dstd::String value = dstd::to_string(generation.generation);
        value += '/';
        value += dstd::to_string(
            static_cast<int>(snapshot.state(spec, generation.scope)));
        out.dump.scopes[key] = value;
    }
    out.ok = true;
    return out;
}

bool is_sync(const engine::io_fault::Event& event) {
    return event.type == engine::io_fault::Event::Type::Sync;
}

std::uint64_t whole_size(const engine::io_fault::Event& event) {
    return is_sync(event) ? 0 : event.length;
}

/// The bytes one event wrote: an extent's range of the finished file, because a
/// extent is never rewritten, or the bytes the log copied.
const std::uint8_t* event_bytes(const engine::io_fault::Event& event,
                                dstd::StringView final_bytes) {
    if (event.kind == engine::io_fault::WriteKind::Extent) {
        return reinterpret_cast<const std::uint8_t*>(final_bytes.data()) +
               event.offset;
    }
    return event.bytes.empty() ? nullptr : event.bytes.data();
}

/// One write of an image: `keep` bytes of it, at its offset. `keep` is the
/// event's length except for a torn write and for a write that did not happen.
dstd::String render_image(
    dstd::Span<const dstd::Pair<std::size_t, std::uint64_t>> applied,
    dstd::Span<const engine::io_fault::Event> log,
    dstd::StringView final_bytes) {
    std::uint64_t end = 0;
    for (const auto& one : applied) {
        end = std::max(end, log[one.first].offset + one.second);
    }
    dstd::String image(static_cast<std::size_t>(end), '\0');
    for (const auto& one : applied) {
        if (one.second == 0) continue;
        const engine::io_fault::Event& event = log[one.first];
        const std::uint8_t* data = event_bytes(event, final_bytes);
        if (data == nullptr) continue;
        std::memcpy(image.data() + event.offset, data,
                    static_cast<std::size_t>(one.second));
    }
    return image;
}

/// The index one past the last sync below `k`: every write at or after it is
/// unsynced, and every write below it was issued before that sync.
std::size_t unsynced_from(dstd::Span<const engine::io_fault::Event> log,
                          std::size_t k) {
    for (std::size_t i = k; i > 0; --i) {
        if (is_sync(log[i - 1])) return i;
    }
    return 0;
}

/// The end of the only bytes a header rewrite changes: its tail fields. A
/// prefix that covers them leaves the whole new header, crc included.
std::uint64_t header_tail_end(const engine::io_fault::Event& event) {
    const std::uint64_t size = event.bytes.size();
    if (size < 48) return size;
    const std::uint8_t* data = event.bytes.data();
    const std::uint64_t host = dstd::read_u16_le(data + 44);
    const std::uint64_t label = dstd::read_u16_le(data + 46);
    const std::uint64_t at = 48 + host + label;
    return at + 16 <= size ? at + 16 : size;
}

std::uint64_t torn_prefix(const engine::io_fault::Event& event,
                          std::mt19937_64& rng) {
    if (event.kind == engine::io_fault::WriteKind::Header) {
        const std::uint64_t end = header_tail_end(event);
        return end == 0 ? 0 : rng() % end;
    }
    const std::uint64_t units = whole_size(event) / TEAR_UNIT;
    return units == 0 ? 0 : TEAR_UNIT * (rng() % units);
}

std::size_t records_below(dstd::Span<const std::size_t> record_at,
                          std::size_t limit) {
    return static_cast<std::size_t>(
        std::lower_bound(record_at.begin(), record_at.end(), limit) -
        record_at.begin());
}

std::size_t last_write_below(dstd::Span<const engine::io_fault::Event> log,
                             std::size_t k) {
    for (std::size_t i = k; i > 0; --i) {
        if (!is_sync(log[i - 1])) return i - 1;
    }
    return k;
}

dstd::String log_text(dstd::Span<const engine::io_fault::Event> log) {
    static const char* const KINDS[] = {"header", "record",  "big",
                                        "footer", "trailer", "extent"};
    dstd::String out;
    for (std::size_t i = 0; i < log.size(); ++i) {
        const engine::io_fault::Event& event = log[i];
        out += dstd::to_string(i);
        out += ' ';
        if (is_sync(event)) {
            out += "sync";
        } else {
            out += KINDS[static_cast<std::size_t>(event.kind)];
            out += dstd::fmt<" offset={}">(event.offset);
            out += dstd::fmt<" length={}">(event.length);
        }
        out += '\n';
    }
    return out;
}

store::ScopeKey scope_key_of(const store::engine::ScopeItem& item) {
    store::ScopeKey key;
    key.kind = item.kind;
    key.paths.reserve(item.paths.size());
    for (const dstd::String& path : item.paths) {
        key.paths.push_back(path);
    }
    return key;
}

/// The log decoded once: the copies every record announces, the extent and big
/// writes of every sequence, the group of every copy, and which copies are
/// durable. An extent ref keeps the sequence of the commit that wrote it, so a
/// checkpoint that lists it again does not change which sequence a loss hits.
struct CrashModel {
    dstd::Vector<dstd::Map<std::uint32_t, std::uint64_t>> copies;
    dstd::Map<std::uint64_t,
              dstd::Vector<dstd::Pair<std::size_t, std::uint32_t>>>
        extents;
    dstd::Map<std::uint64_t,
              dstd::Vector<dstd::Pair<std::size_t, std::uint32_t>>>
        bigs;
    dstd::Map<std::uint64_t, dstd::Vector<std::size_t>> big_blocks;
    dstd::Map<std::uint32_t, dstd::String> group_of_copy;
    dstd::Set<std::uint32_t> durable_copies;
};

CrashModel build_model(dstd::Span<const engine::io_fault::Event> log,
                       dstd::Span<const std::size_t> record_at,
                       dstd::StringView final_bytes) {
    CrashModel model;
    dstd::Map<std::uint64_t, std::size_t> extent_event;
    dstd::Map<std::uint64_t, std::size_t> big_event;
    for (std::size_t i = 0; i < log.size(); ++i) {
        if (log[i].kind == engine::io_fault::WriteKind::Extent) {
            extent_event[log[i].offset] = i;
        } else if (log[i].kind == engine::io_fault::WriteKind::Big) {
            big_event[log[i].offset] = i;
        }
    }

    dstd::Map<std::uint32_t, store::engine::NamespaceItem> namespaces;
    dstd::Map<std::uint32_t, store::engine::ScopeItem> scopes;
    dstd::Map<std::uint32_t, dstd::Pair<std::uint32_t, std::uint32_t>>
        ids_of_copy;

    model.copies.resize(record_at.size());
    for (std::size_t c = 0; c < record_at.size(); ++c) {
        const engine::io_fault::Event& event = log[record_at[c]];
        auto record = store::engine::decode_record(
            dstd::ByteView{event.bytes.data(), event.bytes.size()});
        REQUIRE(record.has_value());
        REQUIRE(record->sequence == c + 1);
        for (const store::engine::RecordItem& item : record->items) {
            if (const auto* ns =
                    std::get_if<store::engine::NamespaceItem>(&item)) {
                namespaces[ns->local_id] = *ns;
            } else if (const auto* scope =
                           std::get_if<store::engine::ScopeItem>(&item)) {
                scopes[scope->local_id] = *scope;
            } else if (const auto* copy =
                           std::get_if<store::engine::CopyItem>(&item)) {
                model.copies[c][copy->local_id] = copy->generation;
                ids_of_copy[copy->local_id] = {copy->namespace_id,
                                               copy->scope_id};
            } else if (const auto* extent =
                           std::get_if<store::engine::ExtentRefItem>(&item)) {
                if (extent->segments.empty()) {
                    const auto block = big_event.find(extent->offset);
                    REQUIRE(block != big_event.end());
                    model.big_blocks[extent->sequence].push_back(block->second);
                    continue;
                }
                const auto at = extent_event.find(extent->offset);
                REQUIRE(at != extent_event.end());
                REQUIRE(extent->offset + extent->length <= final_bytes.size());
                const auto* stored_at =
                    reinterpret_cast<const std::uint8_t*>(final_bytes.data()) +
                    extent->offset;
                dstd::Vector<std::uint8_t> raw(stored_at,
                                               stored_at + extent->length);
                REQUIRE(store::engine::decode_extent(raw).has_value());
                const dstd::ByteView bytes{raw.data(), raw.size()};
                for (const store::engine::ExtentSegment& segment :
                     extent->segments) {
                    model.extents[extent->sequence].emplace_back(
                        at->second, segment.copy_id);
                    auto view = store::engine::SegmentView::open(bytes.subspan(
                        segment.offset_in_extent, segment.length));
                    REQUIRE(view.has_value());
                    store::engine::SegmentView::Cursor cursor =
                        view->lower_bound(dstd::ByteView{});
                    while (!cursor.at_end()) {
                        const store::engine::SegmentView::Entry found =
                            cursor.entry();
                        if (found.is_big()) {
                            const auto big =
                                big_event.find(found.big_ref().offset);
                            REQUIRE(big != big_event.end());
                            model.bigs[extent->sequence].emplace_back(
                                big->second, segment.copy_id);
                        }
                        cursor.next();
                    }
                }
            }
        }
    }

    for (const auto& entry : ids_of_copy) {
        const auto ns = namespaces.find(entry.second.first);
        const auto scope = scopes.find(entry.second.second);
        if (ns == namespaces.end() || scope == scopes.end()) continue;
        model.group_of_copy[entry.first] = group_text(
            dstd::String(ns->second.name), scope_key_of(scope->second));
        if (ns->second.durable != 0) model.durable_copies.insert(entry.first);
    }
    return model;
}

/// The reference dumps one image of the lost variant must reach: R_m for its m,
/// with every copy of L_m reading Bad. L_m holds the copies whose extent or big
/// value the image lost and a record among the first m names.
struct LostOracle {
    dstd::Vector<dstd::String> expected;
    dstd::Vector<std::size_t> lost;
    std::size_t durable_lost = 0;
    std::size_t durable_kept = 0;
    std::size_t summary_records_lost = 0;
};

LostOracle lost_oracle(const CrashModel& model, dstd::Span<const Dump> refs,
                       dstd::Span<const char> dropped,
                       dstd::Span<const std::size_t> record_at, std::size_t lo,
                       std::size_t hi) {
    LostOracle oracle;
    dstd::Set<std::uint32_t> lost_copies;
    dstd::Map<dstd::String, dstd::Pair<std::uint32_t, std::uint64_t>> current;
    for (std::size_t m = 0; m <= hi; ++m) {
        if (m > 0) {
            for (const auto& entry : model.copies[m - 1]) {
                const dstd::String& group = model.group_of_copy.at(entry.first);
                auto at = current.find(group);
                if (at == current.end() || at->second.second < entry.second) {
                    current[group] = {entry.first, entry.second};
                }
            }
            const auto extents = model.extents.find(m);
            if (extents != model.extents.end()) {
                // An extent of this sequence does not verify, so the sequence
                // does not: every copy with a segment on an extent of it reads
                // Bad.
                bool extent_lost = false;
                for (const auto& write : extents->second) {
                    if (dropped[write.first] == 0) continue;
                    extent_lost = true;
                    break;
                }
                const auto blocks = model.big_blocks.find(m);
                if (blocks != model.big_blocks.end()) {
                    for (const std::size_t write : blocks->second) {
                        if (dropped[write] != 0) extent_lost = true;
                    }
                }
                if (extent_lost) {
                    for (const auto& write : extents->second) {
                        lost_copies.insert(write.second);
                    }
                }
                for (const auto& write : extents->second) {
                    if (model.durable_copies.count(write.second) == 0) continue;
                    if (dropped[write.first] != 0) {
                        ++oracle.durable_lost;
                    } else {
                        ++oracle.durable_kept;
                    }
                }
            }
            const auto bigs = model.bigs.find(m);
            if (bigs != model.bigs.end()) {
                for (const auto& write : bigs->second) {
                    if (dropped[write.first] != 0) {
                        lost_copies.insert(write.second);
                    }
                    if (model.durable_copies.count(write.second) == 0) continue;
                    if (dropped[write.first] != 0) {
                        ++oracle.durable_lost;
                    } else {
                        ++oracle.durable_kept;
                    }
                }
            }
        }
        if (m < lo || m > hi) continue;
        // The newest checkpoint at or before m lists every earlier commit by a
        // summary that names its record: a lost record of one of them makes
        // its copies Bad, as a lost extent does.
        dstd::Set<std::uint32_t> lost_here = lost_copies;
        const std::size_t base = m / store::engine::CHECKPOINT_INTERVAL *
                                 store::engine::CHECKPOINT_INTERVAL;
        bool record_lost = false;
        for (std::size_t sequence = 1; sequence < base; ++sequence) {
            if (dropped[record_at[sequence - 1]] == 0) continue;
            const auto extents = model.extents.find(sequence);
            if (extents == model.extents.end()) continue;
            for (const auto& write : extents->second) {
                lost_here.insert(write.second);
                record_lost = true;
            }
        }
        if (record_lost) ++oracle.summary_records_lost;
        dstd::Set<dstd::String> blank;
        for (const std::uint32_t copy : lost_here) {
            const dstd::String& group = model.group_of_copy.at(copy);
            const auto at = current.find(group);
            if (at != current.end() && at->second.first == copy) {
                blank.insert(group);
            }
        }
        oracle.lost.push_back(lost_here.size());
        oracle.expected.push_back(refs[m].text_without(blank));
    }
    return oracle;
}

}  // namespace

TEST_CASE("crash: a kill point leaves only whole commits") {
    using namespace store;
    using namespace store::engine;

    dftu_utils_test::ScopedTestDir dir("store_crash");
    WriterOptions options;
    options.extent_size = EXTENT_BYTES;
    options.extent_quota_bytes = EXTENT_QUOTA_BYTES;
    options.commit_bytes = COMMIT_BYTES;
    options.commit_interval = COMMIT_INTERVAL;
    options.host = dstd::String("host");
    options.label = dstd::String("crash");

    auto created =
        Writer::create(dir.path(), *store_runtime().executor(), options);
    REQUIRE(created.has_value());
    dstd::UniquePtr<Writer> writer = std::move(*created);

    // Record what the writer issues from here on. Create() wrote the header
    // before this, so no image carries it and every image that carries a
    // header carries a rewrite.
    engine::io_fault::start(WriterTestHook::file(*writer).fd());

    auto sums = writer->add_namespace(fold_spec("sums", FoldKind::SumI64));
    auto durable = writer->add_namespace(durable_spec("durable"));
    auto raw = writer->add_namespace(put_spec("raw", 0));
    auto big = writer->add_namespace(put_spec("big", 0));
    REQUIRE(sums.has_value());
    REQUIRE(durable.has_value());
    REQUIRE(raw.has_value());
    REQUIRE(big.has_value());
    const Namespaces ids{*sums, *durable, *raw, *big};

    std::atomic<int> errors{0};
    const auto run_round = [&](int round) {
        auto work = store_runtime().submit(
            coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
                for (int index = 0; index < COROUTINES; ++index) {
                    scope.spawn([&, index]() -> coro::CoroTask<void> {
                        co_await write_coroutine(*writer, ids, errors, index,
                                                 round, round + 1);
                    });
                }
                co_return;
            }),
            "crash-writers");
        await_handle(work, TASK_LIMIT);
        REQUIRE(errors.load() == 0);
        // A flush after every round: it waits for the extent writes of the
        // round and runs one group commit, so the log holds at least one record
        // per round whatever the scheduler does with the committer task.
        flush_ok(*writer);
    };

    for (int round = 0; round < ROUNDS; ++round) run_round(round);

    // One small batch and a flush each: one record apiece in every build, so
    // the log always passes 64 records and holds a checkpoint record.
    for (int tail = 0; tail < TAIL_COMMITS; ++tail) {
        Batch batch = writer->batch(ids.raw, file_scope("/crash/tail.pfw"), 0);
        const dstd::String key = dstd::fmt<"tail-{}">(tail);
        batch.put(view_of(key), view_of(key));
        commit_ok(*writer, std::move(batch));
        flush_ok(*writer);
    }

    close_ok(*writer);
    const dstd::Vector<engine::io_fault::Event> log = engine::io_fault::stop();

    const dstd::String file_name = dstd::String(writer->name());
    const dstd::String final_bytes = read_bytes(dir.file(file_name));
    REQUIRE(!final_bytes.empty());

    dstd::Vector<std::size_t> record_at;
    dstd::Vector<std::size_t> header_at;
    std::size_t syncs = 0;
    for (std::size_t i = 0; i < log.size(); ++i) {
        const engine::io_fault::Event& event = log[i];
        if (is_sync(event)) {
            ++syncs;
            continue;
        }
        REQUIRE(event.offset + event.length <= final_bytes.size());
        if (event.kind == engine::io_fault::WriteKind::Record)
            record_at.push_back(i);
        if (event.kind == engine::io_fault::WriteKind::Header)
            header_at.push_back(i);
    }

    std::size_t extents = 0;
    std::size_t bigs = 0;
    for (const engine::io_fault::Event& event : log) {
        if (event.kind == engine::io_fault::WriteKind::Extent) ++extents;
        if (event.kind == engine::io_fault::WriteKind::Big) ++bigs;
    }
    std::printf(
        "crash log: events=%zu records=%zu headers=%zu extents=%zu bigs=%zu "
        "syncs=%zu file=%zu\n",
        log.size(), record_at.size(), header_at.size(), extents, bigs, syncs,
        final_bytes.size());

    CHECK(log.size() > 40);
    CHECK(record_at.size() >= static_cast<std::size_t>(ROUNDS));
    CHECK(record_at.size() > 64);
    CHECK(bigs >= 1);
    // Every durable round commits to the durable namespace and every round is
    // flushed, so every durable round's group commit syncs twice. This is what
    // makes m_lo below a statement about durability: a writer that skips the
    // durable sync says nothing about the commits that must survive.
    CHECK(syncs >= static_cast<std::size_t>(2 * (ROUNDS / DURABLE_EVERY)));
    CHECK(WriterTestHook::extents(*writer).held == 0);
    REQUIRE(header_at.size() == record_at.size() + 1);

    const dstd::Vector<NamespaceSpec> specs = {
        fold_spec("sums", FoldKind::SumI64), durable_spec("durable"),
        put_spec("raw", 0), put_spec("big", 0)};

    // One directory and one file per checking thread, truncated before every
    // image: a fresh directory per image would be several thousand trees.
    const auto image_dir_of = [&](std::size_t checker) {
        dstd::Path image_dir = dir.path() / dstd::fmt<"images-{}">(checker);
        REQUIRE(dstd::fs::create_directories(image_dir).has_value());
        return image_dir;
    };
    // No REQUIRE in here: a throw would end the process on a checking thread.
    const auto dump_of = [&](const dstd::Path& image_dir,
                             dstd::StringView bytes) {
        write_bytes((image_dir / file_name).str(), bytes);
        auto snapshot = store::engine::Snapshot::open(image_dir.str());
        if (!snapshot.has_value()) {
            Dumped refused;
            refused.error = dstd::fmt<"open {}">(
                static_cast<int>(snapshot.error().condition()));
            return refused;
        }
        return dump_snapshot(*snapshot, specs);
    };

    // The references: R_m is the in-order image of the first m commits, with
    // the header of the m-th commit and every extent of the log. A commit's
    // header is written right after its record, so the m-th header names the
    // m-th record.
    const dstd::Path reference_dir = image_dir_of(0);
    dstd::Vector<dstd::String> texts;
    dstd::Vector<Dump> refs;
    for (std::size_t m = 0; m <= record_at.size(); ++m) {
        dstd::Vector<dstd::Pair<std::size_t, std::uint64_t>> applied;
        if (m >= 1) {
            const std::size_t at = header_at[m - 1];
            applied.emplace_back(at, whole_size(log[at]));
        }
        for (std::size_t c = 0; c < m; ++c) {
            applied.emplace_back(record_at[c], whole_size(log[record_at[c]]));
        }
        for (std::size_t i = 0; i < log.size(); ++i) {
            // Every extent of the log and every big value of it: a write no
            // applied record names cannot change a dump, and both are written
            // once and never rewritten.
            if (log[i].kind == engine::io_fault::WriteKind::Extent ||
                log[i].kind == engine::io_fault::WriteKind::Big) {
                applied.emplace_back(i, whole_size(log[i]));
            }
        }
        Dumped dumped =
            dump_of(reference_dir, render_image(applied, log, final_bytes));
        REQUIRE(dumped.ok);
        texts.push_back(dumped.text());
        refs.push_back(std::move(dumped.dump));
    }

    const CrashModel model = build_model(log, record_at, final_bytes);

    // Durable placement from the log itself: a commit that names a durable copy
    // has a sync after every write before its record and after its header. A
    // writer that syncs in the wrong place fails here, though m_lo would pass.
    const auto sync_between = [&](std::size_t begin, std::size_t end) {
        for (std::size_t i = begin; i < end; ++i) {
            if (is_sync(log[i])) return true;
        }
        return false;
    };
    std::size_t durable_commits = 0;
    for (std::size_t c = 0; c < record_at.size(); ++c) {
        const auto sequence_extents = model.extents.find(c + 1);
        if (sequence_extents == model.extents.end()) continue;
        bool names_durable = false;
        for (const auto& write : sequence_extents->second) {
            if (model.durable_copies.count(write.second) != 0) {
                names_durable = true;
            }
        }
        if (!names_durable) continue;
        ++durable_commits;
        // Only this commit's own blocks: an extent of a later commit can be
        // reserved after the sync and before this record.
        std::size_t last_data = 0;
        for (const auto& write : sequence_extents->second) {
            last_data = std::max(last_data, write.first);
        }
        const auto sequence_bigs = model.big_blocks.find(c + 1);
        if (sequence_bigs != model.big_blocks.end()) {
            for (const std::size_t write : sequence_bigs->second) {
                last_data = std::max(last_data, write);
            }
        }
        CHECK_MESSAGE(sync_between(last_data, record_at[c]),
                      "no sync before durable record " << c + 1);
        const std::size_t next =
            c + 1 < record_at.size() ? record_at[c + 1] : log.size();
        CHECK_MESSAGE(sync_between(header_at[c], next),
                      "no sync after the header of durable record " << c + 1);
    }
    CHECK(durable_commits >= static_cast<std::size_t>(ROUNDS / DURABLE_EVERY));
    const auto range_texts = [&](std::size_t lo, std::size_t hi) {
        const auto first = static_cast<std::ptrdiff_t>(lo);
        const auto last = static_cast<std::ptrdiff_t>(hi) + 1;
        return dstd::Vector<dstd::String>(texts.begin() + first,
                                          texts.begin() + last);
    };

    struct VariantStats {
        const char* name;
        std::size_t images = 0;
        std::size_t min_m = 0;
        std::size_t max_m = 0;
        bool have_m = false;
        bool lowered = false;
    };
    VariantStats stats[4] = {{"in-order", 0, 0, 0, false, false},
                             {"torn", 0, 0, 0, false, false},
                             {"lost", 0, 0, 0, false, false},
                             {"reordered", 0, 0, 0, false, false}};

    // Guards `stats`, `failures` and `reported`.
    std::mutex stats_mutex;
    std::size_t failures = 0;
    std::size_t reported = 0;
    std::atomic<std::size_t> header_inversions{0};
    std::atomic<std::size_t> header_scans{0};
    std::atomic<std::size_t> whole_file_skips{0};
    std::atomic<std::size_t> lost_with_copies{0};
    std::atomic<std::size_t> big_dropped{0};
    std::atomic<std::size_t> durable_lost{0};
    std::atomic<std::size_t> durable_kept_images{0};
    std::atomic<std::size_t> summary_records_lost{0};

    // `exact` is the one m an image must reach when the tear left no usable
    // header, and SIZE_MAX when any m in the range will do. `expected` holds
    // the dump the image must equal for m from `lo` up.
    const auto verify =
        [&](const dstd::Path& image_dir, std::size_t which, std::size_t kill,
            std::size_t lo, dstd::Span<const dstd::String> expected,
            dstd::StringView image, std::size_t exact) -> std::size_t {
        const std::size_t hi = lo + expected.size() - 1;
        Dumped dumped = dump_of(image_dir, image);
        if (lo > 0 && dumped.skipped > 0) ++whole_file_skips;
        const dstd::String text = dumped.text();
        std::size_t seen = SIZE_MAX;
        for (std::size_t i = 0; i < expected.size(); ++i) {
            if (expected[i] != text) continue;
            seen = lo + i;
        }
        const bool matched = seen != SIZE_MAX;
        const std::lock_guard<std::mutex> lock(stats_mutex);
        VariantStats& stat = stats[which];
        ++stat.images;
        if (matched) {
            if (!stat.have_m) {
                stat.min_m = seen;
                stat.max_m = seen;
                stat.have_m = true;
            } else {
                stat.min_m = std::min(stat.min_m, seen);
                stat.max_m = std::max(stat.max_m, seen);
            }
            if (seen < hi) stat.lowered = true;
        }
        const bool ok = matched && (exact == SIZE_MAX || seen == exact);
        if (!ok) {
            ++failures;
            if (reported < FAILURE_REPORTS) {
                ++reported;
                const dstd::Path root =
                    dstd::fs::temp_directory() / "dftu_store_crash_failure";
                CHECK(dstd::fs::create_directories(root).has_value());
                const dstd::String tag = dstd::fmt<"{}-k{}">(stat.name, kill);
                write_bytes((root / dstd::fmt<"{}.dfs">(tag)).str(), image);
                write_bytes((root / dstd::fmt<"{}.log">(tag)).str(),
                            log_text(log));
                std::printf(
                    "crash image failed: variant=%s kill=%zu m_lo=%zu m_hi=%zu "
                    "exact=%zu matched=%d seen=%zu read=%s, image and log in "
                    "%s\n",
                    stat.name, kill, lo, hi, exact, matched ? 1 : 0, seen,
                    dumped.ok ? "ok" : dumped.error.c_str(), root.c_str());
            }
            CHECK_MESSAGE(ok, "variant " << dstd::String(stat.name) << " kill "
                                         << kill << " m_lo " << lo << " m_hi "
                                         << hi << " exact " << exact
                                         << " matched " << matched << " seen "
                                         << seen);
        }
        return seen;
    };

    const std::size_t step = SANITIZED ? 4 : 1;
    std::atomic<std::size_t> next_kill{0};
    const auto check_kills = [&](const dstd::Path& image_dir) {
        for (std::size_t k = next_kill.fetch_add(step); k <= log.size();
             k = next_kill.fetch_add(step)) {
            const std::size_t from = unsynced_from(log, k);
            const std::size_t m_lo = records_below(record_at, from);
            const std::size_t m_hi = records_below(record_at, k);

            // a. every write of the prefix, in order, whole.
            dstd::Vector<dstd::Pair<std::size_t, std::uint64_t>> applied;
            applied.reserve(k);
            for (std::size_t i = 0; i < k; ++i) {
                applied.emplace_back(i, whole_size(log[i]));
            }
            // Every write is whole, so the reader reaches the newest record, or
            // the one before it when the header of the newest is not written
            // yet.
            const std::size_t in_order_lo =
                std::max(m_lo, m_hi == 0 ? std::size_t{0} : m_hi - 1);
            verify(image_dir, 0, k, in_order_lo, range_texts(in_order_lo, m_hi),
                   render_image(applied, log, final_bytes), SIZE_MAX);

            // b. the last unsynced write keeps a prefix. The write is the last
            // one applied, so no applied record names it. A torn header leaves
            // a crc that does not cover its content, so the reader must fall
            // back to the scan and reach every whole record of the prefix.
            const std::size_t tear = last_write_below(log, k);
            if (tear < k && tear >= from) {
                std::mt19937_64 rng(seed_of(k, 1, 0));
                const std::uint64_t keep = torn_prefix(log[tear], rng);
                applied.clear();
                for (std::size_t i = 0; i < k; ++i) {
                    applied.emplace_back(i,
                                         i == tear ? keep : whole_size(log[i]));
                }
                const bool torn_header =
                    log[tear].kind == engine::io_fault::WriteKind::Header;
                // A prefix below the crc field leaves the previous header, crc
                // and all, and below the tail fields it leaves the new crc over
                // the old tail. Only a prefix that covers the crc field makes
                // the header fail its crc, and then the reader has to scan.
                const bool scan_needed =
                    torn_header && keep >= HEADER_CRC_BYTES;
                const std::size_t exact = scan_needed ? m_hi : SIZE_MAX;
                if (scan_needed) ++header_scans;
                verify(image_dir, 1, k, m_lo, range_texts(m_lo, m_hi),
                       render_image(applied, log, final_bytes), exact);
            }

            // c. an unsynced write is lost with probability 1/2, once per seed.
            // A lost extent leaves the copies of the record that names it
            // unreadable, and a lost big value leaves its segment pointing at
            // gone bytes.
            for (std::size_t seed = 0; seed < LOST_SEEDS; ++seed) {
                std::mt19937_64 rng(seed_of(k, 2, seed));
                dstd::Vector<char> dropped(log.size(), 0);
                bool dropped_extent = false;
                dstd::Vector<dstd::Pair<std::size_t, std::uint64_t>> kept;
                kept.reserve(k);
                for (std::size_t i = 0; i < k; ++i) {
                    const engine::io_fault::Event& event = log[i];
                    const bool droppable = !is_sync(event) && i >= from;
                    if (droppable && (rng() % 2) == 0) {
                        dropped[i] = 1;
                        if (event.kind == engine::io_fault::WriteKind::Extent) {
                            dropped_extent = true;
                        }
                        if (event.kind == engine::io_fault::WriteKind::Big)
                            ++big_dropped;
                        continue;
                    }
                    kept.emplace_back(i, whole_size(event));
                }
                const LostOracle oracle =
                    lost_oracle(model, refs, dropped, record_at, m_lo, m_hi);
                durable_lost += oracle.durable_lost;
                summary_records_lost += oracle.summary_records_lost;
                if (dropped_extent && oracle.durable_kept > 0)
                    ++durable_kept_images;
                const std::size_t seen =
                    verify(image_dir, 2, k, m_lo, oracle.expected,
                           render_image(kept, log, final_bytes), SIZE_MAX);
                if (seen != SIZE_MAX && seen - m_lo < oracle.lost.size() &&
                    oracle.lost[seen - m_lo] > 0) {
                    ++lost_with_copies;
                }
            }

            // d. the unsynced writes in a random order, once per seed. The
            // second seed reverses them. Only the header is written at an
            // offset twice, so only the order of the headers can change what
            // the file says.
            for (std::size_t seed = 0; seed < REORDER_SEEDS; ++seed) {
                std::mt19937_64 rng(seed_of(k, 3, seed));
                dstd::Vector<std::size_t> order;
                order.reserve(k);
                dstd::Vector<std::size_t> shuffled;
                for (std::size_t i = 0; i < k; ++i) {
                    if (i < from) {
                        order.push_back(i);
                    } else {
                        shuffled.push_back(i);
                    }
                }
                std::shuffle(shuffled.begin(), shuffled.end(), rng);
                if (seed != 0) std::reverse(shuffled.begin(), shuffled.end());
                order.insert(order.end(), shuffled.begin(), shuffled.end());
                dstd::Vector<dstd::Pair<std::size_t, std::uint64_t>> reordered;
                reordered.reserve(order.size());
                std::size_t highest_header = 0;
                bool inverted = false;
                for (const std::size_t i : order) {
                    if (log[i].kind == engine::io_fault::WriteKind::Header &&
                        !is_sync(log[i])) {
                        if (highest_header > i) inverted = true;
                        highest_header = std::max(highest_header, i);
                    }
                    reordered.emplace_back(i, whole_size(log[i]));
                }
                if (inverted) ++header_inversions;
                verify(image_dir, 3, k, m_lo, range_texts(m_lo, m_hi),
                       render_image(reordered, log, final_bytes), SIZE_MAX);
            }
        }
    };
    const std::size_t checkers = std::clamp<std::size_t>(
        dstd::Thread::hardware_concurrency(), 1, MAX_CHECKERS);
    dstd::Vector<dstd::Thread> threads;
    for (std::size_t c = 0; c < checkers; ++c) {
        threads.emplace_back([&check_kills, image_dir = image_dir_of(c)] {
            check_kills(image_dir);
        });
    }
    for (dstd::Thread& thread : threads) thread.join();

    for (const VariantStats& stat : stats) {
        std::printf("crash variant %s: images=%zu m=%zu..%zu lowered=%d\n",
                    stat.name, stat.images, stat.min_m, stat.max_m,
                    stat.lowered ? 1 : 0);
    }
    std::printf(
        "crash lost coverage: images_with_lost_copies=%zu bigs_dropped=%zu "
        "durable_kept_images=%zu durable_lost=%zu summary_records_lost=%zu\n",
        lost_with_copies.load(), big_dropped.load(), durable_kept_images.load(),
        durable_lost.load(), summary_records_lost.load());

    CHECK(failures == 0);
    CHECK(header_inversions.load() > 0);
    CHECK(header_scans.load() > 0);
    for (const VariantStats& stat : stats) {
        CHECK(stat.images > 0);
    }
    CHECK(stats[1].lowered);
    CHECK(stats[2].lowered);
    CHECK(stats[3].lowered);
    CHECK(stats[0].have_m);
    // A copy that lost its extent reads Bad in at least one image, a big value
    // is dropped in at least one, a durable copy the writer synced before its
    // record is never one of them, and no image is skipped whole once a commit
    // is durable.
    CHECK(lost_with_copies.load() > 0);
    CHECK(big_dropped.load() > 0);
    CHECK(durable_lost.load() == 0);
    // A commit record a checkpoint summary names is lost in at least one
    // image, and its copies read Bad there.
    CHECK(summary_records_lost.load() > 0);
    CHECK(durable_kept_images.load() > 0);
    CHECK(whole_file_skips.load() == 0);
}
