// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/committer.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/writer.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <store/test_support.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iterator>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <variant>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

constexpr std::uint32_t EXTENT = 4096;

// A sanitizer build runs under a ctest timeout of 120 s (ASan) or 300 s (TSan)
// and makes a commit tens of times slower, so the thread and batch counts of
// the two large cases shrink there. Each case keeps its shape and every
// assertion. Only the number of batches differs.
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

NamespaceSpec durable_spec(dstd::StringView name, bool durable) {
    NamespaceSpec spec;
    spec.name = dstd::String(name);
    spec.format_version = 0;
    spec.fold = FoldKind::None;
    spec.durable = durable;
    return spec;
}

dstd::String scope_path(int index) {
    return dstd::fmt<"/data/file-{}.dft">(index);
}

engine::WriterOptions store_options(std::uint32_t extent_size,
                                    std::uint64_t commit_bytes,
                                    std::chrono::milliseconds commit_interval) {
    engine::WriterOptions options;
    options.extent_size = extent_size;
    options.commit_bytes = commit_bytes;
    options.commit_interval = commit_interval;
    options.host = dstd::String("host");
    options.label = dstd::String("label");
    return options;
}

engine::WriterOptions manual_options(std::uint32_t extent_size) {
    return store_options(extent_size, std::uint64_t{1} << 40,
                         std::chrono::hours(1));
}

/// commit() with the retry the writer documents, for a caller that is not a
/// coroutine: on Busy it waits for space() on the store runtime and commits
/// the same batch again, since a Busy commit left the batch whole.
dstd::Expected<void, dstd::Error> commit_waiting(engine::Writer& writer,
                                                 Batch&& batch) {
    for (;;) {
        auto committed = writer.commit(std::move(batch));
        if (committed.has_value() ||
            !committed.error().is_code(engine::WriterErrc::Busy)) {
            return committed;
        }
        dftu_utils_test::ok(store_runtime().submit(writer.space()).get());
    }
}

dstd::Path copy_out(dstd::StringView source,
                    const dftu_utils_test::ScopedTestDir& target,
                    dstd::StringView name) {
    const dstd::String bytes =
        dftu_utils_test::ok(dstd::fs::read_file(dstd::Path(source)));
    dftu_utils_test::ok(dstd::fs::write_file(target.file(name), bytes));
    return target.path();
}

std::size_t record_count(dstd::PathView path) {
    auto reader = engine::DataFileReader::open(dstd::Path(path));
    if (!reader) return 0;
    return reader->records_read();
}

/// Every extent ref a file holds names a copy the same file announces, so a
/// byte copy of it never holds an extent whose items are still to come.
void check_extent_refs_announced(dstd::PathView path) {
    auto reader = engine::DataFileReader::open(dstd::Path(path));
    REQUIRE(reader.has_value());
    dstd::Vector<std::uint32_t> copies;
    for (const store::engine::CopyItem& copy : reader->index().copies) {
        copies.push_back(copy.local_id);
    }
    for (const store::engine::IndexedExtentRef& extent :
         reader->index().extent_refs) {
        for (const store::engine::ExtentSegment& segment :
             extent.ref.segments) {
            REQUIRE(std::find(copies.begin(), copies.end(), segment.copy_id) !=
                    copies.end());
        }
    }
}

dstd::String batch_key(int index) {
    const dstd::String digits = dstd::to_string(index);
    return dstd::fmt<"b{}{}-k">(dstd::String(3 - digits.size(), '0'), digits);
}

}  // namespace

TEST_CASE("many threads commit and one close keeps every key and every sum") {
    constexpr int THREADS = SANITIZED ? 8 : 32;
    constexpr int BATCHES = SANITIZED ? 60 : 500;
    constexpr int KEYS = 3;
    constexpr int FOLD_KEYS = 2;
    constexpr int SCOPES = 4;

    dftu_utils_test::ScopedTestDir dir("store_concurrent_many");
    auto writer = make_writer(dir, store_options(64 * 1024, 256 * 1024,
                                                 std::chrono::milliseconds(5)));

    const engine::NamespaceId raw_a = require_ns(*writer, put_spec("raw-a", 0));
    const engine::NamespaceId raw_b = require_ns(*writer, put_spec("raw-b", 1));
    const engine::NamespaceId sums =
        require_ns(*writer, fold_spec("sums", FoldKind::SumI64));

    const auto scope_of = [](int thread, int batch) {
        return scope_path((thread * 31 + batch * 7) % SCOPES);
    };
    const auto key_of = [](int thread, int batch, int key) {
        return dstd::fmt<"t{}-b{}-k{}">(thread, batch, key);
    };
    const auto value_of = [](dstd::StringView tag, int thread, int batch,
                             int key) {
        return dstd::fmt<"{}-{}-{}-{}">(tag, thread, batch, key);
    };
    const auto fold_key = [](int key) { return dstd::fmt<"m{}">(key); };

    RowsByScope expected_a;
    RowsByScope expected_b;
    dstd::Map<dstd::String, std::int64_t> expected_sum;
    for (int t = 0; t < THREADS; ++t) {
        for (int b = 0; b < BATCHES; ++b) {
            const dstd::String scope = scope_of(t, b);
            for (int k = 0; k < KEYS; ++k) {
                expected_a[{scope, key_of(t, b, k)}] = value_of("a", t, b, k);
                expected_b[{scope, key_of(t, b, k)}] = value_of("b", t, b, k);
            }
            for (int k = 0; k < FOLD_KEYS; ++k) {
                expected_sum[fold_key(k)] += t + 1;
            }
        }
    }

    std::atomic<bool> failed{false};
    dstd::Vector<dstd::Thread> workers;
    workers.reserve(THREADS);
    for (int t = 0; t < THREADS; ++t) {
        workers.emplace_back([&, t] {
            for (int b = 0; b < BATCHES; ++b) {
                const ScopeKey scope = file_scope(scope_of(t, b));
                Batch a = writer->batch(raw_a, scope, 0);
                Batch other = writer->batch(raw_b, scope, 0);
                Batch sum = writer->batch(sums, scope, 0);
                for (int k = 0; k < KEYS; ++k) {
                    const dstd::String key = key_of(t, b, k);
                    const dstd::String first = value_of("a", t, b, k);
                    const dstd::String second = value_of("b", t, b, k);
                    a.put(view_of(key), view_of(first));
                    other.put(view_of(key), view_of(second));
                }
                for (int k = 0; k < FOLD_KEYS; ++k) {
                    const dstd::String value = i64_bytes(t + 1);
                    const dstd::String key = fold_key(k);
                    sum.fold(view_of(key), view_of(value));
                }
                if (!commit_waiting(*writer, std::move(a)).has_value())
                    failed = true;
                if (!commit_waiting(*writer, std::move(other)).has_value())
                    failed = true;
                if (!commit_waiting(*writer, std::move(sum)).has_value())
                    failed = true;
            }
        });
    }
    for (dstd::Thread& worker : workers) worker.join();
    REQUIRE_FALSE(failed.load());

    auto closed = close_writer(*writer);
    REQUIRE(closed.has_value());

    auto snapshot = open_snapshot(dir.path());

    check_rows(*snapshot, put_spec("raw-a", 0), expected_a);

    check_rows(*snapshot, put_spec("raw-b", 1), expected_b);

    check_sums(*snapshot, fold_spec("sums", FoldKind::SumI64), expected_sum);
}

TEST_CASE("a data file opens at each moment of its first commits") {
    constexpr int FILES = SANITIZED ? 100 : 500;
    constexpr int KEYS = 60;
    dftu_utils_test::ScopedTestDir dir("store_concurrent_first");
    const NamespaceSpec spec = put_spec("first", 0);
    const ScopeKey scope = file_scope("/data/first.dft");
    int refused = 0;
    for (int file = 0; file < FILES; ++file) {
        // A commit for each extent that fills.
        auto writer =
            make_writer(dir, store_options(EXTENT, 1, std::chrono::hours(1)));
        const engine::NamespaceId space = require_ns(*writer, spec);
        std::atomic<bool> done{false};
        dstd::Thread worker([&] {
            for (int b = 0; b < 3; ++b) {
                Batch entries = writer->batch(space, scope, 0);
                for (int k = 0; k < KEYS; ++k) {
                    const dstd::String key = dstd::fmt<"{}{}">(batch_key(b), k);
                    entries.put(view_of(key), view_of(key));
                }
                commit_waiting(*writer, std::move(entries)).discard();
            }
            close_writer(*writer).discard();
            done = true;
        });
        const dstd::Path path(writer->path());
        for (bool last = false; !last;) {
            last = done;
            if (!engine::DataFileReader::open(path)) ++refused;
        }
        worker.join();
    }
    CHECK(refused == 0);
}

TEST_CASE("a batch appears whole or not at all in a snapshot taken mid-write") {
    constexpr int THREADS = SANITIZED ? 6 : 16;
    constexpr int BATCHES = SANITIZED ? 8 : 12;
    constexpr int KEYS = SANITIZED ? 400 : 2000;

    dftu_utils_test::ScopedTestDir dir("store_concurrent_atomic");
    dftu_utils_test::ScopedTestDir copies("store_concurrent_atomic_copies");
    auto writer = make_writer(
        dir, store_options(EXTENT, 256 * 1024, std::chrono::milliseconds(5)));
    const NamespaceSpec spec = put_spec("atomic", 0);
    const engine::NamespaceId space = require_ns(*writer, spec);
    const ScopeKey scope = file_scope("/data/atomic.dft");
    const dstd::String file_name = dstd::String(writer->name());

    std::atomic<int> next_batch{0};
    std::atomic<int> running{THREADS};
    std::atomic<bool> failed{false};
    dstd::Vector<dstd::Thread> workers;
    workers.reserve(THREADS);
    for (int t = 0; t < THREADS; ++t) {
        workers.emplace_back([&] {
            for (;;) {
                const int batch = next_batch.fetch_add(1);
                if (batch >= THREADS * BATCHES) break;
                Batch entries = writer->batch(space, scope, 0);
                for (int k = 0; k < KEYS; ++k) {
                    const dstd::String key =
                        dstd::fmt<"{}{}">(batch_key(batch), k);
                    const dstd::String value = dstd::fmt<"v{}-{}">(batch, k);
                    entries.put(view_of(key), view_of(value));
                }
                if (!commit_waiting(*writer, std::move(entries)).has_value()) {
                    failed = true;
                }
            }
            --running;
        });
    }

    std::size_t ready_samples = 0;
    std::size_t visible_samples = 0;
    const auto sample = [&] {
        const dstd::Path copy =
            copy_out(dstd::String(writer->path()), copies, file_name);
        check_extent_refs_announced(copies.file(file_name));
        auto snapshot = engine::Snapshot::open(copy);
        if (!snapshot.has_value() ||
            snapshot->state(spec, scope) != ScopeState::Ready) {
            return;
        }
        ++ready_samples;
        auto cursor = snapshot->scan_all(spec, {}, {});
        dstd::Map<int, std::size_t> per_batch;
        while (!cursor.at_end()) {
            auto value = cursor.value();
            REQUIRE(value.has_value());
            const dstd::String key = to_std(cursor.key());
            REQUIRE(key.size() > 4);
            const int batch = dftu_utils_test::to_number<int>(key.substr(1, 3));
            ++per_batch[batch];
            cursor.next();
        }
        for (const auto& entry : per_batch) {
            REQUIRE(entry.second == static_cast<std::size_t>(KEYS));
        }
        visible_samples += per_batch.empty() ? 0 : 1;
    };
    while (running.load() > 0) sample();
    for (int i = 0; i < 3; ++i) sample();

    for (dstd::Thread& worker : workers) worker.join();
    REQUIRE_FALSE(failed.load());
    CHECK(ready_samples > 0);
    CHECK(visible_samples > 0);

    auto closed = close_writer(*writer);
    REQUIRE(closed.has_value());

    auto snapshot = open_snapshot(dir.path());
    REQUIRE(snapshot->state(spec, scope) == ScopeState::Ready);
    auto cursor = snapshot->scan_all(spec, {}, {});
    dstd::Map<int, std::size_t> per_batch;
    while (!cursor.at_end()) {
        auto value = cursor.value();
        REQUIRE(value.has_value());
        const int batch =
            dftu_utils_test::to_number<int>(to_std(cursor.key()).substr(1, 3));
        ++per_batch[batch];
        cursor.next();
    }
    REQUIRE(per_batch.size() == static_cast<std::size_t>(THREADS * BATCHES));
    for (const auto& entry : per_batch) {
        CHECK(entry.second == static_cast<std::size_t>(KEYS));
    }
}

TEST_CASE("flush makes a committed batch visible in a byte copy") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_flush");
    dftu_utils_test::ScopedTestDir copies("store_concurrent_flush_copies");
    auto writer = make_writer(dir, manual_options(EXTENT));
    const NamespaceSpec spec = put_spec("flush", 0);
    auto created = add_ns(*writer, spec);
    const ScopeKey scope = file_scope("/data/flush.dft");

    Batch entries = writer->batch(*created, scope, 0);
    for (int k = 0; k < 5; ++k) {
        const dstd::String key = dstd::fmt<"k{}">(k);
        const dstd::String value = dstd::fmt<"v{}">(k);
        entries.put(view_of(key), view_of(value));
    }
    REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());

    auto flushed = flush_writer(*writer);
    REQUIRE(flushed.has_value());

    const dstd::Path copy = copy_out(dstd::String(writer->path()), copies,
                                     dstd::String(writer->name()));
    auto snapshot = open_snapshot(copy);
    REQUIRE(snapshot->state(spec, scope) == ScopeState::Ready);
    for (int k = 0; k < 5; ++k) {
        const dstd::String key = dstd::fmt<"k{}">(k);
        const dstd::String expected = dstd::fmt<"v{}">(k);
        check_text(*snapshot, spec, scope, key, expected);
    }

    auto closed = close_writer(*writer);
    REQUIRE(closed.has_value());
}

static dstd::Vector<std::uint8_t> read_range(dstd::PathView path,
                                             std::uint64_t offset,
                                             std::size_t length) {
    const dstd::String text = dftu_utils_test::read_text(path);
    if (offset >= text.size()) return {};
    const std::size_t count =
        std::min(length, text.size() - static_cast<std::size_t>(offset));
    return dstd::Vector<std::uint8_t>(
        text.begin() + static_cast<std::ptrdiff_t>(offset),
        text.begin() + static_cast<std::ptrdiff_t>(offset + count));
}

/// True when the record the file's header names as its tail holds an extent ref
/// with a segment whose key range is exactly `key`. Reading the tail record
/// alone keeps the check off the rest of the file, which grows while it runs.
static bool marker_recorded(dstd::PathView path, dstd::StringView key) {
    const dstd::Vector<std::uint8_t> header =
        read_range(path, 0, store::engine::FILE_HEADER_BYTES);
    if (header.size() < store::engine::FILE_HEADER_BYTES) return false;
    const std::size_t tail_at = 48 + dstd::read_u16_le(header.data() + 44) +
                                dstd::read_u16_le(header.data() + 46);
    const std::uint64_t tail = dstd::read_u64_le(header.data() + tail_at);
    const dstd::Vector<std::uint8_t> prefix = read_range(path, tail, 16);
    if (prefix.size() != 16) return false;
    const std::size_t record_bytes =
        40 + dstd::read_u32_le(prefix.data() + 12) + 4;
    const dstd::Vector<std::uint8_t> bytes =
        read_range(path, tail, record_bytes);
    if (bytes.size() != record_bytes) return false;
    auto record = store::engine::decode_record(
        dstd::ByteView{bytes.data(), bytes.size()});
    if (!record.has_value() || record->offset != tail) return false;
    for (const store::engine::RecordItem& item : record->items) {
        const auto* ref = std::get_if<store::engine::ExtentRefItem>(&item);
        if (ref == nullptr) continue;
        for (const store::engine::ExtentSegment& segment : ref->segments) {
            if (segment.first_key.size() != key.size() ||
                segment.last_key.size() != key.size()) {
                continue;
            }
            if (std::memcmp(segment.first_key.data(), key.data(), key.size()) !=
                0) {
                continue;
            }
            if (std::memcmp(segment.last_key.data(), key.data(), key.size()) !=
                0) {
                continue;
            }
            return true;
        }
    }
    return false;
}

TEST_CASE("flush holds every batch committed before it under other threads") {
    // Many small segments cost the sealing append a sort, so the window between
    // the seal of an extent and the submit of its write is one a flush meets.
    // A flush that counts a sealed extent only from its submit would return
    // without recording the extent that holds the marker.
    constexpr std::uint32_t RACE_EXTENT = 64 * 1024;
    constexpr std::uint32_t BACKGROUND = 4;
    constexpr int ROUNDS = SANITIZED ? 40 : 200;
    constexpr int KEYS = 2;
    // Bounded so a slow build cannot pile up data that the final close then
    // spends minutes encoding. The rounds still race live background commits.
    constexpr std::uint64_t BACKGROUND_BATCHES = SANITIZED ? 400 : 20000;

    dftu_utils_test::ScopedTestDir dir("store_concurrent_flush_race");
    auto writer = make_writer(dir, manual_options(RACE_EXTENT));
    const NamespaceSpec spec = put_spec("raced", 0);
    const engine::NamespaceId space = require_ns(*writer, spec);
    const ScopeKey background_scope = file_scope("/data/background.dft");
    const ScopeKey marker_scope = file_scope("/data/marker.dft");
    const dstd::String value = "value";

    std::atomic<bool> stop{false};
    std::atomic<bool> failed{false};
    dstd::Vector<dstd::Thread> writers;
    writers.reserve(BACKGROUND);
    for (std::uint32_t t = 0; t < BACKGROUND; ++t) {
        writers.emplace_back([&, t] {
            std::uint64_t count = 0;
            while (!stop.load(std::memory_order_acquire) &&
                   count < BACKGROUND_BATCHES) {
                Batch entries = writer->batch(space, background_scope, 0);
                for (int k = 0; k < KEYS; ++k) {
                    const dstd::String key =
                        dstd::fmt<"t{}-{}-{}">(t, count, k);
                    entries.put(view_of(key), view_of(value));
                }
                if (!commit_waiting(*writer, std::move(entries)).has_value()) {
                    failed.store(true, std::memory_order_release);
                }
                ++count;
            }
        });
    }

    const dstd::String path = dstd::String(writer->path());
    int missing = 0;
    int first_missing = -1;
    for (int round = 0; round < ROUNDS; ++round) {
        const dstd::String key = dstd::fmt<"marker-{}">(round);
        Batch marker = writer->batch(space, marker_scope, 0);
        marker.put(view_of(key), view_of(value));
        REQUIRE(commit_waiting(*writer, std::move(marker)).has_value());
        flush_ok(*writer);

        if (!marker_recorded(path, key)) {
            if (first_missing < 0) first_missing = round;
            ++missing;
        }
    }

    stop.store(true, std::memory_order_release);
    for (dstd::Thread& worker : writers) worker.join();
    CHECK_FALSE(failed.load());
    INFO("first missing marker: " << first_missing);
    CHECK(missing == 0);

    close_ok(*writer);
}

TEST_CASE("every extent ref carries the sequence of the record that holds it") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_ref_sequence");
    auto writer = make_writer(dir, manual_options(EXTENT));
    const NamespaceSpec spec = put_spec("sequences", 0);
    auto created = add_ns(*writer, spec);
    const ScopeKey scope = file_scope("/data/sequences.dft");
    const dstd::String value(700, 'r');

    constexpr int ROUNDS = 12;
    for (int round = 0; round < ROUNDS; ++round) {
        Batch entries = writer->batch(*created, scope, 0);
        for (int k = 0; k < 3; ++k) {
            const dstd::String key = dstd::fmt<"r{}-{}">(round, k);
            entries.put(view_of(key), view_of(value));
        }
        REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
        flush_ok(*writer);
    }
    close_ok(*writer);

    const dstd::String path = dstd::String(writer->path());
    const dstd::Vector<std::uint8_t> file = read_file(path);
    std::size_t refs = 0;
    for (std::size_t offset = store::engine::FILE_HEADER_BYTES;
         offset + 40U <= file.size();
         offset += store::engine::FILE_HEADER_BYTES) {
        auto record = store::engine::decode_record(
            dstd::ByteView{file.data() + offset, file.size() - offset});
        if (!record.has_value() || record->offset != offset) continue;
        // The footer repeats the items of the chain, so it carries the sequence
        // each extent ref was first recorded under, not its own.
        if (record->kind == store::engine::RecordKind::Footer) continue;
        for (const store::engine::RecordItem& item : record->items) {
            const auto* ref = std::get_if<store::engine::ExtentRefItem>(&item);
            if (ref == nullptr) continue;
            ++refs;
            CHECK(ref->sequence == record->sequence);
        }
    }
    CHECK(refs >= ROUNDS);

    auto reader = engine::DataFileReader::open(dstd::Path(path));
    REQUIRE(reader.has_value());
    CHECK(reader->index().last_sequence ==
          static_cast<std::uint64_t>(ROUNDS) + 1U);
}

TEST_CASE(
    "group commit by size writes a record once enough extent bytes wait") {
    constexpr std::uint64_t COMMIT_BYTES = 128 * 1024;
    // A 5000-byte value makes each batch a segment longer than an extent, so
    // every batch is written as its own run. The commit size counts its raw
    // segment bytes, about 5 KB, so 16 batches stay below COMMIT_BYTES and 40
    // pass it.
    constexpr int QUIET_BATCHES = 16;
    constexpr int HELD_BATCHES = 40;

    dftu_utils_test::ScopedTestDir dir("store_concurrent_size");
    dftu_utils_test::ScopedTestDir copies("store_concurrent_size_copies");
    auto writer = make_writer(
        dir, store_options(EXTENT, COMMIT_BYTES, std::chrono::hours(1)));
    const NamespaceSpec spec = put_spec("sized", 0);
    auto created = add_ns(*writer, spec);
    const ScopeKey scope = file_scope("/data/sized.dft");
    const dstd::String file_name = dstd::String(writer->name());
    const dstd::String big_value(5000, 'x');

    int extent = 0;
    const auto commit_extent = [&] {
        const dstd::String key = dstd::fmt<"p{}">(extent);
        Batch entries = writer->batch(*created, scope, 0);
        entries.put(view_of(key), view_of(big_value));
        REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
        ++extent;
    };
    // The record is in the file as soon as its pwrite returns, so the reader
    // of the live file sees it. A byte copy adds an fd and a race to that.
    const auto records_now = [&] {
        return record_count(dstd::String(writer->path()));
    };

    for (int i = 0; i < QUIET_BATCHES; ++i) commit_extent();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    CHECK(records_now() == 0);

    for (int i = QUIET_BATCHES; i < HELD_BATCHES; ++i) commit_extent();
    bool appeared = false;
    for (int attempt = 0; attempt < 200 && !appeared; ++attempt) {
        if (records_now() >= 1) {
            appeared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    CHECK(appeared);

    auto closed = close_writer(*writer);
    REQUIRE(closed.has_value());
}

TEST_CASE("group commit by time writes a record without flush") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_time");
    dftu_utils_test::ScopedTestDir copies("store_concurrent_time_copies");
    auto writer =
        make_writer(dir, store_options(EXTENT, std::uint64_t{1} << 40,
                                       std::chrono::milliseconds(50)));
    const NamespaceSpec spec = put_spec("timed", 0);
    auto created = add_ns(*writer, spec);
    const ScopeKey scope = file_scope("/data/timed.dft");
    const dstd::String file_name = dstd::String(writer->name());

    Batch entries = writer->batch(*created, scope, 0);
    const dstd::String key = "only";
    const dstd::String big_value(5000, 'y');
    entries.put(view_of(key), view_of(big_value));
    REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());

    const dstd::String source = dstd::String(writer->path());
    const auto started = dstd::steady_now();
    bool appeared = false;
    while (dstd::steady_now() - started < std::chrono::seconds(1)) {
        if (record_count(source) >= 1) {
            appeared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    CHECK(appeared);

    auto closed = close_writer(*writer);
    REQUIRE(closed.has_value());
}

TEST_CASE(
    "a durable namespace syncs per group commit and a volatile one at close") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_durable");
    engine::CommitterTestHook::reset();

    auto writer = make_writer(dir, manual_options(EXTENT));
    const engine::NamespaceId durable =
        require_ns(*writer, durable_spec("durable", true));
    const engine::NamespaceId volatile_space =
        require_ns(*writer, durable_spec("volatile", false));
    const ScopeKey scope = file_scope("/data/durable.dft");

    const auto commit = [&](engine::NamespaceId space, dstd::StringView key) {
        Batch entries = writer->batch(space, scope, 0);
        entries.put(view_of(key), view_of(dstd::String("value")));
        REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
    };

    commit(durable, "d1");
    flush_ok(*writer);
    CHECK(engine::CommitterTestHook::syncs() == 2);

    commit(volatile_space, "v1");
    flush_ok(*writer);
    CHECK(engine::CommitterTestHook::syncs() == 2);

    commit(durable, "d2");
    flush_ok(*writer);
    CHECK(engine::CommitterTestHook::syncs() == 4);

    close_ok(*writer);
    CHECK(engine::CommitterTestHook::syncs() == 4);
}

TEST_CASE(
    "a record of a cutoff leaves later durable items queued and syncs none") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_cutoff");
    engine::CommitterTestHook::reset();

    auto writer = make_writer(dir, manual_options(EXTENT));
    const engine::NamespaceId durable =
        require_ns(*writer, durable_spec("durable", true));
    const ScopeKey scope = file_scope("/data/cutoff.dft");
    const auto commit_settled = [&](dstd::StringView key) {
        Batch entries = writer->batch(durable, scope, 0);
        entries.put(view_of(key), view_of(dstd::String("value")));
        REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
        REQUIRE(store_runtime().submit(writer->settle()).get().has_value());
    };

    commit_settled("d1");
    const std::uint64_t cutoff = writer->cutoff();
    REQUIRE(writer->sync_queued(cutoff).has_value());
    const std::uint64_t synced = engine::CommitterTestHook::syncs();
    CHECK(synced == 1);
    // A durable item queued after the sync is not part of this record.
    commit_settled("d2");
    REQUIRE(writer->record_shown_presynced(cutoff).has_value());
    CHECK(engine::CommitterTestHook::syncs() == synced);
    CHECK_FALSE(writer->shown_pending(cutoff));
    CHECK(writer->shown_pending());
    // One sync covers the record, and a second call finds it covered.
    REQUIRE(writer->sync_recorded().has_value());
    CHECK(engine::CommitterTestHook::syncs() == synced + 1);
    REQUIRE(writer->sync_recorded().has_value());
    CHECK(engine::CommitterTestHook::syncs() == synced + 1);
    flush_ok(*writer);
    close_ok(*writer);
}

TEST_CASE("one publish of several building copies writes one record") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_publish_many");
    engine::CommitterTestHook::reset();

    auto writer = make_writer(dir, manual_options(EXTENT));
    auto first = writer->add_namespace(durable_spec("first", true));
    auto second = writer->add_namespace(durable_spec("second", true));
    REQUIRE(first.has_value());
    REQUIRE(second.has_value());
    const ScopeKey scope = file_scope("/data/publish.dft");
    const ScopeKey other = file_scope("/data/publish_other.dft");

    for (const engine::NamespaceId space : {*first, *second}) {
        Batch entries = writer->building_batch(space, scope, 1);
        put_text(entries, "k", "v");
        REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
    }
    Batch entries = writer->building_batch(*first, other, 1);
    put_text(entries, "k", "v");
    REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
    flush_ok(*writer);
    const std::uint64_t before = engine::CommitterTestHook::syncs();

    const engine::ChangeKind ready = engine::ChangeKind::Ready;
    const engine::CopyChange targets[] = {
        {*first, &scope, 1, nullptr, ready, false, 1},
        {*second, &scope, 2, nullptr, ready, false, 1},
        {*first, &other, 3, nullptr, ready, false, 1}};
    REQUIRE(writer->apply(targets).has_value());
    flush_ok(*writer);
    // The extents were synced by the first flush, so the one record syncs
    // once, after it is written.
    CHECK(engine::CommitterTestHook::syncs() - before == 1);

    auto snapshot = open_snapshot(dir.path());
    CHECK(snapshot->copy_info(durable_spec("first", true), scope).state ==
          ScopeState::Ready);
    CHECK(
        snapshot->copy_info(durable_spec("second", true), scope).params_hash ==
        2);
    CHECK(snapshot->copy_info(durable_spec("first", true), other).state ==
          ScopeState::Ready);
    close_ok(*writer);
}

TEST_CASE("one apply of a drop, a fail and a publish writes one record") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_apply_mixed");
    engine::CommitterTestHook::reset();

    auto writer = make_writer(dir, manual_options(EXTENT));
    auto dropped = writer->add_namespace(durable_spec("dropped", true));
    auto failed = writer->add_namespace(durable_spec("failed", true));
    auto built = writer->add_namespace(durable_spec("built", true));
    REQUIRE(dropped.has_value());
    REQUIRE(failed.has_value());
    REQUIRE(built.has_value());
    const ScopeKey scope = file_scope("/data/apply.dft");

    for (const engine::NamespaceId space : {*dropped, *failed}) {
        Batch entries = writer->batch(space, scope, 1);
        put_text(entries, "k", "old");
        REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
    }
    Batch entries = writer->building_batch(*built, scope, 1);
    put_text(entries, "k", "new");
    REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
    flush_ok(*writer);

    auto before = open_snapshot(dir.path());
    const std::uint64_t syncs = engine::CommitterTestHook::syncs();

    const engine::CopyChange changes[] = {
        {*dropped, &scope, 0, nullptr, engine::ChangeKind::Dropped},
        {*failed, &scope, 4, nullptr, engine::ChangeKind::Failed},
        {*built, &scope, 6, nullptr, engine::ChangeKind::Ready, false, 1}};
    REQUIRE(writer->apply(changes).has_value());
    flush_ok(*writer);
    // The extents were synced by the first flush, so the one record syncs
    // once, after it is written.
    CHECK(engine::CommitterTestHook::syncs() - syncs == 1);

    auto after = open_snapshot(dir.path());
    CHECK(after->copy_info(durable_spec("dropped", true), scope).state ==
          ScopeState::Absent);
    const auto failed_info =
        after->copy_info(durable_spec("failed", true), scope);
    CHECK(failed_info.state == ScopeState::Failed);
    CHECK(failed_info.params_hash == 4);
    const auto built_info =
        after->copy_info(durable_spec("built", true), scope);
    CHECK(built_info.state == ScopeState::Ready);
    CHECK(built_info.params_hash == 6);

    CHECK(before->copy_info(durable_spec("dropped", true), scope).state ==
          ScopeState::Ready);
    CHECK(before->copy_info(durable_spec("failed", true), scope).state ==
          ScopeState::Ready);
    CHECK(before->copy_info(durable_spec("built", true), scope).state !=
          ScopeState::Ready);
    close_ok(*writer);
}

TEST_CASE("an apply with one bad change applies nothing") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_apply_bad");
    auto writer = make_writer(dir, manual_options(EXTENT));
    auto space = writer->add_namespace(durable_spec("space", true));
    auto other = writer->add_namespace(durable_spec("other", true));
    REQUIRE(space.has_value());
    REQUIRE(other.has_value());
    const ScopeKey scope = file_scope("/data/ready.dft");
    const ScopeKey unbuilt = file_scope("/data/unbuilt.dft");

    Batch plain = writer->batch(*space, scope, 0);
    put_text(plain, "k", "v");
    REQUIRE(commit_waiting(*writer, std::move(plain)).has_value());
    flush_ok(*writer);

    const engine::CopyChange no_building[] = {
        {*space, &scope, 0, nullptr, engine::ChangeKind::Dropped},
        {*other, &unbuilt, 0, nullptr, engine::ChangeKind::Ready, false, 1}};
    CHECK_FALSE(writer->apply(no_building).has_value());
    const engine::CopyChange twice[] = {
        {*space, &scope, 0, nullptr, engine::ChangeKind::Dropped},
        {*space, &scope, 3, nullptr, engine::ChangeKind::Failed}};
    CHECK_FALSE(writer->apply(twice).has_value());
    const engine::CopyChange no_scope[] = {
        {*space, &scope, 0, nullptr, engine::ChangeKind::Dropped},
        {*other, nullptr, 0, nullptr, engine::ChangeKind::Failed}};
    CHECK_FALSE(writer->apply(no_scope).has_value());
    const engine::CopyChange unknown[] = {
        {*space, &scope, 0, nullptr, engine::ChangeKind::Dropped},
        {engine::NamespaceId{99}, &scope, 0, nullptr,
         engine::ChangeKind::Failed}};
    CHECK_FALSE(writer->apply(unknown).has_value());
    flush_ok(*writer);

    auto snapshot = open_snapshot(dir.path());
    CHECK(snapshot->copy_info(durable_spec("space", true), scope).state ==
          ScopeState::Ready);
    CHECK(snapshot->copy_info(durable_spec("other", true), unbuilt).state ==
          ScopeState::Absent);

    const engine::CopyChange fine[] = {
        {*space, &scope, 0, nullptr, engine::ChangeKind::Dropped}};
    REQUIRE(writer->apply(fine).has_value());
    close_ok(*writer);
}

TEST_CASE("a publish with one bad target publishes nothing") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_publish_bad");
    auto writer = make_writer(dir, manual_options(EXTENT));
    auto space = add_ns(*writer, durable_spec("space", true));
    const ScopeKey building = file_scope("/data/building.dft");
    const ScopeKey ready = file_scope("/data/ready.dft");

    Batch staged = writer->building_batch(*space, building, 1);
    put_text(staged, "k", "v");
    REQUIRE(commit_waiting(*writer, std::move(staged)).has_value());
    Batch plain = writer->batch(*space, ready, 0);
    put_text(plain, "k", "v");
    REQUIRE(commit_waiting(*writer, std::move(plain)).has_value());
    flush_ok(*writer);

    const engine::ChangeKind kind = engine::ChangeKind::Ready;
    const engine::CopyChange targets[] = {
        {*space, &building, 1, nullptr, kind, false, 1},
        {*space, &ready, 1, nullptr, kind, false, 1}};
    CHECK_FALSE(writer->apply(targets).has_value());
    const engine::CopyChange twice[] = {
        {*space, &building, 1, nullptr, kind, false, 1},
        {*space, &building, 1, nullptr, kind, false, 1}};
    CHECK_FALSE(writer->apply(twice).has_value());
    flush_ok(*writer);

    auto snapshot = open_snapshot(dir.path());
    CHECK(snapshot->copy_info(durable_spec("space", true), building).state !=
          ScopeState::Ready);
    REQUIRE(writer->apply({targets, 1}).has_value());
    close_ok(*writer);
}

TEST_CASE("two builds of one scope each publish only their own copy") {
    using Rows = dstd::Vector<dstd::Pair<dstd::String, dstd::String>>;
    constexpr std::uint64_t FIRST = 11;
    constexpr std::uint64_t SECOND = 12;
    constexpr std::uint64_t ABANDONED = 13;
    dftu_utils_test::ScopedTestDir dir("store_concurrent_owned_builds");
    auto writer = make_writer(dir, manual_options(EXTENT));
    auto space = add_ns(*writer, durable_spec("space", true));
    const NamespaceSpec spec = durable_spec("space", true);
    const ScopeKey scope = file_scope("/data/owned.dft");

    // The batches of the two builds interleave, as two builds of one file
    // that stage before they publish do.
    Batch first = writer->building_batch(*space, scope, FIRST);
    put_text(first, "a", "first");
    put_text(first, "both", "first");
    commit_ok(*writer, std::move(first));
    Batch second = writer->building_batch(*space, scope, SECOND);
    put_text(second, "b", "second");
    put_text(second, "both", "second");
    commit_ok(*writer, std::move(second));
    Batch more = writer->building_batch(*space, scope, FIRST);
    put_text(more, "a2", "first");
    put_text(more, "gone", "first");
    commit_ok(*writer, std::move(more));
    // An erase hides keys of its own build's copy only.
    auto erased =
        writer->erase(*space, scope, view_of("gone"), view_of("gonf"), FIRST);
    REQUIRE(erased.has_value());
    CHECK(*erased);
    // A build that staged nothing has nothing to hide.
    erased = writer->erase(*space, scope, view_of("b"), view_of("c"), 99);
    REQUIRE(erased.has_value());
    CHECK(*erased);
    flush_ok(*writer);
    CHECK(open_snapshot(dir.path())->copy_info(spec, scope).state ==
          ScopeState::Absent);

    engine::CopyChange publish_second{*space, &scope, 2, nullptr};
    publish_second.build = SECOND;
    REQUIRE(writer->apply({&publish_second, 1}).has_value());
    flush_ok(*writer);
    {
        auto snapshot = open_snapshot(dir.path());
        CHECK(scan_all(*snapshot, spec, scope) ==
              Rows{{"b", "second"}, {"both", "second"}});
        CHECK(snapshot->copy_info(spec, scope).params_hash == 2);
    }

    // The build that publishes last wins whole, and is not refused.
    engine::CopyChange publish_first{*space, &scope, 1, nullptr};
    publish_first.build = FIRST;
    REQUIRE(writer->apply({&publish_first, 1}).has_value());
    flush_ok(*writer);
    const Rows first_rows{{"a", "first"}, {"a2", "first"}, {"both", "first"}};
    {
        auto snapshot = open_snapshot(dir.path());
        CHECK(scan_all(*snapshot, spec, scope) == first_rows);
        CHECK(snapshot->copy_info(spec, scope).params_hash == 1);
    }
    CHECK_FALSE(writer->apply({&publish_first, 1}).has_value());

    // An abandoned build leaves nothing another publish can take.
    Batch dropped = writer->building_batch(*space, scope, ABANDONED);
    put_text(dropped, "c", "abandoned");
    commit_ok(*writer, std::move(dropped));
    writer->abandon(ABANDONED);
    engine::CopyChange publish_abandoned{*space, &scope, 3, nullptr};
    publish_abandoned.build = ABANDONED;
    CHECK_FALSE(writer->apply({&publish_abandoned, 1}).has_value());
    close_ok(*writer);

    // A reader of the closed file sees the last published copy, and none of
    // the building ones.
    auto reopened = open_snapshot(dir.path());
    CHECK(scan_all(*reopened, spec, scope) == first_rows);
    CHECK(reopened->copy_info(spec, scope).params_hash == 1);
}

TEST_CASE("drops and failures from many threads keep the generation rules") {
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 10;
    constexpr int KEYS = 3;

    dftu_utils_test::ScopedTestDir dir("store_concurrent_generations");
    auto writer = make_writer(dir, store_options(64 * 1024, 256 * 1024,
                                                 std::chrono::milliseconds(5)));
    const NamespaceSpec spec = put_spec("generations", 0);
    const engine::NamespaceId space = require_ns(*writer, spec);

    const auto scope_of = [](int thread) { return scope_path(thread + 10); };
    const auto key_of = [](int thread, int round, int key) {
        return dstd::fmt<"t{}-r{}-k{}">(thread, round, key);
    };

    std::atomic<bool> failed{false};
    dstd::Vector<dstd::Thread> workers;
    workers.reserve(THREADS);
    for (int t = 0; t < THREADS; ++t) {
        workers.emplace_back([&, t] {
            const ScopeKey scope = file_scope(scope_of(t));
            const auto commit_round = [&](int round) {
                Batch entries = writer->batch(space, scope, 0);
                for (int k = 0; k < KEYS; ++k) {
                    const dstd::String key = key_of(t, round, k);
                    entries.put(view_of(key), view_of(key));
                }
                if (!commit_waiting(*writer, std::move(entries)).has_value()) {
                    failed = true;
                }
            };
            for (int round = 0; round < ROUNDS; ++round) {
                commit_round(round);
                if (!writer->drop(space, scope).has_value()) failed = true;
                if (!writer->fail(space, scope, 0).has_value()) failed = true;
                commit_round(round);
            }
        });
    }
    for (dstd::Thread& worker : workers) worker.join();
    REQUIRE_FALSE(failed.load());

    close_ok(*writer);

    const dstd::String path = dstd::String(writer->path());
    dstd::Vector<std::uint64_t> generations = copy_generations(path);
    const dstd::Vector<std::uint64_t> drops = drop_generations(path);
    generations.insert(generations.end(), drops.begin(), drops.end());
    std::sort(generations.begin(), generations.end());

    // The commit that follows a drop takes the next generation, and the one
    // after a failure the next again, so one round adds three: the first commit
    // of the next round finds its copy still live and reuses it.
    const std::uint64_t last_generation = 3 * ROUNDS + 1;
    dstd::Vector<std::uint64_t> expected;
    for (int t = 0; t < THREADS; ++t) {
        for (std::uint64_t generation = 1; generation <= last_generation;
             ++generation) {
            expected.push_back(generation);
        }
    }
    std::sort(expected.begin(), expected.end());
    // A footer repeats the items of the chain, so a generation may be read
    // twice. Every generation of every scope appears and no other one does.
    generations.erase(std::unique(generations.begin(), generations.end()),
                      generations.end());
    dstd::Vector<std::uint64_t> distinct_expected;
    for (std::uint64_t generation = 1; generation <= last_generation;
         ++generation) {
        distinct_expected.push_back(generation);
    }
    CHECK(generations == distinct_expected);

    auto snapshot = open_snapshot(dir.path());
    for (int t = 0; t < THREADS; ++t) {
        const ScopeKey scope = file_scope(scope_of(t));
        REQUIRE(snapshot->state(spec, scope) == ScopeState::Ready);
        auto cursor = snapshot->scan(spec, scope, {}, {});
        const dstd::Vector<ScopedRow> rows = collect_scoped(cursor);
        REQUIRE(rows.size() == static_cast<std::size_t>(KEYS));
        dstd::Vector<dstd::String> keys;
        for (const ScopedRow& row : rows) keys.push_back(row.key);
        std::sort(keys.begin(), keys.end());
        dstd::Vector<dstd::String> expected_keys;
        for (int k = 0; k < KEYS; ++k) {
            expected_keys.push_back(key_of(t, ROUNDS - 1, k));
        }
        std::sort(expected_keys.begin(), expected_keys.end());
        CHECK(keys == expected_keys);
    }
}

TEST_CASE("a writer destroyed without close drains its extent writes") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_teardown");
    const std::uint64_t before = engine::CommitterTestHook::live_batches();
    {
        auto writer = make_writer(dir, manual_options(EXTENT));
        const NamespaceSpec spec = put_spec("teardown", 0);
        auto created = add_ns(*writer, spec);
        const ScopeKey scope = file_scope("/data/teardown.dft");
        // A value longer than an extent makes every batch a run of its own, so
        // writes are in flight while the writer is destroyed, and the last one
        // stays in an open extent no record names.
        const dstd::String big_value(5000, 't');
        for (int i = 0; i < 64; ++i) {
            Batch entries = writer->batch(*created, scope, 0);
            entries.put(view_of(dstd::fmt<"k{}">(i)), view_of(big_value));
            REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
        }
        Batch open_extent = writer->batch(*created, scope, 0);
        put_text(open_extent, "open", "value");
        REQUIRE(commit_waiting(*writer, std::move(open_extent)).has_value());
        CHECK(engine::CommitterTestHook::live_batches() > before);

        writer.reset();
    }
    // A completion that lands after the destructor would write into the batch
    // it carries, so every batch is gone once it returned.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    CHECK(engine::CommitterTestHook::live_batches() == before);
}

TEST_CASE("a failed extent write deletes the batches of its extent") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_failed_extent");
    const std::uint64_t before = engine::CommitterTestHook::live_batches();
    auto writer = make_writer(dir, manual_options(EXTENT));
    const NamespaceSpec spec = put_spec("failed_extent", 0);
    auto created = add_ns(*writer, spec);
    const ScopeKey scope = file_scope("/data/failed_extent.dft");

    Batch entries = writer->batch(*created, scope, 0);
    put_text(entries, "key", "value");
    REQUIRE(commit_waiting(*writer, std::move(entries)).has_value());
    CHECK(engine::CommitterTestHook::live_batches() == before + 1);

    store::engine::DataFileWriterTestHook::reopen_read_only(
        store::engine::WriterTestHook::file(*writer),
        dstd::String(writer->path()));
    auto flushed = flush_writer(*writer);
    REQUIRE_FALSE(flushed.has_value());
    CHECK(flushed.error().is(dstd::Condition::Io));
    CHECK(engine::CommitterTestHook::live_batches() == before);
}

TEST_CASE("a failed record write latches for commit, flush and close") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_latch");
    engine::CommitterTestHook::reset();
    auto writer = make_writer(dir, manual_options(EXTENT));
    const NamespaceSpec spec = put_spec("latched", 0);
    const engine::NamespaceId space = require_ns(*writer, spec);
    const ScopeKey scope = file_scope("/data/latched.dft");

    const auto commit_one = [&](dstd::StringView key) {
        Batch entries = writer->batch(space, scope, 0);
        entries.put(view_of(key), view_of(dstd::String("value")));
        return commit_waiting(*writer, std::move(entries));
    };

    REQUIRE(commit_one("first").has_value());

    engine::CommitterTestHook::fail_next_record(true);
    auto flushed = flush_writer(*writer);
    REQUIRE_FALSE(flushed.has_value());
    CHECK(flushed.error().is(dstd::Condition::Io));

    auto committed = commit_one("second");
    REQUIRE_FALSE(committed.has_value());
    CHECK(committed.error().is(dstd::Condition::Io));

    auto flushed_again = flush_writer(*writer);
    REQUIRE_FALSE(flushed_again.has_value());
    CHECK(flushed_again.error().is(dstd::Condition::Io));

    auto closed = close_writer(*writer);
    REQUIRE_FALSE(closed.has_value());
    CHECK(closed.error().is(dstd::Condition::Io));
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

/// Stops the first pass of a committer probe until release, and notes each
/// wait of an end of the data file for a lock.
struct EndGate {
    std::mutex mutex;
    std::condition_variable changed;
    bool stopped = false;
    bool released = false;
    int waits = 0;
};

EndGate& end_gate() {
    static EndGate gate;
    return gate;
}

void reset_end_gate() {
    EndGate& gate = end_gate();
    std::lock_guard<std::mutex> lock(gate.mutex);
    gate.stopped = false;
    gate.released = false;
    gate.waits = 0;
}

void stop_at_gate() {
    EndGate& gate = end_gate();
    std::unique_lock<std::mutex> lock(gate.mutex);
    if (gate.stopped) return;
    gate.stopped = true;
    gate.changed.notify_all();
    gate.changed.wait(lock, [&] { return gate.released; });
}

void note_end_wait() {
    EndGate& gate = end_gate();
    std::lock_guard<std::mutex> lock(gate.mutex);
    ++gate.waits;
    gate.changed.notify_all();
}

bool wait_gate(bool EndGate::* flag) {
    EndGate& gate = end_gate();
    std::unique_lock<std::mutex> lock(gate.mutex);
    return gate.changed.wait_for(lock, std::chrono::seconds(60),
                                 [&] { return gate.*flag; });
}

bool wait_end_wait() {
    EndGate& gate = end_gate();
    std::unique_lock<std::mutex> lock(gate.mutex);
    return gate.changed.wait_for(lock, std::chrono::seconds(60),
                                 [&] { return gate.waits > 0; });
}

void release_gate() {
    EndGate& gate = end_gate();
    {
        std::lock_guard<std::mutex> lock(gate.mutex);
        gate.released = true;
    }
    gate.changed.notify_all();
}

void commit_durable(engine::Writer& writer, engine::NamespaceId space,
                    dstd::StringView key) {
    Batch entries = writer.batch(space, file_scope("/data/end.dft"), 0);
    entries.put(view_of(key), view_of(dstd::String("value")));
    REQUIRE(commit_waiting(writer, std::move(entries)).has_value());
}

}  // namespace

TEST_CASE("an abandon of the data file waits for a record in flight") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_abandon_waits");
    engine::CommitterTestHook::reset();
    auto writer = make_writer(dir, manual_options(EXTENT));
    const engine::NamespaceId durable =
        require_ns(*writer, durable_spec("durable", true));
    commit_durable(*writer, durable, "d1");
    reset_end_gate();
    // The flush holds the commit lock between its drain and its record.
    engine::g_pending_drain_probe.store(&stop_at_gate);
    engine::g_release_wait_probe.store(&note_end_wait);
    std::atomic<int> flushed{-1};
    dstd::Thread flusher(
        [&] { flushed.store(flush_writer(*writer).has_value() ? 1 : 0); });
    REQUIRE(wait_gate(&EndGate::stopped));
    engine::g_pending_drain_probe.store(nullptr);
    std::atomic<int> abandoned{-1};
    dstd::Thread abandoner(
        [&] { abandoned.store(writer->abandon_file().has_value() ? 1 : 0); });
    CHECK(wait_end_wait());
    CHECK(abandoned.load() == -1);
    release_gate();
    flusher.join();
    abandoner.join();
    engine::g_release_wait_probe.store(nullptr);
    CHECK(flushed.load() == 1);
    CHECK(abandoned.load() >= 0);
    close_writer(*writer).discard();
}

TEST_CASE("the footer blocks wait for the sync of a record") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_blocks_wait");
    engine::CommitterTestHook::reset();
    auto writer = make_writer(dir, manual_options(EXTENT));
    const engine::NamespaceId durable =
        require_ns(*writer, durable_spec("durable", true));
    commit_durable(*writer, durable, "d1");
    REQUIRE(store_runtime().submit(writer->settle()).get().has_value());
    REQUIRE(writer->record_shown_presynced(writer->cutoff()).has_value());
    reset_end_gate();
    // The ticket sync of the record holds the sync lock and has not synced.
    engine::g_ticket_sync_probe.store(&stop_at_gate);
    engine::g_release_wait_probe.store(&note_end_wait);
    std::atomic<int> synced{-1};
    dstd::Thread syncer(
        [&] { synced.store(writer->sync_recorded().has_value() ? 1 : 0); });
    REQUIRE(wait_gate(&EndGate::stopped));
    engine::g_ticket_sync_probe.store(nullptr);
    std::atomic<int> closed{-1};
    dstd::Thread closer([&] {
        auto records = store_runtime().submit(writer->close_records()).get();
        if (!records) {
            closed.store(0);
            return;
        }
        closed.store(writer->close_blocks().has_value() ? 1 : 0);
    });
    CHECK(wait_end_wait());
    CHECK(closed.load() == -1);
    release_gate();
    syncer.join();
    closer.join();
    engine::g_release_wait_probe.store(nullptr);
    CHECK(synced.load() == 1);
    CHECK(closed.load() == 1);
    REQUIRE(writer->close_footer().has_value());
    writer->close_release();
}

TEST_CASE("a queued sync that a close covered returns without a sync") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_queued_covered");
    engine::CommitterTestHook::reset();
    auto writer = make_writer(dir, manual_options(EXTENT));
    const engine::NamespaceId durable =
        require_ns(*writer, durable_spec("durable", true));
    commit_durable(*writer, durable, "d1");
    REQUIRE(store_runtime().submit(writer->settle()).get().has_value());
    const std::uint64_t cutoff = writer->cutoff();
    reset_end_gate();
    // The queued sync found a durable item and has not taken the sync lock.
    engine::g_queued_sync_probe.store(&stop_at_gate);
    std::atomic<int> synced{-1};
    dstd::Thread syncer(
        [&] { synced.store(writer->sync_queued(cutoff).has_value() ? 1 : 0); });
    REQUIRE(wait_gate(&EndGate::stopped));
    engine::g_queued_sync_probe.store(nullptr);
    // The whole close runs: its blocks sync the item and the file goes.
    REQUIRE(store_runtime().submit(writer->close_records()).get().has_value());
    REQUIRE(writer->close_blocks().has_value());
    REQUIRE(writer->close_footer().has_value());
    writer->close_release();
    const std::uint64_t syncs = engine::CommitterTestHook::syncs();
    release_gate();
    syncer.join();
    CHECK(synced.load() == 1);
    CHECK(engine::CommitterTestHook::syncs() == syncs);
}

TEST_CASE("a record after an abandon of the data file is refused") {
    dftu_utils_test::ScopedTestDir dir("store_concurrent_record_refused");
    engine::CommitterTestHook::reset();
    auto writer = make_writer(dir, manual_options(EXTENT));
    const engine::NamespaceId durable =
        require_ns(*writer, durable_spec("durable", true));
    commit_durable(*writer, durable, "first");
    flush_ok(*writer);
    // The data of this batch is written and its record is not.
    commit_durable(*writer, durable, "second");
    REQUIRE(store_runtime().submit(writer->settle()).get().has_value());
    REQUIRE(writer->shown_pending());
    REQUIRE(writer->abandon_file().has_value());
    // Only the ended file refuses the record, with a typed error. Its
    // items go with the writer, and nothing latched.
    auto flushed = flush_writer(*writer);
    REQUIRE_FALSE(flushed.has_value());
    CHECK(flushed.error().is_code(engine::WriterErrc::Closed));
    CHECK(flush_writer(*writer).has_value());
}
#endif
