// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/crc.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/extent_codec.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/store/scope_directory.h>
#include <dftracer/utils/store/segment.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/writer.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <mmix_lcg.h>
#include <store/test_support.h>
#include <sys/stat.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <optional>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

// Sets the dictionary sample size and training wait for one test case.
class DictLimits {
   public:
    DictLimits(std::size_t sample_bytes, std::uint64_t wait_bytes)
        : sample_(engine::g_dict_sample_bytes.exchange(sample_bytes)),
          wait_(engine::g_dict_wait_bytes.exchange(wait_bytes)) {}
    ~DictLimits() {
        engine::g_dict_sample_bytes.store(sample_);
        engine::g_dict_wait_bytes.store(wait_);
    }
    DictLimits(const DictLimits&) = delete;
    DictLimits& operator=(const DictLimits&) = delete;

   private:
    std::size_t sample_;
    std::uint64_t wait_;
};

constexpr std::uint32_t SMALL_EXTENT = 4096;
constexpr std::size_t HEADER_WRITER_RANDOM_AT = 32;
constexpr std::size_t HEADER_CRC_AT = 12;
constexpr std::size_t KEY_COUNT = 1000;

dstd::String key_of(int index) {
    const dstd::String digits = dstd::to_string(index);
    return dstd::fmt<"key-{}{}">(dstd::String(4 - digits.size(), '0'), digits);
}

dstd::String value_of(int index) { return dstd::fmt<"value-{}">(index); }

void check_hundred_rows_from_100(
    dstd::Span<const dstd::Pair<dstd::String, dstd::String>> rows) {
    REQUIRE(rows.size() == 100);
    for (int i = 0; i < 100; ++i) {
        CHECK(rows[static_cast<std::size_t>(i)].first == key_of(100 + i));
        CHECK(rows[static_cast<std::size_t>(i)].second == value_of(100 + i));
    }
}

dstd::String f64_bytes(double value) {
    dstd::String bytes(8, '\0');
    dstd::write_f64_le(reinterpret_cast<std::uint8_t*>(bytes.data()), value);
    return bytes;
}

double read_f64(dstd::ByteView bytes) {
    return dstd::read_f64_le(
        reinterpret_cast<const std::uint8_t*>(bytes.data()));
}

engine::WriterOptions small_extents() {
    engine::WriterOptions options;
    options.extent_size = SMALL_EXTENT;
    options.host = dstd::String("host");
    options.label = dstd::String("label");
    return options;
}

using test_support::make_writer;

dstd::UniquePtr<engine::Writer> make_writer(
    const dftu_utils_test::ScopedTestDir& dir) {
    return make_writer(dir, small_extents());
}

// `snapshot` reports `scope` as a ready copy of `generation` at `params_hash`,
// holding exactly one source of the three numbers given.
template <class Snapshot>
void check_ready_copy(const Snapshot& snapshot, const NamespaceSpec& spec,
                      const ScopeKey& scope, std::uint64_t generation,
                      std::uint64_t params_hash, const SourceStat& source) {
    const CopyInfo info = snapshot.copy_info(spec, scope);
    CHECK(info.state == ScopeState::Ready);
    CHECK(info.generation == generation);
    CHECK(info.params_hash == params_hash);
    REQUIRE(info.sources.size() == 1);
    CHECK(info.sources[0].mtime == source.mtime);
    CHECK(info.sources[0].size == source.size);
    CHECK(info.sources[0].hash == source.hash);
}

dstd::Vector<store::engine::IndexedExtentRef> extent_refs_of(
    const engine::DataFileReader& reader) {
    auto refs = reader.all_extent_refs();
    REQUIRE(refs.has_value());
    return dstd::Vector<store::engine::IndexedExtentRef>(refs->begin(),
                                                         refs->end());
}

/// The bytes of a data file without its footer and trailer, as a crash before
/// the close leaves them: the reader recovers the commit chain by a scan, and a
/// commit that was not durable counts as not synced.
dstd::Vector<std::uint8_t> without_footer(dstd::Vector<std::uint8_t> bytes) {
    REQUIRE(bytes.size() >= store::engine::FILE_TRAILER_BYTES);
    const std::uint64_t footer = dstd::read_u64_le(
        bytes.data() + bytes.size() - store::engine::FILE_TRAILER_BYTES + 8U);
    REQUIRE(footer >= store::engine::FILE_HEADER_BYTES);
    REQUIRE(footer < bytes.size());
    bytes.resize(static_cast<std::size_t>(footer));
    return bytes;
}

bool is_data_file(const dstd::Path& path) {
    return path.view().extension() == ".dfs";
}

dstd::Path only_data_file(dstd::PathView dir) {
    dstd::Vector<dstd::Path> found;
    for (const auto& entry : dftu_utils_test::list_dir(dir)) {
        if (is_data_file(entry.path)) found.push_back(entry.path);
    }
    REQUIRE(found.size() == 1);
    return found.front();
}

void drop_summary(dstd::PathView dir) {
    dstd::fs::remove(dstd::Path(dir) /
                     dstd::String(store::engine::SUMMARY_FILE_NAME))
        .discard();
}

dstd::Vector<std::uint8_t> with_tail_version(dstd::Vector<std::uint8_t> bytes,
                                             std::uint32_t version) {
    REQUIRE(bytes.size() >= store::engine::FILE_TRAILER_BYTES);
    const std::uint8_t* trailer =
        bytes.data() + bytes.size() - store::engine::FILE_TRAILER_BYTES;
    const std::uint64_t at = dstd::read_u64_le(trailer + 8U);
    const std::uint32_t length = dstd::read_u32_le(trailer + 16U);
    REQUIRE(at + length <= bytes.size());
    auto footer = store::engine::decode_record(dstd::ByteView{
        reinterpret_cast<const std::byte*>(bytes.data() + at), length});
    REQUIRE(footer.has_value());
    bool found = false;
    for (store::engine::RecordItem& item : footer->items) {
        if (auto* tail = std::get_if<store::engine::FileTailPtr>(&item)) {
            (*tail)->format_version = version;
            found = true;
        }
    }
    REQUIRE(found);
    auto encoded = store::engine::encode_record(footer->kind, footer->sequence,
                                                footer->prev_offset,
                                                footer->offset, footer->items);
    REQUIRE(encoded.has_value());
    REQUIRE(encoded->size() <= length);
    std::copy(encoded->begin(), encoded->end(),
              bytes.begin() + static_cast<std::ptrdiff_t>(at));
    return bytes;
}

void rewrite_header_crc(dstd::Vector<std::uint8_t>& bytes) {
    REQUIRE(bytes.size() >= store::engine::FILE_HEADER_BYTES);
    dstd::write_u32_le(bytes.data() + HEADER_CRC_AT, 0);
    const std::uint32_t crc =
        store::engine::crc32(0, bytes.data(), store::engine::FILE_HEADER_BYTES);
    dstd::write_u32_le(bytes.data() + HEADER_CRC_AT, crc);
}

/// Copies `source` into `target` under `name`, with the header writer id and
/// the header crc rewritten so the copy verifies, and without its footer, so
/// the reader takes the writer id from the header.
dstd::Path forge_copy(dstd::StringView source,
                      const dftu_utils_test::ScopedTestDir& target,
                      dstd::StringView name, std::uint64_t writer_random) {
    dstd::Vector<std::uint8_t> bytes = read_file(source);
    REQUIRE(bytes.size() > store::engine::FILE_HEADER_BYTES);
    dstd::write_u64_le(bytes.data() + HEADER_WRITER_RANDOM_AT, writer_random);
    rewrite_header_crc(bytes);
    const dstd::Path path = target.file(name);
    write_file(path, without_footer(bytes));
    return path;
}

std::uint64_t header_writer_random(dstd::PathView path) {
    auto reader = engine::DataFileReader::open(dstd::Path(path));
    REQUIRE(reader.has_value());
    return reader->index().writer_random;
}

std::uint64_t only_copy_generation(dstd::PathView path) {
    auto reader = engine::DataFileReader::open(dstd::Path(path));
    REQUIRE(reader.has_value());
    REQUIRE(reader->index().copies.size() == 1);
    return reader->index().copies[0].generation;
}

void check_generation(const engine::Snapshot& snapshot,
                      dstd::StringView namespace_name, const ScopeKey& scope,
                      std::uint64_t expected) {
    auto listed = snapshot.generations();
    REQUIRE(listed.has_value());
    const dstd::Vector<store::engine::ScopeGeneration>& all = *listed;
    REQUIRE(all.size() == 1);
    CHECK(dstd::String(all[0].namespace_name) == namespace_name);
    CHECK(all[0].format_version == 0);
    CHECK(all[0].scope.kind == scope.kind);
    REQUIRE(all[0].scope.paths.size() == 1);
    CHECK(dstd::String(all[0].scope.paths[0]) == dstd::String(scope.paths[0]));
    CHECK(all[0].generation == expected);
}

dstd::Vector<std::uint8_t> bytes_vector(dstd::StringView bytes) {
    return dstd::Vector<std::uint8_t>(bytes.begin(), bytes.end());
}

dstd::String concat_value(int index) {
    const dstd::String digits = dstd::to_string(index);
    return dstd::fmt<"concat-{}{}">(dstd::String(10 - digits.size(), '0'),
                                    digits);
}

/// What one open of a root read, and a text of every scope state and row, so
/// two opens under different runtimes compare with one string.
struct OpenDump {
    dstd::String text;
    std::size_t files = 0;
    std::size_t extents = 0;
    std::uint64_t read_calls = 0;
    std::uint64_t commits_verified = 0;
    std::uint64_t extents_read = 0;
    std::size_t commits = 0;
    std::uint64_t indexes_read = 0;
    std::uint64_t metadata_blocks_read = 0;
    std::uint64_t page_reads = 0;
};

OpenDump dump_open(const dftu_utils_test::ScopedTestDir& root,
                   const NamespaceSpec& spec,
                   dstd::Span<const ScopeKey> scopes) {
    auto snapshot = open_snapshot(root.path());
    CHECK(snapshot->skipped().empty());
    OpenDump dump;
    dump.files = snapshot->open_stats().files;
    CHECK(snapshot->read_stats().read_calls == 0);
    for (const ScopeKey& scope : scopes) {
        dump.text += dstd::fmt<"state {} {}\n">(
            scope.paths[0], static_cast<int>(snapshot->state(spec, scope)));
        auto cursor =
            snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
        for (const ScopedRow& row : collect_scoped(cursor)) {
            dump.text += dstd::fmt<"{}={}\n">(row.key, row.value);
        }
    }
    dump.read_calls = snapshot->read_stats().read_calls;
    dump.commits_verified = snapshot->read_stats().commits_verified;
    dump.extents_read = snapshot->read_stats().extents_read;
    dump.indexes_read = snapshot->read_stats().indexes_read;
    dump.metadata_blocks_read = snapshot->read_stats().metadata_blocks_read;
    dump.page_reads = snapshot->read_stats().page_reads;
    auto report = snapshot->check();
    REQUIRE(report.has_value());
    dump.commits = report->commits;
    dump.extents = report->blocks;
    return dump;
}

dstd::String write_one_put(const dftu_utils_test::ScopedTestDir& dir,
                           const NamespaceSpec& spec, const ScopeKey& scope,
                           dstd::StringView key, dstd::StringView text) {
    auto writer = make_writer(dir);
    auto id = add_ns(*writer, spec);
    Batch batch = writer->batch(*id, scope, 0);
    batch.put(view_of(key), view_of(text));
    commit_ok(*writer, std::move(batch));
    close_ok(*writer);
    return dstd::String(writer->path());
}

template <class Snapshot>
void check_rows(
    const Snapshot& snapshot, const NamespaceSpec& spec, const ScopeKey& scope,
    std::initializer_list<dstd::Pair<dstd::StringView, dstd::StringView>>
        expected) {
    const auto actual = scan_all(snapshot, spec, scope);
    REQUIRE(actual.size() == expected.size());
    std::size_t index = 0;
    for (const auto& entry : expected) {
        CHECK(actual[index].first == entry.first);
        CHECK(actual[index].second == entry.second);
        ++index;
    }
}

// A store of `dir` whose copy of `scope` failed with `params_hash`.
void write_failed_copy(const dftu_utils_test::ScopedTestDir& dir,
                       const NamespaceSpec& spec, const ScopeKey& scope,
                       std::uint64_t params_hash) {
    auto writer = make_writer(dir);
    auto id = add_ns(*writer, spec);
    REQUIRE(writer->fail(*id, scope, params_hash).has_value());
    close_ok(*writer);
}

// `count` commits, each a batch of one numbered key and value of `scope`.
void commit_numbered(engine::Writer& writer, engine::NamespaceId ns,
                     const ScopeKey& scope, int count, dstd::StringView keys,
                     dstd::StringView values) {
    for (int batch = 1; batch <= count; ++batch) {
        Batch entries = writer.batch(ns, scope, 0);
        const dstd::String key = dstd::fmt<"{}-{}">(keys, batch);
        const dstd::String value = dstd::fmt<"{}-{}">(values, batch);
        put_text(entries, key, value);
        commit_ok(writer, std::move(entries));
    }
}

void write_copy(
    const dftu_utils_test::ScopedTestDir& dir, const NamespaceSpec& spec,
    const ScopeKey& scope,
    std::initializer_list<dstd::Pair<dstd::StringView, dstd::StringView>>
        rows) {
    auto writer = make_writer(dir);
    auto id = add_ns(*writer, spec);
    Batch batch = writer->batch(*id, scope, 0);
    for (const auto& row : rows) put_text(batch, row.first, row.second);
    commit_ok(*writer, std::move(batch));
    close_ok(*writer);
}

template <class Fill>
dstd::Path write_one_batch_file(const dftu_utils_test::ScopedTestDir& dir,
                                std::uint32_t extent_size,
                                const NamespaceSpec& spec,
                                const ScopeKey& scope, Fill fill) {
    engine::WriterOptions options = small_extents();
    options.extent_size = extent_size;
    auto writer = make_writer(dir, options);
    auto id = add_ns(*writer, spec);
    Batch batch = writer->batch(*id, scope, 0);
    fill(batch);
    commit_ok(*writer, std::move(batch));
    flush_ok(*writer);
    dstd::Path path(writer->path());
    close_ok(*writer);
    return path;
}

dstd::String granule_key(std::size_t index) {
    const dstd::String digits = dstd::to_string(index);
    return dstd::fmt<"key-{}{}">(dstd::String(6 - digits.size(), '0'), digits);
}

dstd::Path write_granule_file(const dftu_utils_test::ScopedTestDir& dir,
                              const NamespaceSpec& spec, const ScopeKey& scope,
                              std::size_t key_count, dstd::StringView value) {
    return write_one_batch_file(
        dir, 8U * 1024U * 1024U, spec, scope, [&](Batch& batch) {
            for (std::size_t index = 0; index < key_count; ++index) {
                batch.put(view_of(granule_key(index)), view_of(value));
            }
        });
}

/// The pages of the one extent of the only data file in `path`, which holds
/// `segment_count` segments.
class PagedExtent {
   public:
    PagedExtent(dstd::PathView path, std::size_t segment_count)
        : reader_(open_reader(path)),
          stored_(read_extent(*reader_, segment_count)),
          pages_(open_pages(*stored_)) {}

    store::engine::ExtentPages* operator->() { return &*pages_; }

   private:
    static dstd::Expected<engine::DataFileReader, dstd::Error> open_reader(
        dstd::PathView path) {
        auto reader = engine::DataFileReader::open(dstd::Path(path));
        REQUIRE(reader.has_value());
        return reader;
    }

    static dstd::Expected<dstd::Vector<std::uint8_t>, dstd::Error> read_extent(
        const engine::DataFileReader& reader, std::size_t segment_count) {
        const auto refs = extent_refs_of(reader);
        REQUIRE(refs.size() == 1);
        REQUIRE(refs[0].ref.segments.size() == segment_count);
        auto stored = reader.read_extent(
            {refs[0].ref.offset, refs[0].ref.length, refs[0].ref.crc});
        REQUIRE(stored.has_value());
        return stored;
    }

    static dstd::Expected<store::engine::ExtentPages, dstd::Error> open_pages(
        dstd::Span<const std::uint8_t> stored) {
        auto pages = store::engine::ExtentPages::open(view_of(stored));
        REQUIRE(pages.has_value());
        return pages;
    }

    dstd::Expected<engine::DataFileReader, dstd::Error> reader_;
    dstd::Expected<dstd::Vector<std::uint8_t>, dstd::Error> stored_;
    dstd::Expected<store::engine::ExtentPages, dstd::Error> pages_;
};

// The pages of the only extent of a store of `count` keys, all `value`.
PagedExtent write_granules(const dftu_utils_test::ScopedTestDir& dir,
                           const NamespaceSpec& spec, const ScopeKey& scope,
                           std::size_t count, dstd::StringView value) {
    const dstd::Path path = write_granule_file(dir, spec, scope, count, value);
    PagedExtent pages(path, 1);
    REQUIRE(pages->size() > 4);
    return pages;
}

void commit_tagged(engine::Writer& writer, engine::NamespaceId id,
                   const ScopeKey& scope, dstd::StringView tag, int count) {
    Batch entries = writer.batch(id, scope, 0);
    for (int k = 0; k < count; ++k) {
        const dstd::String key = dstd::fmt<"{}-{}">(tag, key_of(k));
        const dstd::String value = value_of(k);
        entries.put(view_of(key), view_of(value));
    }
    commit_ok(writer, std::move(entries));
}

void commit_keys_as_values(engine::Writer& writer, engine::NamespaceId id,
                           const ScopeKey& scope) {
    Batch batch = writer.batch(id, scope, 0);
    for (const dstd::String key : {"key-a", "key-b", "key-c"}) {
        batch.put(view_of(key), view_of(key));
    }
    commit_ok(writer, std::move(batch));
}

void commit_dropped_then_rewritten(engine::Writer& writer,
                                   engine::NamespaceId id,
                                   const ScopeKey& scope) {
    Batch first = writer.batch(id, scope, 0);
    put_text(first, "key-one", "one");
    commit_ok(writer, std::move(first));
    REQUIRE(writer.drop(id, scope).has_value());
    Batch second = writer.batch(id, scope, 0);
    put_text(second, "key-two", "two");
    commit_ok(writer, std::move(second));
}

void write_scopes_file(const dftu_utils_test::ScopedTestDir& dir,
                       const NamespaceSpec& spec,
                       dstd::Span<const ScopeKey> scopes, int keys,
                       bool flushed) {
    auto writer = make_writer(dir);
    auto id = add_ns(*writer, spec);
    for (const ScopeKey& scope : scopes) {
        Batch entries = writer->batch(*id, scope, 0);
        for (int k = 0; k < keys; ++k) {
            const dstd::String key = dstd::fmt<"b0-{}">(key_of(k));
            const dstd::String value = value_of(k);
            entries.put(view_of(key), view_of(value));
        }
        commit_ok(*writer, std::move(entries));
        if (flushed) flush_ok(*writer);
    }
    close_ok(*writer);
}

void write_scoped_file(const dftu_utils_test::ScopedTestDir& dir,
                       const NamespaceSpec& spec, const ScopeKey& scope,
                       int batches, int keys, bool flushed) {
    auto writer = make_writer(dir);
    auto id = add_ns(*writer, spec);
    const dstd::String prefix = dstd::String(scope.paths[0]);
    for (int batch = 0; batch < batches; ++batch) {
        Batch entries = writer->batch(*id, scope, 0);
        for (int k = 0; k < keys; ++k) {
            const dstd::String key = dstd::fmt<"b{}-{}">(batch, key_of(k));
            const dstd::String value = value_of(k);
            entries.put(view_of(key), view_of(value));
        }
        commit_ok(*writer, std::move(entries));
        if (flushed) flush_ok(*writer);
    }
    close_ok(*writer);
}

dstd::Vector<dstd::Map<dstd::String, dstd::String>> write_many_commits(
    const dftu_utils_test::ScopedTestDir& dir, const NamespaceSpec& spec,
    dstd::Span<const ScopeKey> scopes, int commits) {
    constexpr int PER_COMMIT = 8;
    constexpr int KEY_SPAN = 32;
    dstd::Vector<dstd::Map<dstd::String, dstd::String>> model(scopes.size());
    auto writer = make_writer(dir);
    auto id = add_ns(*writer, spec);
    for (int commit = 0; commit < commits; ++commit) {
        const std::size_t which =
            static_cast<std::size_t>(commit) % scopes.size();
        Batch entries = writer->batch(*id, scopes[which], 0);
        const int base = (commit / static_cast<int>(scopes.size())) * 3 %
                         (KEY_SPAN - PER_COMMIT);
        const dstd::String tag = dstd::fmt<"c{}-">(commit);
        for (int k = 0; k < PER_COMMIT; ++k) {
            const dstd::String key = key_of(base + k);
            const dstd::String value = dstd::fmt<"{}{}">(tag, base + k);
            entries.put(view_of(key), view_of(value));
            model[which][key] = value;
        }
        commit_ok(*writer, std::move(entries));
    }
    close_ok(*writer);
    return model;
}

struct ClosedSegments {
    dstd::Vector<store::engine::BlockHandle> blocks;
    dstd::Vector<std::uint64_t> runs;
};

ClosedSegments closed_segments(const engine::DataFileReader& reader) {
    ClosedSegments found;
    for_each_directory_commit(
        reader, [&found](const store::engine::DirectoryCopy&,
                         const store::engine::DirectoryCommit& commit) {
            found.runs.push_back(commit.sequence);
            const auto known = std::find_if(
                found.blocks.begin(), found.blocks.end(),
                [&commit](const store::engine::BlockHandle& block) {
                    return block.offset == commit.segments.offset;
                });
            if (known == found.blocks.end()) {
                found.blocks.push_back(commit.segments);
            }
        });
    return found;
}

/// A data file of three scopes of 1000 keys, closed with one extent each.
struct ThreeScopeFile {
    dstd::Vector<ScopeKey> scopes = {file_scope("/traces/a.pfw"),
                                     file_scope("/traces/b.pfw"),
                                     file_scope("/traces/c.pfw")};
    dstd::Path path;
    store::engine::ExtentRefItem middle;

    ThreeScopeFile(const dftu_utils_test::ScopedTestDir& dir,
                   const NamespaceSpec& spec) {
        write_scopes_file(dir, spec, scopes, 1000, true);
        path = only_data_file(dir.path());
        auto reader = engine::DataFileReader::open(dstd::Path(path));
        REQUIRE(reader.has_value());
        REQUIRE(extent_refs_of(*reader).size() == 3);
        middle = extent_refs_of(*reader)[1].ref;
    }
};

}  // namespace

TEST_SUITE("index store snapshot") {
    TEST_CASE("scope keys sort by kind and then by paths") {
        const dstd::String a = "/traces/a.pfw";
        const dstd::String b = "/traces/b.pfw";
        const dstd::Vector<dstd::StringView> given = {
            dstd::StringView(b), dstd::StringView(a), dstd::StringView(b)};
        const ScopeKey files = ScopeKey::files(given);
        CHECK(files.kind == store::ScopeKind::Files);
        REQUIRE(files.paths.size() == 2);
        CHECK(dstd::String(files.paths[0]) == a);
        CHECK(dstd::String(files.paths[1]) == b);

        const ScopeKey root = ScopeKey::root();
        const ScopeKey file = file_scope(a);
        CHECK(root.kind == store::ScopeKind::Root);
        CHECK(root.paths.empty());
        CHECK(root < file);
        CHECK(file < files);
        CHECK(file_scope(a) < file_scope(b));
        CHECK(files == ScopeKey::files(given));
        CHECK_FALSE(files == file);
    }

    TEST_CASE("put entries round trip through get and both scans") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_round_trip", "/traces/a.pfw");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        for (int part = 0; part < 2; ++part) {
            Batch batch = writer->batch(*id, scope, 0);
            for (int i = part * 500; i < (part + 1) * 500; ++i) {
                const dstd::String key = key_of(i);
                const dstd::String value = value_of(i);
                batch.put(view_of(key), view_of(value));
            }
            commit_ok(*writer, std::move(batch));
        }
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->skipped().empty());
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);

        for (int i = 0; i < static_cast<int>(KEY_COUNT); ++i) {
            const dstd::String key = key_of(i);
            check_text(*snapshot, spec, scope, key, value_of(i));
        }

        const dstd::String missing = "key-9999";
        check_missing(*snapshot, spec, scope, missing);

        const dstd::String prefix = "key-01";
        auto prefix_cursor = snapshot->scan(spec, scope, view_of(prefix));
        const auto prefix_rows = collect(prefix_cursor);
        check_hundred_rows_from_100(prefix_rows);

        const dstd::String begin = key_of(100);
        const dstd::String end = key_of(200);
        auto range_cursor =
            snapshot->scan(spec, scope, view_of(begin), view_of(end));
        const auto range_rows = collect(range_cursor);
        check_hundred_rows_from_100(range_rows);

        const auto all_rows = scan_all(*snapshot, spec, scope);
        REQUIRE(all_rows.size() == KEY_COUNT);
        for (std::size_t i = 0; i < all_rows.size(); ++i) {
            CHECK(all_rows[i].first == key_of(static_cast<int>(i)));
            CHECK(all_rows[i].second == value_of(static_cast<int>(i)));
        }
    }

    TEST_CASE(
        "a namespace trains two page dictionaries and reads through them") {
        auto [dir, scope, spec] = snapshot_case(
            "snapshot_page_dict", "/traces/dict.pfw", "dftu.test.dict");
        // The first dictionary trains on the first 1 MiB, the second on every
        // eighth page of the 8 MiB after it, and a seal waits for a training
        // after 2 MiB more. 20000 values of 1 KiB hold both; 24000 leave room.
        const DictLimits limits(std::size_t{1} << 20, std::uint64_t{2} << 20);
        constexpr int KEYS = 24000;
        constexpr int PER_BATCH = 200;
        constexpr int PER_BIG_BATCH = 2000;
        const auto dict_key = [](int index) {
            const dstd::String digits = dstd::to_string(index);
            return dstd::fmt<"key-{}{}">(dstd::String(6 - digits.size(), '0'),
                                         digits);
        };
        const auto value = [](int index) {
            dstd::String out;
            std::uint64_t state =
                static_cast<std::uint64_t>(index) * 2654435761U;
            while (out.size() < 1024) {
                state = mmix_lcg_step(state);
                out += dstd::fmt<
                    "{\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":{},\"file\":"
                    "\"/p/lustre/run/{}/data.h5\",\"size\":{}}\n">(
                    state >> 52U, (state >> 20U) % 97U, (state >> 8U) % 65536U);
            }
            return out;
        };

        engine::WriterOptions options;
        options.host = dstd::String("host");
        options.label = dstd::String("label");
        auto writer = make_writer(dir, options);
        auto id = add_ns(*writer, spec);
        int batches = 0;
        for (int first = 0; first < KEYS;) {
            const int count = std::min(
                KEYS - first, ++batches % 10 == 0 ? PER_BIG_BATCH : PER_BATCH);
            Batch batch = writer->batch(*id, scope, 0);
            for (int i = first; i < first + count; ++i) {
                const dstd::String key = dict_key(i);
                const dstd::String bytes = value(i);
                batch.put(view_of(key), view_of(bytes));
            }
            auto committed = writer->commit(std::move(batch));
            REQUIRE_MESSAGE(
                committed.has_value(),
                (committed ? dstd::String()
                           : dstd::String(committed.error().message())));
            first += count;
        }
        flush_ok(*writer);

        {
            auto open = open_snapshot(dir.path());
            for (int i = 0; i < KEYS; i += 997) {
                const dstd::String key = dict_key(i);
                check_text(*open, spec, scope, key, value(i));
            }
        }
        close_ok(*writer);

        const dstd::Path path = only_data_file(dir.path());
        auto report = store::engine::space_report(dstd::Path(path));
        REQUIRE(report.has_value());
        CHECK(report->dicts == 2);
        CHECK(report->pages_dict > report->pages / 2);
        CHECK(report->dict_bytes > 0);
        CHECK(report->header_bytes + report->extent_bytes +
                  report->record_bytes + report->gap_bytes +
                  report->segment_block_bytes + report->items_block_bytes +
                  report->directory_leaf_bytes +
                  report->directory_separator_bytes + report->footer_bytes +
                  report->dict_bytes ==
              report->file_bytes);

        {
            auto snapshot = open_snapshot(dir.path());
            CHECK(snapshot->skipped().empty());
            const auto rows = scan_all(*snapshot, spec, scope);
            REQUIRE(rows.size() == static_cast<std::size_t>(KEYS));
            bool all_equal = true;
            for (std::size_t i = 0; i < rows.size(); ++i) {
                if (rows[i].first != dict_key(static_cast<int>(i)) ||
                    rows[i].second != value(static_cast<int>(i))) {
                    all_equal = false;
                }
            }
            CHECK(all_equal);
        }

        // Damaged dictionaries fail the reads of the pages that need them.
        // Every dictionary is damaged, so the check does not depend on which
        // one a page's extent took.
        auto opened = engine::DataFileReader::open(dstd::Path(path));
        REQUIRE(opened.has_value());
        dstd::Vector<std::uint8_t> bytes = read_file(path);
        dstd::Set<std::uint64_t> dict_offsets;
        for (const store::engine::IndexedExtentRef& indexed :
             extent_refs_of(*opened)) {
            if (indexed.ref.segments.empty()) continue;
            auto pages = store::engine::ExtentPages::open_table(
                dstd::ByteView{reinterpret_cast<const std::byte*>(
                                   bytes.data() + indexed.ref.offset),
                               indexed.ref.length},
                indexed.ref.length);
            REQUIRE(pages.has_value());
            if (!pages->dict().empty())
                dict_offsets.insert(pages->dict().offset);
        }
        REQUIRE(dict_offsets.size() == 2);
        for (const std::uint64_t offset : dict_offsets) {
            bytes[static_cast<std::size_t>(offset) + 100U] ^= 0xFFU;
        }
        write_file(path, bytes);
        auto damaged = open_snapshot(dir.path());
        std::size_t failed = 0;
        std::size_t read = 0;
        for (int i = 0; i < KEYS; i += 499) {
            const dstd::String key = dict_key(i);
            auto found = damaged->get(spec, scope, view_of(key));
            ++read;
            if (!found.has_value()) {
                ++failed;
            } else {
                REQUIRE(found->has_value());
                CHECK(to_std((*found)->bytes()) == value(i));
            }
        }
        CHECK(failed > read / 4);
    }

    TEST_CASE("a building copy stays hidden until it is published") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_building_copy", "/traces/building.pfw",
                          "dftu.test.building");
        const auto get =
            [&](const engine::Snapshot& snapshot,
                dstd::StringView key) -> dstd::Optional<dstd::String> {
            auto found = snapshot.get(spec, scope, view_of(key));
            REQUIRE(found.has_value());
            if (!found->has_value()) return dstd::nullopt;
            return to_std((*found)->bytes());
        };

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        const dstd::Vector<SourceStat> old_sources{SourceStat{1, 2, 3}};
        Batch ready = writer->batch(*id, scope, 5, &old_sources);
        put_text(ready, "k1", "old1");
        put_text(ready, "k2", "old2");
        commit_ok(*writer, std::move(ready));
        flush_ok(*writer);

        constexpr std::uint64_t BUILD = 1;
        Batch first = writer->building_batch(*id, scope, BUILD);
        put_text(first, "k1", "new1");
        put_text(first, "k3", "new3");
        commit_ok(*writer, std::move(first));
        flush_ok(*writer);
        {
            auto snapshot = open_snapshot(dir.path());
            CHECK(get(*snapshot, "k1") == dstd::Optional<dstd::String>("old1"));
            CHECK(get(*snapshot, "k2") == dstd::Optional<dstd::String>("old2"));
            CHECK_FALSE(get(*snapshot, "k3").has_value());
            CHECK(snapshot->copy_info(spec, scope).params_hash == 5);
        }

        Batch plain = writer->batch(*id, scope, 5, &old_sources);
        put_text(plain, "k9", "x");
        CHECK_FALSE(writer->commit(std::move(plain)).has_value());

        const dstd::String begin = "k3";
        const dstd::String end = dstd::fmt<"k3\0">();
        REQUIRE(writer->erase(*id, scope, view_of(begin), view_of(end), BUILD)
                    .has_value());
        Batch second = writer->building_batch(*id, scope, BUILD);
        put_text(second, "k4", "new4");
        commit_ok(*writer, std::move(second));
        flush_ok(*writer);

        const dstd::Vector<SourceStat> new_sources{SourceStat{4, 5, 6}};
        const engine::CopyChange target{
            *id,   &scope, 9, &new_sources, engine::ChangeKind::Ready,
            false, BUILD};
        REQUIRE(writer->apply({&target, 1}).has_value());
        flush_ok(*writer);
        const auto check_published = [&](const engine::Snapshot& snapshot) {
            CHECK(get(snapshot, "k1") == dstd::Optional<dstd::String>("new1"));
            CHECK_FALSE(get(snapshot, "k2").has_value());
            CHECK_FALSE(get(snapshot, "k3").has_value());
            CHECK(get(snapshot, "k4") == dstd::Optional<dstd::String>("new4"));
            const CopyInfo info = snapshot.copy_info(spec, scope);
            CHECK(info.state == ScopeState::Ready);
            CHECK(info.params_hash == 9);
            REQUIRE(info.sources.size() == 1);
            CHECK(info.sources[0].mtime == 4);
        };
        {
            auto snapshot = open_snapshot(dir.path());
            check_published(*snapshot);
        }
        CHECK_FALSE(writer->apply({&target, 1}).has_value());

        close_ok(*writer);
        auto closed = open_snapshot(dir.path());
        check_published(*closed);
    }

    TEST_CASE("a building copy never published stays hidden after close") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_building_unpublished",
                          "/traces/unpublished.pfw", "dftu.test.building");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        Batch ready = writer->batch(*id, scope, 5);
        put_text(ready, "k1", "old1");
        commit_ok(*writer, std::move(ready));
        Batch building = writer->building_batch(*id, scope, 1);
        put_text(building, "k1", "new1");
        commit_ok(*writer, std::move(building));
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scope, "k1", "old1");
        CHECK(snapshot->copy_info(spec, scope).params_hash == 5);
    }

    TEST_CASE("the last put wins inside a batch and a later batch wins") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_last_wins", "/traces/b.pfw");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);

        Batch first = writer->batch(*id, scope, 0);
        put_text(first, "key-b", "b1");
        put_text(first, "key-a", "a1");
        put_text(first, "key-b", "b2");
        commit_ok(*writer, std::move(first));

        Batch second = writer->batch(*id, scope, 0);
        put_text(second, "key-b", "b3");
        put_text(second, "key-c", "c1");
        commit_ok(*writer, std::move(second));
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());

        const dstd::Vector<dstd::Pair<dstd::String, dstd::String>> expected = {
            {"key-a", "a1"}, {"key-b", "b3"}, {"key-c", "c1"}};
        for (const auto& row : expected) {
            check_text(*snapshot, spec, scope, row.first, row.second);
        }

        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == expected.size());
        for (std::size_t i = 0; i < expected.size(); ++i) {
            CHECK(rows[i].first == expected[i].first);
            CHECK(rows[i].second == expected[i].second);
        }
    }

    TEST_CASE("a batch that commits later wins over one recorded later") {
        dftu_utils_test::ScopedTestDir dir("snapshot_batch_ordinal");
        const ScopeKey scope = file_scope("/traces/o.pfw");
        const NamespaceSpec put = put_spec("dftu.test.put");
        const NamespaceSpec concat =
            fold_spec("dftu.test.concat", FoldKind::Concat);
        const dstd::String key = "same-key";
        // Longer than the capacity of a small extent, so its segment goes to a
        // run of its own and its write completes at once, while the earlier
        // batch stays in an extent that is sealed only at close.
        const dstd::String longer(8000, 'n');

        // A record for each write that lands, and none on a timer.
        engine::WriterOptions options = small_extents();
        options.commit_bytes = 1;
        options.commit_interval = std::chrono::hours(1);
        auto writer = make_writer(dir, options);
        auto put_id = add_ns(*writer, put);
        auto concat_id = add_ns(*writer, concat);

        const auto put_value = [&](dstd::StringView value) {
            Batch batch = writer->batch(*put_id, scope, 0);
            batch.put(view_of(key), view_of(value));
            commit_ok(*writer, std::move(batch));
        };
        const auto fold_value = [&](dstd::StringView value) {
            Batch batch = writer->batch(*concat_id, scope, 0);
            batch.fold(view_of(key), view_of(value));
            commit_ok(*writer, std::move(batch));
        };
        put_value("old");
        fold_value("a");
        put_value(longer);
        fold_value(longer);
        const auto recorded = [&] {
            auto live =
                engine::DataFileReader::open(dstd::Path(writer->path()));
            REQUIRE(live.has_value());
            return extent_refs_of(*live).size();
        };
        const auto deadline = dstd::steady_now() + std::chrono::seconds(60);
        while (recorded() < 2 && dstd::steady_now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        REQUIRE(recorded() == 2);
        close_ok(*writer);

        // The batch that came first is written last, so neither the records nor
        // the extents of the file are in the order of the batches.
        auto reader = engine::DataFileReader::open(dstd::Path(writer->path()));
        REQUIRE(reader.has_value());
        const dstd::Vector<store::engine::IndexedExtentRef> refs =
            extent_refs_of(*reader);
        const auto ref_of = [&refs](std::uint64_t ordinal) {
            for (const store::engine::IndexedExtentRef& ref : refs) {
                if (!ref.ref.segments.empty() &&
                    ref.ref.segments.front().ordinal == ordinal) {
                    return ref;
                }
            }
            FAIL("no extent of the batch with ordinal " << ordinal);
            return store::engine::IndexedExtentRef{};
        };
        const dstd::Pair<std::uint64_t, std::uint64_t> ordinals[] = {{1, 3},
                                                                     {2, 4}};
        for (const dstd::Pair<std::uint64_t, std::uint64_t>& pair : ordinals) {
            const store::engine::IndexedExtentRef older = ref_of(pair.first);
            const store::engine::IndexedExtentRef newer = ref_of(pair.second);
            REQUIRE(older.sequence > newer.sequence);
            REQUIRE(older.ref.offset > newer.ref.offset);
        }

        auto snapshot = open_snapshot(dir.path());
        const auto newest = [&](const NamespaceSpec& spec) {
            auto found = snapshot->get(spec, scope, view_of(key));
            REQUIRE(found.has_value());
            REQUIRE(found->has_value());
            return to_std((*found)->bytes());
        };
        CHECK(newest(put) == longer);
        CHECK(newest(concat) == dstd::fmt<"a{}">(longer));

        const auto scanned = [&](const NamespaceSpec& spec) {
            const auto rows = scan_all(*snapshot, spec, scope);
            REQUIRE(rows.size() == 1);
            CHECK(rows[0].first == key);
            return rows[0].second;
        };
        CHECK(scanned(put) == longer);
        CHECK(scanned(concat) == dstd::fmt<"a{}">(longer));
    }

    TEST_CASE("every fold kind folds across a batch and across copies") {
        dftu_utils_test::ScopedTestDir dir("snapshot_folds");
        const ScopeKey scope = file_scope("/traces/f.pfw");

        struct FoldCase {
            FoldKind kind;
            dstd::String name;
            dstd::Vector<dstd::String> first;
            dstd::Vector<dstd::String> second;
            dstd::String expected;
        };
        const dstd::Vector<FoldCase> cases = {
            {FoldKind::SumI64,
             "sum-i64",
             {i64_bytes(5), i64_bytes(7)},
             {i64_bytes(10)},
             i64_bytes(22)},
            {FoldKind::SumF64,
             "sum-f64",
             {f64_bytes(1.5), f64_bytes(2.25)},
             {f64_bytes(0.25)},
             f64_bytes(4.0)},
            {FoldKind::MinI64,
             "min-i64",
             {i64_bytes(5), i64_bytes(3)},
             {i64_bytes(4)},
             i64_bytes(3)},
            {FoldKind::MaxI64,
             "max-i64",
             {i64_bytes(5), i64_bytes(9)},
             {i64_bytes(1)},
             i64_bytes(9)},
            {FoldKind::MinF64,
             "min-f64",
             {f64_bytes(2.5), f64_bytes(1.5)},
             {f64_bytes(0.5)},
             f64_bytes(0.5)},
            {FoldKind::MaxF64,
             "max-f64",
             {f64_bytes(2.5), f64_bytes(7.5)},
             {f64_bytes(1.0)},
             f64_bytes(7.5)},
            {FoldKind::Count,
             "count",
             {"ignored", "also-ignored"},
             {"four"},
             i64_bytes(3)},
            {FoldKind::Last, "last", {"abc", "def"}, {"ghi"}, "ghi"},
            {FoldKind::Concat, "concat", {"a", "bc"}, {"d"}, "abcd"},
        };

        auto writer = make_writer(dir);
        for (const FoldCase& fold_case : cases) {
            const NamespaceSpec spec = fold_spec(
                dstd::fmt<"dftu.test.{}">(fold_case.name), fold_case.kind);
            auto id = add_ns(*writer, spec);
            const dstd::String key = "folded";

            Batch first = writer->batch(*id, scope, 0);
            for (const dstd::String& value : fold_case.first) {
                first.fold(view_of(key), view_of(value));
            }
            commit_ok(*writer, std::move(first));

            Batch second = writer->batch(*id, scope, 0);
            for (const dstd::String& value : fold_case.second) {
                second.fold(view_of(key), view_of(value));
            }
            commit_ok(*writer, std::move(second));
        }
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        for (const FoldCase& fold_case : cases) {
            const NamespaceSpec spec = fold_spec(
                dstd::fmt<"dftu.test.{}">(fold_case.name), fold_case.kind);
            check_text(*snapshot, spec, scope, "folded", fold_case.expected);
        }

        auto sum =
            snapshot->get(fold_spec("dftu.test.sum-i64", FoldKind::SumI64),
                          scope, view_of(dstd::String("folded")));
        REQUIRE(sum.has_value());
        REQUIRE(sum->has_value());
        CHECK(read_i64((*sum)->bytes()) == 22);
        auto mean =
            snapshot->get(fold_spec("dftu.test.sum-f64", FoldKind::SumF64),
                          scope, view_of(dstd::String("folded")));
        REQUIRE(mean.has_value());
        REQUIRE(mean->has_value());
        CHECK(read_f64((*mean)->bytes()) ==
              doctest::Approx(4.0).epsilon(1e-12));
    }

    TEST_CASE("a numeric fold rejects a value that is not eight bytes") {
        dftu_utils_test::ScopedTestDir dir("snapshot_fold_reject");
        const ScopeKey scope = file_scope("/traces/bad.pfw");
        const NamespaceSpec spec = fold_spec("dftu.test.sum", FoldKind::SumI64);

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);

        Batch batch = writer->batch(*id, scope, 0);
        batch.fold(view_of(dstd::String("good")), view_of(i64_bytes(1)));
        fold_text(batch, "short", "abcd");
        commit_refused_invalid(*writer, std::move(batch));

        auto put_id = add_ns(*writer, put_spec("dftu.test.put"));
        Batch wrong_fold = writer->batch(*put_id, scope, 0);
        wrong_fold.fold(view_of(dstd::String("key")), view_of(i64_bytes(1)));
        commit_refused_invalid(*writer, std::move(wrong_fold));
        Batch wrong_put = writer->batch(*id, scope, 0);
        wrong_put.put(view_of(dstd::String("key")), view_of(i64_bytes(1)));
        commit_refused_invalid(*writer, std::move(wrong_put));
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->state(spec, scope) == ScopeState::Absent);
        check_missing(*snapshot, spec, scope, "good");
        check_missing(*snapshot, spec, scope, "short");
    }

    TEST_CASE("a big value that does not compress round trips") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_big_raw", "/traces/big_raw.pfw");

        dstd::String big(2 * 1024 * 1024, '\0');
        std::uint64_t state = dstd::hash::GOLDEN_RATIO;
        for (char& c : big) {
            state ^= state << 13U;
            state ^= state >> 7U;
            state ^= state << 17U;
            c = static_cast<char>(state & 0xFFU);
        }

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        Batch batch = writer->batch(*id, scope, 0);
        batch.put(view_of(dstd::String("big")), view_of(big));
        commit_ok(*writer, std::move(batch));
        close_ok(*writer);

        CHECK(read_file(dstd::String(writer->path())).size() > big.size());
        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scope, "big", big);
    }

    TEST_CASE("a big value round trips and its crc is checked on read") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_big", "/traces/big.pfw");
        dftu_utils_test::ScopedTestDir corrupt_dir("snapshot_big_corrupt");

        dstd::String big(3 * 1024 * 1024, 'x');
        for (std::size_t i = 0; i < big.size(); i += 4096) {
            big[i] = static_cast<char>('a' + static_cast<int>((i / 4096) % 26));
        }

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        Batch batch = writer->batch(*id, scope, 0);
        batch.put(view_of(dstd::String("big")), view_of(big));
        put_text(batch, "small", "small");
        commit_ok(*writer, std::move(batch));
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scope, "big", big);

        auto reader = engine::DataFileReader::open(dstd::Path(writer->path()));
        REQUIRE(reader.has_value());
        store::engine::BigRef ref{};
        bool found_ref = false;
        for (const store::engine::IndexedExtentRef& extent :
             extent_refs_of(*reader)) {
            if (extent.ref.segments.empty()) continue;
            const store::engine::ExtentRef extent_ref{
                extent.ref.offset, extent.ref.length, extent.ref.crc};
            auto bytes = reader->read_extent(extent_ref);
            REQUIRE(bytes.has_value());
            REQUIRE(store::engine::decode_extent(*bytes).has_value());
            for (const store::engine::ExtentSegment& segment :
                 extent.ref.segments) {
                auto view = engine::SegmentView::open(view_of(*bytes).subspan(
                    segment.offset_in_extent, segment.length));
                REQUIRE(view.has_value());
                auto cursor = view->lower_bound(dstd::ByteView{});
                while (!cursor.at_end()) {
                    const auto entry = cursor.entry();
                    if (to_std(entry.key()) == "big") {
                        REQUIRE(entry.is_big());
                        ref = entry.big_ref();
                        found_ref = true;
                    }
                    cursor.next();
                }
            }
        }
        REQUIRE(found_ref);
        CHECK(ref.length < big.size() / 8);

        dstd::Vector<std::uint8_t> bytes =
            read_file(dstd::String(writer->path()));
        REQUIRE(ref.offset + ref.length <= bytes.size());
        bytes[static_cast<std::size_t>(ref.offset + ref.length / 2)] ^= 0xFFU;
        const dstd::Path corrupt_path = corrupt_dir.file("w-corrupt.dfs");
        write_file(corrupt_path, bytes);

        {
            auto corrupt = open_snapshot(corrupt_dir.path());
            CHECK(corrupt->state(spec, scope) == ScopeState::Ready);
            auto bad = corrupt->get(spec, scope, view_of(dstd::String("big")));
            REQUIRE_FALSE(bad.has_value());
            CHECK(bad.error().is(dstd::Condition::Parse));
            auto other =
                corrupt->get(spec, scope, view_of(dstd::String("small")));
            REQUIRE(other.has_value());
            CHECK(other->has_value());
            auto report = corrupt->check();
            REQUIRE(report.has_value());
            CHECK(report->blocks == 2);
            CHECK(report->segments == 1);
            CHECK(report->bad_segments.empty());
            REQUIRE(report->bad_commits.size() == 1);
            CHECK(report->bad_commits[0].sequence == 1);
        }
        {
            auto sound = open_snapshot(dir.path());
            auto report = sound->check();
            REQUIRE(report.has_value());
            CHECK(report->blocks == 2);
            CHECK(report->bad_commits.empty());
        }

        // Without the footer the commit is not synced, and the big value run
        // is a block of it: when it does not verify, the whole commit reads as
        // bad, so neither key is returned.
        write_file(corrupt_path, without_footer(bytes));
        auto corrupt = open_snapshot(corrupt_dir.path());
        CHECK(corrupt->state(spec, scope) == ScopeState::Bad);
        check_missing(*corrupt, spec, scope, "big");
        check_missing(*corrupt, spec, scope, "small");
    }

    TEST_CASE(
        "a batch larger than an extent is one segment in a run of its own") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_split", "/traces/many.pfw");
        constexpr int COUNT = 5000;

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        Batch batch = writer->batch(*id, scope, 0);
        for (int i = 0; i < COUNT; ++i) {
            const dstd::String key = key_of(i);
            const dstd::String value = value_of(i);
            batch.put(view_of(key), view_of(value));
        }
        commit_ok(*writer, std::move(batch));
        close_ok(*writer);

        auto reader = engine::DataFileReader::open(dstd::Path(writer->path()));
        REQUIRE(reader.has_value());
        REQUIRE(extent_refs_of(*reader).size() == 1);
        const store::engine::ExtentRefItem run = extent_refs_of(*reader)[0].ref;
        REQUIRE(run.segments.size() == 1);
        CHECK(run.segments[0].entry_count == static_cast<std::uint64_t>(COUNT));
        CHECK(run.length > SMALL_EXTENT);
        CHECK(run.length % store::engine::EXTENT_ALIGN_BYTES == 0);

        auto snapshot = open_snapshot(dir.path());
        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == COUNT);
        for (int i = 0; i < COUNT; ++i) {
            CHECK(rows[static_cast<std::size_t>(i)].first == key_of(i));
            CHECK(rows[static_cast<std::size_t>(i)].second == value_of(i));
        }
        for (int i = 0; i < COUNT; i += 137) {
            check_text(*snapshot, spec, scope, key_of(i), value_of(i));
        }
    }

    TEST_CASE("the newest generation wins, then the writer id, then the name") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_generation", "/traces/g.pfw");
        dftu_utils_test::ScopedTestDir left("snapshot_generation_left");
        dftu_utils_test::ScopedTestDir right("snapshot_generation_right");
        dftu_utils_test::ScopedTestDir by_writer("snapshot_generation_writer");
        dftu_utils_test::ScopedTestDir by_name("snapshot_generation_name");
        const dstd::String key = "shared";

        {
            auto first = make_writer(dir);
            auto id = add_ns(*first, spec);
            Batch batch = first->batch(*id, scope, 0);
            batch.put(view_of(key), view_of(dstd::String("from-first")));
            commit_ok(*first, std::move(batch));
            close_ok(*first);
        }

        {
            auto second = make_writer(dir);
            auto id = add_ns(*second, spec);
            Batch batch = second->batch(*id, scope, 0);
            batch.put(view_of(key), view_of(dstd::String("from-second")));
            commit_ok(*second, std::move(batch));
            close_ok(*second);
        }

        auto newest = open_snapshot(dir.path());
        check_text(*newest, spec, scope, key, "from-second");

        // A writer in an empty directory starts its scope at generation 1, so
        // the two files below hold the same generation and tie.
        const dstd::String left_path =
            write_one_put(left, spec, scope, key, "from-left");
        const dstd::String right_path =
            write_one_put(right, spec, scope, key, "from-right");
        CHECK(only_copy_generation(left_path) == 1);
        CHECK(only_copy_generation(right_path) == 1);

        const dstd::Path tied_low =
            forge_copy(left_path, by_writer, "w-z.dfs", 100);
        const dstd::Path tied_high =
            forge_copy(right_path, by_writer, "w-a.dfs", 200);
        CHECK(header_writer_random(tied_low) == 100);
        CHECK(header_writer_random(tied_high) == 200);
        CHECK(only_copy_generation(tied_low) == 1);
        CHECK(only_copy_generation(tied_high) == 1);
        auto tie = open_snapshot(by_writer.path());
        check_text(*tie, spec, scope, key, "from-right");

        const dstd::Path named_low =
            forge_copy(right_path, by_name, "w-a.dfs", 300);
        const dstd::Path named_high =
            forge_copy(left_path, by_name, "w-b.dfs", 300);
        CHECK(header_writer_random(named_low) == 300);
        CHECK(header_writer_random(named_high) == 300);
        CHECK(only_copy_generation(named_low) == 1);
        CHECK(only_copy_generation(named_high) == 1);
        auto name_tie = open_snapshot(by_name.path());
        check_text(*name_tie, spec, scope, key, "from-left");
    }

    TEST_CASE("a whole drop hides the scope and a later copy is visible") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_drop_whole", "/traces/d.pfw");

        write_copy(dir, spec, scope, {{"key-a", "a"}, {"key-b", "b"}});

        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            REQUIRE(writer->drop(*id, scope).has_value());
            close_ok(*writer);
        }

        {
            auto dropped = open_snapshot(dir.path());
            CHECK(dropped->state(spec, scope) == ScopeState::Absent);
            check_missing(*dropped, spec, scope, "key-a");
            auto cursor =
                dropped->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
            CHECK(cursor.at_end());
        }

        write_copy(dir, spec, scope, {{"key-z", "z"}});

        auto rewritten = open_snapshot(dir.path());
        CHECK(rewritten->state(spec, scope) == ScopeState::Ready);
        check_missing(*rewritten, spec, scope, "key-a");
        const auto rows = scan_all(*rewritten, spec, scope);
        REQUIRE(rows.size() == 1);
        CHECK(rows[0].first == "key-z");
        CHECK(rows[0].second == "z");
    }

    TEST_CASE("a range drop hides exactly the keys it names") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_drop_range", "/traces/r.pfw");

        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            Batch batch = writer->batch(*id, scope, 0);
            for (const dstd::String key :
                 {"key-a", "key-b", "key-c", "key-d"}) {
                batch.put(view_of(key), view_of(dstd::fmt<"v-{}">(key)));
            }
            commit_ok(*writer, std::move(batch));
            close_ok(*writer);
        }

        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            const dstd::String begin = "key-b";
            const dstd::String end = "key-d";
            REQUIRE(writer->drop(*id, scope, view_of(begin), view_of(end))
                        .has_value());
            close_ok(*writer);
        }

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
        for (const dstd::String key : {"key-b", "key-c"}) {
            check_missing(*snapshot, spec, scope, key);
        }
        for (const dstd::String key : {"key-a", "key-d"}) {
            check_text(*snapshot, spec, scope, key, dstd::fmt<"v-{}">(key));
        }
        check_rows(*snapshot, spec, scope,
                   {{"key-a", "v-key-a"}, {"key-d", "v-key-d"}});
    }

    TEST_CASE("an erase hides the earlier keys of a copy in its range") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_erase_range", "/traces/e.pfw");

        dstd::Vector<SourceStat> sources;
        sources.push_back(SourceStat{11, 22, 33});

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        Batch first = writer->batch(*id, scope, 41, &sources);
        for (const dstd::String key : {"key-a", "key-b", "key-c", "key-d"}) {
            first.put(view_of(key), view_of(dstd::fmt<"v1-{}">(key)));
        }
        commit_ok(*writer, std::move(first));
        const dstd::String begin = "key-b";
        const dstd::String end = "key-d";
        REQUIRE(writer->erase(*id, scope, view_of(begin), view_of(end))
                    .has_value());
        Batch second = writer->batch(*id, scope, 41, &sources);
        put_text(second, "key-c", "v2-key-c");
        commit_ok(*writer, std::move(second));
        close_ok(*writer);

        const auto check_snapshot_rows = [&](engine::Snapshot& snapshot) {
            const CopyInfo info = snapshot.copy_info(spec, scope);
            CHECK(info.state == ScopeState::Ready);
            CHECK(info.generation == 1);
            CHECK(info.params_hash == 41);
            REQUIRE(info.sources.size() == 1);
            CHECK(info.sources[0].mtime == 11);

            auto hidden =
                snapshot.get(spec, scope, view_of(dstd::String("key-b")));
            REQUIRE(hidden.has_value());
            CHECK_FALSE(hidden->has_value());
            auto shown =
                snapshot.get(spec, scope, view_of(dstd::String("key-c")));
            REQUIRE(shown.has_value());
            REQUIRE(shown->has_value());
            CHECK(to_std((*shown)->bytes()) == "v2-key-c");
            for (const dstd::String key : {"key-a", "key-d"}) {
                auto found = snapshot.get(spec, scope, view_of(key));
                REQUIRE(found.has_value());
                REQUIRE(found->has_value());
                CHECK(to_std((*found)->bytes()) == dstd::fmt<"v1-{}">(key));
            }

            auto whole =
                snapshot.scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
            const auto rows = collect(whole);
            REQUIRE(rows.size() == 3);
            CHECK(rows[0] == dstd::make_pair(dstd::String("key-a"),
                                             dstd::String("v1-key-a")));
            CHECK(rows[1] == dstd::make_pair(dstd::String("key-c"),
                                             dstd::String("v2-key-c")));
            CHECK(rows[2] == dstd::make_pair(dstd::String("key-d"),
                                             dstd::String("v1-key-d")));

            auto prefix =
                snapshot.scan(spec, scope, view_of(dstd::String("key-b")));
            CHECK(collect(prefix).empty());

            auto range = snapshot.scan(spec, scope, view_of(begin),
                                       view_of(dstd::String("key-cc")));
            const auto in_range = collect(range);
            REQUIRE(in_range.size() == 1);
            CHECK(in_range[0].first == "key-c");
            CHECK(in_range[0].second == "v2-key-c");

            auto all =
                snapshot.scan_all(spec, dstd::ByteView{}, dstd::ByteView{});
            const auto all_rows = collect(all);
            REQUIRE(all_rows.size() == 3);
            CHECK(all_rows[1].second == "v2-key-c");
        };

        auto snapshot = open_snapshot(dir.path());
        check_snapshot_rows(*snapshot);

        dftu_utils_test::ScopedTestDir chain_dir("snapshot_erase_range_chain");
        write_file(chain_dir.file("data.dfs"),
                   without_footer(read_file(only_data_file(dir.path()))));
        auto chain = open_snapshot(chain_dir.path());
        check_snapshot_rows(*chain);
    }

    TEST_CASE("an erase with an empty end hides to the last key") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_erase_open_end", "/traces/o.pfw");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        commit_keys_as_values(*writer, *id, scope);
        REQUIRE(writer
                    ->erase(*id, scope, view_of(dstd::String("key-b")),
                            dstd::ByteView{})
                    .has_value());
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == 1);
        CHECK(rows[0].first == "key-a");
        for (const dstd::String key : {"key-b", "key-c"}) {
            check_missing(*snapshot, spec, scope, key);
        }
    }

    TEST_CASE("an erase hides a version a fold namespace would fold") {
        dftu_utils_test::ScopedTestDir dir("snapshot_erase_fold");
        const ScopeKey scope = file_scope("/traces/f.pfw");
        const NamespaceSpec spec =
            fold_spec("dftu.test.concat", FoldKind::Concat);

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        const auto fold = [&](dstd::StringView key, dstd::StringView value) {
            Batch batch = writer->batch(*id, scope, 0);
            batch.fold(view_of(key), view_of(value));
            commit_ok(*writer, std::move(batch));
        };
        fold("key-x", "x1");
        fold("key-z", "z1");
        REQUIRE(writer
                    ->erase(*id, scope, view_of(dstd::String("key-x")),
                            view_of(dstd::String("key-y")))
                    .has_value());
        fold("key-x", "x2");
        fold("key-z", "z2");
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scope, "key-x", "x2");
        check_text(*snapshot, spec, scope, "key-z", "z1z2");

        check_rows(*snapshot, spec, scope,
                   {{"key-x", "x2"}, {"key-z", "z1z2"}});
    }

    TEST_CASE("an erase with no current copy of the scope does nothing") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_erase_absent", "/traces/n.pfw");

        write_copy(dir, spec, scope, {{"key-a", "a"}, {"key-b", "b"}});

        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            REQUIRE(writer
                        ->erase(*id, scope, view_of(dstd::String("key-a")),
                                view_of(dstd::String("key-b")))
                        .has_value());
            close_ok(*writer);
        }

        auto snapshot = open_snapshot(dir.path());
        for (const dstd::String key : {"key-a", "key-b"}) {
            check_text(*snapshot, spec, scope, key, key.substr(key.size() - 1));
        }
        const CopyInfo info = snapshot->copy_info(spec, scope);
        CHECK(info.state == ScopeState::Ready);
        CHECK(info.generation == 1);
    }

    TEST_CASE("an erase is visible only once its commit record is") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_erase_crash", "/traces/cr.pfw");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        commit_keys_as_values(*writer, *id, scope);
        flush_ok(*writer);
        // A crash here: the batch is recorded and the erase is not.
        const dstd::Vector<std::uint8_t> before =
            read_file(dstd::String(writer->path()));
        REQUIRE(writer
                    ->erase(*id, scope, view_of(dstd::String("key-b")),
                            view_of(dstd::String("key-c")))
                    .has_value());
        close_ok(*writer);

        dftu_utils_test::ScopedTestDir cut("snapshot_erase_crash_cut");
        write_file(cut.file("data.dfs"), before);
        auto recovered = open_snapshot(cut.path());
        const auto recovered_rows = scan_all(*recovered, spec, scope);
        REQUIRE(recovered_rows.size() == 3);
        auto visible =
            recovered->get(spec, scope, view_of(dstd::String("key-b")));
        REQUIRE(visible.has_value());
        REQUIRE(visible->has_value());

        auto snapshot = open_snapshot(dir.path());
        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == 2);
        CHECK(rows[0].first == "key-a");
        CHECK(rows[1].first == "key-c");
        check_missing(*snapshot, spec, scope, "key-b");
    }

    TEST_CASE("a failed copy reads as Failed and returns nothing") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_failed", "/traces/x.pfw");

        write_failed_copy(dir, spec, scope, 17);

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->state(spec, scope) == ScopeState::Failed);
        check_missing(*snapshot, spec, scope, "key-a");
        auto cursor =
            snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
        CHECK(cursor.at_end());
    }

    TEST_CASE("a copy keeps the sources of its build") {
        dftu_utils_test::ScopedTestDir dir("snapshot_copy_sources");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const ScopeKey one = file_scope("/traces/a.pfw");
        const dstd::Vector<dstd::StringView> given = {
            dstd::StringView("/traces/b.pfw"),
            dstd::StringView("/traces/a.pfw")};
        const ScopeKey two = ScopeKey::files(given);
        REQUIRE(two.paths.size() == 2);
        CHECK(dstd::String(two.paths[0]) == "/traces/a.pfw");
        CHECK(dstd::String(two.paths[1]) == "/traces/b.pfw");

        dstd::Vector<SourceStat> one_sources;
        one_sources.push_back(SourceStat{100, 200, 300});
        dstd::Vector<SourceStat> two_sources;
        two_sources.push_back(SourceStat{400, 500, 600});
        two_sources.push_back(SourceStat{700, 800, 900});

        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            Batch first = writer->batch(*id, one, 41, &one_sources);
            put_text(first, "key-a", "a");
            commit_ok(*writer, std::move(first));
            Batch second = writer->batch(*id, two, 42, &two_sources);
            put_text(second, "key-b", "b");
            commit_ok(*writer, std::move(second));
            close_ok(*writer);
        }

        const auto check_one = [](const CopyInfo& info) {
            CHECK(info.state == ScopeState::Ready);
            CHECK(info.params_hash == 41);
            CHECK(info.generation == 1);
            REQUIRE(info.sources.size() == 1);
            CHECK(info.sources[0].mtime == 100);
            CHECK(info.sources[0].size == 200);
            CHECK(info.sources[0].hash == 300);
        };
        const auto check_two = [](const CopyInfo& info) {
            CHECK(info.state == ScopeState::Ready);
            CHECK(info.params_hash == 42);
            CHECK(info.generation == 1);
            REQUIRE(info.sources.size() == 2);
            CHECK(info.sources[0].mtime == 400);
            CHECK(info.sources[0].size == 500);
            CHECK(info.sources[0].hash == 600);
            CHECK(info.sources[1].mtime == 700);
            CHECK(info.sources[1].size == 800);
            CHECK(info.sources[1].hash == 900);
        };

        {
            auto snapshot = open_snapshot(dir.path());
            check_one(snapshot->copy_info(spec, one));
            check_two(snapshot->copy_info(spec, two));

            const CopyInfo absent =
                snapshot->copy_info(spec, file_scope("/t/z"));
            CHECK(absent.state == ScopeState::Absent);
            CHECK(absent.params_hash == 0);
            CHECK(absent.generation == 0);
            CHECK(absent.sources.empty());
        }

        drop_summary(dir.path());
        const dstd::Path path = only_data_file(dir.path());
        write_file(path, without_footer(read_file(path)));
        auto snapshot = open_snapshot(dir.path());
        check_one(snapshot->copy_info(spec, one));
        check_two(snapshot->copy_info(spec, two));
    }

    TEST_CASE("a rebuild with new sources replaces the copy") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_copy_sources_rebuilt", "/traces/a.pfw");

        dstd::Vector<SourceStat> old_sources;
        old_sources.push_back(SourceStat{1, 2, 3});
        dstd::Vector<SourceStat> new_sources;
        new_sources.push_back(SourceStat{7, 8, 9});

        const auto write = [&](dstd::Vector<SourceStat> sources) {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            Batch batch = writer->batch(*id, scope, 5, &sources);
            put_text(batch, "key-a", "a");
            commit_ok(*writer, std::move(batch));
            close_ok(*writer);
        };
        write(std::move(old_sources));
        write(std::move(new_sources));

        auto snapshot = open_snapshot(dir.path());
        check_ready_copy(*snapshot, spec, scope, 2, 5, SourceStat{7, 8, 9});
    }

    TEST_CASE(
        "scopes lists every scope with a current copy in ScopeKey order") {
        dftu_utils_test::ScopedTestDir dir("snapshot_scopes");
        const NamespaceSpec spec = put_spec("dftu.test.scopes");
        const NamespaceSpec other = put_spec("dftu.test.scopes.other");
        const ScopeKey root = ScopeKey::root();
        const ScopeKey a = file_scope("/traces/a.pfw");
        const ScopeKey b = file_scope("/traces/b.pfw");
        const ScopeKey dropped = file_scope("/traces/c.pfw");
        {
            auto writer = make_writer(dir);
            auto id = writer->add_namespace(spec);
            auto other_id = writer->add_namespace(other);
            REQUIRE(id.has_value());
            REQUIRE(other_id.has_value());
            const auto put =
                [&](store::engine::NamespaceId at, const ScopeKey& scope,
                    std::uint64_t params_hash, dstd::StringView value) {
                    Batch batch = writer->batch(at, scope, params_hash);
                    batch.put(view_of(dstd::String("key")), view_of(value));
                    commit_ok(*writer, std::move(batch));
                };
            put(*id, root, 10, "root");
            put(*id, b, 12, "b");
            put(*id, a, 11, "a");
            put(*id, dropped, 13, "c");
            put(*other_id, a, 20, "other-a");
            REQUIRE(writer->drop(*id, dropped).has_value());
            close_ok(*writer);
        }

        auto snapshot = open_snapshot(dir.path());

        auto listed = snapshot->scopes(spec);
        REQUIRE(listed.has_value());
        REQUIRE(listed->size() == 3);
        CHECK((*listed)[0].scope == root);
        CHECK((*listed)[0].copy.params_hash == 10);
        CHECK((*listed)[1].scope == a);
        CHECK((*listed)[1].copy.params_hash == 11);
        CHECK((*listed)[1].copy.state == ScopeState::Ready);
        CHECK((*listed)[2].scope == b);
        CHECK((*listed)[2].copy.params_hash == 12);
        for (const store::ScopeEntry& entry : *listed) {
            CHECK(entry.scope != dropped);
        }

        auto theirs = snapshot->scopes(other);
        REQUIRE(theirs.has_value());
        REQUIRE(theirs->size() == 1);
        CHECK((*theirs)[0].scope == a);
        CHECK((*theirs)[0].copy.params_hash == 20);

        auto unknown = snapshot->scopes(put_spec("dftu.test.absent"));
        REQUIRE(unknown.has_value());
        CHECK(unknown->empty());
    }

    TEST_CASE("namespaces lists every namespace its files declare") {
        dftu_utils_test::ScopedTestDir dir("snapshot_namespaces");
        const NamespaceSpec older = put_spec("dftu.test.namespaces", 1);
        const NamespaceSpec raised = put_spec("dftu.test.namespaces", 3);
        const NamespaceSpec other = put_spec("dftu.test.namespaces.other", 2);
        const ScopeKey a = file_scope("/traces/a.pfw");
        const ScopeKey b = file_scope("/traces/b.pfw");
        {
            auto writer = make_writer(dir);
            auto first = writer->add_namespace(older);
            auto second = writer->add_namespace(other);
            REQUIRE(first.has_value());
            REQUIRE(second.has_value());
            for (const auto& [at, scope] :
                 {dstd::make_pair(*first, a), dstd::make_pair(*second, a)}) {
                Batch batch = writer->batch(at, scope, 0);
                put_text(batch, "key", "v");
                commit_ok(*writer, std::move(batch));
            }
            close_ok(*writer);
        }
        {
            auto writer = make_writer(dir);
            auto only = add_ns(*writer, raised);
            Batch batch = writer->batch(*only, b, 0);
            put_text(batch, "key", "v");
            commit_ok(*writer, std::move(batch));
            close_ok(*writer);
        }

        auto snapshot = open_snapshot(dir.path());
        auto listed = snapshot->namespaces();
        REQUIRE(listed.has_value());
        REQUIRE(listed->size() == 3);
        CHECK(dstd::String((*listed)[0].name) == "dftu.test.namespaces");
        CHECK((*listed)[0].format_version == 1);
        CHECK(dstd::String((*listed)[1].name) == "dftu.test.namespaces");
        CHECK((*listed)[1].format_version == 3);
        CHECK(dstd::String((*listed)[2].name) == "dftu.test.namespaces.other");
        CHECK((*listed)[2].format_version == 2);
    }

    TEST_CASE("a batch whose sources differ from its copy fails") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_copy_sources_differ", "/traces/a.pfw");

        dstd::Vector<SourceStat> kept_sources;
        kept_sources.push_back(SourceStat{1, 2, 3});
        dstd::Vector<SourceStat> other_sources;
        other_sources.push_back(SourceStat{4, 5, 6});

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        Batch first = writer->batch(*id, scope, 9, &kept_sources);
        put_text(first, "key-a", "a");
        commit_ok(*writer, std::move(first));

        Batch sources_changed = writer->batch(*id, scope, 9, &other_sources);
        put_text(sources_changed, "key-b", "b");
        commit_refused_invalid(*writer, std::move(sources_changed));

        Batch hash_changed = writer->batch(*id, scope, 10, &kept_sources);
        put_text(hash_changed, "key-c", "c");
        commit_refused_invalid(*writer, std::move(hash_changed));

        Batch again = writer->batch(*id, scope, 9, &kept_sources);
        put_text(again, "key-d", "d");
        commit_ok(*writer, std::move(again));
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        check_ready_copy(*snapshot, spec, scope, 1, 9, SourceStat{1, 2, 3});
        check_text(*snapshot, spec, scope, "key-d", "d");
        check_missing(*snapshot, spec, scope, "key-b");
    }

    TEST_CASE("a failed copy reads as Failed through copy_info") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_copy_failed_info", "/traces/x.pfw");

        write_failed_copy(dir, spec, scope, 17);

        auto snapshot = open_snapshot(dir.path());
        const CopyInfo info = snapshot->copy_info(spec, scope);
        CHECK(info.state == ScopeState::Failed);
        CHECK(info.generation == 1);
        CHECK(info.params_hash == 17);
        CHECK(info.sources.empty());
    }

    TEST_CASE("a corrupt extent makes its copy Bad and leaves other scopes") {
        dftu_utils_test::ScopedTestDir dir("snapshot_bad_extent");
        dftu_utils_test::ScopedTestDir copy_dir("snapshot_bad_extent_copy");
        const ScopeKey broken = file_scope("/traces/broken.pfw");
        const ScopeKey sound = file_scope("/traces/sound.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        commit_numbered(*writer, *id, broken, 3, "broken", "broken-value");
        // One extent mixes the segments of every scope of a namespace, so the
        // broken scope is sealed into an extent of its own here, and the sound
        // scope writes into the next one.
        flush_ok(*writer);
        commit_numbered(*writer, *id, sound, 2, "sound", "sound-value");
        close_ok(*writer);

        auto reader = engine::DataFileReader::open(dstd::Path(writer->path()));
        REQUIRE(reader.has_value());
        REQUIRE(extent_refs_of(*reader).size() == 2);
        store::engine::ExtentRef broken_extent{};
        broken_extent.offset = extent_refs_of(*reader)[0].ref.offset;
        broken_extent.length = extent_refs_of(*reader)[0].ref.length;
        broken_extent.crc = extent_refs_of(*reader)[0].ref.crc;

        dstd::Vector<std::uint8_t> bytes =
            read_file(dstd::String(writer->path()));
        REQUIRE(broken_extent.offset + broken_extent.length <= bytes.size());
        bytes[static_cast<std::size_t>(broken_extent.offset) + 4U] ^= 0xFFU;
        const dstd::Path copy_path = copy_dir.file("w-bad.dfs");
        write_file(copy_path, without_footer(bytes));

        auto snapshot = open_snapshot(copy_dir.path());
        CHECK(snapshot->state(spec, broken) == ScopeState::Bad);
        check_missing(*snapshot, spec, broken, "broken-1");
        auto broken_cursor =
            snapshot->scan(spec, broken, dstd::ByteView{}, dstd::ByteView{});
        CHECK(broken_cursor.at_end());

        CHECK(snapshot->state(spec, sound) == ScopeState::Ready);
        check_text(*snapshot, spec, sound, "sound-2", "sound-value-2");
        const auto rows = scan_all(*snapshot, spec, sound);
        REQUIRE(rows.size() == 2);
        CHECK(rows[0].first == "sound-1");
        CHECK(rows[1].first == "sound-2");
    }

    TEST_CASE("a copy taken before close shows exactly the commits it holds") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_crash", "/traces/c.pfw");
        dftu_utils_test::ScopedTestDir copy_dir("snapshot_crash_copy");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        for (int batch = 1; batch <= 5; ++batch) {
            Batch entries = writer->batch(*id, scope, 0);
            const dstd::String key = dstd::fmt<"commit-{}">(batch);
            const dstd::String value = dstd::fmt<"value-{}">(batch);
            entries.put(view_of(key), view_of(value));
            commit_ok(*writer, std::move(entries));
            if (batch == 3) {
                // A group commit is what makes a commit visible, so the copy
                // holds the three commits flushed here and neither of the two
                // after.
                flush_ok(*writer);
                write_file(copy_dir.file("w-crash.dfs"),
                           read_file(dstd::String(writer->path())));
            }
        }

        auto snapshot = open_snapshot(copy_dir.path());
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
        for (int batch = 1; batch <= 3; ++batch) {
            const dstd::String key = dstd::fmt<"commit-{}">(batch);
            check_text(*snapshot, spec, scope, key,
                       dstd::fmt<"value-{}">(batch));
        }
        for (int batch = 4; batch <= 5; ++batch) {
            const dstd::String key = dstd::fmt<"commit-{}">(batch);
            check_missing(*snapshot, spec, scope, key);
        }
        auto cursor =
            snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
        CHECK(collect(cursor).size() == 3);
        close_ok(*writer);
    }

    TEST_CASE("a file shorter than its header holds nothing and is no skip") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_newborn", "/traces/n.pfw");
        write_copy(dir, spec, scope, {{"key-a", "a"}});

        write_file(dir.file("w-newborn-empty.dfs"), {});
        write_file(dir.file("w-newborn-part.dfs"),
                   dstd::Vector<std::uint8_t>(100, 0));

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->skipped().empty());
        auto cursor =
            snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
        CHECK(collect(cursor).size() == 1);
    }

    TEST_CASE("a file of another format version is skipped and listed") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_unsupported", "/traces/u.pfw");

        const dstd::String writer_path =
            write_one_put(dir, spec, scope, "key-a", "a");
        dstd::Vector<std::uint8_t> bytes = read_file(writer_path);
        dstd::Vector<std::uint8_t> header_two = bytes;
        dstd::write_u32_le(header_two.data() + 8, 2);
        rewrite_header_crc(header_two);
        write_file(dir.file("w-header-two.dfs"), without_footer(header_two));
        write_file(dir.file("w-tail-two.dfs"), with_tail_version(bytes, 2));

        auto snapshot = open_snapshot(dir.path());
        REQUIRE(snapshot->skipped().size() == 2);
        CHECK(dstd::String(snapshot->skipped()[0].name) == "w-header-two.dfs");
        CHECK(snapshot->skipped()[0].error.is(dstd::Condition::Unsupported));
        CHECK(dstd::String(snapshot->skipped()[1].name) == "w-tail-two.dfs");
        CHECK(snapshot->skipped()[1].error.is(dstd::Condition::Unsupported));
        check_text(*snapshot, spec, scope, "key-a", "a");
    }

    TEST_CASE("scans follow the given scope order and fold across scopes") {
        dftu_utils_test::ScopedTestDir dir("snapshot_scopes");
        const ScopeKey first = file_scope("/traces/a.pfw");
        const ScopeKey second = file_scope("/traces/b.pfw");
        const NamespaceSpec put = put_spec("dftu.test.put");
        const NamespaceSpec sum = fold_spec("dftu.test.sum", FoldKind::SumI64);

        auto writer = make_writer(dir);
        auto put_id = add_ns(*writer, put);
        auto sum_id = add_ns(*writer, sum);

        Batch first_batch = writer->batch(*put_id, first, 0);
        put_text(first_batch, "a-key", "a");
        commit_ok(*writer, std::move(first_batch));
        Batch second_batch = writer->batch(*put_id, second, 0);
        put_text(second_batch, "b-key", "b");
        commit_ok(*writer, std::move(second_batch));

        Batch first_sum = writer->batch(*sum_id, first, 0);
        first_sum.fold(view_of(dstd::String("total")), view_of(i64_bytes(1)));
        commit_ok(*writer, std::move(first_sum));
        Batch second_sum = writer->batch(*sum_id, second, 0);
        second_sum.fold(view_of(dstd::String("total")), view_of(i64_bytes(3)));
        commit_ok(*writer, std::move(second_sum));
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());

        {
            dstd::Vector<ScopeKey> order;
            order.push_back(second);
            order.push_back(first);
            auto cursor =
                snapshot->scan(put, order, dstd::ByteView{}, dstd::ByteView{});
            const auto rows = collect_scoped(cursor);
            REQUIRE(rows.size() == 2);
            CHECK(rows[0].scope == "/traces/b.pfw");
            CHECK(rows[0].key == "b-key");
            CHECK(rows[0].value == "b");
            CHECK(rows[1].scope == "/traces/a.pfw");
            CHECK(rows[1].key == "a-key");
            CHECK(rows[1].value == "a");
        }

        {
            auto cursor =
                snapshot->scan_all(put, dstd::ByteView{}, dstd::ByteView{});
            const auto rows = collect_scoped(cursor);
            REQUIRE(rows.size() == 2);
            CHECK(rows[0].scope == "/traces/a.pfw");
            CHECK(rows[0].key == "a-key");
            CHECK(rows[1].scope == "/traces/b.pfw");
            CHECK(rows[1].key == "b-key");
        }

        {
            auto cursor =
                snapshot->scan_all(sum, dstd::ByteView{}, dstd::ByteView{});
            const auto rows = collect_scoped(cursor);
            REQUIRE(rows.size() == 1);
            CHECK(rows[0].key == "total");
            CHECK(read_i64(view_of(rows[0].value)) == 4);
        }

        {
            const auto rows = scan_all(*snapshot, sum, first);
            REQUIRE(rows.size() == 1);
            CHECK(read_i64(view_of(rows[0].second)) == 1);
        }
    }

    TEST_CASE("a namespace of another format version is invisible") {
        dftu_utils_test::ScopedTestDir dir("snapshot_version");
        const ScopeKey scope = file_scope("/traces/v.pfw");
        const NamespaceSpec writer_spec = put_spec("dftu.test.versioned", 1);
        const NamespaceSpec other_spec = put_spec("dftu.test.versioned", 2);

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, writer_spec);
        Batch batch = writer->batch(*id, scope, 0);
        put_text(batch, "key-a", "a");
        commit_ok(*writer, std::move(batch));
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->state(writer_spec, scope) == ScopeState::Ready);
        CHECK(snapshot->state(other_spec, scope) == ScopeState::Absent);
        check_missing(*snapshot, other_spec, scope, "key-a");
        auto cursor = snapshot->scan(other_spec, scope, dstd::ByteView{},
                                     dstd::ByteView{});
        CHECK(cursor.at_end());
        check_text(*snapshot, writer_spec, scope, "key-a", "a");
    }

    TEST_CASE("generations count copies, drops and failures") {
        dftu_utils_test::ScopedTestDir replaced("snapshot_generations_drop");
        dftu_utils_test::ScopedTestDir failed("snapshot_generations_fail");
        dftu_utils_test::ScopedTestDir next("snapshot_generations_next");
        const ScopeKey scope = file_scope("/traces/order.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");

        dstd::String replaced_path;
        {
            auto writer = make_writer(replaced);
            auto id = add_ns(*writer, spec);
            commit_dropped_then_rewritten(*writer, *id, scope);
            close_ok(*writer);
            replaced_path = dstd::String(writer->path());
        }
        CHECK((copy_generations(replaced_path) ==
               dstd::Vector<std::uint64_t>{1, 3}));
        CHECK((drop_generations(replaced_path) ==
               dstd::Vector<std::uint64_t>{2}));
        {
            auto snapshot = open_snapshot(replaced.path());
            CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
            check_missing(*snapshot, spec, scope, "key-one");
            check_text(*snapshot, spec, scope, "key-two", "two");
            check_rows(*snapshot, spec, scope, {{"key-two", "two"}});
            check_generation(*snapshot, "dftu.test.put", scope, 3);
        }

        dstd::String failed_path;
        {
            auto writer = make_writer(failed);
            auto id = add_ns(*writer, spec);
            REQUIRE(writer->fail(*id, scope, 7).has_value());
            Batch batch = writer->batch(*id, scope, 0);
            put_text(batch, "key", "v");
            commit_ok(*writer, std::move(batch));
            close_ok(*writer);
            failed_path = dstd::String(writer->path());
        }
        CHECK((copy_generations(failed_path) ==
               dstd::Vector<std::uint64_t>{1, 2}));
        CHECK(drop_generations(failed_path).empty());
        {
            auto snapshot = open_snapshot(failed.path());
            CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
            check_text(*snapshot, spec, scope, "key", "v");
            check_generation(*snapshot, "dftu.test.put", scope, 2);
        }

        {
            auto writer = make_writer(next);
            auto id = add_ns(*writer, spec);
            commit_dropped_then_rewritten(*writer, *id, scope);
            close_ok(*writer);
        }
        dstd::String next_path;
        {
            auto writer = make_writer(next);
            auto id = add_ns(*writer, spec);
            Batch batch = writer->batch(*id, scope, 0);
            put_text(batch, "key-three", "three");
            commit_ok(*writer, std::move(batch));
            close_ok(*writer);
            next_path = dstd::String(writer->path());
        }
        CHECK((copy_generations(next_path) == dstd::Vector<std::uint64_t>{4}));
        {
            auto snapshot = open_snapshot(next.path());
            CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
            check_text(*snapshot, spec, scope, "key-three", "three");
            check_missing(*snapshot, spec, scope, "key-two");
            check_generation(*snapshot, "dftu.test.put", scope, 4);
        }
    }

    TEST_CASE("scans fold in commit order and in scope order") {
        dftu_utils_test::ScopedTestDir dir("snapshot_fold_order");
        const ScopeKey first = file_scope("/traces/a.pfw");
        const ScopeKey second = file_scope("/traces/b.pfw");
        const NamespaceSpec last = fold_spec("dftu.test.last", FoldKind::Last);
        const NamespaceSpec concat =
            fold_spec("dftu.test.concat", FoldKind::Concat);
        const dstd::String key = "same-key";

        auto writer = make_writer(dir);
        auto last_id = add_ns(*writer, last);
        auto concat_id = add_ns(*writer, concat);

        const auto fold_last = [&](const ScopeKey& scope,
                                   dstd::StringView value) {
            Batch batch = writer->batch(*last_id, scope, 0);
            batch.fold(view_of(key), view_of(value));
            commit_ok(*writer, std::move(batch));
        };
        const auto fold_concat = [&](const ScopeKey& scope,
                                     dstd::StringView value) {
            Batch batch = writer->batch(*concat_id, scope, 0);
            batch.fold(view_of(key), view_of(value));
            commit_ok(*writer, std::move(batch));
        };
        fold_last(first, "a1");
        fold_concat(first, "a1");
        fold_last(first, "a2");
        fold_concat(first, "a2");
        fold_last(second, "b1");
        fold_concat(second, "b1");
        fold_last(second, "b2");
        fold_concat(second, "b2");
        close_ok(*writer);

        auto snapshot = open_snapshot(dir.path());
        const auto expect_one = [&key](store::engine::ScanCursor& cursor,
                                       dstd::StringView expected) {
            const auto rows = collect(cursor);
            REQUIRE(rows.size() == 1);
            CHECK(rows[0].first == key);
            CHECK(rows[0].second == expected);
        };

        {
            auto cursor =
                snapshot->scan(last, first, dstd::ByteView{}, dstd::ByteView{});
            expect_one(cursor, "a2");
        }
        {
            auto cursor = snapshot->scan(concat, first, dstd::ByteView{},
                                         dstd::ByteView{});
            expect_one(cursor, "a1a2");
        }
        const dstd::Vector<ScopeKey> forward{first, second};
        const dstd::Vector<ScopeKey> backward{second, first};
        // The same two orders read under each namespace, in one table.
        const struct {
            const NamespaceSpec* ns;
            const dstd::Vector<ScopeKey>* order;
            const char* expected;
        } ordered[] = {{&last, &forward, "b2"},
                       {&concat, &forward, "a1a2b1b2"},
                       {&last, &backward, "a2"},
                       {&concat, &backward, "b1b2a1a2"}};
        for (const auto& row : ordered) {
            CAPTURE(row.expected);
            auto cursor = snapshot->scan(*row.ns, *row.order, dstd::ByteView{},
                                         dstd::ByteView{});
            expect_one(cursor, row.expected);
        }
        {
            auto cursor =
                snapshot->scan_all(last, dstd::ByteView{}, dstd::ByteView{});
            expect_one(cursor, "b2");
        }
        {
            auto cursor =
                snapshot->scan_all(concat, dstd::ByteView{}, dstd::ByteView{});
            expect_one(cursor, "a1a2b1b2");
        }
    }

    TEST_CASE("a whole drop at the generation of a copy does not hide it") {
        dftu_utils_test::ScopedTestDir dropped("snapshot_equal_drop_dropped");
        dftu_utils_test::ScopedTestDir copied("snapshot_equal_drop_copied");
        dftu_utils_test::ScopedTestDir merged("snapshot_equal_drop_merged");
        const ScopeKey scope = file_scope("/traces/e.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const dstd::String key = "shared";

        dstd::String drop_path;
        {
            auto writer = make_writer(dropped);
            auto id = add_ns(*writer, spec);
            Batch batch = writer->batch(*id, scope, 0);
            batch.put(view_of(key), view_of(dstd::String("dropped")));
            commit_ok(*writer, std::move(batch));
            REQUIRE(writer->drop(*id, scope).has_value());
            close_ok(*writer);
            drop_path = dstd::String(writer->path());
        }
        CHECK((drop_generations(drop_path) == dstd::Vector<std::uint64_t>{2}));

        const dstd::String first_path =
            write_one_put(copied, spec, scope, key, "old");
        const dstd::String second_path =
            write_one_put(copied, spec, scope, key, "kept");
        CHECK(only_copy_generation(second_path) == 2);

        forge_copy(first_path, merged, "w-first.dfs", 20);
        forge_copy(second_path, merged, "w-second.dfs", 30);
        forge_copy(drop_path, merged, "w-drop.dfs", 10);

        auto snapshot = open_snapshot(merged.path());
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
        check_text(*snapshot, spec, scope, key, "kept");
        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == 1);
        CHECK(rows[0].first == key);
        CHECK(rows[0].second == "kept");
        check_generation(*snapshot, "dftu.test.put", scope, 2);
    }

    TEST_CASE("a bad extent marks every copy of its commit") {
        dftu_utils_test::ScopedTestDir built("snapshot_bad_commit_built");
        dftu_utils_test::ScopedTestDir corrupt("snapshot_bad_commit_corrupt");
        const ScopeKey first = file_scope("/traces/a.pfw");
        const ScopeKey second = file_scope("/traces/b.pfw");
        const ScopeKey third = file_scope("/traces/c.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");

        const auto seal = [](dstd::StringView key, dstd::StringView value) {
            store::engine::SegmentBuilder builder;
            builder.add(view_of(key), view_of(value));
            auto sealed = builder.seal(nullptr, nullptr, nullptr);
            REQUIRE(sealed.has_value());
            return std::move(*sealed);
        };
        const auto add_scope = [](store::engine::DataFileWriter& file,
                                  std::uint32_t id, dstd::PathView path) {
            store::engine::ScopeItem item;
            item.local_id = id;
            item.kind = store::ScopeKind::File;
            item.paths.push_back(dstd::String(path));
            file.add(std::move(item));
        };
        const auto add_copy = [](store::engine::DataFileWriter& file,
                                 std::uint32_t id, std::uint32_t scope_id) {
            store::engine::CopyItem item;
            item.local_id = id;
            item.namespace_id = 1;
            item.scope_id = scope_id;
            item.generation = 1;
            item.state = store::engine::CopyState::Ready;
            file.add(std::move(item));
        };
        const auto extent_segment =
            [](std::uint32_t copy_id, std::uint32_t offset,
               dstd::StringView key, dstd::Span<const std::uint8_t> bytes) {
                store::engine::ExtentSegment segment;
                segment.copy_id = copy_id;
                segment.offset_in_extent = offset;
                segment.length = static_cast<std::uint32_t>(bytes.size());
                segment.entry_count = 1;
                segment.first_key = bytes_vector(key);
                segment.last_key = bytes_vector(key);
                return segment;
            };
        const auto append_extent =
            [](store::engine::DataFileWriter& file, std::uint64_t sequence,
               dstd::Span<const std::uint8_t> extent,
               dstd::Vector<store::engine::ExtentSegment> segments) {
                auto reference = file.append_extent(view_of(extent));
                REQUIRE(reference.has_value());
                store::engine::ExtentRefItem item;
                item.offset = reference->offset;
                item.length = reference->length;
                item.crc = reference->crc;
                item.sequence = sequence;
                item.segments = std::move(segments);
                return item;
            };

        const dstd::Path path = built.file("w-built.dfs");
        store::engine::ExtentRefItem shared{};
        {
            auto file = store::engine::DataFileWriter::create(
                path, SMALL_EXTENT, "host", "label");
            REQUIRE(file.has_value());

            store::engine::NamespaceItem namespaces;
            namespaces.local_id = 1;
            namespaces.name = dstd::String("dftu.test.put");
            file->add(std::move(namespaces));
            add_scope(*file, 1, "/traces/a.pfw");
            add_copy(*file, 1, 1);
            const auto segment_a1 = seal("a-1", "a-value-1");
            dstd::Vector<std::uint8_t> first_extent(segment_a1.begin(),
                                                    segment_a1.end());
            dstd::Vector<store::engine::ExtentSegment> first_segments;
            first_segments.push_back(extent_segment(1, 0, "a-1", segment_a1));
            file->add(append_extent(*file, 1, first_extent,
                                    std::move(first_segments)));
            REQUIRE(file->commit().has_value());

            add_scope(*file, 2, "/traces/b.pfw");
            add_copy(*file, 2, 2);
            const auto segment_a2 = seal("a-2", "a-value-2");
            const auto segment_b1 = seal("b-1", "b-value-1");
            dstd::Vector<std::uint8_t> shared_extent(segment_a2.begin(),
                                                     segment_a2.end());
            shared_extent.insert(shared_extent.end(), segment_b1.begin(),
                                 segment_b1.end());
            dstd::Vector<store::engine::ExtentSegment> shared_segments;
            shared_segments.push_back(extent_segment(1, 0, "a-2", segment_a2));
            shared_segments.push_back(
                extent_segment(2, static_cast<std::uint32_t>(segment_a2.size()),
                               "b-1", segment_b1));
            shared = append_extent(*file, 2, shared_extent,
                                   std::move(shared_segments));
            file->add(shared);
            REQUIRE(file->commit().has_value());

            add_scope(*file, 3, "/traces/c.pfw");
            add_copy(*file, 3, 3);
            const auto segment_c1 = seal("c-1", "c-value-1");
            dstd::Vector<std::uint8_t> third_extent(segment_c1.begin(),
                                                    segment_c1.end());
            dstd::Vector<store::engine::ExtentSegment> third_segments;
            third_segments.push_back(extent_segment(3, 0, "c-1", segment_c1));
            file->add(append_extent(*file, 3, third_extent,
                                    std::move(third_segments)));
            REQUIRE(file->commit().has_value());
            REQUIRE(file->close().has_value());
        }

        dstd::Vector<std::uint8_t> bytes = read_file(path);
        REQUIRE(shared.offset + shared.length <= bytes.size());
        bytes[static_cast<std::size_t>(shared.offset) + 4U] ^= 0xFFU;
        write_file(corrupt.file("w-bad.dfs"), without_footer(bytes));

        auto snapshot = open_snapshot(corrupt.path());
        CHECK(snapshot->state(spec, first) == ScopeState::Bad);
        CHECK(snapshot->state(spec, second) == ScopeState::Bad);
        CHECK(snapshot->state(spec, third) == ScopeState::Ready);
        for (const auto& hidden :
             {dstd::make_pair(first, dstd::String("a-1")),
              dstd::make_pair(first, dstd::String("a-2")),
              dstd::make_pair(second, dstd::String("b-1"))}) {
            auto found =
                snapshot->get(spec, hidden.first, view_of(hidden.second));
            REQUIRE(found.has_value());
            CHECK_FALSE(found->has_value());
        }
        {
            dstd::Vector<ScopeKey> order;
            order.push_back(first);
            order.push_back(second);
            auto cursor =
                snapshot->scan(spec, order, dstd::ByteView{}, dstd::ByteView{});
            CHECK(cursor.at_end());
        }
        check_text(*snapshot, spec, third, "c-1", "c-value-1");
        const auto rows = scan_all(*snapshot, spec, third);
        REQUIRE(rows.size() == 1);
        CHECK(rows[0].first == "c-1");
        CHECK(rows[0].second == "c-value-1");
    }

    TEST_CASE("an entry larger than an extent commits as a run of its own") {
        const std::size_t lengths[] = {3900, 3925, 3950, 3975,
                                       4000, 4025, 4050};
        const auto large_key = [&lengths](std::size_t index) {
            dstd::String key(lengths[index], 'k');
            key[key.size() - 1] = static_cast<char>('a' + index);
            return key;
        };
        const ScopeKey scope = file_scope("/traces/large.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");

        dftu_utils_test::ScopedTestDir dir("snapshot_extent_entry_large");
        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            for (std::size_t index = 0; index < std::size(lengths); ++index) {
                Batch batch = writer->batch(*id, scope, 0);
                batch.put(view_of(large_key(index)),
                          view_of(dstd::String("value")));
                commit_ok(*writer, std::move(batch));
            }
            flush_ok(*writer);

            auto reader =
                engine::DataFileReader::open(dstd::Path(writer->path()));
            REQUIRE(reader.has_value());
            REQUIRE(extent_refs_of(*reader).size() == std::size(lengths));
            for (const store::engine::IndexedExtentRef& extent :
                 extent_refs_of(*reader)) {
                REQUIRE(extent.ref.segments.size() == 1);
                CHECK(extent.ref.segments[0].length >=
                      SMALL_EXTENT - store::engine::EXTENT_HEADER_BYTES);
                CHECK(extent.ref.length % store::engine::EXTENT_ALIGN_BYTES ==
                      0);
            }
            close_ok(*writer);
        }

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
        for (std::size_t index = 0; index < std::size(lengths); ++index) {
            check_text(*snapshot, spec, scope, large_key(index), "value");
        }
        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == std::size(lengths));
        for (std::size_t index = 0; index < std::size(lengths); ++index) {
            CHECK(rows[index].first == large_key(index));
            CHECK(rows[index].second == "value");
        }
    }

    TEST_CASE("a concat batch is sized by its folded length") {
        dftu_utils_test::ScopedTestDir dir("snapshot_extent_concat");
        const ScopeKey scope = file_scope("/traces/concat.pfw");
        const NamespaceSpec spec =
            fold_spec("dftu.test.concat", FoldKind::Concat);
        constexpr std::size_t VALUE_COUNT = 200;
        const dstd::String keys[] = {"dup-a", "dup-b"};

        dstd::String expected;
        for (std::size_t index = 0; index < VALUE_COUNT; ++index) {
            expected += concat_value(static_cast<int>(index));
        }
        REQUIRE(expected.size() == VALUE_COUNT * 17);

        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            Batch batch = writer->batch(*id, scope, 0);
            for (const dstd::String& key : keys) {
                for (std::size_t index = 0; index < VALUE_COUNT; ++index) {
                    batch.fold(view_of(key),
                               view_of(concat_value(static_cast<int>(index))));
                }
            }
            commit_ok(*writer, std::move(batch));
            close_ok(*writer);
        }

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
        for (const dstd::String& key : keys) {
            check_text(*snapshot, spec, scope, key, expected);
        }
        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == 2);
        CHECK(rows[0].first == "dup-a");
        CHECK(rows[0].second == expected);
        CHECK(rows[1].first == "dup-b");
        CHECK(rows[1].second == expected);
    }

    TEST_CASE("a batch that fills an extent exactly stays in one segment") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_extent_exact", "/traces/exact.pfw");
        // 64 entries of 512 bytes and one of 451 bytes per granule make the
        // segment 131072 bytes, i.e. exactly one extent of the size named here.
        constexpr std::uint32_t EXTENT = 128U * 1024U;
        constexpr std::size_t SMALL_VALUE = 446;
        constexpr std::size_t BIG_COUNT = 255;
        constexpr std::size_t BIG_VALUE = 508;

        engine::WriterOptions options;
        options.extent_size = EXTENT;
        options.host = dstd::String("host");
        options.label = dstd::String("label");
        auto writer = make_writer(dir, options);
        auto id = add_ns(*writer, spec);
        Batch batch = writer->batch(*id, scope, 0);
        const dstd::String small_key("\0\x01", 2);
        batch.put(view_of(small_key), view_of(dstd::String(SMALL_VALUE, 's')));
        for (std::size_t index = 0; index < BIG_COUNT; ++index) {
            const dstd::String key(1, static_cast<char>(index + 1));
            batch.put(view_of(key), view_of(dstd::String(BIG_VALUE, 'v')));
        }
        commit_ok(*writer, std::move(batch));
        close_ok(*writer);

        auto reader = engine::DataFileReader::open(dstd::Path(writer->path()));
        REQUIRE(reader.has_value());
        REQUIRE(extent_refs_of(*reader).size() == 1);
        REQUIRE(extent_refs_of(*reader)[0].ref.segments.size() == 1);
        CHECK(extent_refs_of(*reader)[0].ref.segments[0].entry_count ==
              BIG_COUNT + 1);
        CHECK(extent_refs_of(*reader)[0].ref.segments[0].length == EXTENT);

        auto snapshot = open_snapshot(dir.path());
        const auto rows = scan_all(*snapshot, spec, scope);
        REQUIRE(rows.size() == BIG_COUNT + 1);
        CHECK(rows[0].first == small_key);
        CHECK(rows[0].second == dstd::String(SMALL_VALUE, 's'));
        for (std::size_t index = 0; index < BIG_COUNT; ++index) {
            CHECK(rows[index + 1].first ==
                  dstd::String(1, static_cast<char>(index + 1)));
            CHECK(rows[index + 1].second == dstd::String(BIG_VALUE, 'v'));
        }
        check_text(*snapshot, spec, scope, dstd::String(1, '\x05'),
                   dstd::String(BIG_VALUE, 'v'));
    }

    TEST_CASE(
        "a root of four writers opens the same with one and eight threads") {
        dftu_utils_test::ScopedTestDir dir("snapshot_open_threads");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        constexpr int WRITERS = 4;
        constexpr int BATCHES = 8;
        constexpr int KEYS = 1000;
        dstd::Vector<ScopeKey> scopes;
        for (int w = 0; w < WRITERS; ++w) {
            scopes.push_back(file_scope(dstd::fmt<"/traces/w{}.pfw">(w)));
        }
        for (int w = 0; w < WRITERS; ++w) {
            write_scoped_file(dir, spec, scopes[static_cast<std::size_t>(w)],
                              BATCHES, KEYS, false);
        }

        const OpenDump one = [&] {
            ScopedDefaultRuntime runtime(1);
            return dump_open(dir, spec, scopes);
        }();
        const OpenDump eight = [&] {
            ScopedDefaultRuntime runtime(8);
            return dump_open(dir, spec, scopes);
        }();

        CHECK(one.text == eight.text);
        CHECK(one.files == WRITERS);
        CHECK(eight.files == WRITERS);
        CHECK(one.extents == eight.extents);
        for (int w = 0; w < WRITERS; ++w) {
            CHECK(one.text.find(dstd::fmt<"state /traces/w{}.pfw 1">(w)) !=
                  dstd::String::npos);
        }
        CHECK(one.text.find("b0-key-0000=value-0") != dstd::String::npos);
        CHECK(one.extents >= WRITERS * BATCHES);
        CHECK(one.extents == eight.extents);
        CHECK(eight.read_calls == one.read_calls);
        CHECK(eight.commits == one.commits);
        CHECK(eight.commits >= WRITERS);
        CHECK(eight.commits_verified == 0);
        CHECK(one.commits_verified == 0);
        CHECK(one.extents_read == one.extents);
        CHECK(eight.extents_read == eight.extents);
        CHECK(one.indexes_read == 0);
        CHECK(eight.indexes_read == 0);
        CHECK(eight.metadata_blocks_read == one.metadata_blocks_read);
        CHECK(eight.metadata_blocks_read >= 2U * WRITERS);
        CHECK(eight.read_calls == eight.extents_read +
                                      eight.metadata_blocks_read +
                                      eight.page_reads);
    }

    TEST_CASE("a corrupt extent in a middle run marks only its commit bad") {
        dftu_utils_test::ScopedTestDir dir("snapshot_open_corrupt");
        dftu_utils_test::ScopedTestDir copy_dir("snapshot_open_corrupt_copy");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const ThreeScopeFile file(dir, spec);
        const dstd::Vector<ScopeKey>& scopes = file.scopes;
        const dstd::Path& path = file.path;
        const store::engine::ExtentRefItem& middle = file.middle;
        std::uint64_t middle_raw = 0;
        for (const store::engine::ExtentSegment& segment : middle.segments) {
            middle_raw += segment.length;
        }
        CHECK(middle_raw > SMALL_EXTENT);
        CHECK(middle.length % store::engine::EXTENT_ALIGN_BYTES == 0);

        dstd::Vector<std::uint8_t> bytes = read_file(path);
        REQUIRE(middle.offset + middle.length <= bytes.size());
        // The last byte of the reference is padding no segment covers, so only
        // the block crc sees it.
        bytes[static_cast<std::size_t>(middle.offset) + middle.length - 1U] ^=
            0xFFU;
        write_file(copy_dir.file("w-corrupt.dfs"), without_footer(bytes));

        const auto check = [&](std::size_t threads) {
            ScopedDefaultRuntime runtime(threads);
            auto snapshot = open_snapshot(copy_dir.path());
            CHECK(snapshot->skipped().empty());
            CHECK(snapshot->state(spec, scopes[1]) == ScopeState::Bad);
            CHECK(snapshot->state(spec, scopes[0]) == ScopeState::Ready);
            CHECK(snapshot->state(spec, scopes[2]) == ScopeState::Ready);
            check_missing(*snapshot, spec, scopes[1], "b0-key-0000");
            check_text(*snapshot, spec, scopes[2], "b0-key-0000", "value-0");
            auto cursor = snapshot->scan(spec, scopes[0], dstd::ByteView{},
                                         dstd::ByteView{});
            CHECK(collect(cursor).size() == 1000);
            CHECK(snapshot->open_stats().files == 1);
            CHECK(snapshot->open_stats().extents == 3);
            CHECK(snapshot->read_stats().commits_verified == 3);
            CHECK(snapshot->read_stats().read_calls ==
                  3 + snapshot->read_stats().page_reads);
        };
        check(1);
        check(8);

        // A later snapshot of one store does not check a good commit again,
        // and still finds the bad one.
        const auto verified =
            dstd::make_shared<engine::detail::VerifiedCommits>();
        const auto read_all = [&](const engine::Snapshot& snapshot) {
            CHECK(snapshot.state(spec, scopes[1]) == ScopeState::Bad);
            for (const std::size_t at : {std::size_t{0}, std::size_t{2}}) {
                auto cursor = snapshot.scan(spec, scopes[at], dstd::ByteView{},
                                            dstd::ByteView{});
                CHECK(collect(cursor).size() == 1000);
            }
        };
        auto first = open_snapshot(copy_dir.path(), verified);
        read_all(*first);
        CHECK(first->read_stats().commits_verified == 3);
        auto second = open_snapshot(copy_dir.path(), verified);
        read_all(*second);
        CHECK(second->read_stats().commits_verified == 1);
    }

    TEST_CASE("a block that cannot be read fails its queries with the error") {
        dftu_utils_test::ScopedTestDir dir("snapshot_read_error");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const dstd::Vector<ScopeKey> scopes = {
            file_scope("/traces/a.pfw"), file_scope("/traces/b.pfw"),
            file_scope("/traces/c.pfw"), file_scope("/traces/d.pfw")};
        write_scopes_file(dir, spec, scopes, 1000, true);
        const dstd::Path path = only_data_file(dir.path());
        write_file(path, without_footer(read_file(path)));
        drop_summary(dir.path());
        const dstd::String key_text = "b0-key-0000";
        const dstd::ByteView key = view_of(key_text);

        ScopedDefaultRuntime runtime(1);
        auto snapshot = open_snapshot(dir.path());

        // A directory put in place of the snapshot's descriptor makes every
        // read of the file fail with EISDIR, an error that is not a bad crc.
        const int data_fd = descriptor_of(path);
        REQUIRE(data_fd >= 0);
        const int saved_fd = ::dup(data_fd);
        REQUIRE(saved_fd >= 0);
        const int dir_fd = ::open(dir.path().c_str(), O_RDONLY);
        REQUIRE(dir_fd >= 0);
        REQUIRE(::dup2(dir_fd, data_fd) == data_fd);

        auto failed = snapshot->get(spec, scopes[0], key);
        CHECK_FALSE(failed.has_value());
        auto cursor =
            snapshot->scan(spec, scopes[1], dstd::ByteView{}, dstd::ByteView{});
        CHECK(cursor.at_end());
        REQUIRE(cursor.error().has_value());
        CHECK(snapshot->state(spec, scopes[2]) == ScopeState::Bad);
        CHECK(snapshot->read_stats().commits_verified == 0);

        REQUIRE(::dup2(saved_fd, data_fd) == data_fd);
        ::close(saved_fd);
        ::close(dir_fd);
        auto still = snapshot->get(spec, scopes[0], key);
        CHECK_FALSE(still.has_value());
        auto fresh = snapshot->get(spec, scopes[3], key);
        REQUIRE(fresh.has_value());
        REQUIRE(fresh->has_value());
        CHECK(to_std((*fresh)->bytes()) == "value-0");
        CHECK(snapshot->read_stats().commits_verified == 1);
        CHECK_FALSE(snapshot->check().has_value());
    }

    TEST_CASE(
        "a bad extent of a closed file fails only the queries that read it") {
        dftu_utils_test::ScopedTestDir dir("snapshot_synced_bad_extent");
        dftu_utils_test::ScopedTestDir copy_dir(
            "snapshot_synced_bad_extent_copy");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const ScopeKey both = file_scope("/traces/both.pfw");
        const ScopeKey late = file_scope("/traces/late.pfw");
        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            const auto put = [&](const ScopeKey& scope, dstd::StringView tag) {
                commit_tagged(*writer, *id, scope, tag, 100);
            };
            put(both, "b0");
            flush_ok(*writer);
            put(both, "b1");
            put(late, "late");
            flush_ok(*writer);
            close_ok(*writer);
        }
        const dstd::Path path = only_data_file(dir.path());
        auto reader = engine::DataFileReader::open(path);
        REQUIRE(reader.has_value());
        CHECK(reader->index().closed);
        const dstd::Vector<store::engine::IndexedExtentRef> refs =
            extent_refs_of(*reader);
        const store::engine::ExtentRefItem* late_extent = nullptr;
        for (const store::engine::IndexedExtentRef& ref : refs) {
            for (const store::engine::ExtentSegment& segment :
                 ref.ref.segments) {
                if (to_std(view_of(segment.first_key)).rfind("late-", 0) == 0) {
                    late_extent = &ref.ref;
                }
            }
        }
        REQUIRE(late_extent != nullptr);
        dstd::Vector<std::uint8_t> bytes = read_file(path);
        REQUIRE(late_extent->offset + late_extent->length <= bytes.size());
        const auto late_at = static_cast<std::size_t>(late_extent->offset);
        auto late_pages = store::engine::ExtentPages::open(
            dstd::ByteView{bytes.data() + late_at, late_extent->length});
        REQUIRE(late_pages.has_value());
        bytes[late_at + late_pages->entry(0).stored_offset] ^= 0xFFU;
        const dstd::Path copy_path = copy_dir.file("w-synced-bad.dfs");
        write_file(copy_path, bytes);

        ScopedDefaultRuntime runtime(1);
        auto snapshot = open_snapshot(copy_dir.path());
        CHECK(snapshot->state(spec, late) == ScopeState::Ready);
        CHECK(snapshot->read_stats().extents_read == 0);

        const dstd::String late_key = dstd::fmt<"late-{}">(key_of(0));
        auto failed = snapshot->get(spec, late, view_of(late_key));
        REQUIRE_FALSE(failed.has_value());
        CHECK(failed.error().is(dstd::Condition::Parse));
        auto late_cursor =
            snapshot->scan(spec, late, dstd::ByteView{}, dstd::ByteView{});
        CHECK(late_cursor.at_end());
        REQUIRE(late_cursor.error().has_value());
        CHECK(late_cursor.error()->is(dstd::Condition::Parse));

        const dstd::String both_key = dstd::fmt<"b1-{}">(key_of(0));
        check_text(*snapshot, spec, both, both_key, value_of(0));
        CHECK(snapshot->read_stats().extents_read == 2);

        const int data_fd = descriptor_of(copy_path);
        REQUIRE(data_fd >= 0);
        const int saved_fd = ::dup(data_fd);
        REQUIRE(saved_fd >= 0);
        const int dir_fd = ::open(copy_dir.path().c_str(), O_RDONLY);
        REQUIRE(dir_fd >= 0);
        REQUIRE(::dup2(dir_fd, data_fd) == data_fd);
        const dstd::String first_key = dstd::fmt<"b0-{}">(key_of(0));
        auto unreadable = snapshot->get(spec, both, view_of(first_key));
        REQUIRE_FALSE(unreadable.has_value());
        CHECK(unreadable.error().is(dstd::Condition::Io));
        REQUIRE(::dup2(saved_fd, data_fd) == data_fd);
        ::close(saved_fd);
        ::close(dir_fd);
        auto still = snapshot->get(spec, both, view_of(first_key));
        REQUIRE_FALSE(still.has_value());
        CHECK(still.error().is(dstd::Condition::Io));
        auto again = snapshot->get(spec, both, view_of(both_key));
        REQUIRE(again.has_value());
        CHECK(again->has_value());
    }

    TEST_CASE(
        "a durable commit marks its extents synced and a close its file") {
        dftu_utils_test::ScopedTestDir dir("snapshot_synced_mark");
        dftu_utils_test::ScopedTestDir cut_dir("snapshot_synced_mark_cut");
        NamespaceSpec durable_spec = put_spec("dftu.test.durable");
        durable_spec.durable = true;
        const NamespaceSpec loose_spec = put_spec("dftu.test.loose");
        const ScopeKey scope = file_scope("/traces/mark.pfw");
        const dstd::String key_text = dstd::fmt<"b0-{}">(key_of(0));

        auto writer = make_writer(dir);
        auto durable_id = writer->add_namespace(durable_spec);
        auto loose_id = writer->add_namespace(loose_spec);
        REQUIRE(durable_id.has_value());
        REQUIRE(loose_id.has_value());
        const auto put = [&](store::engine::NamespaceId id) {
            Batch entries = writer->batch(id, scope, 0);
            for (int k = 0; k < 100; ++k) {
                const dstd::String key = dstd::fmt<"b0-{}">(key_of(k));
                const dstd::String value = value_of(k);
                entries.put(view_of(key), view_of(value));
            }
            commit_ok(*writer, std::move(entries));
            flush_ok(*writer);
        };
        put(*durable_id);
        put(*loose_id);
        const dstd::Path path(writer->path());
        {
            auto open_file = engine::DataFileReader::open(path);
            REQUIRE(open_file.has_value());
            CHECK_FALSE(open_file->index().closed);
            const auto& refs = extent_refs_of(*open_file);
            REQUIRE(refs.size() == 2);
            const auto& first =
                refs[0].sequence < refs[1].sequence ? refs[0] : refs[1];
            const auto& second =
                refs[0].sequence < refs[1].sequence ? refs[1] : refs[0];
            CHECK(first.ref.synced == 1);
            CHECK(second.ref.synced == 0);
        }
        close_ok(*writer);
        auto closed_file = engine::DataFileReader::open(path);
        REQUIRE(closed_file.has_value());
        CHECK(closed_file->index().closed);

        write_file(cut_dir.file("w-mark.dfs"), without_footer(read_file(path)));
        ScopedDefaultRuntime runtime(1);
        auto snapshot = open_snapshot(cut_dir.path());
        auto durable_found =
            snapshot->get(durable_spec, scope, view_of(key_text));
        REQUIRE(durable_found.has_value());
        CHECK(durable_found->has_value());
        CHECK(snapshot->read_stats().commits_verified == 0);
        auto loose_found = snapshot->get(loose_spec, scope, view_of(key_text));
        REQUIRE(loose_found.has_value());
        CHECK(loose_found->has_value());
        CHECK(snapshot->read_stats().commits_verified == 1);
    }

    TEST_CASE("a durable record marks synced only the extents a sync covered") {
        dftu_utils_test::ScopedTestDir dir("snapshot_synced_cover");
        NamespaceSpec durable_spec = put_spec("dftu.test.durable");
        durable_spec.durable = true;
        const NamespaceSpec loose_spec = put_spec("dftu.test.loose");
        const ScopeKey scope = file_scope("/traces/cover.pfw");
        // A gate that never records keeps the timer to what shows nothing,
        // so only the calls below write the records that show data.
        engine::WriterOptions options = small_extents();
        options.gate =
            engine::RecordGate{[](void*, coro::Executor&) {}, nullptr};
        auto writer = make_writer(dir, options);
        auto durable_id = add_ns(*writer, durable_spec);
        auto loose_id = add_ns(*writer, loose_spec);
        Batch first = writer->batch(*durable_id, scope, 0);
        put_text(first, "d", "1");
        commit_ok(*writer, std::move(first));
        flush_ok(*writer);
        const std::uint64_t syncs = engine::CommitterTestHook::syncs();
        // An extent with no durable batch, written and queued with no sync.
        Batch loose = writer->batch(*loose_id, scope, 0);
        put_text(loose, "l", "2");
        commit_ok(*writer, std::move(loose));
        REQUIRE(store_runtime().submit(writer->settle()).get().has_value());
        // A durable erase joins the same record, which syncs nothing.
        REQUIRE(writer->erase(*durable_id, scope, view_of("d"), view_of("e"))
                    .has_value());
        REQUIRE(writer->record_shown_presynced(writer->cutoff()).has_value());
        CHECK(engine::CommitterTestHook::syncs() == syncs);
        {
            auto open_file =
                engine::DataFileReader::open(dstd::Path(writer->path()));
            REQUIRE(open_file.has_value());
            const auto refs = extent_refs_of(*open_file);
            REQUIRE(refs.size() == 2);
            const auto& later =
                refs[0].sequence < refs[1].sequence ? refs[1] : refs[0];
            // No sync covered the loose extent, so a reader checks it.
            CHECK(later.ref.synced == 0);
        }
        REQUIRE(writer->sync_recorded().has_value());
        close_ok(*writer);
    }

    TEST_CASE(
        "a checkpoint lists as synced only a commit whose record a sync "
        "covered") {
        dftu_utils_test::ScopedTestDir dir("snapshot_synced_summary");
        dftu_utils_test::ScopedTestDir cut_dir("snapshot_synced_summary_cut");
        NamespaceSpec durable_spec = put_spec("dftu.test.durable");
        durable_spec.durable = true;
        const NamespaceSpec loose_spec = put_spec("dftu.test.loose");
        const ScopeKey scope = file_scope("/traces/summary.pfw");
        const ScopeKey later_scope = file_scope("/traces/later.pfw");
        engine::WriterOptions options = small_extents();
        options.gate =
            engine::RecordGate{[](void*, coro::Executor&) {}, nullptr};
        auto writer = make_writer(dir, options);
        auto durable_id = add_ns(*writer, durable_spec);
        auto loose_id = add_ns(*writer, loose_spec);
        const auto queue = [&](store::engine::NamespaceId id,
                               const ScopeKey& at, dstd::StringView key) {
            Batch batch = writer->batch(id, at, 0);
            put_text(batch, key, "v");
            commit_ok(*writer, std::move(batch));
            REQUIRE(store_runtime().submit(writer->settle()).get().has_value());
        };
        // Both extents are synced before their record, and no sync covers
        // the record itself.
        queue(*loose_id, scope, "first");
        queue(*durable_id, scope, "durable");
        REQUIRE(writer->sync_queued(writer->cutoff()).has_value());
        const std::uint64_t syncs = engine::CommitterTestHook::syncs();
        REQUIRE(writer->record_shown_presynced(writer->cutoff()).has_value());
        const dstd::Path path(writer->path());
        std::uint64_t sequence = 0;
        {
            auto opened = engine::DataFileReader::open(path);
            REQUIRE(opened.has_value());
            const auto refs = extent_refs_of(*opened);
            REQUIRE(refs.size() == 2);
            for (const auto& indexed : refs) CHECK(indexed.ref.synced == 1);
            sequence = refs[0].sequence;
        }
        // Records that sync nothing, past a checkpoint, which lists the
        // first one by summary.
        const int later = static_cast<int>(engine::CHECKPOINT_INTERVAL);
        for (int at = 0; at < later; ++at) {
            queue(*loose_id, later_scope, dstd::fmt<"later-{}">(key_of(at)));
            REQUIRE(
                writer->record_shown_presynced(writer->cutoff()).has_value());
        }
        CHECK(engine::CommitterTestHook::syncs() == syncs);

        dstd::Vector<std::uint8_t> bytes = read_file(path);
        {
            auto opened = engine::DataFileReader::open(path);
            REQUIRE(opened.has_value());
            const engine::CommitRefItem* summary = nullptr;
            for (const auto& item : opened->index().commit_refs) {
                if (item.sequence == sequence) summary = &item;
            }
            REQUIRE(summary != nullptr);
            CHECK(summary->synced == 0);
            // A crash loses the record no sync covered.
            REQUIRE(summary->record_offset + 64 <= bytes.size());
            std::fill_n(bytes.begin() +
                            static_cast<std::ptrdiff_t>(summary->record_offset),
                        64, std::uint8_t{0});
        }
        write_file(cut_dir.file("w-summary.dfs"), bytes);
        {
            ScopedDefaultRuntime runtime(1);
            auto snapshot = open_snapshot(cut_dir.path());
            const NamespaceSpec* specs[] = {&durable_spec, &loose_spec};
            for (const NamespaceSpec* spec : specs) {
                auto cursor = snapshot->scan_all(*spec, {}, {});
                std::size_t rows = 0;
                while (!cursor.at_end()) {
                    CHECK(cursor.value().has_value());
                    ++rows;
                    cursor.next();
                }
                CHECK_FALSE(cursor.error().has_value());
                // The copies of the lost record read Bad, the later ones
                // read whole.
                CHECK(rows == (spec == &loose_spec
                                   ? static_cast<std::size_t>(later)
                                   : 0U));
            }
        }
        REQUIRE(writer->sync_recorded().has_value());
        close_ok(*writer);
    }

    TEST_CASE(
        "a scan reads each scope's extents only when it reaches the scope") {
        dftu_utils_test::ScopedTestDir dir("snapshot_lazy_scan");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const dstd::Vector<ScopeKey> scopes = {file_scope("/traces/a.pfw"),
                                               file_scope("/traces/b.pfw"),
                                               file_scope("/traces/c.pfw")};
        write_scopes_file(dir, spec, scopes, 1000, true);
        ScopedDefaultRuntime runtime(1);
        auto snapshot = open_snapshot(dir.path());

        // The begin bound is a temporary: the scan keeps its own copy, and
        // reads it each time a segment's extent loads.
        auto cursor = snapshot->scan(
            spec, dstd::Span<const ScopeKey>(scopes.data(), scopes.size()),
            view_of(dstd::fmt<"b0-{}">(key_of(500))), dstd::ByteView{});
        REQUIRE_FALSE(cursor.at_end());
        CHECK(to_std(cursor.key()) == dstd::fmt<"b0-{}">(key_of(500)));
        CHECK(snapshot->read_stats().extents_read == 1);
        std::size_t rows = 0;
        while (!cursor.at_end()) {
            ++rows;
            cursor.next();
        }
        CHECK_FALSE(cursor.error().has_value());
        CHECK(rows == 3U * 500U);
        CHECK(snapshot->read_stats().extents_read == 3);
    }

    TEST_CASE(
        "closed files read through their directories as their chains do") {
        dftu_utils_test::ScopedTestDir dir("snapshot_directory_same");
        dftu_utils_test::ScopedTestDir cut_dir("snapshot_directory_same_cut");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const dstd::Vector<ScopeKey> scopes = {
            file_scope("/traces/a.pfw"), file_scope("/traces/b.pfw"),
            file_scope("/traces/c.pfw"), file_scope("/traces/d.pfw")};
        const auto put = [&](engine::Writer& writer,
                             store::engine::NamespaceId id,
                             const ScopeKey& scope, dstd::StringView tag) {
            Batch entries = writer.batch(id, scope, 0);
            for (int k = 0; k < 50; ++k) {
                const dstd::String key = dstd::fmt<"key-{}">(key_of(k));
                const dstd::String value = dstd::fmt<"{}-{}">(tag, value_of(k));
                entries.put(view_of(key), view_of(value));
            }
            REQUIRE(writer.commit(std::move(entries)).has_value());
        };
        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            for (std::size_t s = 0; s < 3; ++s) {
                put(*writer, *id, scopes[s], "first");
                flush_ok(*writer);
            }
            close_ok(*writer);
        }
        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            put(*writer, *id, scopes[0], "second");
            REQUIRE(writer->drop(*id, scopes[1]).has_value());
            const dstd::String begin = dstd::fmt<"key-{}">(key_of(10));
            const dstd::String end = dstd::fmt<"key-{}">(key_of(20));
            REQUIRE(writer->drop(*id, scopes[2], view_of(begin), view_of(end))
                        .has_value());
            put(*writer, *id, scopes[3], "second");
            close_ok(*writer);
        }
        {
            auto writer = make_writer(dir);
            auto id = add_ns(*writer, spec);
            for (int commit = 0; commit < 150; ++commit) {
                const ScopeKey scope =
                    file_scope(dstd::fmt<"/traces/m{}.pfw">(commit % 4));
                Batch entries = writer->batch(*id, scope, 0);
                const dstd::String key = dstd::fmt<"many-{}">(key_of(commit));
                entries.put(view_of(key), view_of(value_of(commit)));
                if (commit == 77) {
                    entries.put(view_of(dstd::String("many-big")),
                                view_of(dstd::String(3 * SMALL_EXTENT, 'b')));
                }
                commit_ok(*writer, std::move(entries));
                flush_ok(*writer);
            }
            close_ok(*writer);
        }
        for (const auto& entry : dftu_utils_test::list_dir(dir.path())) {
            if (!is_data_file(entry.path)) continue;
            const dstd::String path(entry.path.str());
            auto light = engine::DataFileReader::open(
                dstd::Path(path), store::engine::FooterItems::Directory);
            REQUIRE(light.has_value());
            CHECK(light->index().tail.has_value());
            CHECK(light->index().scopes.empty());
            CHECK(light->index().copies.empty());
            auto full = engine::DataFileReader::open(dstd::Path(path));
            REQUIRE(full.has_value());
            CHECK_FALSE(full->index().scopes.empty());
            write_file(cut_dir.file(entry.path.view().filename()),
                       without_footer(read_file(path)));
        }

        const auto dump = [&](dstd::PathView root) {
            auto snapshot = open_snapshot(root);
            CHECK(snapshot->skipped().empty());
            dstd::String text;
            auto generations = snapshot->generations();
            REQUIRE(generations.has_value());
            for (const store::engine::ScopeGeneration& generation :
                 *generations) {
                text += dstd::fmt<"generation {} {} {}\n">(
                    generation.namespace_name, generation.scope.paths[0],
                    generation.generation);
            }
            for (const ScopeKey& scope : scopes) {
                text += dstd::fmt<"state {} {}\n">(
                    scope.paths[0],
                    static_cast<int>(snapshot->state(spec, scope)));
            }
            auto cursor =
                snapshot->scan_all(spec, dstd::ByteView{}, dstd::ByteView{});
            for (const ScopedRow& row : collect_scoped(cursor)) {
                text += dstd::fmt<"{} {}={}\n">(row.scope, row.key, row.value);
            }
            return text;
        };
        const dstd::String closed = dump(dir.path());
        CHECK(closed == dump(cut_dir.path()));
        CHECK(closed.find(dstd::fmt<"/traces/m1.pfw many-{}">(key_of(149))) !=
              dstd::String::npos);
        CHECK(closed.find(dstd::fmt<"/traces/m1.pfw many-big={}">(
                  dstd::String(3 * SMALL_EXTENT, 'b'))) != dstd::String::npos);
        const auto checked = [](dstd::PathView root) {
            auto snapshot = open_snapshot(root);
            auto report = snapshot->check();
            REQUIRE(report.has_value());
            CHECK(report->bad_commits.empty());
            CHECK(report->bad_segments.empty());
            return dstd::fmt<"{} {} {}">(report->commits, report->blocks,
                                         report->segments);
        };
        CHECK(checked(dir.path()) == checked(cut_dir.path()));
        CHECK(closed.find(dstd::fmt<"/traces/a.pfw key-{}=second-">(
                  key_of(0))) != dstd::String::npos);
        CHECK(closed.find("/traces/b.pfw key-") == dstd::String::npos);
        CHECK(closed.find(dstd::fmt<"/traces/c.pfw key-{}">(key_of(15))) ==
              dstd::String::npos);
        CHECK(closed.find(dstd::fmt<"/traces/c.pfw key-{}">(key_of(25))) !=
              dstd::String::npos);
        CHECK(closed.find(dstd::fmt<"/traces/d.pfw key-{}">(key_of(0))) !=
              dstd::String::npos);
    }

    TEST_CASE("a bad commit decides over one that cannot be read") {
        dftu_utils_test::ScopedTestDir dir("snapshot_bad_over_failed");
        dftu_utils_test::ScopedTestDir copy_dir(
            "snapshot_bad_over_failed_copy");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const ScopeKey both = file_scope("/traces/both.pfw");
        const ScopeKey late = file_scope("/traces/late.pfw");
        {
            // One record must hold both batches of the second flush, so no
            // timer may commit the first before the second arrives.
            engine::WriterOptions options = small_extents();
            options.commit_interval = std::chrono::hours(1);
            auto writer = make_writer(dir, options);
            auto id = add_ns(*writer, spec);
            const auto put = [&](const ScopeKey& scope, dstd::StringView tag) {
                commit_tagged(*writer, *id, scope, tag, 100);
            };
            put(both, "b0");
            flush_ok(*writer);
            put(both, "b1");
            put(late, "b0");
            flush_ok(*writer);
            close_ok(*writer);
        }
        const dstd::Path path = only_data_file(dir.path());
        auto reader = engine::DataFileReader::open(path);
        REQUIRE(reader.has_value());
        const auto& refs = extent_refs_of(*reader);
        const auto newest = std::max_element(refs.begin(), refs.end(),
                                             [](const auto& a, const auto& b) {
                                                 return a.sequence < b.sequence;
                                             });
        const auto oldest = std::min_element(refs.begin(), refs.end(),
                                             [](const auto& a, const auto& b) {
                                                 return a.sequence < b.sequence;
                                             });
        REQUIRE(oldest->sequence < newest->sequence);
        const store::engine::ExtentRefItem newer = newest->ref;
        REQUIRE(std::count_if(refs.begin(), refs.end(), [&](const auto& r) {
                    return r.sequence == newest->sequence;
                }) == 2);

        dstd::Vector<std::uint8_t> bytes = read_file(path);
        REQUIRE(newer.offset + newer.length <= bytes.size());
        bytes[static_cast<std::size_t>(newer.offset) + newer.length - 1U] ^=
            0xFFU;
        const dstd::Path copy_path = copy_dir.file("w-bad-over-failed.dfs");
        write_file(copy_path, without_footer(bytes));

        ScopedDefaultRuntime runtime(1);
        auto snapshot = open_snapshot(copy_dir.path());
        CHECK(snapshot->state(spec, late) == ScopeState::Bad);
        CHECK(snapshot->read_stats().commits_verified == 1);

        const int data_fd = descriptor_of(copy_path);
        REQUIRE(data_fd >= 0);
        const int saved_fd = ::dup(data_fd);
        REQUIRE(saved_fd >= 0);
        const int dir_fd = ::open(copy_dir.path().c_str(), O_RDONLY);
        REQUIRE(dir_fd >= 0);
        REQUIRE(::dup2(dir_fd, data_fd) == data_fd);

        const dstd::String key_text = "b0-key-0000";
        check_missing(*snapshot, spec, both, key_text);
        auto cursor =
            snapshot->scan(spec, both, dstd::ByteView{}, dstd::ByteView{});
        CHECK(cursor.at_end());
        CHECK_FALSE(cursor.error().has_value());
        CHECK(snapshot->state(spec, both) == ScopeState::Bad);

        REQUIRE(::dup2(saved_fd, data_fd) == data_fd);
        ::close(saved_fd);
        ::close(dir_fd);
    }

    TEST_CASE("a cut past a run drops the extents it leaves behind") {
        dftu_utils_test::ScopedTestDir dir("snapshot_open_cut");
        dftu_utils_test::ScopedTestDir cut_dir("snapshot_open_cut_copy");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const ThreeScopeFile file(dir, spec);
        const dstd::Vector<ScopeKey>& scopes = file.scopes;
        const dstd::Path& path = file.path;
        const store::engine::ExtentRefItem& middle = file.middle;

        dstd::Vector<std::uint8_t> bytes = read_file(path);
        const std::size_t cut =
            static_cast<std::size_t>(middle.offset) + SMALL_EXTENT;
        REQUIRE(cut < bytes.size());
        write_file(cut_dir.file("w-cut.dfs"),
                   dstd::Vector<std::uint8_t>(
                       bytes.begin(),
                       bytes.begin() + static_cast<std::ptrdiff_t>(cut)));

        const auto check = [&](std::size_t threads) {
            ScopedDefaultRuntime runtime(threads);
            auto snapshot = open_snapshot(cut_dir.path());
            CHECK(snapshot->skipped().empty());
            CHECK(snapshot->state(spec, scopes[0]) == ScopeState::Ready);
            CHECK(snapshot->state(spec, scopes[1]) == ScopeState::Absent);
            CHECK(snapshot->state(spec, scopes[2]) == ScopeState::Absent);
            check_text(*snapshot, spec, scopes[0], "b0-key-0999", "value-999");
            CHECK(snapshot->open_stats().files == 1);
            CHECK(snapshot->open_stats().extents == 1);
            CHECK(snapshot->read_stats().commits_verified == 1);
            CHECK(snapshot->read_stats().read_calls ==
                  1 + snapshot->read_stats().page_reads);
        };
        check(1);
        check(8);
    }

    TEST_CASE("a cut that loses every record skips the whole file") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_open_cut_records", "/traces/a.pfw");
        dftu_utils_test::ScopedTestDir cut_dir(
            "snapshot_open_cut_records_copy");
        const ScopeKey cut_scopes[] = {scope};
        write_scopes_file(cut_dir, spec, cut_scopes, 4000, false);
        const dstd::Path copied = only_data_file(cut_dir.path());
        dstd::Vector<std::uint8_t> bytes = read_file(copied);
        auto copied_reader = engine::DataFileReader::open(dstd::Path(copied));
        REQUIRE(copied_reader.has_value());
        REQUIRE(extent_refs_of(*copied_reader).size() == 1);
        const store::engine::ExtentRefItem run =
            extent_refs_of(*copied_reader)[0].ref;
        const std::uint64_t cut = run.offset + run.length / 2U;
        REQUIRE(cut < bytes.size());
        write_file(dir.file("w-cut.dfs"),
                   dstd::Vector<std::uint8_t>(
                       bytes.begin(),
                       bytes.begin() + static_cast<std::ptrdiff_t>(cut)));
        auto snapshot = open_snapshot(dir.path());
        REQUIRE(snapshot->skipped().size() == 1);
        CHECK(dstd::String(snapshot->skipped()[0].name) == "w-cut.dfs");
        CHECK(snapshot->open_stats().files == 0);
        CHECK(snapshot->open_stats().extents == 0);
        CHECK(snapshot->state(spec, scope) == ScopeState::Absent);
    }

    TEST_CASE("a closed file of many small extents opens through its end") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_small_extents_light", "/traces/small.pfw");
        engine::WriterOptions options = small_extents();
        options.extent_size = 1U << 20U;
        dstd::Path path;
        {
            auto writer = make_writer(dir, options);
            auto id = add_ns(*writer, spec);
            for (int b = 0; b < 40; ++b) {
                Batch batch = writer->batch(*id, scope, 0);
                batch.put(view_of(dstd::fmt<"k{}">(100 + b)),
                          view_of(dstd::String("v")));
                commit_ok(*writer, std::move(batch));
                flush_ok(*writer);
            }
            path = dstd::Path(writer->path());
            close_ok(*writer);
        }
        auto light = engine::DataFileReader::open(
            path, store::engine::FooterItems::Directory);
        REQUIRE(light.has_value());
        REQUIRE(light->index().tail.has_value());
        REQUIRE(light->index().tail->extent_count >
                dstd::fs::file_size(path).value() / (1U << 20U) + 1);
        CHECK(light->records_read() == 1);
    }

    TEST_CASE("an open indexes closed files from the summary alone") {
        dftu_utils_test::ScopedTestDir dir("snapshot_summary_open");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        constexpr int FILES = 6;
        dstd::Vector<ScopeKey> scopes;
        for (int f = 0; f < FILES; ++f) {
            scopes.push_back(file_scope(dstd::fmt<"/traces/s{}.pfw">(f)));
            write_scoped_file(dir, spec, scopes.back(), 2, 40, true);
        }
        auto listed = store::engine::read_summary(dir.path());
        REQUIRE(listed.has_value());
        CHECK(listed->size() == FILES);

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->open_stats().files == FILES);
        CHECK(snapshot->open_stats().files_summarized == FILES);
        CHECK(snapshot->read_stats().read_calls == 0);
        for (int f = 0; f < FILES; ++f) {
            const ScopeKey& scope = scopes[static_cast<std::size_t>(f)];
            check_text(*snapshot, spec, scope, dstd::fmt<"b1-{}">(key_of(9)),
                       value_of(9));
            auto cursor =
                snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
            CHECK(collect(cursor).size() == 80);
        }
        auto report = snapshot->check();
        REQUIRE(report.has_value());
        CHECK(report->bad_commits.empty());
        CHECK(report->bad_segments.empty());
    }

    TEST_CASE("files the summary does not list open as before") {
        dftu_utils_test::ScopedTestDir dir("snapshot_summary_partial");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        dstd::Vector<ScopeKey> scopes;
        for (int f = 0; f < 4; ++f) {
            scopes.push_back(file_scope(dstd::fmt<"/traces/p{}.pfw">(f)));
            write_scoped_file(dir, spec, scopes.back(), 1, 30, true);
        }
        const dstd::Path summary =
            (dstd::Path(dir.path()) /
             dstd::String(store::engine::SUMMARY_FILE_NAME));
        dstd::Vector<std::uint8_t> bytes = read_file(summary);
        auto listed = store::engine::read_summary(dir.path());
        REQUIRE(listed.has_value());
        REQUIRE(listed->size() == 4);

        const auto reads_all = [&](std::size_t summarized) {
            auto snapshot = open_snapshot(dir.path());
            CHECK(snapshot->open_stats().files == 4);
            CHECK(snapshot->open_stats().files_summarized == summarized);
            for (const ScopeKey& scope : scopes) {
                auto cursor = snapshot->scan(spec, scope, dstd::ByteView{},
                                             dstd::ByteView{});
                CHECK(collect(cursor).size() == 30);
            }
        };
        SUBCASE("a torn entry ends the summary") {
            const std::size_t first = 12 + dstd::read_u32_le(bytes.data() + 4);
            bytes[first + 20] ^= 0xFFU;
            write_file(summary, bytes);
            reads_all(1);
        }
        SUBCASE("a cut entry ends the summary") {
            bytes.resize(bytes.size() - 7);
            write_file(summary, bytes);
            reads_all(3);
        }
        SUBCASE("no summary") {
            drop_summary(dir.path());
            reads_all(0);
        }
    }

    TEST_CASE("a summary entry of a file that is gone is passed over") {
        dftu_utils_test::ScopedTestDir dir("snapshot_summary_gone");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const ScopeKey kept = file_scope("/traces/kept.pfw");
        const ScopeKey gone = file_scope("/traces/gone.pfw");
        write_scoped_file(dir, spec, kept, 1, 20, true);
        write_scoped_file(dir, spec, gone, 1, 20, true);
        auto listed = store::engine::read_summary(dir.path());
        REQUIRE(listed.has_value());
        REQUIRE(listed->size() == 2);
        dstd::fs::remove(dstd::Path(dir.path()) /
                         dstd::String(listed->back().name.data(),
                                      listed->back().name.size()))
            .discard();

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->open_stats().files == 1);
        CHECK(snapshot->open_stats().files_summarized == 1);
        CHECK(snapshot->skipped().empty());
        auto cursor =
            snapshot->scan(spec, kept, dstd::ByteView{}, dstd::ByteView{});
        CHECK(collect(cursor).size() == 20);
        CHECK(snapshot->state(spec, gone) == ScopeState::Absent);
    }

    TEST_CASE("a file shorter than its summary entry fails its queries") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_summary_short", "/traces/short.pfw");
        write_scoped_file(dir, spec, scope, 1, 20, true);
        const dstd::Path path = only_data_file(dir.path());
        dstd::Vector<std::uint8_t> bytes = read_file(path);
        bytes.resize(store::engine::FILE_HEADER_BYTES);
        write_file(path, bytes);

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->open_stats().files_summarized == 1);
        auto failed =
            snapshot->get(spec, scope, view_of(dstd::fmt<"b0-{}">(key_of(3))));
        REQUIRE_FALSE(failed.has_value());
        CHECK(failed.error().is(dstd::Condition::Parse));
    }

    TEST_CASE("a summary entry holds when a crash loses the footer") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_summary_footer_lost", "/traces/lost.pfw");
        write_scoped_file(dir, spec, scope, 3, 60, true);
        const dstd::Path path = only_data_file(dir.path());
        write_file(path, without_footer(read_file(path)));

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->open_stats().files_summarized == 1);
        auto cursor =
            snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
        CHECK(collect(cursor).size() == 180);
        check_text(*snapshot, spec, scope, dstd::fmt<"b2-{}">(key_of(59)),
                   value_of(59));
    }

    TEST_CASE("writers that close at once each add one whole summary entry") {
        dftu_utils_test::ScopedTestDir dir("snapshot_summary_threads");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        constexpr int WRITERS = 8;
        dstd::Vector<dstd::Thread> threads;
        for (int w = 0; w < WRITERS; ++w) {
            threads.emplace_back([&dir, &spec, w] {
                write_scoped_file(dir, spec,
                                  file_scope(dstd::fmt<"/traces/t{}.pfw">(w)),
                                  2, 50, true);
            });
        }
        for (dstd::Thread& thread : threads) thread.join();
        auto listed = store::engine::read_summary(dir.path());
        REQUIRE(listed.has_value());
        CHECK(listed->size() == WRITERS);
        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->open_stats().files_summarized == WRITERS);
    }

    TEST_CASE("a scope lookup skips the files whose filter rules it out") {
        dftu_utils_test::ScopedTestDir dir("snapshot_scope_filter");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        constexpr int FILES = 12;
        dstd::Vector<ScopeKey> scopes;
        for (int f = 0; f < FILES; ++f) {
            scopes.push_back(file_scope(dstd::fmt<"/traces/f{}.pfw">(f)));
            write_scoped_file(dir, spec, scopes.back(), 1, 50, true);
        }

        auto snapshot = open_snapshot(dir.path());
        REQUIRE(snapshot->open_stats().files == FILES);
        auto found = snapshot->get(spec, scopes[FILES / 2],
                                   view_of(dstd::fmt<"b0-{}">(key_of(7))));
        REQUIRE(found.has_value());
        REQUIRE(found->has_value());
        CHECK(to_std((*found)->bytes()) == value_of(7));
        CHECK(snapshot->read_stats().files_filtered == FILES - 1);
        CHECK(snapshot->read_stats().metadata_blocks_read == 2);

        const ScopeKey absent = file_scope("/traces/absent.pfw");
        check_missing(*snapshot, spec, absent, dstd::fmt<"b0-{}">(key_of(7)));
        CHECK(snapshot->read_stats().files_filtered == 2 * FILES - 1);
        CHECK(snapshot->read_stats().metadata_blocks_read == 2);

        for (int f = 0; f < FILES; ++f) {
            auto cursor =
                snapshot->scan(spec, scopes[static_cast<std::size_t>(f)],
                               dstd::ByteView{}, dstd::ByteView{});
            CHECK(collect(cursor).size() == 50);
        }
    }

    TEST_CASE("the page cache size comes from its variable") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_page_cache_env", "/traces/a.pfw");
        write_scoped_file(dir, spec, scope, 3, 500, true);
        const char* name = dftracer::utils::common::constants::store::
            STORE_PAGE_CACHE_BYTES_ENV;

        ::setenv(name, "many", 1);
        auto refused = engine::Snapshot::open(dir.path());
        ::unsetenv(name);
        REQUIRE_FALSE(refused.has_value());
        CHECK(refused.error().is(dstd::Condition::InvalidArgument));

        ::setenv(name, "0", 1);
        auto tiny = engine::Snapshot::open(dir.path());
        ::unsetenv(name);
        REQUIRE(tiny.has_value());
        for (int k = 0; k < 500; k += 37) {
            const dstd::String key = dstd::fmt<"b2-{}">(key_of(k));
            check_text(*tiny, spec, scope, key, value_of(k));
        }
        auto cursor =
            tiny->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
        CHECK(collect(cursor).size() == 1500);
    }

    TEST_CASE(
        "an open reads no block and a query reads only the extent it needs") {
        dftu_utils_test::ScopedTestDir dir("snapshot_lazy_open");
        const ScopeKey first = file_scope("/traces/a.pfw");
        const ScopeKey second = file_scope("/traces/b.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        write_scoped_file(dir, spec, first, 3, 500, true);
        write_scoped_file(dir, spec, second, 2, 500, true);

        auto snapshot = open_snapshot(dir.path());
        REQUIRE(snapshot->open_stats().files == 2);
        const store::engine::ReadStats cold = snapshot->read_stats();
        CHECK(cold.commits_verified == 0);
        CHECK(cold.extents_read == 0);
        CHECK(cold.read_calls == 0);
        CHECK(cold.bytes_read == 0);

        check_text(*snapshot, spec, second, "b0-key-0000", value_of(0));
        const store::engine::ReadStats touched = snapshot->read_stats();
        CHECK(touched.commits_verified == 0);
        CHECK(touched.indexes_read == 0);
        CHECK(touched.files_filtered == 1);
        CHECK(touched.metadata_blocks_read == 2);
        CHECK(touched.extents_read == 1);
        CHECK(touched.page_reads == 1);
        CHECK(touched.read_calls == 4);
        CHECK(touched.bytes_read > 0);

        check_text(*snapshot, spec, first, "b0-key-0499", value_of(499));
        const store::engine::ReadStats both = snapshot->read_stats();
        CHECK(both.commits_verified == 0);
        CHECK(both.indexes_read == 0);
        CHECK(both.files_filtered == 2);
        CHECK(both.metadata_blocks_read == 4);
        CHECK(both.extents_read == 2);
        CHECK(both.page_reads == 2);
        CHECK(both.read_calls == 8);
        CHECK(snapshot->open_stats().commits == 0);
        CHECK(snapshot->open_stats().extents == 0);
    }

    TEST_CASE("a query reads the page tables and pages it needs, not extents") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_table_reads", "/traces/a.pfw");
        constexpr int KEYS = 8000;
        engine::WriterOptions options = small_extents();
        options.extent_size = 1U << 20U;
        dstd::Path path;
        {
            auto writer = make_writer(dir, options);
            auto id = add_ns(*writer, spec);
            std::uint64_t state = 1;
            for (int half = 0; half < 2; ++half) {
                Batch entries = writer->batch(*id, scope, 0);
                for (int k = half * KEYS / 2; k < (half + 1) * KEYS / 2; ++k) {
                    dstd::String value(256, 'a');
                    for (char& c : value) {
                        state = state * 6364136223846793005ULL +
                                1442695040888963407ULL;
                        c = static_cast<char>('a' + (state >> 59U));
                    }
                    entries.put(view_of(key_of(k)), view_of(value));
                }
                commit_ok(*writer, std::move(entries));
                flush_ok(*writer);
            }
            path = dstd::Path(writer->path());
            close_ok(*writer);
        }
        const std::uint64_t file_bytes = dstd::fs::file_size(path).value();
        REQUIRE(file_bytes > (std::uint64_t{1} << 20U));

        auto snapshot = open_snapshot(dir.path());
        for (const int k : {0, KEYS - 1}) {
            auto found = snapshot->get(spec, scope, view_of(key_of(k)));
            REQUIRE(found.has_value());
            REQUIRE(found->has_value());
        }
        const store::engine::ReadStats reads = snapshot->read_stats();
        CHECK(reads.extents_read == 2);
        CHECK(reads.bytes_read < file_bytes / 4);
    }

    TEST_CASE(
        "a corrupt commit stops only the scopes that hold a segment of it") {
        dftu_utils_test::ScopedTestDir dir("snapshot_lazy_bad");
        dftu_utils_test::ScopedTestDir copy_dir("snapshot_lazy_bad_copy");
        const ScopeKey broken = file_scope("/traces/broken.pfw");
        const ScopeKey shared = file_scope("/traces/shared.pfw");
        const ScopeKey sound = file_scope("/traces/sound.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        for (const ScopeKey& scope : {broken, shared}) {
            Batch entries = writer->batch(*id, scope, 0);
            const dstd::String key =
                dstd::String(scope.paths[0]) == "/traces/broken.pfw"
                    ? "broken-1"
                    : "shared-1";
            entries.put(view_of(key), view_of(dstd::String("value-1")));
            commit_ok(*writer, std::move(entries));
        }
        flush_ok(*writer);
        {
            Batch entries = writer->batch(*id, sound, 0);
            put_text(entries, "sound-1", "sound-value-1");
            commit_ok(*writer, std::move(entries));
        }
        close_ok(*writer);

        auto reader = engine::DataFileReader::open(dstd::Path(writer->path()));
        REQUIRE(reader.has_value());
        REQUIRE(extent_refs_of(*reader).size() == 2);
        const store::engine::ExtentRef dead{
            extent_refs_of(*reader)[0].ref.offset,
            extent_refs_of(*reader)[0].ref.length,
            extent_refs_of(*reader)[0].ref.crc};

        dstd::Vector<std::uint8_t> bytes =
            read_file(dstd::String(writer->path()));
        REQUIRE(dead.offset + dead.length <= bytes.size());
        bytes[static_cast<std::size_t>(dead.offset) + 4U] ^= 0xFFU;
        write_file(copy_dir.file("w-bad.dfs"), without_footer(bytes));

        auto snapshot = open_snapshot(copy_dir.path());
        CHECK(snapshot->state(spec, broken) == ScopeState::Bad);
        CHECK(snapshot->state(spec, shared) == ScopeState::Bad);
        CHECK(snapshot->read_stats().commits_verified == 1);

        check_text(*snapshot, spec, sound, "sound-1", "sound-value-1");
        const store::engine::ReadStats after = snapshot->read_stats();
        CHECK(after.commits_verified == 2);
        CHECK(after.extents_read == 2);

        for (const ScopeKey& scope : {broken, shared}) {
            check_missing(*snapshot, spec, scope, "broken-1");
        }
        CHECK(snapshot->read_stats().commits_verified == 2);
    }

    TEST_CASE("a lost big value run reads Bad at its first touch") {
        dftu_utils_test::ScopedTestDir dir("snapshot_lazy_big");
        dftu_utils_test::ScopedTestDir copy_dir("snapshot_lazy_big_copy");
        const ScopeKey big_scope = file_scope("/traces/big.pfw");
        const ScopeKey sound_scope = file_scope("/traces/sound.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const dstd::String big(2 * 1024 * 1024, 'x');

        auto writer = make_writer(dir);
        auto id = add_ns(*writer, spec);
        {
            Batch entries = writer->batch(*id, big_scope, 0);
            entries.put(view_of(dstd::String("big")), view_of(big));
            commit_ok(*writer, std::move(entries));
        }
        close_ok(*writer);
        write_scoped_file(copy_dir, spec, sound_scope, 1, 20, true);

        auto reader = engine::DataFileReader::open(dstd::Path(writer->path()));
        REQUIRE(reader.has_value());
        bool found_run = false;
        store::engine::ExtentRef run{};
        for (const store::engine::IndexedExtentRef& extent :
             extent_refs_of(*reader)) {
            if (!extent.ref.segments.empty()) continue;
            REQUIRE_FALSE(found_run);
            run = {extent.ref.offset, extent.ref.length, extent.ref.crc};
            found_run = true;
        }
        REQUIRE(found_run);
        CHECK(run.length < big.size());

        dstd::Vector<std::uint8_t> bytes =
            read_file(dstd::String(writer->path()));
        REQUIRE(run.offset + run.length <= bytes.size());
        std::fill(bytes.begin() + static_cast<std::ptrdiff_t>(run.offset),
                  bytes.begin() +
                      static_cast<std::ptrdiff_t>(run.offset + run.length),
                  std::uint8_t{0});
        write_file(copy_dir.file("w-big.dfs"), without_footer(bytes));

        auto snapshot = open_snapshot(copy_dir.path());
        CHECK(snapshot->read_stats().extents_read == 0);
        CHECK(snapshot->state(spec, big_scope) == ScopeState::Bad);
        check_missing(*snapshot, spec, big_scope, "big");

        CHECK(snapshot->state(spec, sound_scope) == ScopeState::Ready);
        check_text(*snapshot, spec, sound_scope, "b0-key-0000", value_of(0));
    }

    TEST_CASE("sixteen threads share the first touch of one cold snapshot") {
        dftu_utils_test::ScopedTestDir dir("snapshot_lazy_threads");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        constexpr int FILES = 4;
        constexpr int BATCHES = 3;
        constexpr int KEYS = 200;
        dstd::Vector<ScopeKey> scopes;
        for (int file = 0; file < FILES; ++file) {
            scopes.push_back(file_scope(dstd::fmt<"/traces/t{}.pfw">(file)));
        }
        for (const ScopeKey& scope : scopes) {
            write_scoped_file(dir, spec, scope, BATCHES, KEYS, true);
        }

        dftu_utils_test::ScopedTestDir cut_dir("snapshot_lazy_threads_cut");
        for (const auto& entry : dftu_utils_test::list_dir(dir.path())) {
            if (!is_data_file(entry.path)) continue;
            write_file(cut_dir.file(entry.path.view().filename()),
                       without_footer(read_file(entry.path)));
        }
        const auto touch_all = [&](dstd::PathView root, bool synced) {
            auto opened = open_snapshot(root);
            const engine::Snapshot& snapshot = *opened;
            CHECK(snapshot.open_stats().files == FILES);
            CHECK(snapshot.read_stats().extents_read == 0);

            std::atomic<int> failures{0};
            dstd::Vector<dstd::Thread> threads;
            for (int thread = 0; thread < 16; ++thread) {
                threads.emplace_back(
                    [&snapshot, &scopes, &spec, &failures, thread] {
                        const ScopeKey& scope =
                            scopes[static_cast<std::size_t>(thread) %
                                   scopes.size()];
                        for (int batch = 0; batch < BATCHES; ++batch) {
                            for (int k = 0; k < KEYS; ++k) {
                                const dstd::String key =
                                    dstd::fmt<"b{}-{}">(batch, key_of(k));
                                auto found =
                                    snapshot.get(spec, scope, view_of(key));
                                if (!found.has_value() || !found->has_value() ||
                                    to_std((*found)->bytes()) != value_of(k)) {
                                    failures.fetch_add(1);
                                }
                            }
                        }
                        auto cursor = snapshot.scan(
                            spec, scope, dstd::ByteView{}, dstd::ByteView{});
                        std::size_t rows = 0;
                        while (!cursor.at_end()) {
                            auto value = cursor.value();
                            if (!value.has_value()) {
                                failures.fetch_add(1);
                            } else {
                                ++rows;
                            }
                            cursor.next();
                        }
                        if (rows != static_cast<std::size_t>(BATCHES * KEYS)) {
                            failures.fetch_add(1);
                        }
                    });
            }
            for (dstd::Thread& thread : threads) thread.join();
            CHECK(failures.load() == 0);

            const store::engine::ReadStats reads = snapshot.read_stats();
            CHECK(reads.commits_verified ==
                  (synced ? 0U : static_cast<std::uint64_t>(FILES * BATCHES)));
            auto report = snapshot.check();
            REQUIRE(report.has_value());
            CHECK(reads.extents_read == report->blocks);
        };
        touch_all(dir.path(), true);
        touch_all(cut_dir.path(), false);
    }

    TEST_CASE("check reports every commit and segment that does not verify") {
        dftu_utils_test::ScopedTestDir built("snapshot_check_built");
        const ScopeKey scope = file_scope("/traces/check.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const dstd::Path path = built.file("w-check.dfs");

        // A segment of two entries of equal size, with the two of them swapped:
        // every offset, length and count in it stays valid, its first key in
        // the index no longer matches its first entry, and its keys descend.
        // The extent crc is the one the writer computes over those bytes.
        store::engine::ExtentRefItem listed{};
        std::uint32_t offset_in_extent = 0;
        {
            store::engine::SegmentBuilder builder;
            builder.add(view_of(dstd::String("k1")),
                        view_of(dstd::String("v1")));
            builder.add(view_of(dstd::String("k2")),
                        view_of(dstd::String("v2")));
            auto one = builder.seal(nullptr, nullptr, nullptr);
            REQUIRE(one.has_value());
            dstd::Vector<std::uint8_t> segment = std::move(*one);

            constexpr std::size_t HEADER = 20;
            constexpr std::size_t GRANULE_INDEX = 8 + 1 + 2;
            constexpr std::size_t ENTRY = 6;
            REQUIRE(segment.size() >= HEADER + GRANULE_INDEX + 2 * ENTRY);
            std::rotate(segment.begin() + HEADER + GRANULE_INDEX,
                        segment.begin() + HEADER + GRANULE_INDEX + ENTRY,
                        segment.begin() + HEADER + GRANULE_INDEX + 2 * ENTRY);

            auto file = store::engine::DataFileWriter::create(
                path, SMALL_EXTENT, "host", "label");
            REQUIRE(file.has_value());
            store::engine::NamespaceItem namespaces;
            namespaces.local_id = 1;
            namespaces.name = dstd::String("dftu.test.put");
            namespaces.format_version = 0;
            file->add(std::move(namespaces));
            store::engine::ScopeItem scope_item;
            scope_item.local_id = 1;
            scope_item.kind = store::ScopeKind::File;
            scope_item.paths.push_back(dstd::String("/traces/check.pfw"));
            file->add(std::move(scope_item));
            store::engine::CopyItem copy;
            copy.local_id = 1;
            copy.namespace_id = 1;
            copy.scope_id = 1;
            copy.generation = 1;
            copy.state = store::engine::CopyState::Ready;
            file->add(std::move(copy));

            auto reference = file->append_extent(view_of(segment));
            REQUIRE(reference.has_value());
            listed.offset = reference->offset;
            listed.length = reference->length;
            listed.crc = reference->crc;
            listed.sequence = 1;
            store::engine::ExtentSegment extent_segment;
            extent_segment.copy_id = 1;
            extent_segment.offset_in_extent = 0;
            extent_segment.length = static_cast<std::uint32_t>(segment.size());
            extent_segment.entry_count = 2;
            extent_segment.first_key = bytes_vector("k1");
            extent_segment.last_key = bytes_vector("k2");
            listed.segments.push_back(std::move(extent_segment));
            file->add(listed);
            REQUIRE(file->commit().has_value());
            REQUIRE(file->close().has_value());
            offset_in_extent = 0;
        }

        auto snapshot = open_snapshot(built.path());
        CHECK(snapshot->read_stats().extents_read == 0);

        check_text(*snapshot, spec, scope, "k2", "v2");
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);

        const store::engine::ReadStats before = snapshot->read_stats();
        auto report = snapshot->check();
        REQUIRE(report.has_value());
        CHECK(report->files == 1);
        CHECK(report->commits == 1);
        CHECK(report->blocks == 1);
        CHECK(report->bad_commits.empty());
        CHECK(report->segments == 1);
        REQUIRE(report->bad_segments.size() == 1);
        CHECK(dstd::String(report->bad_segments[0].file) == "w-check.dfs");
        CHECK(report->bad_segments[0].extent_offset == listed.offset);
        CHECK(report->bad_segments[0].offset_in_extent == offset_in_extent);
        CHECK(snapshot->read_stats().extents_read == before.extents_read + 1);
        CHECK(snapshot->state(spec, scope) == ScopeState::Ready);
    }

    TEST_CASE("check reads every block and reports the commit that fails") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_check_bad", "/traces/a.pfw");
        dftu_utils_test::ScopedTestDir copy_dir("snapshot_check_bad_copy");
        write_scoped_file(dir, spec, scope, 3, 20, true);

        const dstd::Path path = only_data_file(dir.path());
        auto reader = engine::DataFileReader::open(path);
        REQUIRE(reader.has_value());
        REQUIRE(extent_refs_of(*reader).size() == 3);
        const store::engine::ExtentRef dead{
            extent_refs_of(*reader)[1].ref.offset,
            extent_refs_of(*reader)[1].ref.length,
            extent_refs_of(*reader)[1].ref.crc};

        dstd::Vector<std::uint8_t> bytes = read_file(path);
        REQUIRE(dead.offset + dead.length <= bytes.size());
        bytes[static_cast<std::size_t>(dead.offset) + 8U] ^= 0x01U;
        write_file(copy_dir.file("w-check-bad.dfs"), without_footer(bytes));

        auto snapshot = open_snapshot(copy_dir.path());
        CHECK(snapshot->read_stats().extents_read == 0);

        auto report = snapshot->check();
        REQUIRE(report.has_value());
        CHECK(report->files == 1);
        CHECK(report->commits == 3);
        CHECK(report->blocks == 3);
        CHECK(report->segments == 2);
        CHECK(report->bad_segments.empty());
        REQUIRE(report->bad_commits.size() == 1);
        CHECK(dstd::String(report->bad_commits[0].file) == "w-check-bad.dfs");
        CHECK(report->bad_commits[0].sequence ==
              extent_refs_of(*reader)[1].sequence);
        CHECK(report->bytes_read > 0);
        CHECK(snapshot->state(spec, scope) == ScopeState::Bad);
    }

    TEST_CASE("a directory too large for the footer reads through its levels") {
        dftu_utils_test::ScopedTestDir dir("snapshot_directory_levels");
        const NamespaceSpec spec = put_spec("dftu.test.put");
        const dstd::Path path = dir.file("w-levels.dfs");
        constexpr std::uint32_t SCOPES = 12000;
        const auto scope_path = [](std::uint32_t index) {
            dstd::String digits = dstd::to_string(index);
            return dstd::fmt<"/traces/{}/s{}{}.pfw">(
                dstd::String(1000, 'p'), dstd::String(7 - digits.size(), '0'),
                digits);
        };

        {
            auto file = store::engine::DataFileWriter::create(
                path, SMALL_EXTENT, "host", "label");
            REQUIRE(file.has_value());
            store::engine::NamespaceItem namespaces;
            namespaces.local_id = 1;
            namespaces.name = dstd::String("dftu.test.put");
            file->add(std::move(namespaces));
            for (std::uint32_t i = 0; i < SCOPES; ++i) {
                store::engine::ScopeItem scope_item;
                scope_item.local_id = i + 1;
                scope_item.kind = store::ScopeKind::File;
                scope_item.paths.push_back(dstd::String(scope_path(i)));
                file->add(std::move(scope_item));
                store::engine::CopyItem copy;
                copy.local_id = i + 1;
                copy.namespace_id = 1;
                copy.scope_id = i + 1;
                copy.generation = i + 1;
                copy.state = store::engine::CopyState::Ready;
                file->add(std::move(copy));
            }
            REQUIRE(file->commit().has_value());
            REQUIRE(file->close().has_value());
        }
        auto light = engine::DataFileReader::open(
            path, store::engine::FooterItems::Directory);
        REQUIRE(light.has_value());
        REQUIRE(light->index().tail.has_value());
        const std::uint32_t levels = light->index().tail->directory_levels;
        REQUIRE(levels >= 2);
        CHECK(light->index().tail->top_table.size() <=
              store::engine::DIRECTORY_TOP_BYTES);

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->read_stats().read_calls == 0);
        CHECK(snapshot->state(spec, file_scope(scope_path(SCOPES / 2))) ==
              ScopeState::Ready);
        CHECK(snapshot->read_stats().metadata_blocks_read == levels);
        CHECK(snapshot->read_stats().extents_read == 0);
        for (std::uint32_t i = 0; i < SCOPES; i += 97) {
            CHECK(snapshot->state(spec, file_scope(scope_path(i))) ==
                  ScopeState::Ready);
        }
        CHECK(snapshot->state(spec, file_scope(scope_path(SCOPES - 1))) ==
              ScopeState::Ready);
        CHECK(snapshot->state(spec, file_scope("/a.pfw")) ==
              ScopeState::Absent);
        CHECK(snapshot->state(spec, file_scope(dstd::fmt<"{}x">(
                                        scope_path(0)))) == ScopeState::Absent);
        CHECK(snapshot->state(spec, file_scope("/zzz.pfw")) ==
              ScopeState::Absent);

        auto listed = snapshot->generations();
        REQUIRE(listed.has_value());
        const dstd::Vector<store::engine::ScopeGeneration>& all = *listed;
        REQUIRE(all.size() == SCOPES);
        CHECK(dstd::String(all.front().scope.paths[0]) == scope_path(0));
        CHECK(all.front().generation == 1);
        CHECK(dstd::String(all.back().scope.paths[0]) ==
              scope_path(SCOPES - 1));
        CHECK(all.back().generation == SCOPES);
    }

    TEST_CASE("a point read decodes only the pages of its segment") {
        const ScopeKey scopes[] = {file_scope("/traces/pages-a.pfw"),
                                   file_scope("/traces/pages-b.pfw"),
                                   file_scope("/traces/pages-c.pfw")};
        const NamespaceSpec spec = put_spec("dftu.test.pages");
        constexpr std::size_t KEYS_PER_SCOPE = 300;
        const dstd::String value(512, 'v');
        const auto key_at = [](std::size_t scope, std::size_t index) {
            return dstd::fmt<"key-{}-{}">(scope, index);
        };

        dftu_utils_test::ScopedTestDir dir("snapshot_extent_pages");
        engine::WriterOptions options = small_extents();
        options.extent_size = 8U * 1024U * 1024U;
        dstd::Path path;
        {
            auto writer = make_writer(dir, options);
            auto id = add_ns(*writer, spec);
            for (std::size_t scope = 0; scope < std::size(scopes); ++scope) {
                for (std::size_t index = 0; index < KEYS_PER_SCOPE; ++index) {
                    Batch batch = writer->batch(*id, scopes[scope], 0);
                    batch.put(view_of(key_at(scope, index)), view_of(value));
                    commit_ok(*writer, std::move(batch));
                }
            }
            flush_ok(*writer);
            path = dstd::Path(writer->path());
            close_ok(*writer);
        }

        auto reader = engine::DataFileReader::open(path);
        REQUIRE(reader.has_value());
        const auto refs = extent_refs_of(*reader);
        REQUIRE(refs.size() == 1);
        CHECK(refs[0].ref.segments.size() == 3 * KEYS_PER_SCOPE);
        auto stored = reader->read_extent(
            {refs[0].ref.offset, refs[0].ref.length, refs[0].ref.crc});
        REQUIRE(stored.has_value());
        auto pages = store::engine::ExtentPages::open(view_of(*stored));
        REQUIRE(pages.has_value());
        REQUIRE(pages->size() >= 8);

        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scopes[1], key_at(1, 7), value);
        CHECK(snapshot->read_stats().extents_read == 1);
        CHECK(snapshot->read_stats().pages_decoded == 1);

        for (const ScopeKey& scope : scopes) {
            auto cursor =
                snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
            CHECK(collect(cursor).size() == KEYS_PER_SCOPE);
        }
        CHECK(snapshot->read_stats().extents_read == 1);
        CHECK(snapshot->read_stats().pages_decoded == pages->size());
    }

    TEST_CASE("a namespace codec decides how its pages are stored") {
        const ScopeKey scope = file_scope("/traces/codec.pfw");
        constexpr std::size_t KEY_COUNT = 200;
        const dstd::String value(512, 'v');
        const auto key_at = [](std::size_t index) {
            return dstd::fmt<"key-{}">(1000 + index);
        };
        const auto codecs_written = [&](store::PageCodec codec) {
            NamespaceSpec spec = put_spec("dftu.test.codec");
            spec.codec = codec;
            dftu_utils_test::ScopedTestDir dir("snapshot_namespace_codec");
            engine::WriterOptions options = small_extents();
            options.extent_size = 8U * 1024U * 1024U;
            dstd::Path path;
            {
                auto writer = make_writer(dir, options);
                auto id = add_ns(*writer, spec);
                for (std::size_t index = 0; index < KEY_COUNT; ++index) {
                    Batch batch = writer->batch(*id, scope, 0);
                    batch.put(view_of(key_at(index)), view_of(value));
                    commit_ok(*writer, std::move(batch));
                }
                flush_ok(*writer);
                path = dstd::Path(writer->path());
                close_ok(*writer);
            }

            dstd::Vector<store::PageCodec> seen;
            auto reader = engine::DataFileReader::open(path);
            REQUIRE(reader.has_value());
            for (const auto& indexed : extent_refs_of(*reader)) {
                auto stored = reader->read_extent(
                    {indexed.ref.offset, indexed.ref.length, indexed.ref.crc});
                REQUIRE(stored.has_value());
                auto pages = store::engine::ExtentPages::open(view_of(*stored));
                REQUIRE(pages.has_value());
                for (std::size_t i = 0; i < pages->size(); ++i) {
                    seen.push_back(pages->entry(i).codec);
                }
            }

            auto snapshot = open_snapshot(dir.path());
            check_text(*snapshot, put_spec("dftu.test.codec"), scope,
                       key_at(KEY_COUNT / 2), value);
            return seen;
        };

        const auto raw = codecs_written(store::PageCodec::None);
        REQUIRE_FALSE(raw.empty());
        for (const store::PageCodec codec : raw) {
            CHECK(codec == store::PageCodec::None);
        }
        const auto packed = codecs_written(store::PageCodec::Zstd);
        REQUIRE_FALSE(packed.empty());
        CHECK(std::count(packed.begin(), packed.end(), store::PageCodec::Zstd) >
              0);
    }

    TEST_CASE("a point read of a segment over pages decodes two of them") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_segment_granules", "/traces/granules.pfw",
                          "dftu.test.granules");
        constexpr std::size_t KEY_COUNT = 700;
        const dstd::String value(400, 'v');

        PagedExtent pages = write_granules(dir, spec, scope, KEY_COUNT, value);

        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scope, granule_key(KEY_COUNT / 2), value);
        CHECK(snapshot->read_stats().extents_read == 1);
        CHECK(snapshot->read_stats().pages_decoded == 2);

        const dstd::String absent =
            dstd::fmt<"{}x">(granule_key(KEY_COUNT / 2));
        check_missing(*snapshot, spec, scope, absent);
        CHECK(snapshot->read_stats().pages_decoded <= 2);

        auto cursor =
            snapshot->scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
        const dstd::Vector<dstd::Pair<dstd::String, dstd::String>> rows =
            collect(cursor);
        REQUIRE(rows.size() == KEY_COUNT);
        for (std::size_t index = 0; index < rows.size(); ++index) {
            CHECK(rows[index].first == granule_key(index));
            CHECK(rows[index].second == value);
        }
        CHECK(snapshot->read_stats().extents_read == 1);
        CHECK(snapshot->read_stats().pages_decoded == pages->size());
    }

    TEST_CASE(
        "a range scan of a segment over pages decodes only its granules") {
        auto [dir, scope, spec] = snapshot_case("snapshot_range_granules",
                                                "/traces/range_granules.pfw",
                                                "dftu.test.range_granules");
        constexpr std::size_t KEY_COUNT = 700;
        const dstd::String value(400, 'v');

        PagedExtent pages = write_granules(dir, spec, scope, KEY_COUNT, value);

        const auto scan_range = [&](std::size_t from, std::size_t to,
                                    bool bounded) {
            auto snapshot = open_snapshot(dir.path());
            const dstd::String begin = granule_key(from);
            const dstd::String end = bounded ? granule_key(to) : dstd::String();
            auto cursor =
                snapshot->scan(spec, scope, view_of(begin),
                               bounded ? view_of(end) : dstd::ByteView{});
            const dstd::Vector<dstd::Pair<dstd::String, dstd::String>> rows =
                collect(cursor);
            REQUIRE(rows.size() == to - from);
            for (std::size_t i = 0; i < rows.size(); ++i) {
                CHECK(rows[i].first == granule_key(from + i));
                CHECK(rows[i].second == value);
            }
            return snapshot->read_stats().pages_decoded;
        };

        // The header and index page, and the one or two granule pages.
        CHECK(scan_range(300, 320, true) <= 3);
        CHECK(scan_range(0, 5, true) <= 3);
        CHECK(scan_range(690, KEY_COUNT, false) <= 3);
        CHECK(scan_range(0, KEY_COUNT, false) == pages->size());
    }

    TEST_CASE(
        "a range scan merges later puts and an erase over a wide segment") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_range_merge", "/traces/range_merge.pfw",
                          "dftu.test.range_merge");
        constexpr std::size_t KEY_COUNT = 700;
        const dstd::String old_value(400, 'a');
        const dstd::String new_value(400, 'b');

        engine::WriterOptions options = small_extents();
        options.extent_size = 8U * 1024U * 1024U;
        {
            auto writer = make_writer(dir, options);
            auto id = add_ns(*writer, spec);
            Batch first = writer->batch(*id, scope, 0);
            for (std::size_t index = 0; index < KEY_COUNT; ++index) {
                first.put(view_of(granule_key(index)), view_of(old_value));
            }
            commit_ok(*writer, std::move(first));
            const dstd::String erase_begin = granule_key(310);
            const dstd::String erase_end = granule_key(315);
            REQUIRE(writer
                        ->erase(*id, scope, view_of(erase_begin),
                                view_of(erase_end))
                        .has_value());
            Batch second = writer->batch(*id, scope, 0);
            for (std::size_t index = 300; index <= 340; index += 2) {
                second.put(view_of(granule_key(index)), view_of(new_value));
            }
            commit_ok(*writer, std::move(second));
            flush_ok(*writer);
            close_ok(*writer);
        }

        auto snapshot = open_snapshot(dir.path());
        const dstd::String begin = granule_key(300);
        const dstd::String end = granule_key(330);
        auto cursor = snapshot->scan(spec, scope, view_of(begin), view_of(end));
        const dstd::Vector<dstd::Pair<dstd::String, dstd::String>> rows =
            collect(cursor);
        dstd::Vector<dstd::Pair<dstd::String, dstd::String>> expected;
        for (std::size_t index = 300; index < 330; ++index) {
            const bool put_again = index % 2 == 0;
            if (index >= 310 && index < 315 && !put_again) continue;
            expected.emplace_back(granule_key(index),
                                  put_again ? new_value : old_value);
        }
        CHECK(rows == expected);
    }

    TEST_CASE(
        "a point read of a segment whose index spans pages skips its body") {
        const ScopeKey scope = file_scope("/traces/wide_head.pfw");
        const NamespaceSpec spec = put_spec("dftu.test.wide_head");
        constexpr std::size_t KEY_COUNT = 400;
        // Long keys and two entries per granule make an index over one page.
        const dstd::String value(16 * 1024, 'v');
        const auto key_at = [](std::size_t index) {
            const dstd::String digits = dstd::to_string(index);
            return dstd::fmt<"{}{}{}">(dstd::String(240, 'k'),
                                       dstd::String(6 - digits.size(), '0'),
                                       digits);
        };

        dftu_utils_test::ScopedTestDir dir("snapshot_wide_head");
        const dstd::Path path = write_one_batch_file(
            dir, 16U * 1024U * 1024U, spec, scope, [&](Batch& batch) {
                for (std::size_t index = 0; index < KEY_COUNT; ++index) {
                    batch.put(view_of(key_at(index)), view_of(value));
                }
            });

        PagedExtent pages(path, 1);
        REQUIRE(pages->size() > 100);
        REQUIRE(pages->entry(0).raw_size == store::engine::PAGE_BYTES);

        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scope, key_at(KEY_COUNT / 2), value);
        CHECK(snapshot->read_stats().pages_decoded <= 6);

        const dstd::String absent = dstd::fmt<"{}x">(key_at(KEY_COUNT / 2));
        check_missing(*snapshot, spec, scope, absent);
        CHECK(snapshot->read_stats().pages_decoded <= 8);
    }

    TEST_CASE("a point read of a granule over a page reads the whole segment") {
        auto [dir, scope, spec] =
            snapshot_case("snapshot_wide_granule", "/traces/wide_granule.pfw",
                          "dftu.test.wide_granule");
        // Two pages of value, below BIG_VALUE_BYTES, so the entry stays in a
        // granule that no page holds alone.
        const dstd::String value(2 * store::engine::PAGE_BYTES, 'w');

        const dstd::Path path = write_one_batch_file(
            dir, 8U * 1024U * 1024U, spec, scope, [&](Batch& batch) {
                put_text(batch, "a", "small");
                batch.put(view_of(dstd::String("m")), view_of(value));
                put_text(batch, "z", "small");
            });

        PagedExtent pages(path, 1);
        REQUIRE(pages->size() > 2);

        auto snapshot = open_snapshot(dir.path());
        check_text(*snapshot, spec, scope, "a", "small");
        CHECK(snapshot->read_stats().pages_decoded == 2);

        check_text(*snapshot, spec, scope, "m", value);
        CHECK(snapshot->read_stats().pages_decoded == pages->size());
    }

    TEST_CASE("a closed file of many commits reads few segment blocks") {
        dftu_utils_test::ScopedTestDir dir("snapshot_many_commits");
        const NamespaceSpec spec = put_spec("dftu.test.many-commits");
        constexpr int COMMITS = 300;
        constexpr std::size_t SCOPES = 3;
        dstd::Vector<ScopeKey> scopes;
        for (std::size_t s = 0; s < SCOPES; ++s) {
            scopes.push_back(file_scope(dstd::fmt<"/traces/m{}.pfw">(s)));
        }
        const dstd::Vector<dstd::Map<dstd::String, dstd::String>> model =
            write_many_commits(dir, spec, scopes, COMMITS);
        REQUIRE(model.size() == SCOPES);
        for (const dstd::Map<dstd::String, dstd::String>& scope_model : model) {
            REQUIRE_FALSE(scope_model.empty());
        }

        auto snapshot = open_snapshot(dir.path());
        CHECK(snapshot->skipped().empty());
        CHECK(snapshot->read_stats().metadata_blocks_read == 0);

        auto one = snapshot->get(spec, scopes[0], view_of(key_of(0)));
        REQUIRE(one.has_value());
        REQUIRE(one->has_value());
        CHECK(snapshot->read_stats().metadata_blocks_read == 2);

        for (std::size_t s = 0; s < SCOPES; ++s) {
            for (const auto& row : model[s]) {
                check_text(*snapshot, spec, scopes[s], row.first, row.second);
            }
            const dstd::Vector<dstd::Pair<dstd::String, dstd::String>> expected(
                model[s].begin(), model[s].end());
            auto cursor = snapshot->scan(spec, scopes[s], dstd::ByteView{},
                                         dstd::ByteView{});
            CHECK(collect(cursor) == expected);
        }
        CHECK(snapshot->read_stats().metadata_blocks_read == 1 + SCOPES);
        check_missing(*snapshot, spec, scopes[0], key_of(1000));
    }

    TEST_CASE("a shared segment block is checked once and fails all at once") {
        dftu_utils_test::ScopedTestDir dir("snapshot_shared_block");
        dftu_utils_test::ScopedTestDir damaged_dir("snapshot_shared_block_bad");
        const NamespaceSpec spec = put_spec("dftu.test.many-commits");
        constexpr int COMMITS = 300;
        const dstd::Vector<ScopeKey> scopes = {file_scope("/traces/one.pfw")};
        write_many_commits(dir, spec, scopes, COMMITS);

        const dstd::Path path = only_data_file(dir.path());
        auto reader = engine::DataFileReader::open(path);
        REQUIRE(reader.has_value());
        const ClosedSegments closed = closed_segments(*reader);
        REQUIRE(closed.blocks.size() == 1);
        CHECK(closed.blocks[0].length < store::engine::SEGMENT_BLOCK_BYTES);

        auto snapshot = open_snapshot(dir.path());
        auto report = snapshot->check();
        REQUIRE(report.has_value());
        CHECK(report->bad_commits.empty());
        CHECK(report->bad_segments.empty());
        CHECK(report->metadata_blocks == 2);
        CHECK(report->segments == static_cast<std::size_t>(COMMITS));

        // The last byte of the shared block breaks its crc: every commit that
        // points at it is bad, and no segment is walked.
        dstd::Vector<std::uint8_t> bytes = read_file(path);
        const std::size_t last =
            static_cast<std::size_t>(closed.blocks[0].offset) +
            closed.blocks[0].length - 1U;
        REQUIRE(last < bytes.size());
        bytes[last] ^= 0xFFU;
        write_file(damaged_dir.file("shared.dfs"), bytes);

        auto damaged = open_snapshot(damaged_dir.path());
        auto broken = damaged->check();
        REQUIRE(broken.has_value());
        CHECK(broken->bad_segments.empty());
        CHECK(broken->segments == 0);
        CHECK(broken->bad_commits.size() == closed.runs.size());
        for (const store::engine::BadCommit& bad : broken->bad_commits) {
            CHECK(dstd::String(bad.file) == "shared.dfs");
        }
    }
}
