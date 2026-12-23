// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_STORE_TEST_SUPPORT_H
#define DFTRACER_UTILS_TESTS_STORE_TEST_SUPPORT_H

// Helpers the store tests share: a writer on one runtime, the specs and scopes
// they write under, and short forms of a commit, a get and a scan.

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/scope_directory.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/writer.h>
#include <doctest/doctest.h>
#include <sys/stat.h>
#include <testing_utilities.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::store::engine {

struct DataFileWriterTestHook {
    static void reopen_read_only(DataFileWriter& writer,
                                 dstd::StringView path) {
        auto file = dstd::File::open(dstd::PathView(path), {});
        if (file) writer.fd_ = std::move(*file);
    }

    static void close_fd(DataFileWriter& writer) {
        writer.fd_.close().discard();
    }
};

}  // namespace dftracer::utils::store::engine

namespace dftracer::utils::store::test_support {

constexpr int RUNTIME_THREADS = 8;

inline dstd::ByteView view_of(dstd::StringView bytes) {
    return {bytes.data(), bytes.size()};
}

inline dstd::ByteView view_of(dstd::Span<const std::uint8_t> bytes) {
    return {bytes.data(), bytes.size()};
}

inline dstd::String to_std(dstd::ByteView bytes) {
    return dstd::String(reinterpret_cast<const char*>(bytes.data()),
                        bytes.size());
}

inline dstd::String i64_bytes(std::int64_t value) {
    dstd::String bytes(8, '\0');
    dstd::write_u64_le(reinterpret_cast<std::uint8_t*>(bytes.data()),
                       static_cast<std::uint64_t>(value));
    return bytes;
}

inline std::int64_t read_i64(dstd::ByteView bytes) {
    REQUIRE(bytes.size() == 8);
    return std::bit_cast<std::int64_t>(
        dstd::read_u64_le(reinterpret_cast<const std::uint8_t*>(bytes.data())));
}

/// `head` padded with 'x' to exactly `length` bytes.
inline dstd::String padded(dstd::StringView head, std::size_t length) {
    dstd::String out(head);
    out.resize(length, 'x');
    return out;
}

inline NamespaceSpec put_spec(dstd::StringView name,
                              std::uint32_t version = 0) {
    NamespaceSpec spec;
    spec.name = dstd::String(name);
    spec.format_version = version;
    spec.fold = FoldKind::None;
    return spec;
}

inline NamespaceSpec durable_spec(dstd::StringView name) {
    NamespaceSpec spec = put_spec(name);
    spec.durable = true;
    return spec;
}

inline NamespaceSpec fold_spec(dstd::StringView name, FoldKind kind) {
    NamespaceSpec spec;
    spec.name = dstd::String(name);
    spec.format_version = 0;
    spec.fold = kind;
    return spec;
}

inline ScopeKey file_scope(dstd::StringView path) {
    return ScopeKey::file(dstd::String(path));
}

/// A temp dir, one file scope in it and the put namespace a case writes into.
struct SnapshotCase {
    dftu_utils_test::ScopedTestDir dir;
    ScopeKey scope;
    NamespaceSpec spec;
};

inline SnapshotCase snapshot_case(dstd::StringView dir_name,
                                  dstd::StringView scope_path,
                                  dstd::StringView ns = "dftu.test.put") {
    return SnapshotCase{dftu_utils_test::ScopedTestDir(dir_name),
                        file_scope(scope_path), put_spec(ns)};
}

inline Runtime& store_runtime() {
    static Runtime runtime(RUNTIME_THREADS);
    return runtime;
}

inline dstd::UniquePtr<engine::Writer> make_writer(
    const dftu_utils_test::ScopedTestDir& dir,
    const engine::WriterOptions& options) {
    auto created = engine::Writer::create(dir.path(),
                                          *store_runtime().executor(), options);
    REQUIRE(created.has_value());
    return std::move(*created);
}

inline dstd::Expected<void, dstd::Error> flush_writer(engine::Writer& writer) {
    return store_runtime().submit(writer.flush()).get();
}

inline dstd::Expected<void, dstd::Error> close_writer(engine::Writer& writer) {
    return store_runtime().submit(writer.close()).get();
}

inline bool is_busy(const dstd::Error& error) {
    return error.is_code(engine::WriterErrc::Busy);
}

/// The commit of one batch with the retry the writer documents. The attempts
/// are bounded so a writer that never makes progress fails the test.
inline coro::CoroTask<dstd::Expected<void, dstd::Error>> commit_retrying(
    engine::Writer& writer, Batch batch, int attempts) {
    for (int attempt = 0; attempt < attempts; ++attempt) {
        auto committed = writer.commit(std::move(batch));
        if (committed.has_value() || !is_busy(committed.error())) {
            co_return committed;
        }
        co_await writer.space();
    }
    co_return dstd::Unexpected<dstd::Error>(
        dstd::Error(engine::WriterErrc::Busy, "the writer made no progress"));
}

inline auto add_ns(engine::Writer& writer, const NamespaceSpec& spec) {
    auto id = writer.add_namespace(spec);
    REQUIRE(id.has_value());
    return id;
}

inline int descriptor_of(dstd::CStringView path) {
    struct stat file_stat{};
    if (::stat(path.c_str(), &file_stat) != 0) return -1;
    for (int fd = 0; fd < 4096; ++fd) {
        struct stat fd_stat{};
        if (::fstat(fd, &fd_stat) == 0 && fd_stat.st_dev == file_stat.st_dev &&
            fd_stat.st_ino == file_stat.st_ino) {
            return fd;
        }
    }
    return -1;
}

inline void commit_ok(engine::Writer& writer, Batch&& batch) {
    REQUIRE(writer.commit(std::move(batch)).has_value());
}

inline void commit_refused_invalid(engine::Writer& writer, Batch&& batch) {
    auto refused = writer.commit(std::move(batch));
    REQUIRE_FALSE(refused.has_value());
    CHECK(refused.error().is(dstd::Condition::InvalidArgument));
}

inline void close_ok(engine::Writer& writer) {
    REQUIRE(close_writer(writer).has_value());
}

inline void flush_ok(engine::Writer& writer) {
    REQUIRE(flush_writer(writer).has_value());
}

inline void put_text(Batch& batch, dstd::StringView key,
                     dstd::StringView value) {
    batch.put(view_of(key), view_of(value));
}

inline void fold_text(Batch& batch, dstd::StringView key,
                      dstd::StringView value) {
    batch.fold(view_of(key), view_of(value));
}

template <class... Args>
auto open_snapshot(dstd::PathView root, Args&&... args) {
    auto snapshot = engine::Snapshot::open(root, std::forward<Args>(args)...);
    REQUIRE(snapshot.has_value());
    return snapshot;
}

inline void check_text(const engine::Snapshot& snapshot,
                       const NamespaceSpec& spec, const ScopeKey& scope,
                       dstd::StringView key, dstd::StringView expected) {
    auto found = snapshot.get(spec, scope, view_of(key));
    REQUIRE(found.has_value());
    REQUIRE(found->has_value());
    CHECK(to_std((*found)->bytes()) == expected);
}

inline void check_missing(const engine::Snapshot& snapshot,
                          const NamespaceSpec& spec, const ScopeKey& scope,
                          dstd::StringView key) {
    auto found = snapshot.get(spec, scope, view_of(key));
    REQUIRE(found.has_value());
    CHECK_FALSE(found->has_value());
}

inline dstd::Vector<dstd::Pair<dstd::String, dstd::String>> collect(
    engine::ScanCursor& cursor) {
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> rows;
    while (!cursor.at_end()) {
        auto value = cursor.value();
        REQUIRE(value.has_value());
        rows.emplace_back(to_std(cursor.key()), to_std(*value));
        cursor.next();
    }
    return rows;
}

inline dstd::Vector<dstd::Pair<dstd::String, dstd::String>> scan_all(
    const engine::Snapshot& snapshot, const NamespaceSpec& spec,
    const ScopeKey& scope) {
    auto cursor =
        snapshot.scan(spec, scope, dstd::ByteView{}, dstd::ByteView{});
    return collect(cursor);
}

struct ScopedRow {
    dstd::String scope;
    dstd::String key;
    dstd::String value;
};

inline dstd::Vector<ScopedRow> collect_scoped(engine::ScanCursor& cursor) {
    dstd::Vector<ScopedRow> rows;
    while (!cursor.at_end()) {
        auto value = cursor.value();
        REQUIRE(value.has_value());
        REQUIRE_FALSE(cursor.scope().paths.empty());
        rows.push_back({dstd::String(cursor.scope().paths[0]),
                        to_std(cursor.key()), to_std(*value)});
        cursor.next();
    }
    return rows;
}

using RowsByScope =
    dstd::Map<dstd::Pair<dstd::String, dstd::String>, dstd::String>;

inline RowsByScope index_rows(dstd::Span<const ScopedRow> rows) {
    RowsByScope out;
    for (const ScopedRow& row : rows) out[{row.scope, row.key}] = row.value;
    return out;
}

inline engine::NamespaceId require_ns(engine::Writer& writer,
                                      const NamespaceSpec& spec) {
    auto created = writer.add_namespace(spec);
    REQUIRE(created.has_value());
    return *created;
}

inline void check_rows(const engine::Snapshot& snapshot,
                       const NamespaceSpec& spec, const RowsByScope& expected) {
    auto cursor = snapshot.scan_all(spec, {}, {});
    const RowsByScope got = index_rows(collect_scoped(cursor));
    CHECK(got.size() == expected.size());
    CHECK(got == expected);
}

inline void check_sums(const engine::Snapshot& snapshot,
                       const NamespaceSpec& spec,
                       const dstd::Map<dstd::String, std::int64_t>& expected) {
    auto cursor = snapshot.scan_all(spec, {}, {});
    dstd::Map<dstd::String, std::int64_t> got;
    const dstd::Vector<ScopedRow> rows = collect_scoped(cursor);
    for (const ScopedRow& row : rows) {
        got[row.key] = read_i64(view_of(row.value));
    }
    CHECK(got.size() == expected.size());
    CHECK(got == expected);
}

inline dstd::Vector<std::uint8_t> read_file(dstd::PathView path) {
    const dstd::Path owned(path);
    const dstd::String text = dftu_utils_test::read_text(owned);
    return dstd::Vector<std::uint8_t>(text.begin(), text.end());
}

inline void write_file(dstd::PathView path,
                       dstd::Span<const std::uint8_t> bytes) {
    const dstd::Path owned(path);
    dftu_utils_test::FileOut output(owned);
    output.write(reinterpret_cast<const char*>(bytes.data()),
                 static_cast<std::streamsize>(bytes.size()));
}

/// Calls `visit(copy, commit)` for every commit of every copy in the closed
/// scope directory of `reader`.
template <class Visit>
void for_each_directory_commit(const engine::DataFileReader& reader,
                               Visit visit) {
    const engine::FileIndex& index = reader.index();
    REQUIRE(index.tail.has_value());
    REQUIRE(index.tail->directory_levels == 1);
    auto top = engine::SlotTable::open(view_of(index.tail->top_table));
    REQUIRE(top.has_value());
    for (std::size_t i = 0; i < top->size(); ++i) {
        engine::BlockHandle handle;
        std::size_t at = 0;
        REQUIRE(engine::read_block_handle(top->payload(i), at, handle));
        auto bytes = reader.read_block(handle, nullptr);
        REQUIRE(bytes.has_value());
        auto directory = engine::ScopeDirectory::open(view_of(*bytes));
        REQUIRE(directory.has_value());
        for (std::size_t entry = 0; entry < directory->size(); ++entry) {
            auto decoded = directory->entry(entry);
            REQUIRE(decoded.has_value());
            for (const engine::DirectoryCopy& copy : decoded->copies) {
                for (const engine::DirectoryCommit& commit : copy.commits) {
                    visit(copy, commit);
                }
            }
        }
    }
}

inline NamespaceSpec spec_of(dstd::StringView name,
                             FoldKind fold = FoldKind::None) {
    NamespaceSpec spec;
    spec.name = dstd::String(name);
    spec.fold = fold;
    return spec;
}

inline ScopeKey scope_of(dstd::StringView path) {
    return ScopeKey::file(dstd::String(path));
}

inline Store open_store(const dftu_utils_test::ScopedTestDir& dir) {
    auto opened = Store::open(dir.path());
    REQUIRE(opened.has_value());
    return std::move(*opened);
}

inline Namespace register_ns(Store& store, const NamespaceSpec& spec) {
    auto added = store.ns(spec);
    REQUIRE(added.has_value());
    return *added;
}

template <typename T>
dstd::Expected<T, dstd::Error> run(
    coro::CoroTask<dstd::Expected<T, dstd::Error>> task) {
    return default_runtime().submit(std::move(task)).get();
}

template <typename ItemsOf>
dstd::Vector<std::uint64_t> sorted_generations(dstd::PathView path,
                                               ItemsOf items_of) {
    auto reader = engine::DataFileReader::open(dstd::Path(path));
    REQUIRE(reader.has_value());
    dstd::Vector<std::uint64_t> out;
    for (const auto& item : items_of(reader->index())) {
        out.push_back(item.generation);
    }
    std::sort(out.begin(), out.end());
    return out;
}

/// The commit generations of every copy in the file at `path`, ascending.
inline dstd::Vector<std::uint64_t> copy_generations(dstd::PathView path) {
    return sorted_generations(
        path, [](const auto& index) -> const auto& { return index.copies; });
}

/// The commit generations of every drop in the file at `path`, ascending.
inline dstd::Vector<std::uint64_t> drop_generations(dstd::PathView path) {
    return sorted_generations(
        path, [](const auto& index) -> const auto& { return index.drops; });
}

/// Sets the default runtime to `threads` workers for one scope.
class ScopedDefaultRuntime {
   public:
    explicit ScopedDefaultRuntime(std::size_t threads)
        : previous_(dftracer::utils::default_runtime().threads()) {
        dftracer::utils::configure_default_runtime(
            {.threads = threads, .eager = true});
    }

    ~ScopedDefaultRuntime() {
        dftracer::utils::configure_default_runtime({.threads = previous_});
    }

    ScopedDefaultRuntime(const ScopedDefaultRuntime&) = delete;
    ScopedDefaultRuntime& operator=(const ScopedDefaultRuntime&) = delete;

   private:
    std::size_t previous_;
};

}  // namespace dftracer::utils::store::test_support

#endif  // DFTRACER_UTILS_TESTS_STORE_TEST_SUPPORT_H
