// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_STORE_H
#define DFTRACER_UTILS_STORE_STORE_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::store {

namespace engine {

class Snapshot;
class ScanCursor;
class Writer;

}  // namespace engine

namespace internal {

struct StoreAccess;

}  // namespace internal

/// NamespaceItem::fold_kind stores these numbers, so they are append only.
enum class FoldKind : std::uint8_t {
    None = 0,
    SumI64 = 1,
    SumF64 = 2,
    MinI64 = 3,
    MaxI64 = 4,
    MinF64 = 5,
    MaxF64 = 6,
    Count = 7,
    Last = 8,
    Concat = 9
};

/// ZstdDict is a zstd frame made with the dictionary the extent names.
enum class PageCodec : std::uint8_t { None = 0, Zstd = 1, ZstdDict = 2 };

enum class ScopeKind : std::uint8_t { Root = 0, File = 1, Files = 2 };

enum class ScopeState : std::uint8_t {
    Absent = 0,
    Ready = 1,
    Failed = 2,
    Bad = 3
};

/// The signature of one trace file of a scope, so a later check can tell
/// whether a stored copy still matches the trace files it was read from.
struct SourceStat {
    std::uint64_t mtime = 0;
    std::uint64_t size = 0;
    std::uint64_t hash = 0;
};

/// Who owns the data, and therefore which copies of a scope a reader sees.
struct NamespaceSpec {
    dstd::String name;
    std::uint32_t format_version = 0;
    FoldKind fold = FoldKind::None;
    bool durable = false;
    /// Writers only. Reads and namespace matching ignore it.
    PageCodec codec = PageCodec::Zstd;
    /// Each scope holds the keys of every writer, and the newest copy wins for
    /// a key that several wrote. Otherwise the first batch of a new writer
    /// replaces the scope. A shared namespace has no fold. An erase hides keys
    /// of this writer's own copy only, and keys of older copies stay. A drop
    /// still clears the whole scope, and so does Publish::replaces_older.
    bool shared = false;
};

bool operator==(const NamespaceSpec& a, const NamespaceSpec& b);
bool operator!=(const NamespaceSpec& a, const NamespaceSpec& b);

/// Matched across files by kind and paths, since each file numbers scopes
/// itself.
struct ScopeKey {
    ScopeKind kind = ScopeKind::Root;
    dstd::Vector<dstd::String> paths;

    static ScopeKey root();
    static ScopeKey file(dstd::StringView path);
    /// Sorts and removes duplicate paths.
    static ScopeKey files(dstd::Span<const dstd::StringView> paths);
};

/// Kind first, then the paths in order. This is also the scan_all order.
int compare_scopes(const ScopeKey& a, const ScopeKey& b);
bool operator==(const ScopeKey& a, const ScopeKey& b);
bool operator!=(const ScopeKey& a, const ScopeKey& b);
bool operator<(const ScopeKey& a, const ScopeKey& b);

/// The current copy of one scope, read from the scope directories alone.
struct CopyInfo {
    ScopeState state = ScopeState::Absent;
    std::uint64_t generation = 0;
    std::uint64_t params_hash = 0;
    /// Empty, or one per path of the scope in its path order.
    dstd::Vector<SourceStat> sources;
};

struct ScopeEntry {
    ScopeKey scope;
    CopyInfo copy;
};

struct NamespaceDecl {
    dstd::String name;
    std::uint32_t format_version = 0;
    bool shared = false;
};

/// A namespace this process registered with Store::ns.
struct Namespace {
    NamespaceSpec spec;
    std::uint32_t id = 0;
};

class Store;

/// The entries of one commit. One batch is atomic: it becomes visible whole or
/// not at all. Entries are copied into the batch, so the caller's buffers may
/// go away.
class Batch {
   public:
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;
    Batch(Batch&&) noexcept = default;
    Batch& operator=(Batch&&) noexcept = default;
    ~Batch() = default;

    /// InvalidArgument on a fold namespace, reported by commit.
    void put(dstd::ByteView key, dstd::ByteView value);
    /// put() without a copy. The bytes of `key` and `value` must stay valid
    /// and unchanged until the commit of this batch returns.
    void put_ref(dstd::ByteView key, dstd::ByteView value);
    /// InvalidArgument on a non-fold namespace, and when a numeric fold gets a
    /// value that is not 8 bytes. Reported by commit.
    void fold(dstd::ByteView key, dstd::ByteView value);
    /// Hides `key` in the copy of this batch's scope, or in a building batch
    /// in the copy its build owns. The erases of a batch apply before its
    /// puts, whatever the call order, so a put of an erased key stays. Commit
    /// of a plain batch reports Unsupported when another data file holds the
    /// current copy. With no current copy there is nothing to hide.
    void erase(dstd::ByteView key);
    /// erase() of every key in [begin, end). An empty `end` means to the last
    /// key.
    void erase_range(dstd::ByteView begin, dstd::ByteView end);

   private:
    friend class engine::Writer;
    friend class Store;

    struct Entry {
        dstd::ByteView key;
        dstd::ByteView value;
    };

    struct EraseEntry {
        dstd::ByteView begin;
        dstd::ByteView end;
    };

    Batch() = default;

    /// `bytes` copied into the batch's arena, which never moves them.
    dstd::ByteView keep(dstd::ByteView bytes);
    void add(dstd::ByteView key, dstd::ByteView value);
    void record_error(dstd::Condition condition);

    /// A serial and not the writer's address, since a writer opened after a
    /// close can reuse that address.
    std::uint64_t writer_serial_ = 0;
    std::uint32_t namespace_id_ = 0;
    ScopeKey scope_;
    /// In a building batch, the build that owns its copy.
    std::uint64_t params_hash_ = 0;
    dstd::Vector<SourceStat> sources_;
    FoldKind fold_ = FoldKind::None;
    dstd::Optional<dstd::Error> error_;
    bool building_ = false;
    dstd::Vector<Entry> entries_;
    dstd::Vector<EraseEntry> erases_;
    /// Opened by the first put() that copies. put_ref() needs none.
    dstd::UniquePtr<dstd::StringArena> arena_;
};

/// A value the snapshot returned, in a buffer it owns. It is move-only. A copy
/// would leave the view pointing at the first value's buffer.
class Value {
   public:
    Value() = default;
    Value(const Value&) = delete;
    Value& operator=(const Value&) = delete;
    Value(Value&&) noexcept = default;
    Value& operator=(Value&&) noexcept = default;
    ~Value() = default;

    dstd::ByteView bytes() const { return view_; }

   private:
    friend class engine::Snapshot;

    dstd::ByteView view_;
    dstd::Vector<std::uint8_t> owned_;
};

/// A scan over one snapshot. key() and value() stay valid until next().
class Cursor {
   public:
    Cursor(const Cursor&) = delete;
    Cursor& operator=(const Cursor&) = delete;
    Cursor(Cursor&&) noexcept;
    Cursor& operator=(Cursor&&) noexcept;
    ~Cursor();

    bool at_end() const;
    dstd::ByteView key() const;
    const ScopeKey& scope() const;
    dstd::Expected<dstd::ByteView, dstd::Error> value();
    void next();
    /// Set when a block could not be read. A cursor that stopped on one is at
    /// its end.
    const dstd::Optional<dstd::Error>& error() const;

   private:
    friend class Snapshot;

    Cursor() = default;

    /// Declared first, so the cursor is gone before the snapshot it reads.
    dstd::SharedPtr<const engine::Snapshot> owner_;
    dstd::UniquePtr<engine::ScanCursor> impl_;
};

/// A point-in-time view of every data file of a store. Cheap to copy. Values
/// and cursors read from it keep it alive.
class Snapshot {
   public:
    CopyInfo copy_info(const Namespace& ns, const ScopeKey& scope) const;
    dstd::Expected<dstd::Optional<Value>, dstd::Error> get(
        const Namespace& ns, const ScopeKey& scope, dstd::ByteView key) const;
    /// One result per key, in the order of `keys`.
    dstd::Expected<dstd::Vector<dstd::Optional<Value>>, dstd::Error> multi_get(
        const Namespace& ns, const ScopeKey& scope,
        dstd::Span<const dstd::ByteView> keys) const;
    Cursor scan(const Namespace& ns, const ScopeKey& scope,
                dstd::ByteView prefix) const;
    Cursor scan(const Namespace& ns, const ScopeKey& scope,
                dstd::ByteView begin, dstd::ByteView end) const;
    Cursor scan(const Namespace& ns, dstd::Span<const ScopeKey> scopes,
                dstd::ByteView begin, dstd::ByteView end) const;
    Cursor scan_all(const Namespace& ns, dstd::ByteView begin,
                    dstd::ByteView end) const;
    dstd::Expected<dstd::Vector<ScopeEntry>, dstd::Error> scopes(
        const Namespace& ns) const;
    dstd::Expected<dstd::Vector<NamespaceDecl>, dstd::Error> namespaces() const;

   private:
    friend class Store;
    friend struct internal::StoreAccess;

    Cursor wrap(engine::ScanCursor&& scan) const;

    dstd::SharedPtr<const engine::Snapshot> impl_;
};

/// One copy state change for Store::publish. Ready makes the building copy of
/// `scope` the copy readers see. Failed records a Failed copy with
/// `params_hash` and needs no building copy. Dropped hides the whole scope.
struct Publish {
    enum class Change : std::uint8_t { Ready, Failed, Dropped };

    const Namespace* ns = nullptr;
    const ScopeKey* scope = nullptr;
    std::uint64_t params_hash = 0;
    /// Ready only. Null, or one per path of the scope in its path order.
    const dstd::Vector<SourceStat>* sources = nullptr;
    Change change = Change::Ready;
    /// Ready or Failed, in a shared namespace. The new copy stands for the
    /// whole scope, and the same record hides every older copy.
    bool replaces_older = false;
};

/// A Publish whose Ready change publishes the building copy that `build`, from
/// Store::new_build(), owns, for Store::publish_owned. Failed and Dropped end
/// that building copy too.
struct OwnedPublish {
    Publish target;
    std::uint64_t build = 0;
};

/// When Store::pack rewrites a file, and how long a replaced one stays.
struct PackOptions {
    /// Closed files below this size merge into one, when there are at least
    /// two.
    std::uint64_t small_file_bytes =
        common::constants::store::STORE_PACK_SMALL_FILE_BYTES;
    /// A larger closed file is rewritten once this share of its segment bytes
    /// belongs to copies that are no longer current.
    double dead_ratio = common::constants::store::STORE_PACK_DEAD_RATIO;
    /// A closed file with no current data is deleted once the files that
    /// replaced it are this old. A snapshot older than the delete gets an Io
    /// error from a file it had not opened yet, and never wrong data.
    std::uint64_t keep_seconds =
        common::constants::store::STORE_PACK_KEEP_SECONDS;
};

struct PackReport {
    std::size_t files_packed = 0;
    std::size_t copies_written = 0;
    /// Scopes left where they are, because their namespace differs from one
    /// this process registered under that name, or because another writer
    /// changed them while pack ran.
    std::size_t copies_skipped = 0;
    std::size_t files_deleted = 0;
    std::uint64_t bytes_deleted = 0;
};

/// One store directory, shared by every handle to it in this process, with one
/// writer that opens on the first write. Thread safe.
///
/// Every change that a reader can see (a publish, a fail, a drop, an erase of
/// a published copy and the record that shows batches at a flush, a close or
/// a full extent) takes the publish lock of the directory, an flock on
/// `.publish.lock`. A call that makes such a change returns once it is on
/// disk. Each such change orders after every change of another process that
/// came before it. A publish, a close or a flush waits for the batches whose
/// commit started before it. A file system without flock refuses these changes
/// with Unsupported unless DFTRACER_UTILS_STORE_SINGLE_WRITER is set, which
/// says that one process writes the store.
///
/// A handle that a fork child inherited reports dstd::Condition::ForkedHandle
/// from every call. Destroying it joins and closes nothing. The child calls
/// open() for a handle of its own.
class Store {
   public:
    /// Creates the directory when it does not exist. A fork while another
    /// thread is inside this call can leave a later call in the child waiting.
    static dstd::Expected<Store, dstd::Error> open(dstd::PathView dir);

    /// False once the directory this handle opened was deleted, or deleted and
    /// created again: @ref Store::open of that path then returns a new store,
    /// and this handle keeps the old files. A handle that is not current
    /// refuses to open a writer or a snapshot, so it never writes into the new
    /// directory. Drop it. Always false in a fork child for a handle the child
    /// inherited.
    ///
    /// The directory holds an id in `store.id` and an empty marker file named
    /// by it, and no process removes them. A handle is current while the path
    /// names the directory it opened, by device and inode, and its marker
    /// exists. When only the marker is gone and `store.id` still holds the
    /// handle's id, the marker is made again and the handle stays current. A
    /// directory put in the place of the opened one is never current for the
    /// handle, also a copy that keeps its id. A failure of the check other than
    /// "not found", such as ESTALE or a timeout, leaves the handle current. A
    /// store with no id, made by an older version and not yet written by this
    /// one, is checked by the device and inode of its directory.
    bool is_current() const;

    /// Unique in this process for each store that @ref Store::open made, so
    /// two stores of one path, before and after a delete, differ.
    std::uint64_t generation() const;

    /// Registers the namespace with this process's writer. The same spec
    /// twice returns the same handle.
    dstd::Expected<Namespace, dstd::Error> ns(const NamespaceSpec& spec);

    /// A batch belongs to the writer that made it. Commit rejects it once that
    /// writer closed, with InvalidArgument.
    Batch batch(const Namespace& ns, const ScopeKey& scope,
                std::uint64_t params_hash = 0,
                const dstd::Vector<SourceStat>* sources = nullptr);
    /// A batch of the new copy of `scope` that `build`, from new_build(),
    /// owns. No reader sees it until a publish of the same build. No other
    /// build adds to it, and the last build to publish its copy of the scope
    /// wins whole. A plain batch of the scope is InvalidArgument at commit
    /// while a build stages it. A fail or drop of the build ends the copy.
    /// Like batch(), it belongs to the writer that made it. Build 0 is
    /// InvalidArgument at commit.
    Batch building_batch(const Namespace& ns, const ScopeKey& scope,
                         std::uint64_t build);
    /// building_batch() of one build that this store keeps for the callers
    /// that name none. publish() of Publish targets publishes its copies.
    Batch building_batch(const Namespace& ns, const ScopeKey& scope);
    /// A build id unique in this process, never 0.
    static std::uint64_t new_build();
    /// Forgets the building copies of `build`, which nothing can publish
    /// then. Opens no writer.
    void abandon(std::uint64_t build);

    /// Waits for writer space when the writer is busy. Readers see the batch
    /// after flush(), publish() or close(), or once its extent fills.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> commit(Batch batch);
    /// Commits the batches of `group`, of any namespaces and scopes, as one: a
    /// reader sees all of them or none, and an error writes none. Takes every
    /// batch when called, and applies them in order. InvalidArgument when the
    /// group mixes building and plain batches or holds more than 1 GiB.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> commit(
        dstd::Span<Batch> group);
    /// Flushes, then applies every change of `targets` in one record: a reader
    /// sees all of them or none. A bad target changes nothing. A Ready target
    /// publishes the copy of the build that it names, and a Failed or Dropped
    /// one ends that copy.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> publish_owned(
        dstd::Span<const OwnedPublish> targets);
    /// publish_owned() of the store's own build, the one of building_batch()
    /// with no build.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> publish(
        dstd::Span<const Publish> targets);

    /// fail() and drop() also end the building copy of the store's own build.
    dstd::Expected<void, dstd::Error> fail(const Namespace& ns,
                                           const ScopeKey& scope,
                                           std::uint64_t params_hash);
    dstd::Expected<void, dstd::Error> drop(const Namespace& ns,
                                           const ScopeKey& scope);
    /// fail() and drop() that end the building copy of `build` instead.
    dstd::Expected<void, dstd::Error> fail(const Namespace& ns,
                                           const ScopeKey& scope,
                                           std::uint64_t params_hash,
                                           std::uint64_t build);
    dstd::Expected<void, dstd::Error> drop(const Namespace& ns,
                                           const ScopeKey& scope,
                                           std::uint64_t build);
    /// Hides the keys of [begin, end) in the building copy of the store's own
    /// build, or with none in the copy of `scope` that this process's writer
    /// wrote. Unsupported when another data file holds the current copy, such
    /// as one from another process or an earlier writer.
    dstd::Expected<void, dstd::Error> erase(const Namespace& ns,
                                            const ScopeKey& scope,
                                            dstd::ByteView begin,
                                            dstd::ByteView end);
    /// erase() in the building copy of `build` (from new_build()). Nothing
    /// happens when the build staged no copy of `scope` yet.
    dstd::Expected<void, dstd::Error> erase(const Namespace& ns,
                                            const ScopeKey& scope,
                                            dstd::ByteView begin,
                                            dstd::ByteView end,
                                            std::uint64_t build);

    coro::CoroTask<dstd::Expected<void, dstd::Error>> flush();
    /// Flushes and closes this process's writer. A later write opens a new one.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> close();

    /// Closes this process's writer, rewrites the current copies of the chosen
    /// files into one new file, makes them current in one record, then deletes
    /// the files that @ref PackOptions lets go. Never touches a file without a
    /// footer. A scope that another writer changed while pack ran keeps that
    /// change and counts as skipped. The caller keeps this process from
    /// committing until it returns.
    coro::CoroTask<dstd::Expected<PackReport, dstd::Error>> pack(
        PackOptions options = {});

    /// The newest view: reopened after a commit of this process and when
    /// another process added data files.
    dstd::Expected<Snapshot, dstd::Error> snapshot();

    /// Looks for new data of other processes now. snapshot() looks at most once
    /// per second, so a reader that must see what another process just flushed
    /// calls this first.
    dstd::Expected<void, dstd::Error> refresh();

    /// Closes the writer of every store this process holds. The shutdown hook
    /// runs it while the runtime still runs. Returns the first error.
    static dstd::Expected<void, dstd::Error> close_all();

    /// Registers the shutdown hook that calls close_all(), once. A holder
    /// whose own CloseStores hook must run first calls this before adding it.
    static void register_shutdown_close();

    /// Moves every data file of `from_dir` into `to_dir` on the same
    /// filesystem and returns the count. Every writer of `from_dir` must be
    /// closed. InvalidArgument, with nothing moved, when a scope lives in
    /// both and reads differently in each: another state, params, sources or
    /// rows. In a shared namespace only a key with two values differs, and the
    /// keys that one store holds alone join. Files moved before an Io error
    /// stay moved, so a retry continues. Io, with no `to_dir` made, when
    /// `from_dir` is not there.
    /// Timeout, with nothing moved, when a data file of either store cannot
    /// be read; a retry may succeed. Holds the root lifecycle locks and the
    /// publish locks of both directories while it runs, so no replace or
    /// install of either root runs in between. Unsupported without flock
    /// (DFTRACER_UTILS_STORE_SINGLE_WRITER).
    static dstd::Expected<std::size_t, dstd::Error> adopt(
        dstd::PathView from_dir, dstd::PathView to_dir);

   private:
    friend struct internal::StoreAccess;

    struct State;

    explicit Store(dstd::SharedPtr<State> state) : state_(std::move(state)) {}

    dstd::SharedPtr<State> state_;
};

}  // namespace dftracer::utils::store

#endif  // DFTRACER_UTILS_STORE_STORE_H
