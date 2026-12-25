// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_WRITER_H
#define DFTRACER_UTILS_STORE_WRITER_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/store/committer.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/writer_extents.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace dftracer::utils {

class TaskExecutor;

}  // namespace dftracer::utils

namespace dftracer::utils::store::engine {

#if DFTRACER_UTILS_TEST_PROBES
/// Runs in erase_staged() after it found the building copy, under the
/// writer lock, before it queues the erase. For tests.
inline std::atomic<void (*)()> g_staged_erase_probe{nullptr};
/// Runs in commit() after the batch picked its copy and was admitted, before
/// it appends or queues. For tests.
inline std::atomic<void (*)()> g_admitted_probe{nullptr};
/// Runs when a publish or a close starts to wait for admitted batches to
/// land. For tests.
inline std::atomic<void (*)()> g_land_wait_probe{nullptr};
/// Runs in commit() after a batch with big values was admitted, before it
/// writes them. For tests.
inline std::atomic<void (*)()> g_big_write_probe{nullptr};
/// Runs in close_prepare() before it syncs the queued data. For tests.
inline std::atomic<void (*)()> g_close_sync_probe{nullptr};
/// Runs in commit() after a plain batch wrote its big values, while it still
/// holds their admission, before it appends the rest. For tests.
inline std::atomic<void (*)()> g_big_placed_probe{nullptr};
/// Runs in the commit of a group before each member after the first takes its
/// ordinal. For tests.
inline std::atomic<void (*)()> g_member_ordinal_probe{nullptr};
/// Publishes that also hid the older copies of their scope. For tests.
inline std::atomic<std::uint64_t> g_hiding_publishes{0};
/// Building copies that builds hold in the live writers. For tests.
inline std::atomic<std::int64_t> g_owned_copies{0};
#endif

inline constexpr dstd::ErrorDomain ERROR_DOMAIN =
    dstd::make_error_domain("dftracer.utils.index.store");

/// Store error codes. Portable conditions come from error_info.
enum class WriterErrc : std::int32_t {
    Busy,  ///< the bytes of earlier commits are not written yet; retry
    /// The writer is closed or closing. Nothing changed, and the batch is
    /// whole for the next writer.
    Closed,
};

inline constexpr dstd::ErrorCodeInfo WRITER_ERROR_INFOS[] = {
    {&ERROR_DOMAIN, static_cast<std::int32_t>(WriterErrc::Busy),
     dstd::Condition::Unknown, "BUSY"},
    {&ERROR_DOMAIN, static_cast<std::int32_t>(WriterErrc::Closed),
     dstd::Condition::InvalidArgument, "CLOSED"},
};

constexpr const dstd::ErrorCodeInfo& error_info(WriterErrc code) noexcept {
    const auto at = static_cast<std::size_t>(code);
    return at < std::size(WRITER_ERROR_INFOS) ? WRITER_ERROR_INFOS[at]
                                              : WRITER_ERROR_INFOS[0];
}

struct WriterOptions {
    /// The extent size of the data file. Unset means the extent size of `dir`,
    /// from extent_size_for().
    dstd::Optional<std::uint32_t> extent_size;
    /// The most extent bytes the writer holds while it holds any: the bytes
    /// appended to an extent and not yet written. Unset means max(16, 4 * the
    /// number of executor threads) extents. Zero is InvalidArgument.
    dstd::Optional<std::uint64_t> extent_quota_bytes;
    /// Pending segment bytes, raw, at which a group commit starts without
    /// waiting for commit_interval.
    std::uint64_t commit_bytes = std::uint64_t{64} << 20;
    /// The longest a queued extent or copy state change waits for its record.
    std::chrono::milliseconds commit_interval{100};
    dstd::String host;
    dstd::String label;
    /// With a request set, records that show data wait for flush(),
    /// record_shown() or close(), and the gate is asked to call one.
    RecordGate gate;
    /// Set, a PlainCopy::Deferred copy takes its generation at the record
    /// that first names it, above the floor that the caller read for it
    /// with read_floors() and passes to that record.
    bool deferred_floors = false;
};

/// How commit() picks the copy of a plain batch. A building batch ignores it.
enum class PlainCopy : std::uint8_t {
    /// Joins the live copy of the scope, or starts one.
    JoinOrStart,
    /// Joins the live copy of the scope, or starts one whose generation the
    /// record that first names it decides, with
    /// WriterOptions::deferred_floors.
    Deferred,
    /// JoinOrStart for a caller that holds the fence and read `floor` on its
    /// view: a joined copy whose generation is still to be decided takes it
    /// above `floor` here.
    Fenced,
};

/// Reads the floor of the copy of a scope, for read_floors().
using FloorRead = dstd::FunctionRef<dstd::Expected<std::uint64_t, dstd::Error>(
    const NamespaceSpec& spec, const ScopeKey& scope)>;

struct NamespaceId {
    std::uint32_t value = 0;

    friend bool operator==(NamespaceId a, NamespaceId b) {
        return a.value == b.value;
    }
};

enum class ChangeKind : std::uint8_t { Ready, Failed, Dropped };

/// One copy state change for Writer::apply. Ready publishes the building copy
/// that `build` owns of `scope` with `params_hash` and `sources`. Failed
/// records a Failed copy with `params_hash`. Dropped hides the whole scope.
/// Failed and Dropped also end the building copy `build` holds of `scope`.
/// Only Ready reads `sources`.
struct CopyChange {
    NamespaceId namespace_id;
    const ScopeKey* scope = nullptr;
    std::uint64_t params_hash = 0;
    const dstd::Vector<SourceStat>* sources = nullptr;
    ChangeKind kind = ChangeKind::Ready;
    /// Not Dropped, in a shared namespace. The copy stands for all older copies
    /// of the scope, and the same record hides them.
    bool replaces_older = false;
    /// The build whose building copy of the scope this publishes or ends, as
    /// building_batch() took it.
    std::uint64_t build = 0;
    /// The change takes a generation above this one, the highest the scope
    /// has on disk, so it orders after the changes of other processes.
    std::uint64_t generation_floor = 0;
};

class Writer;

/// A fixed count of values that takes no heap block when it holds one.
template <typename T>
class OneOrMany {
   public:
    explicit OneOrMany(std::size_t size = 0) { resize(size); }
    void resize(std::size_t size) {
        size_ = size;
        if (size > 1) many_.resize(size);
    }
    dstd::Span<T> span() {
        return size_ > 1 ? dstd::Span<T>(many_.data(), size_)
                         : dstd::Span<T>(&one_, size_);
    }
    std::size_t size() const { return size_; }

   private:
    T one_{};
    dstd::Vector<T> many_;
    std::size_t size_ = 0;
};

/// One data file of one process. Entries become visible at the group commit
/// that records their extent. add_namespace, batch, commit, fail, drop and
/// erase are safe from several threads (commit shares one lock with them).
/// flush() and close() are coroutines of the writer's executor.
class Writer {
   public:
    /// InvalidArgument when the executor has no I/O backend, and when
    /// `options.extent_size` is set but out of range. With `held`, the
    /// open directory that `dir` names, the data file is made in it.
    static dstd::Expected<dstd::UniquePtr<Writer>, dstd::Error> create(
        dstd::PathView dir, TaskExecutor& executor,
        const WriterOptions& options = WriterOptions{},
        const dstd::File* held = nullptr);

    Writer(const Writer&) = delete;
    Writer& operator=(const Writer&) = delete;
    Writer(Writer&&) = delete;
    Writer& operator=(Writer&&) = delete;
    /// Without a preceding close(), seals the open extents and blocks until
    /// their writes completed, so no completion outlives this object. Blocking
    /// means the destructor must not run on a thread of the writer's executor.
    ~Writer();

    dstd::Expected<NamespaceId, dstd::Error> add_namespace(
        const NamespaceSpec& spec);

    /// `sources`, when given, holds one signature per path of `scope`, in its
    /// path order. It is stored with the copy this batch is the first to
    /// announce. Without it the copy carries none.
    Batch batch(NamespaceId namespace_id, const ScopeKey& scope,
                std::uint64_t params_hash,
                const dstd::Vector<SourceStat>* sources = nullptr);
    /// A batch of the building copy of `scope` that `build` owns: the first
    /// one starts the copy under the next generation of the scope, which no
    /// reader sees, and later ones of the build add to it. A Ready change of
    /// the build makes it the copy readers see under the next generation again,
    /// so the last build published wins whole. No other build reaches it, a
    /// plain batch of the scope is InvalidArgument at commit while any build
    /// stages it, and a fail or drop of the build ends it. Build 0 is
    /// InvalidArgument at commit.
    Batch building_batch(NamespaceId namespace_id, const ScopeKey& scope,
                         std::uint64_t build);
    /// Forgets the building copies of `build`, which nothing can publish then.
    void abandon(std::uint64_t build);
    /// Applies every change in one record, so a reader sees all of them or
    /// none. A Ready change makes the building copy of its scope the copy
    /// readers see, with its `params_hash` and `sources` (one per path, or
    /// none). Call flush() first, so that record never comes before one of
    /// their segments. InvalidArgument, and nothing applied, when a change has
    /// a null scope, an unknown namespace or wrong sources, when a Ready change
    /// names a build with no building copy of its scope, or when two changes
    /// name one copy.
    /// A nonzero `tag` tags the queued items for record_fenced().
    dstd::Expected<void, dstd::Error> apply(
        dstd::Span<const CopyChange> changes, std::uint64_t tag = 0);
    /// The InvalidArgument apply() gives for `changes`, without applying.
    dstd::Expected<void, dstd::Error> check(
        dstd::Span<const CopyChange> changes);
    /// True when the writer published, failed or dropped a copy of `scope`, or
    /// the store held one when the writer opened. A build in progress does not
    /// count.
    bool has_published(NamespaceId namespace_id, const ScopeKey& scope);

    /// The next copy of `scope` this writer starts takes a generation above
    /// `floor`.
    void raise_generation(NamespaceId namespace_id, const ScopeKey& scope,
                          std::uint64_t floor);
    /// True when `build` holds a building copy of `scope`.
    bool stages(NamespaceId namespace_id, const ScopeKey& scope,
                std::uint64_t build);
    /// The id of the live copy of `scope` in this data file, or nothing.
    /// `unannounced`, when given, is set when no record has shown the copy
    /// yet, so its generation is still to be decided above every other.
    dstd::Optional<std::uint32_t> live_copy(NamespaceId namespace_id,
                                            const ScopeKey& scope,
                                            bool* unannounced = nullptr);

    /// InvalidArgument on a closed writer, an unknown namespace, an invalid
    /// batch, or a copy with other params hash or sources than its first. The
    /// committer's error once it failed. Busy leaves `batch` whole, so retry:
    /// `while (commit(std::move(b)) is Busy) co_await space();`
    /// A plain batch picks its copy by `mode` under the same lock as the
    /// copy it joins; a copy it starts takes a generation above `floor`. A
    /// plain batch with no entries and no erases changes nothing.
    dstd::Expected<void, dstd::Error> commit(
        Batch&& batch, PlainCopy mode = PlainCopy::JoinOrStart,
        std::uint64_t floor = 0) {
        return commit_group(dstd::Span<Batch>(&batch, 1), mode,
                            dstd::Span<const std::uint64_t>(&floor, 1));
    }
    /// commit() of every batch of `group` as one: one record shows all of
    /// them, or a failure shows none and changes no copy. `floors` is empty or
    /// holds one floor per batch. The batches apply in their order.
    /// InvalidArgument also when the group mixes building and plain batches, or
    /// when its segments together pass EXTENT_MAX_RAW_BYTES.
    dstd::Expected<void, dstd::Error> commit_group(
        dstd::Span<Batch> group, PlainCopy mode = PlainCopy::JoinOrStart,
        dstd::Span<const std::uint64_t> floors = {});

    /// The segments of a group, built before its copies are picked: the keys
    /// sorted, the big values written and the bytes charged. A destroyed group
    /// that no commit took gives its charge back.
    class PreparedGroup;
    /// The first part of commit_group(), which picks no copy and changes no
    /// copy state. Busy as in commit(): retry after space().
    dstd::Expected<PreparedGroup, dstd::Error> prepare_group(
        dstd::Span<const Batch> group);
    /// The rest of commit_group() for `group` with the segments that
    /// prepare_group() built from it. A nonzero `tag` puts them in an extent
    /// of their own, tagged for record_fenced().
    dstd::Expected<void, dstd::Error> commit_prepared(
        dstd::Span<Batch> group, PreparedGroup&& prepared, PlainCopy mode,
        dstd::Span<const std::uint64_t> floors, std::uint64_t tag = 0);
    /// A copy in state Failed with no entries, under the next generation.
    /// Ends the building copy `build` holds of the scope.
    dstd::Expected<void, dstd::Error> fail(NamespaceId namespace_id,
                                           const ScopeKey& scope,
                                           std::uint64_t params_hash,
                                           std::uint64_t build = 0);
    /// Hides every entry of the scope, including later copies with a lower
    /// generation. Ends the writer's current copy of that scope and the
    /// building copy `build` holds of it.
    dstd::Expected<void, dstd::Error> drop(NamespaceId namespace_id,
                                           const ScopeKey& scope,
                                           std::uint64_t build = 0);
    /// Hides the keys of [begin, end) of the current copy, with an empty
    /// `end` meaning to the last key. Both empty is a whole-scope drop.
    dstd::Expected<void, dstd::Error> drop(NamespaceId namespace_id,
                                           const ScopeKey& scope,
                                           dstd::ByteView begin,
                                           dstd::ByteView end,
                                           std::uint64_t build = 0);
    /// The spec of the namespace when this writer holds no current copy of the
    /// scope, so a batch with erases has none of its own to hide keys in.
    dstd::Optional<NamespaceSpec> spec_when_no_copy(NamespaceId namespace_id,
                                                    const ScopeKey& scope);
    /// Hides the keys of [begin, end) that the current copy holds from earlier
    /// batches (an empty `end` means the last key). The copy stays current and
    /// a batch committed after it shows its keys again. False, with nothing
    /// queued, when this writer holds no current copy of the scope. A nonzero
    /// `build` hides the keys in the building copy of that build instead.
    /// When the build staged no copy of the scope yet, `live_when_unstaged`
    /// picks the current copy, or else true with nothing queued.
    dstd::Expected<bool, dstd::Error> erase(NamespaceId namespace_id,
                                            const ScopeKey& scope,
                                            dstd::ByteView begin,
                                            dstd::ByteView end,
                                            std::uint64_t build = 0,
                                            bool live_when_unstaged = false);
    /// erase() in the building copy of `build` alone: false, with nothing
    /// queued, when the build staged no copy of the scope. The copy is found
    /// and the erase queued under one writer lock, so a publish that ends
    /// the copy queues its record after the erase.
    dstd::Expected<bool, dstd::Error> erase_staged(NamespaceId namespace_id,
                                                   const ScopeKey& scope,
                                                   dstd::ByteView begin,
                                                   dstd::ByteView end,
                                                   std::uint64_t build);
    /// erase() in the live copy for a caller that holds the fence and read
    /// `floor` on its view: a live copy whose generation is still to be
    /// decided takes it above `floor`, and the erase is tagged `tag` for
    /// record_fenced().
    dstd::Expected<bool, dstd::Error> erase_fenced(
        NamespaceId namespace_id, const ScopeKey& scope, dstd::ByteView begin,
        dstd::ByteView end, std::uint64_t floor, std::uint64_t tag);

    /// Covers every batch whose commit returned before this call: seals the
    /// open extents, waits for their writes and runs one group commit, syncing
    /// when any of those batches is durable.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> flush();
    /// Reads with `read`, once per copy, the floor of each copy of the items
    /// queued up to `cutoff` whose record decides its generation and that no
    /// floor decided yet, and adds it to `out`. Returns the first read
    /// error. Runs under the commit lock, so no record runs meanwhile.
    dstd::Expected<void, dstd::Error> read_floors(
        std::uint64_t cutoff, FloorRead read, dstd::Vector<ResolvedFloor>& out);
    /// A tag for the items of one fenced change, never 0.
    std::uint64_t next_tag() noexcept {
        return next_tag_.fetch_add(1, std::memory_order_relaxed) + 1U;
    }
    /// Waits for the writes of the extents tagged for a fenced change. With
    /// `building`, first waits for the batches admitted before this call and
    /// seals the open extents of building copies, which hold no batch of a
    /// live copy.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> write_fenced(
        bool building);
    /// The record of a caller that holds the fence: the items `set` names,
    /// with the generations of their deferred copies from `floors`. Syncs
    /// nothing; sync_recorded() syncs the record once the fence is gone.
    /// Blocking file I/O.
    dstd::Expected<void, dstd::Error> record_fenced(
        RecordSet set, dstd::Span<const ResolvedFloor> floors = {});
    /// flush() of what shows readers nothing; with a gate, the records that
    /// show data stay queued for record_shown() or flush().
    coro::CoroTask<dstd::Expected<void, dstd::Error>> settle();
    /// Records every written extent and queued change now, without sealing
    /// the open extents. Blocking file I/O.
    dstd::Expected<void, dstd::Error> record_shown();
    /// The number of the last item queued for a record so far. One cutoff
    /// names the items that one record, and its syncs, cover.
    std::uint64_t cutoff() const { return committer_.cutoff(); }
    /// True while a record that shows data, of the items up to `cutoff`,
    /// waits or is being written.
    bool shown_pending(std::uint64_t cutoff = UINT64_MAX) const {
        return committer_.shown_pending(cutoff);
    }
    /// Syncs the data file when a queued item up to `cutoff` is durable, so
    /// a later record of `cutoff` names its extents as synced. Blocking
    /// file I/O.
    dstd::Expected<void, dstd::Error> sync_queued(std::uint64_t cutoff);
    /// record_fenced() of the items up to `cutoff`.
    dstd::Expected<void, dstd::Error> record_shown_presynced(
        std::uint64_t cutoff) {
        return record_fenced(RecordSet{cutoff});
    }
    /// Returns once every record with a durable item written so far is on
    /// disk, also after the data file was released. Blocking file I/O.
    dstd::Expected<void, dstd::Error> sync_recorded();
    /// The error the writer latched, else nothing.
    dstd::Expected<void, dstd::Error> status() const;
    /// close_records(), then close_file().
    coro::CoroTask<dstd::Expected<void, dstd::Error>> close();
    /// Stops new commits, waits for the batches already admitted to append,
    /// seals the open extents, waits for their writes, writes the last record
    /// of everything queued and stops the committer task. After it, readers
    /// see every batch this writer took.
    /// After close_prepare(), the last record takes the generations of its
    /// deferred copies from `floors`, and syncs nothing.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> close_records(
        dstd::Span<const ResolvedFloor> floors = {});
    /// The part of close_records() that readers do not see, for a caller
    /// that records under a lock of its own: stops new commits, waits for
    /// the batches already admitted to append, seals the open extents, waits
    /// for their writes and syncs the data when a queued batch is durable.
    /// close_records() then only writes the last record, with no sync.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> close_prepare();
    /// Takes commits again after a close_prepare() whose close_records()
    /// did not run.
    void reopen();
    /// Writes the footer of the data file and closes it, after
    /// close_records(). The footer repeats what the records hold, so no
    /// reader sees new data. Blocking file I/O.
    dstd::Expected<void, dstd::Error> close_file();
    /// close_file() in its three steps: the footer blocks and the data sync,
    /// which readers do not see; the footer record and header, which make
    /// the file read as closed; the descriptor close and summary.
    dstd::Expected<void, dstd::Error> close_blocks();
    dstd::Expected<void, dstd::Error> close_footer();
    void close_release();
    /// Closes the data file with no footer after a close_records() that
    /// failed, so the items of a record that was not written never show.
    /// Blocking file I/O.
    dstd::Expected<void, dstd::Error> abandon_file();
    /// Stops the writer and records nothing more: the queued records are
    /// freed, and the data file stays as its last record left it, with no
    /// footer.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> discard();

    /// Waits until a write that started after this call completed, the writer
    /// holds no extent bytes, or it latched an error. A retry after a Busy
    /// commit waits on it and reports the outcome itself. Seals the open
    /// extents first. Runs on a thread of the writer's executor.
    coro::CoroTask<void> space();

    /// The group commit records this writer has written. It grows when a
    /// commit, flush or the commit interval makes entries readable.
    std::uint64_t committed_records() const noexcept {
        return committer_.records();
    }

    const dstd::String& name() const { return name_; }
    dstd::PathView path() const { return path_; }
    std::uint32_t extent_size() const { return extent_size_; }

   private:
    struct NamespaceEntry {
        NamespaceId id;
        NamespaceSpec spec;
    };

    struct ScopeEntry {
        std::uint32_t id = 0;
    };

    struct CopyEntry {
        std::uint64_t generation = 0;
        std::uint64_t highest_generation = 0;
        std::uint64_t params_hash = 0;
        dstd::Vector<SourceStat> sources;
        std::uint32_t copy_id = 0;
        /// The building copies that builds hold of the scope.
        std::uint32_t staged = 0;
        bool live = false;
        bool announced = false;
        /// Started by a PlainCopy::Deferred batch, and no fenced floor
        /// decided its generation yet.
        bool floor_pending = false;
        /// The read_floors() call that last read the floor of the copy.
        std::uint64_t floor_visit = 0;
    };

    /// A waiter of a seal or of close.
    struct LandWait {
        /// Waits for the admissions numbered up to it.
        std::uint64_t through = 0;
        dstd::SharedPtr<coro::AsyncEvent> event;
    };

    struct ScopeKeyHash {
        using is_avalanching = void;

        std::size_t operator()(const ScopeKey& scope) const noexcept {
            std::size_t seed = static_cast<std::uint8_t>(scope.kind);
            for (const dstd::String& path : scope.paths) {
                seed = static_cast<std::size_t>(
                    dstd::hash::splitmix64(seed ^ dstd::StringHash{}(path)));
            }
            return seed;
        }
    };

    /// The copy a batch starts, by its namespace and scope.
    struct NewCopyHash {
        std::size_t operator()(const Batch* batch) const noexcept {
            return static_cast<std::size_t>(dstd::hash::splitmix64(
                ScopeKeyHash{}(batch->scope_) ^ batch->namespace_id_));
        }
    };
    struct NewCopyEqual {
        bool operator()(const Batch* a, const Batch* b) const noexcept {
            return a->namespace_id_ == b->namespace_id_ &&
                   a->scope_ == b->scope_;
        }
    };

    static std::uint64_t copy_key(std::uint32_t namespace_id,
                                  std::uint32_t scope_id) {
        return (static_cast<std::uint64_t>(namespace_id) << 32) |
               static_cast<std::uint64_t>(scope_id);
    }

    /// One batch of a group on its way to its extent.
    struct GroupMember;

    /// The errors of commit_group() that need no lock and no segment.
    dstd::Expected<void, dstd::Error> group_error(
        dstd::Span<const Batch> group);
    /// The open extent key of a namespace: building copies fill extents of
    /// their own, so a seal of them leaves the batches of live copies open.
    static std::uint32_t lane(std::uint32_t namespace_id, bool building) {
        return (namespace_id << 1U) | (building ? BUILDING_LANE : 0U);
    }
    static constexpr std::uint32_t BUILDING_LANE = 1;

    Writer(dstd::String name, dstd::Path path, std::uint32_t extent_size,
           dstd::Vector<ScopeGeneration> generations, DataFileWriter file,
           memory::PoolHandle extent_pool, std::uint64_t extent_quota,
           TaskExecutor& executor, const WriterOptions& options);

    template <class T, class... Args>
        requires(!std::is_array_v<T>)
    friend dstd::UniquePtr<T> dstd::make_unique(Args&&... args);

    NamespaceEntry* find_namespace(std::uint32_t id);
    NamespaceEntry* find_namespace(dstd::StringView name);
    ScopeEntry* find_scope(const ScopeKey& scope);
    ScopeEntry* add_scope(const ScopeKey& scope);
    CopyEntry* find_copy(std::uint32_t namespace_id, std::uint32_t scope_id);
    CopyEntry* add_copy(NamespaceId id, std::uint32_t scope_id,
                        std::uint64_t generation, bool live);
    CopyEntry* find_or_add_copy(const NamespaceSpec& spec, NamespaceId id,
                                const ScopeKey& scope, std::uint32_t scope_id);
    /// The building copy of `build` for a scope, by copy_key; or null.
    CopyEntry* find_build_copy(std::uint64_t build, std::uint64_t key);
    /// Starts the building copy of `build` under the next generation of the
    /// scope's entry, which keeps the one generation counter of the scope.
    CopyEntry* add_build_copy(const NamespaceEntry& namespace_entry,
                              const ScopeEntry& scope_entry,
                              const ScopeKey& scope, std::uint64_t build);
    /// Forgets the building copy of `build` with copy_key `key`, if any.
    void end_build_copy_locked(std::uint64_t build, std::uint64_t key);
    /// A building batch carries its build in params_hash_, which it has no
    /// other use for, so Batch keeps its layout.
    static std::uint64_t owner(const Batch& batch) {
        return batch.params_hash_;
    }
    std::uint64_t generation_of(const NamespaceSpec& spec,
                                const ScopeKey& scope) const;
    /// Lifts the generation counter of the scope to at least `floor`, adding
    /// a copy entry that is not live when there is none.
    void raise_locked(const NamespaceEntry& namespace_entry,
                      const ScopeEntry& scope_entry, const ScopeKey& scope,
                      std::uint64_t floor);
    /// The checks of apply() under the writer lock. Fills the entries of
    /// each change when the vectors are given.
    dstd::Expected<void, dstd::Error> check_locked(
        dstd::Span<const CopyChange> changes,
        dstd::Vector<NamespaceEntry*>* namespaces,
        dstd::Vector<ScopeEntry*>* scopes, dstd::Vector<CopyEntry*>* copies);

    /// The InvalidArgument of the first batch of `group` that cannot join its
    /// copy, or that differs from the batch before it that starts the copy.
    /// Finds the entries of each member, and leaves the scope of one that is
    /// new null. Changes no copy and adds no scope. Under the lock.
    dstd::Expected<void, dstd::Error> check_group_locked(
        dstd::Span<const Batch> group, dstd::Span<GroupMember> members);
    /// Picks the copy of a batch that check_group_locked() passed, and fills
    /// the PendingBatch that announces it, all but its scope. Under the lock.
    void prepare_locked(const Batch& batch, GroupMember& member, PlainCopy mode,
                        std::uint64_t floor);
    /// commit_group() after build_group(). The caller ends `built`.
    dstd::Expected<void, dstd::Error> commit_built(
        dstd::Span<const Batch> group, PreparedGroup& built, PlainCopy mode,
        dstd::Span<const std::uint64_t> floors, std::uint64_t tag);
    /// The live copy entry of a plain batch's scope, or null. Under the lock.
    CopyEntry* live_entry_locked(std::uint32_t namespace_id,
                                 const ScopeKey& scope);
    /// seal_all() and wait_idle_async() of flush(), latching an error.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> write_extents();
    /// Sizes every segment, charges their exact length to the extent count and
    /// only then seals them, so a Busy result (WriterErrc::Busy) comes before
    /// any big value is written. `out` holds the charge and the admission of
    /// the big values from then on.
    dstd::Expected<void, dstd::Error> build_group(dstd::Span<const Batch> group,
                                                  PreparedGroup& out);
    /// Sorts the keys of `batch` and sizes its segment.
    static void size_segment(const Batch& batch, GroupMember& member);
    /// Writes the big values of `batch` and plans its sized segment.
    dstd::Expected<void, dstd::Error> plan_segment(const Batch& batch,
                                                   GroupMember& member);
    /// Seals the open extents, so the bytes a Busy commit waits for are in
    /// flight, then reports WriterErrc::Busy, or the seal error instead.
    dstd::Unexpected<dstd::Error> busy_error();
    void latch(const dstd::Error& error);
    /// The first error of a write, a record or a commit. Ends the writer when a
    /// background write failed. Under the lock.
    dstd::Optional<dstd::Error> failure_locked();
    /// Ends the writer: every later change reports `error`. Under the lock.
    void stop_locked(const dstd::Error& error);
    dstd::Optional<dstd::Error> latched() const;
    /// The error of the committer, or WriterErrc::Closed, once the writer
    /// ended.
    dstd::Expected<void, dstd::Error> not_ended() const;
    /// Gives back the result of a seal or a write. An error stops the
    /// committer and the waits for extent bytes first.
    dstd::Expected<void, dstd::Error> latch_failure(
        dstd::Expected<void, dstd::Error> written);

    /// Counts one batch admitted that has not appended or queued yet, and
    /// gives the number of the admission. Under the lock.
    std::uint64_t admit_locked();
    /// Ends admission `number` and wakes the waiters it was the last for.
    /// Takes the lock.
    void land(std::uint64_t number);
    /// True when nothing that `wait` waits for is still to land. Under the
    /// lock.
    bool landed_locked(const LandWait& wait) const;
    /// Waits until no admitted batch is still to land.
    coro::CoroTask<void> wait_landed();
    /// Waits until every admission made before this call landed. Later
    /// admissions do not hold it up.
    coro::CoroTask<void> wait_admitted();
    /// Registers `wait` and waits for it, unless it has nothing to wait for.
    coro::CoroTask<void> wait_for(LandWait wait);
    /// The generation a PlainCopy::Deferred copy records, decided once from
    /// `floors`. For the committer's GenerationSource.
    static dstd::Expected<std::uint64_t, dstd::Error> decide_generation(
        void* context, const PendingBatch& batch,
        dstd::Span<const ResolvedFloor> floors, std::size_t& next);
    /// Gives the floor-pending live copy of the scope a generation above
    /// `floor`, which a fence read. Under the lock.
    void settle_floor_locked(std::uint32_t namespace_id, std::uint32_t scope_id,
                             std::uint64_t floor);
    /// settle_floor_locked() of the copy `entry`.
    void settle_entry_locked(CopyEntry& entry, std::uint64_t floor);

    /// erase() with `staged_only`: false, with nothing queued, when the
    /// build has no building copy of the scope.
    /// With a nonzero `tag`, a fenced erase in the live copy that settles
    /// its generation above `floor` first.
    dstd::Expected<bool, dstd::Error> erase(
        NamespaceId namespace_id, const ScopeKey& scope, dstd::ByteView begin,
        dstd::ByteView end, std::uint64_t build, bool live_when_unstaged,
        bool staged_only, std::uint64_t floor = 0, std::uint64_t tag = 0);
    static dstd::Vector<EraseItem> erase_items(const Batch& batch,
                                               std::uint32_t copy_id,
                                               std::uint64_t ordinal);
    /// The three below create the PendingBatch for one change and update the
    /// copy bookkeeping. They hold the writer lock and cannot fail.
    /// publish_locked makes `built`, the building copy of a build, the copy of
    /// the scope under its next generation.
    PendingBatch* publish_locked(const NamespaceEntry& namespace_entry,
                                 const ScopeEntry& scope_entry,
                                 const CopyEntry& built, const ScopeKey& scope,
                                 const CopyChange& change);
    /// The namespace and the ids that `pending` announces.
    static void name_pending(PendingBatch& pending,
                             const NamespaceEntry& namespace_entry,
                             const ScopeEntry& scope_entry);
    /// A PendingBatch that announces the namespace and the scope.
    static PendingBatch* new_pending(const NamespaceEntry& namespace_entry,
                                     const ScopeEntry& scope_entry,
                                     const ScopeKey& scope);
    /// Moves the copy of the scope to a new generation that is not live, and
    /// adds the copy when there is none. Returns the generation.
    std::uint64_t retire_copy_locked(const NamespaceEntry& namespace_entry,
                                     const ScopeEntry& scope_entry,
                                     const ScopeKey& scope);
    PendingBatch* fail_locked(const NamespaceEntry& namespace_entry,
                              const ScopeEntry& scope_entry,
                              const ScopeKey& scope, std::uint64_t params_hash);
    PendingBatch* drop_locked(const NamespaceEntry& namespace_entry,
                              const ScopeEntry& scope_entry,
                              const ScopeKey& scope);

    friend struct WriterTestHook;

    struct BigPlacement {
        Writer* writer = nullptr;
        dstd::Vector<ExtentRef>* runs = nullptr;
    };
    static BigRef place_big(void* context, dstd::ByteView value);
    /// Runs on an I/O backend thread.
    static void wrote_extent(void* context, WrittenExtent&& extent);
    static void extents_idle(void* context);

    DataFileWriter file_;
    Committer committer_;
    /// The pool the extent bytes are charged to. Declared before the pieces
    /// that reserve from it and the completions that release them.
    memory::PoolHandle extent_pool_;
    WriterExtents extent_bytes_;
    // Declared after the committer, so an extent completion can never outlive
    // it.
    ExtentWriter extents_;
    dstd::String name_;
    dstd::Path path_;
    std::uint64_t serial_ = 0;
    std::uint32_t extent_size_ = 0;
    std::uint32_t next_namespace_id_ = 1;
    std::uint32_t next_scope_id_ = 1;
    std::uint32_t next_copy_id_ = 1;
    mutable std::mutex mutex_;
    dstd::Vector<NamespaceEntry> namespaces_;
    /// Behind UniquePtr, so a rehash leaves a pointer a caller holds valid.
    dstd::HashMap<ScopeKey, dstd::UniquePtr<ScopeEntry>, ScopeKeyHash> scopes_;
    dstd::HashMap<std::uint64_t, dstd::UniquePtr<CopyEntry>> copies_;
    /// The building copies of each build, by copy_key.
    dstd::HashMap<
        std::uint64_t,
        dstd::Vector<dstd::Pair<std::uint64_t, dstd::UniquePtr<CopyEntry>>>>
        builds_;
    dstd::Vector<ScopeGeneration> generations_;
    /// The batch ordinal of the next commit, so a reader orders the versions of
    /// a key by commit order and not by record order.
    std::atomic<std::uint64_t> next_ordinal_{1};
    dstd::Optional<dstd::Error> latched_error_;
    /// Set under the lock, so a batch admitted under it lands before close
    /// seals. Read without it only as a shortcut.
    std::atomic<bool> closed_{false};
    /// Set when the close or the discard stops the committer. Records still
    /// run after closed_ until then, so a fenced record that a close
    /// overtook outside the fence still lands.
    std::atomic<bool> ended_{false};
    bool deferred_floors_ = false;
    /// Set by close_prepare(), read by close_records() of the same close,
    /// both under the lock.
    bool close_prepared_ = false;
    /// The number of the last admission, and the numbers of the admissions
    /// that did not land yet, in order.
    std::uint64_t admit_number_ = 0;
    dstd::Vector<std::uint64_t> admitted_numbers_;
    dstd::Vector<LandWait> land_waits_;
    /// The generations that fenced floors decided for PlainCopy::Deferred
    /// copies, by copy id, until the record that names the copy is written.
    dstd::HashMap<std::uint32_t, std::uint64_t> decided_;
    std::atomic<std::uint64_t> next_tag_{0};
    std::atomic<std::uint64_t> floor_visits_{0};
};

struct Writer::GroupMember {
    /// The entries of the batch by key, then by call order.
    dstd::Vector<std::size_t> order;
    SegmentBuilder builder;
    /// The bytes of the segment, or 0 for a batch with no entries.
    std::size_t length = 0;
    bool has_big = false;
    dstd::Vector<std::uint8_t> first_key;
    dstd::Vector<std::uint8_t> last_key;
    dstd::Vector<ExtentRef> big_runs;

    NamespaceEntry* namespace_entry = nullptr;
    /// Null for a batch that changes nothing.
    ScopeEntry* scope_entry = nullptr;
    /// The copy of the scope before this group, or null.
    CopyEntry* copy_entry = nullptr;
    dstd::UniquePtr<PendingBatch> pending;
};

class Writer::PreparedGroup {
   public:
    PreparedGroup();
    PreparedGroup(const PreparedGroup&) = delete;
    PreparedGroup& operator=(const PreparedGroup&) = delete;
    PreparedGroup(PreparedGroup&& other) noexcept;
    PreparedGroup& operator=(PreparedGroup&&) = delete;
    ~PreparedGroup();

   private:
    friend class Writer;
    /// Lands the admission of the big values, when there is one.
    void land();

    Writer* owner_ = nullptr;
    std::uint64_t charged_ = 0;
    /// The admission that build_group() took for big values, or 0.
    std::uint64_t admission_ = 0;
    OneOrMany<GroupMember> members_;
};

struct WriterTestHook {
    static DataFileWriter& file(Writer& writer);
    static WriterExtentsCounters extents(const Writer& writer);
    /// True while another thread holds the writer lock. Call it from a
    /// thread that does not hold it.
    static bool locked(const Writer& writer);
    /// The scopes the writer gave an id.
    static std::size_t scopes(const Writer& writer);

    using SpaceSealedFn = void (*)(Writer& writer);
    /// Runs inside every space() after it sealed the open extents and before it
    /// parks. nullptr turns it off. Process-wide.
    static void set_space_sealed(SpaceSealedFn fn);
};

}  // namespace dftracer::utils::store::engine

#endif  // DFTRACER_UTILS_STORE_WRITER_H
