// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_COMMITTER_H
#define DFTRACER_UTILS_STORE_COMMITTER_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/store/record.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace dftracer::utils::coro {

class Executor;

}  // namespace dftracer::utils::coro

namespace dftracer::utils::store::engine {

class WriterExtents;

#if DFTRACER_UTILS_TEST_PROBES
/// Runs in a record of only the items that show nothing, after it took the
/// entries it records and before it records them, or nothing with nullptr.
/// Process-wide. For tests.
inline std::atomic<void (*)()> g_drain_probe{nullptr};
/// Runs in any other record after it took the entries it records and before
/// it records them, or nothing with nullptr. Process-wide. For tests.
inline std::atomic<void (*)()> g_pending_drain_probe{nullptr};
/// Runs in sync_recorded() once it holds the sync lock and before it syncs.
/// For tests.
inline std::atomic<void (*)()> g_ticket_sync_probe{nullptr};
/// Runs when an end of the data file finds the commit lock or the sync lock
/// held and waits for it. For tests.
inline std::atomic<void (*)()> g_release_wait_probe{nullptr};
/// Runs in sync_queued() once it found a durable item and before it takes
/// the sync lock. For tests.
inline std::atomic<void (*)()> g_queued_sync_probe{nullptr};
#endif

/// What one batch adds to the group commit that records it, and whether its
/// data must be on disk before its commit returns. The writer fills it,
/// ExtentWriter::append carries it as the segment context, and the committer
/// deletes it once the record naming it is written.
struct PendingBatch : dstd::HeapObject {
    PendingBatch();
    ~PendingBatch();
    PendingBatch(const PendingBatch&) = delete;
    PendingBatch& operator=(const PendingBatch&) = delete;

    NamespaceItem namespace_item;
    std::uint32_t namespace_id = 0;
    ScopeItem scope_item;
    std::uint32_t scope_id = 0;
    CopyItem copy_item;
    /// The count that charged this batch's segment bytes, and how many. A
    /// discarded batch gives them back there. A written extent releases them
    /// by its segments instead.
    WriterExtents* extents = nullptr;
    std::uint64_t charged_bytes = 0;
    /// The big value runs the batch's segment names. The record that lists
    /// the segment's extent lists each run as a block of the same commit, so a
    /// lost run makes that commit read as bad.
    dstd::Vector<ExtentRef> big_runs;
    /// Recorded with the extent that holds the batch's segment, or alone when
    /// the batch has none.
    dstd::Vector<EraseItem> erases;
    bool durable = false;
    /// The CopyItem is recorded again as the state that replaces the first.
    bool publish = false;
    /// The copy took its generation without a fence: the record that first
    /// names it asks the GenerationSource for the generation it records.
    bool floor_pending = false;
    /// The fenced change that queued the batch, or 0. A record of that
    /// change takes the batch whatever its number.
    std::uint64_t tag = 0;
};

/// The floor that a fence read for a copy whose generation its record
/// decides.
struct ResolvedFloor {
    std::uint32_t copy_id = 0;
    std::uint64_t floor = 0;
};

/// Decides the generation of a copy whose batches took theirs without a
/// fence, when the record that first names the copy is written, from the
/// generations decided before and from `floors`, sorted by copy id. `next`
/// is where the search for a floor starts: 0 for the first copy of a record,
/// then one past the floor the last copy took, since the copies of a record
/// mostly come in the order their floors were read. Reads no disk. Called
/// under the commit lock and no other committer lock.
struct GenerationSource {
    dstd::Expected<std::uint64_t, dstd::Error> (*generation)(
        void* context, const PendingBatch& batch,
        dstd::Span<const ResolvedFloor> floors, std::size_t& next) = nullptr;
    void* context = nullptr;
};

/// The items one record takes: every item queued up to `through`, every
/// item tagged `tag` when it is not 0, and with `hidden` every item that
/// shows readers nothing. The others stay queued, in their order.
struct RecordSet {
    std::uint64_t through = UINT64_MAX;
    std::uint64_t tag = 0;
    bool hidden = false;
};

/// The syncs of one record with durable items.
enum class RecordSync : std::uint8_t {
    /// Syncs before the record when an extent it names has data no sync
    /// covered, and syncs after the record.
    Around,
    /// Syncs nothing. An extent whose data no sync covered is recorded as
    /// unsynced, and sync_recorded() syncs the record later.
    Ticket,
};

/// One copy state change for Committer::on_changes. A drop hides the whole
/// scope. Any other change is a copy state with no entries.
struct QueuedChange {
    PendingBatch* batch = nullptr;
    bool drop = false;
};

/// Lets the owner of the writer decide when a record that shows data to
/// readers is written. With a gate the group commit task writes only records
/// that show nothing, such as the extents of building copies, and asks the
/// gate to write the rest.
struct RecordGate {
    /// Called from the group commit task, under no committer lock, while such
    /// records wait. It must not block. Called again each interval until they
    /// are written.
    void (*request)(void* context, coro::Executor& executor) = nullptr;
    void* context = nullptr;
};

/// Writes one record per group commit for the extents and copy state changes
/// the writer produces, from one task of the writer's executor. The on_*()
/// methods take their item from any thread. Records are written one at a time.
/// A record error latches, and every later commit reports it.
class Committer {
   public:
    /// A group commit starts as soon as `commit_bytes` of segment bytes, raw,
    /// are pending, and at the latest `commit_interval` after the first pending
    /// item arrived.
    Committer(DataFileWriter& file, coro::Executor& executor,
              std::uint64_t commit_bytes,
              std::chrono::milliseconds commit_interval,
              RecordGate gate = RecordGate{},
              GenerationSource generations = GenerationSource{});
    Committer(const Committer&) = delete;
    Committer& operator=(const Committer&) = delete;
    Committer(Committer&&) = delete;
    Committer& operator=(Committer&&) = delete;
    /// Stops the task if it still runs and frees every batch whose record was
    /// never written.
    ~Committer();

    /// Starts the group commit task on the executor. Call once.
    void start();

    /// Queues a written extent. Runs on an I/O backend thread.
    void on_extent(WrittenExtent&& extent);
    /// Queues a drop of [begin, end) of a copy. An empty `end` means to the
    /// last key and both empty a whole-scope drop. Takes ownership of `batch`.
    void on_drop(PendingBatch* batch, dstd::Vector<std::uint8_t>&& begin,
                 dstd::Vector<std::uint8_t>&& end);
    /// Queues the `erases` of batches with no segment under one lock, so one
    /// record holds all of them. Takes ownership of every batch.
    void on_erases(dstd::Span<PendingBatch* const> batches);
    /// Queues copy state changes under one lock, so one record holds all of
    /// them: published building copies, failed copies and whole-scope drops.
    /// Takes ownership of every batch.
    void on_changes(dstd::Span<const QueuedChange> changes);

    /// Writes one record of the items `set` names and rewrites the header
    /// tail, with the syncs of `sync` when any of them is durable. An extent
    /// is recorded as synced only when a sync covered its data. A copy whose
    /// generation its record decides takes it from the generations decided
    /// before or from `floors`, and a copy with neither fails the record
    /// before it writes anything. Returns the first record error and latches
    /// it. One record runs at a time.
    dstd::Expected<void, dstd::Error> record(
        RecordSet set, dstd::Span<const ResolvedFloor> floors = {},
        RecordSync sync = RecordSync::Around);
    /// The number of the last item queued so far. Items queued later have
    /// higher numbers, so a cutoff names the items a record may take.
    std::uint64_t cutoff() const;
    /// Syncs the data file when a queued item up to `cutoff` is durable, so a
    /// later record of `cutoff` records data that is on disk. Latches a
    /// failure.
    dstd::Expected<void, dstd::Error> sync_queued(std::uint64_t cutoff);
    /// Returns once every record written so far that holds a durable item is
    /// on disk: it syncs, waits for the sync that runs now, or finds that a
    /// sync covered it. Latches a failure. Safe after the file is released:
    /// the release syncs first, and a sync that failed there is the result.
    dstd::Expected<void, dstd::Error> sync_recorded();
    /// The last record written that holds a durable item.
    std::uint64_t recorded_through() const noexcept {
        return durable_recorded_.load(std::memory_order_acquire);
    }
    /// The footer blocks of the data file and the sync of its data, through
    /// the sync gate, so the sync covers every record written before it.
    /// From here the file takes no record.
    dstd::Expected<void, dstd::Error> close_blocks();
    /// The ends of the data file descriptor. Each takes the commit lock and
    /// then the sync lock, so no record or sync runs on a closed descriptor,
    /// and each first syncs the records that still wait for a sync.
    void release_file();
    dstd::Expected<void, dstd::Error> abandon_file();
    dstd::Expected<void, dstd::Error> close_file();
    /// Calls `visit` for each queued batch up to `cutoff` whose record asks
    /// the GenerationSource for its generation, under the commit lock and
    /// no other committer lock, so no record takes them meanwhile.
    void visit_floor_pending(std::uint64_t cutoff,
                             void (*visit)(void* context,
                                           const PendingBatch& batch),
                             void* context);
    /// True while an item up to `cutoff` that shows readers data waits for
    /// its record, also while a record that took such an item writes it.
    bool shown_pending(std::uint64_t cutoff = UINT64_MAX) const;

    /// The records written to the file so far. A reader that opened the file
    /// before a larger count lacks the entries of the later records.
    std::uint64_t records() const noexcept {
        return records_.load(std::memory_order_acquire);
    }

    /// True once a record write failed. error() is meaningful only then.
    bool failed() const noexcept {
        return failed_.load(std::memory_order_acquire);
    }
    dstd::Error error() const;

    void latch(const dstd::Error& error);

    /// Stops the task and returns once it has left, so nothing calls back into
    /// this committer afterwards.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> stop();

   private:
    friend struct CommitterTestHook;

    struct PendingEntry {
        WrittenExtent extent;
        PendingBatch* batch = nullptr;
        /// The number of the item, from 1 in queue order.
        std::uint64_t number = 0;
        bool has_extent = false;
        bool emit_drop = false;
        dstd::Vector<std::uint8_t> begin_key;
        dstd::Vector<std::uint8_t> end_key;
    };

    struct WakeState;
    struct WaitForWork;
    struct StopWait;
    struct EntryList;

    /// Where the data file is: it takes records while Open, none from the
    /// footer blocks on, and has no descriptor once Released or Abandoned.
    enum class FileState : std::uint8_t { Open, Closing, Released, Abandoned };
    /// commit_mutex_ and then sync_mutex_, for an end of the file.
    struct EndLocks {
        std::unique_lock<std::mutex> commit;
        std::unique_lock<std::mutex> sync;
    };

    coro::detail::Coro run();
    void wake();
    void finish_loop();
    dstd::Expected<void, dstd::Error> sync_file();
    /// sync_file() under sync_mutex_, which the caller holds, that then marks
    /// every record written and every item queued before it on disk.
    dstd::Expected<void, dstd::Error> sync_covering_locked();
    dstd::Expected<void, dstd::Error> sync_covering();
    /// Under sync_mutex_: marks the records up to `through` and the items up
    /// to `queued` on disk, after a sync that started after both were read.
    void mark_synced(std::uint64_t through, std::uint64_t queued);
    /// The number of the last item queued.
    std::uint64_t queued_through() const;
    bool gone() const noexcept {
        return file_state_ == FileState::Released ||
               file_state_ == FileState::Abandoned;
    }
    static dstd::Error released_error();
    /// Takes both locks in their order, and reports a wait for either.
    EndLocks lock_for_end();
    /// Under sync_mutex_: syncs the records that still wait for a sync
    /// before the descriptor goes. A failure stays for sync_recorded().
    void finish_tickets_locked();
    /// Moves the queued entries that `set` names to `out`, in their order.
    /// An entry that shows readers data sets recording_shown_ in the same
    /// lock.
    void drain(dstd::Vector<PendingEntry>& out, RecordSet set);
    static std::uint64_t entry_bytes(const PendingEntry& entry);
    /// Asks generations_ for the generation of each copy that `drained`
    /// names first and whose batch took none from a fence.
    dstd::Expected<void, dstd::Error> decide_generations(
        dstd::Vector<PendingEntry>& drained,
        dstd::Span<const ResolvedFloor> floors);
    /// Writes the record of `drained`, under commit_mutex_.
    dstd::Expected<void, dstd::Error> record_locked(
        dstd::Vector<PendingEntry>& drained,
        dstd::Span<const ResolvedFloor> floors, RecordSync sync);
    static bool shows(const PendingEntry& entry);
    static bool tagged(const PendingEntry& entry, std::uint64_t tag);
    static bool durable(const PendingEntry& entry);
    /// True for a durable item with data in the file, which a record may
    /// name as synced only once a sync covered it.
    static bool needs_sync(const PendingEntry& entry);
    void free_entries(dstd::Vector<PendingEntry>& entries) noexcept;
    void add_entry(PendingEntry&& entry);
    bool work_pending() const;

    DataFileWriter& file_;
    coro::Executor& executor_;
    std::uint64_t commit_bytes_ = 0;
    std::chrono::milliseconds commit_interval_{0};
    RecordGate gate_;
    GenerationSource generations_;

    mutable std::mutex queue_mutex_;
    dftracer::utils::dstd::Vector<PendingEntry> entries_;
    std::uint64_t pending_bytes_ = 0;
    dstd::SharedPtr<WakeState> wake_state_;
    std::coroutine_handle<> stop_waiter_{};
    coro::Executor* stop_executor_ = nullptr;
    std::condition_variable done_cv_;
    bool stopping_ = false;
    bool started_ = false;
    bool loop_done_ = false;
    /// Set while a record writes entries that show readers data,
    /// from the drain that took them until their record is written.
    bool recording_shown_ = false;
    /// The number of the last item queued, and of the last item whose data a
    /// sync covered: every item queued before a sync starts has its data
    /// written.
    std::uint64_t last_number_ = 0;
    std::uint64_t synced_through_ = 0;
    /// The last record written with a durable item and no sync after it,
    /// and the last record a sync covered. A sync covers every record
    /// written before it started.
    std::atomic<std::uint64_t> durable_recorded_{0};
    std::atomic<std::uint64_t> durable_synced_{0};

    /// The one gate of every sync of the data file, also the sync of its
    /// footer blocks, and of the release of its descriptor. Taken after
    /// commit_mutex_, never before it.
    std::mutex sync_mutex_;
    /// Written under commit_mutex_ and sync_mutex_, read under either.
    FileState file_state_ = FileState::Open;
    dstd::Optional<dstd::Error> release_error_;

    std::mutex commit_mutex_;
    mutable std::mutex error_mutex_;
    std::atomic<bool> failed_{false};
    dstd::Optional<dstd::Error> latched_error_;
    std::uint64_t next_sequence_ = 1;
    std::atomic<std::uint64_t> records_{0};
    dstd::Vector<std::uint8_t> announced_namespaces_;
    dstd::Vector<std::uint8_t> announced_scopes_;
    dstd::Vector<std::uint8_t> announced_copies_;
};

/// Test-only: counts the group commit syncs and fails the next record write
/// without touching the file.
struct CommitterTestHook {
    static void reset();
    static std::uint64_t syncs();
    static void fail_next_record(bool fail);
    /// Fails the next sync of a data file without touching the file.
    static void fail_next_sync(bool fail);
    /// PendingBatch objects alive now, which is zero once every batch was
    /// either recorded or discarded.
    static std::uint64_t live_batches();
    /// Extents, drops and erases queued so far, with test probes on.
    static std::uint64_t entries();
};

}  // namespace dftracer::utils::store::engine

#endif  // DFTRACER_UTILS_STORE_COMMITTER_H
