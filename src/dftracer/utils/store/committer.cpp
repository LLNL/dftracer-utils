// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/completion_latch.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/store/committer.h>
#include <dftracer/utils/store/io_fault.h>
#include <dftracer/utils/store/writer.h>

#include <cstddef>
#include <iterator>
#include <utility>

namespace dftracer::utils::store::engine {

namespace {

std::atomic<std::uint64_t>& sync_calls() {
    static std::atomic<std::uint64_t> calls{0};
    return calls;
}

std::atomic<bool>& record_failure_armed() {
    static std::atomic<bool> armed{false};
    return armed;
}

std::atomic<bool>& sync_failure_armed() {
    static std::atomic<bool> armed{false};
    return armed;
}

std::atomic<std::uint64_t>& batch_count() {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

std::atomic<std::uint64_t>& entry_count() {
    static std::atomic<std::uint64_t> count{0};
    return count;
}

dstd::Error io_error(dstd::StringView message) {
    return dstd::Error(dstd::Condition::Io, message);
}

/// True when `id` had not been announced yet. Ids are dense from 1, so one
/// grown byte vector answers this without hashing.
bool announce(dstd::Vector<std::uint8_t>& announced, std::uint32_t id) {
    if (id >= announced.size()) {
        announced.resize(static_cast<std::size_t>(id) + 1U, 0);
    }
    if (announced[id] != 0) return false;
    announced[id] = 1;
    return true;
}

}  // namespace

PendingBatch::PendingBatch() {
    batch_count().fetch_add(1, std::memory_order_relaxed);
}

PendingBatch::~PendingBatch() {
    batch_count().fetch_sub(1, std::memory_order_relaxed);
}

/// One suspended committer task: the latch makes exactly one of the wake and
/// the timer resume it.
struct Committer::WakeState {
    coro::CompletionLatch latch;
    /// One wait has two completion sources, the write that reaches
    /// `commit_bytes` and the interval. Only the first may resume, or the
    /// coroutine would run twice on one frame.
    std::atomic<bool> claimed{false};
    std::coroutine_handle<> handle;
    coro::Executor* executor = nullptr;
    coro::TimerService* timers = nullptr;
    std::atomic<coro::TimerService::TimerId> timer{0};

    void cancel_timer() {
        const coro::TimerService::TimerId id =
            timer.exchange(0, std::memory_order_acq_rel);
        if (id != 0 && timers != nullptr) timers->cancel_timeout(id);
    }

    void on_wake() { finish(); }
    void on_fire() { finish(); }

    void finish() {
        if (claimed.exchange(true, std::memory_order_acq_rel)) return;
        if (latch.on_completed()) coro::resume_continuation(executor, handle);
    }
};

/// Waits until `commit_bytes` of extent bytes are pending or `commit_interval`
/// passed. The threshold is read under the queue lock that the producer adds
/// the counter under, so a wake that arrives first is not lost.
struct Committer::WaitForWork {
    Committer& committer;
    // A timer can hold the state after the writer's pool closed, so it is
    // charged to the general pool.
    dstd::SharedPtr<WakeState> state = [] {
        memory::detail::Scope general(memory::detail::Manager::get().general());
        return dstd::make_shared<WakeState>();
    }();

    bool await_ready() const {
        std::lock_guard<std::mutex> lock(committer.queue_mutex_);
        return committer.stopping_ ||
               committer.pending_bytes_ >= committer.commit_bytes_;
    }

    bool await_suspend(std::coroutine_handle<> handle) {
        Committer& self = committer;
        state->handle = handle;
        state->executor = &self.executor_;
        coro::TimerService* timers = self.executor_.timers() != nullptr
                                         ? self.executor_.timers()
                                         : &coro::process_timers();
        state->timers = timers;
        state->timer.store(
            timers->register_timeout(self.commit_interval_,
                                     [wake = state] { wake->on_fire(); }),
            std::memory_order_release);
        {
            std::lock_guard<std::mutex> lock(self.queue_mutex_);
            if (self.stopping_ || self.pending_bytes_ >= self.commit_bytes_) {
                return false;
            }
            self.wake_state_ = state;
        }
        const std::uint8_t before = state->latch.on_suspended();
        return (before & (coro::CompletionLatch::BIT_COMPLETED |
                          coro::CompletionLatch::BIT_CANCELLED)) == 0;
    }

    void await_resume() {
        state->cancel_timer();
        std::lock_guard<std::mutex> lock(committer.queue_mutex_);
        if (committer.wake_state_ == state) committer.wake_state_.reset();
    }
};

/// Parks on the executor it waits on, so a coro::RunLoop driving the close
/// knows the loop's end still resumes it, and is resumed through that executor.
struct Committer::StopWait {
    Committer& committer;
    coro::Executor* executor = nullptr;
    coro::detail::ParkNode* park = nullptr;

    bool await_ready() const {
        std::lock_guard<std::mutex> lock(committer.queue_mutex_);
        return committer.loop_done_;
    }

    bool await_suspend(std::coroutine_handle<> handle) {
        std::lock_guard<std::mutex> lock(committer.queue_mutex_);
        if (committer.loop_done_) return false;
        executor = coro::Executor::current();
        if (executor == nullptr) executor = &committer.executor_;
        committer.stop_waiter_ = handle;
        committer.stop_executor_ = executor;
        coro::detail::ParkOwnerScope no_owner({});
        park = executor->park(this, &StopWait::ignore_cancel);
        return true;
    }

    // The committer loop ends on its own and resumes the waiter.
    static bool ignore_cancel(void*) noexcept { return false; }

    void await_resume() {
        if (park != nullptr) {
            executor->unpark(park);
            park = nullptr;
        }
    }
};

Committer::Committer(DataFileWriter& file, coro::Executor& executor,
                     std::uint64_t commit_bytes,
                     std::chrono::milliseconds commit_interval, RecordGate gate,
                     GenerationSource generations)
    : file_(file),
      executor_(executor),
      commit_bytes_(commit_bytes),
      commit_interval_(commit_interval),
      gate_(gate),
      generations_(generations) {}

Committer::~Committer() {
    bool wait = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (started_ && !loop_done_) {
            stopping_ = true;
            wait = true;
        } else {
            loop_done_ = true;
        }
    }
    if (wait) {
        wake();
        coro::BlockingRegion block;
        std::unique_lock<std::mutex> lock(queue_mutex_);
        done_cv_.wait(lock, [this] { return loop_done_; });
    }
    dstd::Vector<PendingEntry> leftover;
    drain(leftover, RecordSet{});
    free_entries(leftover);
}

void Committer::start() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (started_) return;
        started_ = true;
    }
    coro::detail::Coro loop = run();
    auto handle = loop.release();
    handle.promise().executor = &executor_;
    handle.resume();
}

coro::detail::Coro Committer::run() {
    for (;;) {
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            if (stopping_) break;
        }
        // A named awaitable: GCC 12.1 destroys a co_await temporary that has
        // a non-trivial destructor twice.
        WaitForWork wait{*this};
        co_await wait;
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            if (stopping_) break;
        }
        if (gate_.request == nullptr) {
            coro::BlockingRegion blocking;
            // A failure latches; the next flush or close reports it.
            record(RecordSet{}).discard();
            continue;
        }
        {
            coro::BlockingRegion blocking;
            // With a gate the task records only what shows nothing.
            record(RecordSet{0, 0, true}).discard();
        }
        if (shown_pending()) gate_.request(gate_.context, executor_);
    }
    finish_loop();
}

void Committer::finish_loop() {
    std::coroutine_handle<> waiter;
    coro::Executor* resume_on = &executor_;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        loop_done_ = true;
        wake_state_.reset();
        waiter = stop_waiter_;
        stop_waiter_ = nullptr;
        resume_on = stop_executor_ != nullptr ? stop_executor_ : &executor_;
        stop_executor_ = nullptr;
        // Notified under the lock: the destructor returns as soon as it sees
        // loop_done_, so it must not read the flag before the notify that
        // wakes its wait on the condition variable is under way.
        done_cv_.notify_all();
    }
    if (waiter) coro::resume_continuation(resume_on, waiter);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Committer::stop() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        stopping_ = true;
        if (!started_) loop_done_ = true;
    }
    wake();
    StopWait stop{*this, nullptr, nullptr};
    co_await stop;
    if (failed()) co_return dstd::Unexpected<dstd::Error>(error());
    co_return {};
}

void Committer::wake() {
    dstd::SharedPtr<WakeState> state;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        state = wake_state_;
    }
    if (state) state->on_wake();
}

std::uint64_t Committer::entry_bytes(const PendingEntry& entry) {
    // Raw segment bytes, as the writer quota counts them: the stored length of
    // a compressed extent says little about how much data waits.
    std::uint64_t bytes = 0;
    if (entry.has_extent) {
        for (const ExtentSegment& segment : entry.extent.segments) {
            bytes += segment.length;
        }
    }
    return bytes;
}

void Committer::add_entry(PendingEntry&& entry) {
    const std::uint64_t bytes = entry_bytes(entry);
    bool wake_now = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        entry.number = ++last_number_;
        entries_.push_back(std::move(entry));
        pending_bytes_ += bytes;
        wake_now = pending_bytes_ >= commit_bytes_;
    }
#if DFTRACER_UTILS_TEST_PROBES
    entry_count().fetch_add(1, std::memory_order_relaxed);
#endif
    if (wake_now) wake();
}

void Committer::on_extent(WrittenExtent&& extent) {
    PendingEntry entry;
    entry.extent = std::move(extent);
    entry.has_extent = true;
    add_entry(std::move(entry));
}

void Committer::on_drop(PendingBatch* batch, dstd::Vector<std::uint8_t>&& begin,
                        dstd::Vector<std::uint8_t>&& end) {
    PendingEntry entry;
    entry.batch = batch;
    entry.emit_drop = true;
    entry.begin_key = std::move(begin);
    entry.end_key = std::move(end);
    add_entry(std::move(entry));
}

void Committer::on_erases(dstd::Span<PendingBatch* const> batches) {
    bool wake_now = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        for (PendingBatch* batch : batches) {
            PendingEntry entry;
            entry.batch = batch;
            entry.number = ++last_number_;
            entries_.push_back(std::move(entry));
        }
        wake_now = pending_bytes_ >= commit_bytes_;
    }
#if DFTRACER_UTILS_TEST_PROBES
    entry_count().fetch_add(batches.size(), std::memory_order_relaxed);
#endif
    if (wake_now) wake();
}

void Committer::on_changes(dstd::Span<const QueuedChange> changes) {
    bool wake_now = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        for (const QueuedChange& change : changes) {
            PendingEntry entry;
            entry.batch = change.batch;
            entry.emit_drop = change.drop;
            entry.number = ++last_number_;
            entries_.push_back(std::move(entry));
        }
        wake_now = pending_bytes_ >= commit_bytes_;
    }
    if (wake_now) wake();
}

std::uint64_t Committer::cutoff() const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    return last_number_;
}

void Committer::drain(dstd::Vector<PendingEntry>& out, RecordSet set) {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    if (set.through >= last_number_) {
        out.swap(entries_);
        entries_.clear();
        pending_bytes_ = 0;
    } else {
        std::size_t kept = 0;
        std::uint64_t bytes = 0;
        for (PendingEntry& entry : entries_) {
            const bool take = entry.number <= set.through ||
                              (set.tag != 0 && tagged(entry, set.tag)) ||
                              (set.hidden && !shows(entry));
            PendingEntry* target = nullptr;
            if (take) {
                bytes += entry_bytes(entry);
                out.push_back(PendingEntry{});
                target = &out.back();
            } else {
                target = &entries_[kept++];
            }
            if (target == &entry) continue;
            *target = std::move(entry);
            entry.batch = nullptr;
            entry.has_extent = false;
            entry.extent.contexts.clear();
        }
        entries_.resize(kept);
        // With a gate the entries that show data wait for it uncounted:
        // counted bytes would wake the task at once, again and again.
        pending_bytes_ =
            set.hidden || pending_bytes_ <= bytes ? 0 : pending_bytes_ - bytes;
    }
    for (const PendingEntry& entry : out) {
        if (shows(entry)) {
            recording_shown_ = true;
            break;
        }
    }
}

void Committer::free_entries(dstd::Vector<PendingEntry>& entries) noexcept {
    for (PendingEntry& entry : entries) {
        if (entry.has_extent) {
            for (void* context : entry.extent.contexts) {
                delete static_cast<PendingBatch*>(context);
            }
            entry.extent.contexts.clear();
        }
        delete entry.batch;
        entry.batch = nullptr;
    }
}

dstd::Expected<void, dstd::Error> Committer::sync_file() {
    const dstd::File& file = file_.file();
    if (!file.is_open()) {
        return dstd::Unexpected<dstd::Error>(
            io_error("store group commit sync on a closed file"));
    }
    sync_calls().fetch_add(1, std::memory_order_relaxed);
    if (sync_failure_armed().exchange(false, std::memory_order_acq_rel)) {
        return dstd::Unexpected<dstd::Error>(
            io_error("store group commit sync failed"));
    }
    if (!file.sync(dstd::SyncMode::Data)) {
        return dstd::Unexpected<dstd::Error>(
            io_error("store group commit sync failed"));
    }
    io_fault::on_sync(file.native_handle());
    return {};
}

void Committer::latch(const dstd::Error& error) {
    {
        std::lock_guard<std::mutex> lock(error_mutex_);
        if (!latched_error_) latched_error_ = error;
    }
    failed_.store(true, std::memory_order_release);
}

dstd::Error Committer::error() const {
    std::lock_guard<std::mutex> lock(error_mutex_);
    if (latched_error_) return *latched_error_;
    return io_error("store group commit failed");
}

bool Committer::shows(const PendingEntry& entry) {
    if (entry.has_extent) {
        for (void* context : entry.extent.contexts) {
            const auto* batch = static_cast<const PendingBatch*>(context);
            if (batch != nullptr &&
                batch->copy_item.state != CopyState::Building) {
                return true;
            }
        }
        return false;
    }
    if (entry.emit_drop) return true;
    return entry.batch != nullptr &&
           (entry.batch->publish ||
            entry.batch->copy_item.state != CopyState::Building);
}

bool Committer::shown_pending(std::uint64_t cutoff) const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    if (recording_shown_) return true;
    for (const PendingEntry& entry : entries_) {
        if (entry.number > cutoff) break;
        if (shows(entry)) return true;
    }
    return false;
}

bool Committer::tagged(const PendingEntry& entry, std::uint64_t tag) {
    if (entry.has_extent) {
        for (void* context : entry.extent.contexts) {
            const auto* batch = static_cast<const PendingBatch*>(context);
            if (batch != nullptr && batch->tag == tag) return true;
        }
        return false;
    }
    return entry.batch != nullptr && entry.batch->tag == tag;
}

bool Committer::durable(const PendingEntry& entry) {
    if (entry.has_extent) {
        for (void* context : entry.extent.contexts) {
            const auto* batch = static_cast<const PendingBatch*>(context);
            if (batch != nullptr && batch->durable) return true;
        }
        return false;
    }
    return entry.batch != nullptr && entry.batch->durable;
}

dstd::Error Committer::released_error() {
    return io_error("store group commit sync on a released file");
}

bool Committer::needs_sync(const PendingEntry& entry) {
    // Drops, erases and copy states carry no data of their own.
    return entry.has_extent && durable(entry);
}

std::uint64_t Committer::queued_through() const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    return last_number_;
}

dstd::Expected<void, dstd::Error> Committer::sync_covering_locked() {
    if (gone()) {
        if (release_error_) {
            return dstd::Unexpected<dstd::Error>(*release_error_);
        }
        return dstd::Unexpected<dstd::Error>(released_error());
    }
    // A record counted here was written, and an item queued here had its
    // data written, before the sync starts, so the sync covers both.
    const std::uint64_t through = records_.load(std::memory_order_acquire);
    const std::uint64_t queued = queued_through();
    auto synced = sync_file();
    if (!synced) {
        latch(synced.error());
        return synced;
    }
    mark_synced(through, queued);
    return synced;
}

dstd::Expected<void, dstd::Error> Committer::sync_covering() {
    std::lock_guard<std::mutex> sync_lock(sync_mutex_);
    return sync_covering_locked();
}

void Committer::mark_synced(std::uint64_t through, std::uint64_t queued) {
    std::uint64_t seen = durable_synced_.load(std::memory_order_acquire);
    while (seen < through && !durable_synced_.compare_exchange_weak(
                                 seen, through, std::memory_order_acq_rel,
                                 std::memory_order_acquire)) {
    }
    std::lock_guard<std::mutex> lock(queue_mutex_);
    if (queued > synced_through_) synced_through_ = queued;
}

dstd::Expected<void, dstd::Error> Committer::sync_queued(std::uint64_t cutoff) {
    bool any = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (cutoff <= synced_through_) return {};
        for (const PendingEntry& entry : entries_) {
            if (entry.number > cutoff) break;
            if (needs_sync(entry)) {
                any = true;
                break;
            }
        }
    }
    if (!any) return {};
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_queued_sync_probe.load(std::memory_order_acquire)) {
        probe();
    }
#endif
    std::lock_guard<std::mutex> sync_lock(sync_mutex_);
    {
        // A sync that ran while this waited, such as the one of a close,
        // covers the items: their data is on disk, whatever the file is now.
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (cutoff <= synced_through_) return {};
    }
    return sync_covering_locked();
}

dstd::Expected<void, dstd::Error> Committer::sync_recorded() {
    if (durable_recorded_.load(std::memory_order_acquire) <=
        durable_synced_.load(std::memory_order_acquire)) {
        return {};
    }
    std::lock_guard<std::mutex> sync_lock(sync_mutex_);
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_ticket_sync_probe.load(std::memory_order_acquire)) {
        probe();
    }
#endif
    // A sync that ran while this waited for the lock may cover the record.
    if (durable_recorded_.load(std::memory_order_acquire) <=
        durable_synced_.load(std::memory_order_acquire)) {
        return {};
    }
    return sync_covering_locked();
}

Committer::EndLocks Committer::lock_for_end() {
    const auto take = [](std::mutex& mutex) {
        std::unique_lock<std::mutex> lock(mutex, std::try_to_lock);
        if (lock.owns_lock()) return lock;
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe =
                g_release_wait_probe.load(std::memory_order_acquire)) {
            probe();
        }
#endif
        lock.lock();
        return lock;
    };
    EndLocks locks;
    locks.commit = take(commit_mutex_);
    locks.sync = take(sync_mutex_);
    return locks;
}

void Committer::finish_tickets_locked() {
    if (gone()) return;
    if (durable_recorded_.load(std::memory_order_acquire) <=
        durable_synced_.load(std::memory_order_acquire)) {
        return;
    }
    auto synced = sync_covering_locked();
    if (!synced) release_error_ = synced.error();
}

dstd::Expected<void, dstd::Error> Committer::close_blocks() {
    const EndLocks locks = lock_for_end();
    if (gone()) return dstd::Unexpected<dstd::Error>(released_error());
    // No record comes after the blocks, which name every record so far.
    file_state_ = FileState::Closing;
    const std::uint64_t through = records_.load(std::memory_order_acquire);
    const std::uint64_t queued = queued_through();
    auto blocks = file_.close_blocks();
    // The blocks sync the data, so the sync covers each record written and
    // each item queued before it.
    if (blocks) mark_synced(through, queued);
    return blocks;
}

void Committer::release_file() {
    const EndLocks locks = lock_for_end();
    finish_tickets_locked();
    file_.close_release();
    file_state_ = FileState::Released;
}

dstd::Expected<void, dstd::Error> Committer::abandon_file() {
    const EndLocks locks = lock_for_end();
    finish_tickets_locked();
    auto closed = file_.abandon();
    file_state_ = FileState::Abandoned;
    return closed;
}

dstd::Expected<void, dstd::Error> Committer::close_file() {
    const EndLocks locks = lock_for_end();
    if (gone()) return {};
    file_state_ = FileState::Closing;
    const std::uint64_t through = records_.load(std::memory_order_acquire);
    const std::uint64_t queued = queued_through();
    auto closed = file_.close();
    if (file_.file().is_open()) {
        // The close stopped before its data sync and left the descriptor.
        finish_tickets_locked();
        return closed;
    }
    // The descriptor goes only after the data sync of the close.
    mark_synced(through, queued);
    file_state_ = FileState::Released;
    return closed;
}

void Committer::visit_floor_pending(std::uint64_t cutoff,
                                    void (*visit)(void* context,
                                                  const PendingBatch& batch),
                                    void* context) {
    std::lock_guard<std::mutex> commit_lock(commit_mutex_);
    dstd::Vector<const PendingBatch*> batches;
    {
        const auto add = [&batches](const PendingBatch* batch) {
            if (batch != nullptr && batch->floor_pending)
                batches.push_back(batch);
        };
        std::lock_guard<std::mutex> lock(queue_mutex_);
        for (const PendingEntry& entry : entries_) {
            if (entry.number > cutoff) break;
            if (!entry.has_extent) {
                add(entry.batch);
                continue;
            }
            for (void* item : entry.extent.contexts) {
                add(static_cast<const PendingBatch*>(item));
            }
        }
    }
    // Only a record, under the commit lock, takes the batches off the queue,
    // so they stay alive while `visit` reads them.
    for (const PendingBatch* batch : batches) visit(context, *batch);
}

dstd::Expected<void, dstd::Error> Committer::record(
    RecordSet set, dstd::Span<const ResolvedFloor> floors, RecordSync sync) {
    std::lock_guard<std::mutex> commit_lock(commit_mutex_);
    dstd::Vector<PendingEntry> drained;
    auto free_on_exit = dstd::defer([&] { free_entries(drained); });
    drain(drained, set);
    const auto shown_done = dstd::defer([this] {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        recording_shown_ = false;
    });
#if DFTRACER_UTILS_TEST_PROBES
    auto* probe = set.hidden && set.through == 0
                      ? g_drain_probe.load(std::memory_order_acquire)
                      : g_pending_drain_probe.load(std::memory_order_acquire);
    if (probe != nullptr) probe();
#endif
    return record_locked(drained, floors, sync);
}

dstd::Expected<void, dstd::Error> Committer::record_locked(
    dstd::Vector<PendingEntry>& drained, dstd::Span<const ResolvedFloor> floors,
    RecordSync sync) {
    if (drained.empty()) {
        if (failed()) return dstd::Unexpected<dstd::Error>(error());
        return {};
    }
    if (failed()) return dstd::Unexpected<dstd::Error>(error());
    // An end of the file took the commit lock before this record: the file
    // takes no record, and the items go with the writer.
    if (file_state_ != FileState::Open) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(WriterErrc::Closed,
                        "store group commit record after the data file ended"));
    }
    if (auto decided = decide_generations(drained, floors); !decided) {
        // The caller read every floor before it changed anything, so a copy
        // with none is a broken invariant: nothing reaches the file.
        latch(decided.error());
        return decided;
    }

    bool durable = false;
    bool uncovered = false;
    std::uint64_t covered = 0;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        covered = synced_through_;
        for (const PendingEntry& entry : drained) {
            durable = durable || Committer::durable(entry);
            uncovered =
                uncovered || (entry.number > covered && needs_sync(entry));
        }
    }
    if (uncovered && sync == RecordSync::Around) {
        auto synced = sync_covering();
        if (!synced) return synced;
        std::lock_guard<std::mutex> lock(queue_mutex_);
        covered = synced_through_;
    }

    const std::uint64_t sequence = next_sequence_;
    for (PendingEntry& entry : drained) {
        if (entry.has_extent) {
            // Synced only when a sync that started after the data was
            // written ended, so a reader may trust it unverified.
            const std::uint8_t synced = entry.number <= covered ? 1 : 0;
            for (void* context : entry.extent.contexts) {
                auto* batch = static_cast<PendingBatch*>(context);
                if (batch == nullptr) continue;
                if (announce(announced_namespaces_, batch->namespace_id)) {
                    file_.add(std::move(batch->namespace_item));
                }
                if (announce(announced_scopes_, batch->scope_id)) {
                    file_.add(std::move(batch->scope_item));
                }
                if (batch->copy_item.local_id != 0 &&
                    announce(announced_copies_, batch->copy_item.local_id)) {
                    file_.add(std::move(batch->copy_item));
                }
            }
            for (void* context : entry.extent.contexts) {
                auto* batch = static_cast<PendingBatch*>(context);
                if (batch == nullptr) continue;
                for (EraseItem& erase : batch->erases) {
                    file_.add(std::move(erase));
                }
                for (const ExtentRef& run : batch->big_runs) {
                    ExtentRefItem big;
                    big.offset = run.offset;
                    big.length = run.length;
                    big.crc = run.crc;
                    big.sequence = sequence;
                    big.synced = synced;
                    file_.add(std::move(big));
                }
            }
            ExtentRefItem reference;
            reference.offset = entry.extent.offset;
            reference.length = entry.extent.length;
            reference.crc = entry.extent.crc;
            reference.sequence = sequence;
            reference.synced = synced;
            reference.segments = std::move(entry.extent.segments);
            file_.add(std::move(reference));
            continue;
        }

        PendingBatch& batch = *entry.batch;
        if (announce(announced_namespaces_, batch.namespace_id)) {
            file_.add(std::move(batch.namespace_item));
        }
        if (announce(announced_scopes_, batch.scope_id)) {
            file_.add(std::move(batch.scope_item));
        }
        if (batch.copy_item.local_id != 0 &&
            (announce(announced_copies_, batch.copy_item.local_id) ||
             batch.publish)) {
            file_.add(std::move(batch.copy_item));
        }
        if (entry.emit_drop) {
            DropItem item;
            item.namespace_id = batch.namespace_id;
            item.scope_id = batch.scope_id;
            item.generation = batch.copy_item.generation;
            item.begin_key = std::move(entry.begin_key);
            item.end_key = std::move(entry.end_key);
            file_.add(std::move(item));
        }
        for (EraseItem& erase : batch.erases) file_.add(std::move(erase));
    }

    dstd::Expected<void, dstd::Error> recorded;
    if (record_failure_armed().exchange(false, std::memory_order_acq_rel)) {
        recorded = dstd::Unexpected<dstd::Error>(
            io_error("store group commit record write failed"));
    } else {
        // durable_synced_ only grows, so a stale read counts more records
        // as unsynced, never fewer.
        recorded =
            file_.commit(records_.load(std::memory_order_relaxed) -
                         durable_synced_.load(std::memory_order_acquire));
    }
    if (!recorded) {
        latch(recorded.error());
        return recorded;
    }
    const std::uint64_t number = records_.load(std::memory_order_relaxed) + 1;
    if (durable && sync == RecordSync::Ticket) {
        // The ticket: sync_recorded() returns only once a sync that started
        // after this record ends. Set before the count, so a sync that
        // counts the record also sees the ticket.
        durable_recorded_.store(number, std::memory_order_release);
    }
    ++next_sequence_;
    records_.store(number, std::memory_order_release);
    if (durable && sync == RecordSync::Around) {
        auto synced = sync_covering();
        if (!synced) return synced;
    }
    return {};
}

dstd::Expected<void, dstd::Error> Committer::decide_generations(
    dstd::Vector<PendingEntry>& drained,
    dstd::Span<const ResolvedFloor> floors) {
    if (generations_.generation == nullptr) return {};
    std::size_t next = 0;
    const auto decide = [this, floors, &next](PendingBatch* batch) {
        if (batch == nullptr || !batch->floor_pending) {
            return dstd::Expected<void, dstd::Error>{};
        }
        const std::uint32_t id = batch->copy_item.local_id;
        if (id == 0 ||
            (id < announced_copies_.size() && announced_copies_[id] != 0)) {
            return dstd::Expected<void, dstd::Error>{};
        }
        auto generation =
            generations_.generation(generations_.context, *batch, floors, next);
        if (!generation) {
            return dstd::Expected<void, dstd::Error>(
                dstd::Unexpected<dstd::Error>(generation.error()));
        }
        batch->copy_item.generation = *generation;
        return dstd::Expected<void, dstd::Error>{};
    };
    for (PendingEntry& entry : drained) {
        if (entry.has_extent) {
            for (void* context : entry.extent.contexts) {
                auto decided = decide(static_cast<PendingBatch*>(context));
                if (!decided) return decided;
            }
            continue;
        }
        auto decided = decide(entry.batch);
        if (!decided) return decided;
    }
    return {};
}

void CommitterTestHook::reset() {
    sync_calls().store(0, std::memory_order_relaxed);
    record_failure_armed().store(false, std::memory_order_relaxed);
    sync_failure_armed().store(false, std::memory_order_relaxed);
}

void CommitterTestHook::fail_next_sync(bool fail) {
    sync_failure_armed().store(fail, std::memory_order_relaxed);
}

std::uint64_t CommitterTestHook::syncs() {
    return sync_calls().load(std::memory_order_relaxed);
}

void CommitterTestHook::fail_next_record(bool fail) {
    record_failure_armed().store(fail, std::memory_order_relaxed);
}

std::uint64_t CommitterTestHook::live_batches() {
    return batch_count().load(std::memory_order_relaxed);
}

std::uint64_t CommitterTestHook::entries() {
    return entry_count().load(std::memory_order_relaxed);
}

}  // namespace dftracer::utils::store::engine
