// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/timer.h>
#include <dftracer/utils/coro/hooks.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <mutex>

namespace dftracer::utils::coro {

namespace detail {
constinit std::atomic<const CoroutineHooks*> g_coroutine_hooks{nullptr};
}  // namespace detail

void set_coroutine_hooks(const CoroutineHooks* hooks) noexcept {
    detail::g_coroutine_hooks.store(hooks, std::memory_order_release);
}

namespace {

constinit thread_local int t_worker_index = -1;

// A ring that counts in events. Those in [consumed, published) belong to the
// reader, and only the owning worker touches the two plain counters.
struct WorkerLog {
    dstd::Vector<CoroutineEvent> events;
    std::uint64_t written = 0;
    std::uint64_t known_consumed = 0;
    std::atomic<std::uint64_t> published{0};
    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> dropped{0};
};

struct ThreadBinding {
    const void* log = nullptr;
    std::uint64_t run = 0;
    WorkerLog* worker = nullptr;
};

constinit thread_local ThreadBinding t_binding{};
constinit std::atomic<std::uint64_t> g_next_run{1};

CoroutineEvent make_event(const void* coroutine, CoroutineEventKind kind,
                          CoroutineOrigin origin) noexcept {
    return CoroutineEvent{static_cast<std::int64_t>(dstd::steady_now_ns()),
                          coroutine, t_worker_index, kind, origin};
}

}  // namespace

int current_worker_index() noexcept { return t_worker_index; }

void set_current_worker_index(int index) noexcept { t_worker_index = index; }

struct CoroutineEventLog::Impl {
    CoroutineEventLogOptions options;
    CoroutineHooks hooks;
    std::uint64_t run = 0;

    std::mutex mutex;  // workers, and the writes of threads that are no worker
    dstd::Vector<dstd::UniquePtr<WorkerLog>> workers;
    dstd::Vector<CoroutineEvent> foreign;
    std::atomic<std::uint64_t> foreign_dropped{0};

    std::mutex drain_mutex;

    template <CoroutineEventKind Kind, CoroutineOrigin Origin>
    static void record(void* user, const void* coroutine) {
        static_cast<Impl*>(user)->write(make_event(coroutine, Kind, Origin));
    }

    WorkerLog& bind() {
        auto owned = dstd::make_unique<WorkerLog>();
        owned->events.resize(options.chunk_events * options.chunks_per_worker);
        WorkerLog* worker = owned.get();
        std::lock_guard<std::mutex> lock(mutex);
        workers.push_back(std::move(owned));
        t_binding = {this, run, worker};
        return *worker;
    }

    void write(const CoroutineEvent& event) {
        if (event.worker < 0) {
            std::lock_guard<std::mutex> lock(mutex);
            if (foreign.size() < options.chunk_events) {
                foreign.push_back(event);
            } else {
                foreign_dropped.fetch_add(1, std::memory_order_relaxed);
            }
            return;
        }
        WorkerLog& log = t_binding.log == this && t_binding.run == run
                             ? *t_binding.worker
                             : bind();
        const std::size_t room = log.events.size();
        if (log.written - log.known_consumed >= room) {
            log.known_consumed = log.consumed.load(std::memory_order_acquire);
            if (log.written - log.known_consumed >= room) {
                log.dropped.store(
                    log.dropped.load(std::memory_order_relaxed) + 1,
                    std::memory_order_relaxed);
                return;
            }
        }
        log.events[log.written % room] = event;
        ++log.written;
        if (log.written - log.published.load(std::memory_order_relaxed) >=
            options.chunk_events) {
            log.published.store(log.written, std::memory_order_release);
        }
    }

    // An idle worker holds back nothing.
    void flush() {
        if (t_binding.log != this || t_binding.run != run) return;
        WorkerLog& log = *t_binding.worker;
        log.published.store(log.written, std::memory_order_release);
    }
};

CoroutineEventLog::CoroutineEventLog(CoroutineEventLogOptions options)
    : impl_(dstd::make_unique<Impl>()) {
    impl_->options = options;
    impl_->options.chunk_events =
        std::max<std::size_t>(options.chunk_events, 1);
    impl_->options.chunks_per_worker =
        std::max<std::size_t>(options.chunks_per_worker, 1);
    CoroutineHooks& hooks = impl_->hooks;
    hooks.user = impl_.get();
    hooks.enqueue = [](void* user, const void* coroutine,
                       CoroutineOrigin origin) {
        static_cast<Impl*>(user)->write(
            make_event(coroutine, CoroutineEventKind::Enqueue, origin));
    };
    hooks.resume =
        &Impl::record<CoroutineEventKind::Resume, CoroutineOrigin::Spawn>;
    hooks.suspend =
        &Impl::record<CoroutineEventKind::Suspend, CoroutineOrigin::Spawn>;
    hooks.finish =
        &Impl::record<CoroutineEventKind::Finish, CoroutineOrigin::Spawn>;
    hooks.await_begin =
        &Impl::record<CoroutineEventKind::AwaitBegin, CoroutineOrigin::Await>;
    hooks.await_end =
        &Impl::record<CoroutineEventKind::AwaitEnd, CoroutineOrigin::Await>;
    hooks.idle = [](void* user) { static_cast<Impl*>(user)->flush(); };
}

CoroutineEventLog::~CoroutineEventLog() { stop(); }

void CoroutineEventLog::start() noexcept {
    impl_->run = g_next_run.fetch_add(1, std::memory_order_relaxed);
    set_coroutine_hooks(&impl_->hooks);
}

void CoroutineEventLog::stop() noexcept {
    if (coroutine_hooks() == &impl_->hooks) set_coroutine_hooks(nullptr);
}

std::size_t CoroutineEventLog::drain(
    dstd::FunctionRef<void(const CoroutineEvent&)> fn) {
    std::lock_guard<std::mutex> drain_lock(impl_->drain_mutex);
    std::size_t total = 0;
    dstd::Vector<WorkerLog*> workers;
    dstd::Vector<CoroutineEvent> foreign;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        workers.reserve(impl_->workers.size());
        for (const auto& worker : impl_->workers) {
            workers.push_back(worker.get());
        }
        foreign.swap(impl_->foreign);
    }
    for (const CoroutineEvent& event : foreign) {
        fn(event);
        ++total;
    }
    for (WorkerLog* log : workers) {
        const std::uint64_t published =
            log->published.load(std::memory_order_acquire);
        std::uint64_t consumed = log->consumed.load(std::memory_order_relaxed);
        total += published - consumed;
        while (consumed < published) {
            // Free the room in steps, so a slow reader costs fewer events.
            const std::size_t slot = consumed % log->events.size();
            const std::size_t count = std::min<std::size_t>(
                {impl_->options.chunk_events, log->events.size() - slot,
                 published - consumed});
            const CoroutineEvent* first = log->events.data() + slot;
            for (std::size_t i = 0; i < count; ++i) fn(first[i]);
            consumed += count;
            log->consumed.store(consumed, std::memory_order_release);
        }
    }
    return total;
}

std::uint64_t CoroutineEventLog::dropped() const noexcept {
    std::uint64_t total =
        impl_->foreign_dropped.load(std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock(impl_->mutex);
    for (const auto& worker : impl_->workers) {
        total += worker->dropped.load(std::memory_order_relaxed);
    }
    return total;
}

}  // namespace dftracer::utils::coro
