// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_TRACE_STREAMING_ITERATOR_H
#define DFTRACER_UTILS_PYTHON_TRACE_STREAMING_ITERATOR_H

#include <Python.h>
#include <dftracer/utils/arrow/batch.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/queue.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <mutex>
#include <utility>

namespace dftracer::utils::python::trace {

/// Generic streaming state for bridging C++ async producers to Python sync
/// consumers.
///
/// Producer (C++ coroutine on Runtime executor):
///   - Calls push() to enqueue items
///   - Calls complete() when done
///   - Calls fail() on error
///
/// Consumer (Python tp_iternext):
///   - Calls pull() which blocks (with GIL released) until item available
///   - Returns dstd::nullopt on completion or error
template <typename ItemT>
class StreamingState {
   public:
    explicit StreamingState(std::size_t memory_budget_bytes)
        : memory_budget_bytes_(memory_budget_bytes) {}

    /// False once the stream is cancelled or the executor shuts down.
    bool push(ItemT item, std::size_t item_bytes) {
        // Before the lock, so a worker takes no lock while it hands off.
        dftracer::utils::coro::BlockingRegion block;
        dstd::SharedPtr<std::atomic<bool>> shutdown;
        if (auto* executor = dftracer::utils::coro::Executor::current())
            shutdown = executor->shutdown_token();
        std::unique_lock<std::mutex> lock(mtx_);
        // A shutdown waits for this call and wakes no condition variable, so
        // the wait looks for one.
        while (!cv_producer_.wait_for(lock, SHUTDOWN_POLL, [this] {
            return bytes_in_queue_.load(std::memory_order_acquire) <
                       memory_budget_bytes_ ||
                   cancelled_.load(std::memory_order_acquire);
        })) {
            if (shutdown && shutdown->load(std::memory_order_acquire))
                return false;
        }
        if (cancelled_.load(std::memory_order_acquire)) {
            return false;
        }
        bytes_in_queue_.fetch_add(item_bytes, std::memory_order_acq_rel);
        queue_.push({std::move(item), item_bytes});
        lock.unlock();
        cv_consumer_.notify_one();
        return true;
    }

    void complete() {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            done_.store(true, std::memory_order_release);
        }
        cv_consumer_.notify_all();
    }

    void fail(dftracer::utils::dstd::Error ex) {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            error_.emplace(std::move(ex));
            done_.store(true, std::memory_order_release);
        }
        cv_consumer_.notify_all();
    }

    void cancel() {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            cancelled_.store(true, std::memory_order_release);
        }
        cv_producer_.notify_all();
        cv_consumer_.notify_all();
    }

    dstd::Optional<ItemT> pull() {
        dftracer::utils::coro::BlockingRegion block;
        std::unique_lock<std::mutex> lock(mtx_);
        cv_consumer_.wait(lock, [this] {
            return !queue_.empty() ||
                   cancelled_.load(std::memory_order_acquire) ||
                   done_.load(std::memory_order_acquire);
        });

        if (cancelled_.load(std::memory_order_acquire) && queue_.empty()) {
            return dstd::nullopt;
        }

        if (queue_.empty()) {
            return dstd::nullopt;
        }

        auto [item, size] = std::move(queue_.front());
        queue_.pop();
        bytes_in_queue_.fetch_sub(size, std::memory_order_acq_rel);
        lock.unlock();
        cv_producer_.notify_one();
        return std::move(item);
    }

    dftracer::utils::dstd::Optional<dftracer::utils::dstd::Error> error()
        const {
        std::lock_guard<std::mutex> lock(mtx_);
        return error_;
    }

    bool cancelled() const {
        return cancelled_.load(std::memory_order_acquire);
    }

    /// Set by @ref cancel, for the cancel_source of the producer's task. It
    /// lives as long as this state.
    const std::atomic<bool>* cancel_flag() const { return &cancelled_; }

    bool done() const { return done_.load(std::memory_order_acquire); }

   private:
    static constexpr std::chrono::milliseconds SHUTDOWN_POLL{100};

    struct QueueEntry {
        ItemT item;
        std::size_t size;
    };
    dstd::Queue<QueueEntry> queue_;
    mutable std::mutex mtx_;
    std::condition_variable cv_producer_;
    std::condition_variable cv_consumer_;
    dftracer::utils::dstd::Optional<dftracer::utils::dstd::Error> error_;
    std::atomic<bool> cancelled_{false};
    std::atomic<bool> done_{false};
    std::size_t memory_budget_bytes_;
    std::atomic<std::size_t> bytes_in_queue_{0};
};

using dftracer::utils::arrow::Batch;

/// Internal C++ state for ArrowStreamingIterator.
/// Stored as a pointer to avoid C++ object layout issues with Python.
struct ArrowStreamingIteratorState : dstd::HeapObject {
    dstd::SharedPtr<void> state;
    dstd::Function<dstd::Optional<Batch>()> pull_next;
    // When set, the iterator yields native DataFrame chunks instead of Arrow
    // batches (pull_next is then unused). Keeps Arrow off the streaming path.
    dstd::Function<dstd::Optional<dftracer::utils::dataframe::DataFrame>()>
        pull_df;
    dstd::Function<dstd::Optional<dstd::Error>()> get_error;
    dstd::Function<void()> cancel;
};

/// Type-erased Arrow streaming iterator for Python.
///
/// This allows different producer types (AggregationBatch, Batch,
/// etc.) to share the same Python iterator mechanics.
struct ArrowStreamingIteratorObject {
    PyObject_HEAD

        /// Pointer to C++ state (owned, allocated with new).
        ArrowStreamingIteratorState* cpp_state;
};

extern PyTypeObject ArrowStreamingIteratorType;

/// Initialize the ArrowStreamingIteratorType.
int init_arrow_streaming_iterator(PyObject* m);

}  // namespace dftracer::utils::python::trace

#endif  // DFTRACER_UTILS_PYTHON_TRACE_STREAMING_ITERATOR_H
