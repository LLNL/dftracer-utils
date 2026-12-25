// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_BATCH_TXN_H
#define DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_BATCH_TXN_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/c_api.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <utility>

namespace dftracer::utils::plugins::host {

struct AggAccum;
class BatchTxn;

/// What a store handle of the plugin points at: the directory of the store it
/// belongs to and the handle inside it. Namespace ids are sequential per
/// writer, so an id alone would reach another store's namespace id.
struct Owned : dstd::HeapObject {
    Owned(dstd::PathView owner, void* handle)
        : store(owner.str()), inner(handle) {}

    /// Takes the handle inside; null when another call took it before.
    void* take() { return inner.exchange(nullptr, std::memory_order_acq_rel); }

    dstd::Path store;
    std::atomic<void*> inner;
    /// The plugin's name for the namespace of a namespace or batch handle.
    dstd::String ns;
    /// Of a batch handle: the transaction of the fold that made it.
    dstd::SharedPtr<BatchTxn> txn;
};

/// A store batch the plugin committed, and the name the plugin gave its
/// namespace.
class StagedStoreBatch {
   public:
    StagedStoreBatch(::dftu_store_batch_t* batch, dstd::String ns)
        : ns_(std::move(ns)), batch_(batch) {}
    ~StagedStoreBatch() { ::dftu_store_batch_free(batch_); }
    StagedStoreBatch(StagedStoreBatch&& other) noexcept
        : ns_(std::move(other.ns_)), batch_(other.release()) {}
    StagedStoreBatch& operator=(StagedStoreBatch&& other) noexcept {
        std::swap(ns_, other.ns_);
        std::swap(batch_, other.batch_);
        return *this;
    }
    StagedStoreBatch(const StagedStoreBatch&) = delete;
    StagedStoreBatch& operator=(const StagedStoreBatch&) = delete;

    const dstd::String& ns() const { return ns_; }
    /// Hands the batch to a call that consumes it.
    ::dftu_store_batch_t* release() { return std::exchange(batch_, nullptr); }

   private:
    dstd::String ns_;
    ::dftu_store_batch_t* batch_;
};

/// The host side effects of one batch, held back until all of them can happen.
/// Only store batches may be staged from another thread than the fold's own.
class BatchTxn {
   public:
    BatchTxn() = default;
    BatchTxn(const BatchTxn&) = delete;
    BatchTxn& operator=(const BatchTxn&) = delete;

    /// `takes_store` is false for a call outside a batch, where a store
    /// commit of another thread must not join it.
    void open(bool takes_store = true);
    /// Ends the batch and drops whatever it still holds. The port bytes stay
    /// until the next open(), so a pointer from consume() outlives the
    /// callback as one into the bus does.
    void close();
    /// True between open() and close(), for the fold's own thread.
    bool is_open() const { return open_; }

    /// Fails the batch, even when the plugin ignores the error of its call.
    /// The first error stays.
    void fail(const dstd::Error& error);
    dstd::Optional<dstd::Error> error() const;

    /// Takes `batches`, or gives false outside a batch.
    bool stage(dstd::Vector<StagedStoreBatch>& batches);
    /// Keeps the used `handle`, whose transaction this is, until the batch
    /// ends, so a call that names it again reads a handle and not freed
    /// memory. Outside a batch it is freed here.
    void retire(dstd::UniquePtr<Owned> handle);
    /// Ends the staging of store batches and gives them, or the error that
    /// failed the batch.
    dstd::Result<dstd::Vector<StagedStoreBatch>> take_store_batches();

    void touch(AggAccum& acc);
    const dstd::Vector<AggAccum*>& touched() const { return touched_; }

    void publish(std::uint64_t key, const void* data, std::uint32_t len);
    /// What this batch published last at `key`; null when it did not.
    const void* consume(std::uint64_t key, std::uint32_t* out_size) const;
    std::size_t port_bytes() const { return port_bytes_.size(); }
    /// What publish() of `len` bytes allocates.
    std::size_t publish_room(std::size_t len) const;
    /// The most that a bus allocates for the entries of every publish of the
    /// batch, beside their bytes.
    std::size_t port_entry_bytes() const;
    /// Calls `fn(key, data, len)` on each publish, in order.
    template <class Fn>
    void each_publish(Fn&& fn) const {
        for (const Publish& p : publishes_)
            fn(p.key, port_bytes_.data() + p.offset, p.len);
    }

   private:
    struct Publish {
        std::uint64_t key;
        std::size_t offset;
        std::uint32_t len;
    };

    bool open_ = false;
    mutable std::mutex mutex_;
    /// Under the lock, as are the error and the store batches, because a task
    /// that the callback waits for may commit on another thread.
    bool takes_store_ = false;
    dstd::Optional<dstd::Error> error_;
    dstd::Vector<StagedStoreBatch> store_;
    dstd::Vector<dstd::UniquePtr<Owned>> retired_;
    dstd::Vector<AggAccum*> touched_;
    dstd::Vector<Publish> publishes_;
    dstd::Vector<std::byte> port_bytes_;
};

/// Opens the batch of a step and drops what it staged at the end.
/// commit_batch() applies it before.
class BatchTxnScope {
   public:
    explicit BatchTxnScope(BatchTxn& txn);
    ~BatchTxnScope();
    BatchTxnScope(const BatchTxnScope&) = delete;
    BatchTxnScope& operator=(const BatchTxnScope&) = delete;

    /// The batch that this thread steps, for a call that names no fold and no
    /// handle; null outside a step.
    static BatchTxn* current() noexcept;

   private:
    BatchTxn& txn_;
    BatchTxn* outer_;
};

}  // namespace dftracer::utils::plugins::host

#endif  // DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_BATCH_TXN_H
