// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_CORO_DETAIL_PARKED_H
#define DFTRACER_UTILS_CORO_DETAIL_PARKED_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>

namespace dftracer::utils::coro {
class Executor;
}  // namespace dftracer::utils::coro

namespace dftracer::utils::coro::detail {

/// Wakes one parked waiter with a cancelled status. Called with a registry
/// shard lock held, possibly concurrently with the awaitable's own wake path,
/// so it must wake the waiter exactly once, and not call park()/unpark(). It
/// must only try-lock the awaitable's lock, unless no holder of that lock ever
/// calls park()/unpark(). Returns true to be called again soon: the lock is
/// busy, or the waiter has registered and not published its wait yet. False
/// once the waiter wakes, by this or by another party, or ignores cancels.
using ParkCancelFn = bool (*)(void* waiter) noexcept;

/// The task that is suspending now, so a registry can tell later that it was
/// cancelled. Valid while its node is registered.
struct ParkOwnerOps {
    bool (*cancel_requested)(const void*) noexcept;
    /// Ends the suspended task as cancelled, so the frame never resumes, and
    /// returns true; returns false for a task that must resume, such as one
    /// that holds a scope. Null for an owner that cannot be stopped.
    bool (*stop)(const void*) noexcept;
    /// True for a task that must resume at a cancelled wait, such as one that
    /// holds a scope.
    bool (*refuses_stop)(const void*) noexcept;
    /// Ends the suspended task with the error, so the frame never resumes, and
    /// returns true after it moved the error out. Returns false, and leaves
    /// the error, for a task that must resume. Null for an owner that cannot
    /// end with an error.
    bool (*fail)(const void*, dstd::Error&) noexcept {nullptr};
};

struct ParkOwner {
    const void* promise{nullptr};
    const ParkOwnerOps* ops{nullptr};
};

static_assert(sizeof(ParkOwner) == 2 * sizeof(void*),
              "ParkOwner is copied on every suspend");

template <typename Promise>
bool promise_cancel_requested(const void* promise) noexcept {
    return static_cast<const Promise*>(promise)->cancel_requested();
}

template <typename Promise>
bool promise_refuses_stop(const void* promise) noexcept {
    return static_cast<const Promise*>(promise)->refuses_stop();
}

template <typename Promise>
bool promise_stop(const void* promise) noexcept {
    auto* p = const_cast<Promise*>(static_cast<const Promise*>(promise));
    if (p->refuses_stop()) return false;
    p->finish_cancelled();
    return true;
}

template <typename Promise>
bool promise_fail(const void* promise, dstd::Error& error) noexcept {
    auto* p = const_cast<Promise*>(static_cast<const Promise*>(promise));
    return p->propagate_error(std::move(error));
}

template <typename Promise>
constexpr auto promise_fail_op() noexcept {
    if constexpr (requires(Promise& p, dstd::Error& e) {
                      p.propagate_error(std::move(e));
                  }) {
        return &promise_fail<Promise>;
    } else {
        return nullptr;
    }
}

template <typename Promise>
inline constexpr ParkOwnerOps STOPPABLE_OWNER_OPS{
    &promise_cancel_requested<Promise>, &promise_stop<Promise>,
    &promise_refuses_stop<Promise>, promise_fail_op<Promise>()};

template <typename Promise>
inline constexpr ParkOwnerOps CANCEL_ONLY_OWNER_OPS{
    &promise_cancel_requested<Promise>, nullptr, nullptr};

/// The owner of the suspend running on this thread. In a source file, so every
/// library sees one thread local.
ParkOwner current_park_owner() noexcept;

/// Notes that a waiter parked after its task was cancelled.
void note_park_after_cancel() noexcept;

/// Names the owner of a suspend. An empty owner keeps a waiter out of the
/// cancel sweep, for a wait that ignores cancels. A cancel can come after the
/// wait checked for it and before the park, and no sweep then sees the waiter.
/// So the end of this scope sweeps again. It reads only thread locals, since
/// the frame can run by then.
class ParkOwnerScope {
   public:
    explicit ParkOwnerScope(ParkOwner owner) noexcept;
    ~ParkOwnerScope();
    ParkOwnerScope(const ParkOwnerScope&) = delete;
    ParkOwnerScope& operator=(const ParkOwnerScope&) = delete;

   private:
    ParkOwner saved_;
};

template <typename Handle>
ParkOwner park_owner_of(Handle h) noexcept {
    using Promise = std::remove_reference_t<decltype(h.promise())>;
    if constexpr (requires {
                      h.promise().finish_cancelled();
                      h.promise().refuses_stop();
                  }) {
        return {&h.promise(), &STOPPABLE_OWNER_OPS<Promise>};
    } else if constexpr (requires { h.promise().cancel_requested(); }) {
        return {&h.promise(), &CANCEL_ONLY_OWNER_OPS<Promise>};
    } else {
        return {};
    }
}

struct ParkNode;

/// Called from a cancel callback, with the waiter already out of its
/// awaitable's queue: posts a job to `executor` that removes `node` and ends
/// the owner task as cancelled, so the waiter never resumes. Returns false,
/// and posts nothing, when the owner cannot be stopped; the caller then
/// resumes the waiter.
bool stop_parked(Executor* executor, ParkNode* node) noexcept;

/// Ends the task `owner` names as cancelled, through a job on `executor` (in
/// place when it is null), and removes `node` first when it is not null.
/// Returns false, and does nothing, when the owner cannot stop. For a finished
/// wait that completes with a stop, where no cancel callback runs. Touches
/// nothing of the waiter after it returns true, since its frame can be gone.
bool stop_task(Executor* executor, ParkNode* node, ParkOwner owner) noexcept;

/// Ends the task `owner` names with `error`, through a job on `executor` (in
/// place when it is null), and removes `node` first when it is not null.
/// Returns false, does nothing and keeps `error` when the owner cannot end
/// with an error. Touches nothing of the waiter after it returns true, since
/// its frame can be gone.
bool fail_task(Executor* executor, ParkNode* node, ParkOwner owner,
               dstd::Error&& error) noexcept;

/// Continues the waiter `handle` of a wait that ended with an error: ends its
/// task through @ref fail_task, or resumes it when the task cannot end, and
/// the wait then ends the process.
void fail_or_continue(Executor* executor, ParkOwner owner,
                      std::coroutine_handle<> handle,
                      dstd::Error&& error) noexcept;

/// Continues the waiter `handle` of a wait that ended with a stop: ends its
/// task through @ref stop_task, or resumes it when the task cannot stop, and
/// the wait then ends the process.
void stop_or_continue(Executor* executor, ParkOwner owner,
                      std::coroutine_handle<> handle) noexcept;

/// For a cancel callback, after the waiter left its awaitable's queue: ends
/// the owner task through @ref stop_parked and clears `park`, which the stop
/// releases. When the owner cannot stop, keeps `park` and resumes `handle`, and
/// the wait then sees the cancel. Touches nothing of the waiter after a stop is
/// posted, since its frame can be gone by then.
void stop_or_resume(Executor* executor, ParkNode*& park,
                    std::coroutine_handle<> handle) noexcept;

/// Posts a job to `executor` that calls its wake_cancelled() again.
void sweep_later(Executor* executor) noexcept;

/// Ends the process: a wait was cancelled in a frame that cannot stop, such
/// as one that is not a task. `what` names the wait.
[[noreturn]] void cancelled_unstoppable(dstd::StringView what) noexcept;

/// The registry entry of a coroutine suspended on an awaitable that only
/// another party can finish. Shutdown wakes the waiter with a cancelled status
/// through it.
struct ParkNode : dstd::HeapObject {
    ParkNode(ParkCancelFn c, void* w) noexcept
        : cancel(c),
          waiter(w),
          cancelled(false),
          prev_(nullptr),
          next_(nullptr) {}

    ParkCancelFn cancel;
    void* waiter;
    ParkOwner owner;
    /// Free for the awaitable to use. Set by its cancel callback.
    bool cancelled;

   private:
    friend class ParkRegistry;
    ParkNode* prev_;
    ParkNode* next_;
};

/// Cancel callback for a waiter that has a `cancel_parked()` member.
template <typename Waiter>
bool cancel_parked_thunk(void* self) noexcept {
    return static_cast<Waiter*>(self)->cancel_parked();
}

/// A first-in first-out list threaded through the `Next` member of its nodes.
/// The caller holds the lock that guards `head` and `tail`.
template <auto Next, typename Node>
void fifo_push(Node*& head, Node*& tail, Node* node) noexcept {
    node->*Next = nullptr;
    if (tail) {
        tail->*Next = node;
    } else {
        head = node;
    }
    tail = node;
}

/// Unlinks `node`. False when it is not in the list.
template <auto Next, typename Node>
bool fifo_remove(Node*& head, Node*& tail, Node* node) noexcept {
    Node* prev = nullptr;
    for (Node* curr = head; curr; prev = curr, curr = curr->*Next) {
        if (curr != node) continue;
        if (prev) {
            prev->*Next = curr->*Next;
        } else {
            head = curr->*Next;
        }
        if (tail == curr) tail = prev;
        node->*Next = nullptr;
        return true;
    }
    return false;
}

/// Unlinks and returns the first node, or null.
template <auto Next, typename Node>
Node* fifo_pop(Node*& head, Node*& tail) noexcept {
    Node* node = head;
    if (!node) return nullptr;
    head = node->*Next;
    if (!head) tail = nullptr;
    node->*Next = nullptr;
    return node;
}

/// For the await_resume of a wait that parked: leaves the registry, and ends
/// the process when the wait was cancelled in a frame that cannot stop.
template <typename Exec>
void end_parked_wait(Exec* executor, ParkNode*& park, dstd::StringView what) {
    if (park) [[unlikely]] {
        const bool cancelled = park->cancelled;
        executor->unpark(park);
        park = nullptr;
        if (cancelled) cancelled_unstoppable(what);
    }
}

/// The waiters of one executor. Thread-safe.
class ParkRegistry {
   public:
    ParkRegistry() = default;
    ParkRegistry(const ParkRegistry&) = delete;
    ParkRegistry& operator=(const ParkRegistry&) = delete;

    /// Registers `waiter`. Returns null, and the waiter stays unregistered,
    /// when there is no memory for the entry.
    ParkNode* park(void* waiter, ParkCancelFn cancel) noexcept {
        auto* n = new (std::nothrow) ParkNode(cancel, waiter);
        if (n == nullptr) return nullptr;
        Shard& s = shard_of(*n);
        std::lock_guard<std::mutex> lock(s.mutex);
        n->next_ = s.head;
        if (s.head) s.head->prev_ = n;
        s.head = n;
        s.size.store(s.size.load(std::memory_order_relaxed) + 1,
                     std::memory_order_release);
        n->owner = current_park_owner();
        // Pairs with the fence in cancel_requested_waiters(): that sweep sees
        // this waiter, or the check below sees the cancel.
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (n->owner.promise &&
            n->owner.ops->cancel_requested(n->owner.promise)) {
            note_park_after_cancel();
        }
        return n;
    }

    /// Removes and frees `n`. Blocks while cancel_all() runs over the same
    /// shard. Null is ignored.
    void unpark(ParkNode* n) noexcept {
        if (n == nullptr) return;
        Shard& s = shard_of(*n);
        {
            std::lock_guard<std::mutex> lock(s.mutex);
            if (n->prev_) {
                n->prev_->next_ = n->next_;
            } else {
                s.head = n->next_;
            }
            if (n->next_) n->next_->prev_ = n->prev_;
            s.size.store(s.size.load(std::memory_order_relaxed) - 1,
                         std::memory_order_release);
        }
        delete n;
    }

    /// Wakes every registered waiter. A waiter leaves the registry when its
    /// frame resumes.
    void cancel_all() noexcept {
        for (Shard& s : shards_) {
            if (s.size.load(std::memory_order_acquire) == 0) continue;
            std::lock_guard<std::mutex> lock(s.mutex);
            for (ParkNode* n = s.head; n; n = n->next_) {
                n->cancel(n->waiter);
            }
        }
    }

    /// Wakes the waiters of cancelled tasks. True when a callback asks for
    /// another call: the caller then posts @ref sweep_later and does not wait,
    /// since its own thread can be the one that keeps the waiter busy.
    [[nodiscard]] bool cancel_requested_waiters() noexcept {
        // Pairs with the fence in park().
        std::atomic_thread_fence(std::memory_order_seq_cst);
        bool again = false;
        for (Shard& s : shards_) {
            if (s.size.load(std::memory_order_acquire) == 0) continue;
            std::lock_guard<std::mutex> lock(s.mutex);
            for (ParkNode* n = s.head; n; n = n->next_) {
                if (n->owner.promise == nullptr ||
                    !n->owner.ops->cancel_requested(n->owner.promise)) {
                    continue;
                }
                again |= n->cancel(n->waiter);
            }
        }
        return again;
    }

    /// Waiters registered now. Takes no lock.
    std::size_t size() const noexcept {
        std::size_t n = 0;
        for (const Shard& s : shards_) {
            n += s.size.load(std::memory_order_acquire);
        }
        return n;
    }

   private:
    static constexpr std::size_t SHARDS = 16;

    struct alignas(64) Shard {
        std::mutex mutex;
        ParkNode* head = nullptr;
        std::atomic<std::size_t> size{0};
    };

    Shard& shard_of(const ParkNode& n) noexcept {
        const auto a = reinterpret_cast<std::uintptr_t>(&n);
        return shards_[(a >> 6) % SHARDS];
    }

    Shard shards_[SHARDS];
};

}  // namespace dftracer::utils::coro::detail

#endif  // DFTRACER_UTILS_CORO_DETAIL_PARKED_H
