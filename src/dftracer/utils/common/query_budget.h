// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_QUERY_BUDGET_H
#define DFTRACER_UTILS_COMMON_QUERY_BUDGET_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/pool.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace dftracer::utils::common {

class Grant;
class QueryBudget;

/// The least a budget gives each thread: below threads times this, open()
/// refuses with a typed error instead of running with fewer threads.
inline constexpr std::uint64_t QUERY_MIN_WORKER_BYTES = std::uint64_t{64} << 10;
/// Most scratch slots one grant holds, so one word tracks the free ones.
inline constexpr std::uint32_t MAX_SCRATCH_SLOTS = 64;
/// A budget takes its room from the pool tree in steps of this size.
inline constexpr std::uint64_t QUERY_ROOM_STEP = std::uint64_t{64} << 20;
/// A worker takes bytes from its grant in steps of this size and keeps the
/// unused part for its next growths.
inline constexpr std::uint64_t WORKER_STEP = std::uint64_t{64} << 10;

/// Why a growth was refused.
enum class Refusal : std::uint8_t {
    /// Past the worker's part or the operator's fair share.
    Share,
    /// Past the budget's limit.
    QueryLimit,
    /// The hard cap refused the budget's room or the allocation.
    ProcessCap,
    /// The pool tree refused the budget's room: the process budget or a pool
    /// limit above the budget.
    PoolFailure,
    /// The budget was cancelled.
    Cancelled,
};

/// What a row update did: the rows it finished, and whether a memory refusal
/// stopped it at the committed row (the op then returns Blocked). An error is
/// an error, never a refusal.
struct Progress {
    std::int64_t rows_done = 0;
    bool refused = false;
};

/**
 * @brief Bytes a grant admitted for state, given back on destruction.
 *
 * Each byte is charged once, to the grant and to its budget, and the budget's
 * room in the pool tree covers it. The allocator cap meets the blocks when
 * they are backed, not the charge. Move it with the state it pays for, or
 * keep() it so the worker or the grant holds the bytes until shrink() or the
 * grant's end. Zero bytes charge nothing. The grant must outlive it. Not
 * thread safe; release it on a thread that may call its worker.
 */
class Charge {
   public:
    Charge() noexcept = default;
    Charge(Charge&& other) noexcept;
    Charge& operator=(Charge&& other) noexcept;
    Charge(const Charge&) = delete;
    Charge& operator=(const Charge&) = delete;
    ~Charge();

    std::uint64_t bytes() const noexcept { return bytes_; }

    /// Allocate bytes() aligned to @p align in the grant's pool. A refusal
    /// of the allocator gives the charge back and is Refusal::ProcessCap.
    /// The caller frees the block before the charge ends.
    dstd::Expected<void*, Refusal> allocate(std::size_t align) noexcept;
    /// Hand the bytes to the worker or the grant, which hold them until
    /// shrink() or the grant's end. The charge is empty afterwards.
    void keep() noexcept;
    /// Give the bytes back now. The charge is empty afterwards.
    void release() noexcept;

   private:
    friend class Grant;
    Grant* grant_ = nullptr;
    // The worker the bytes belong to; NO_WORKER for shared state.
    std::uint32_t worker_ = 0;
    std::uint64_t bytes_ = 0;
};

/// A slot set of a grant's upfront spill scratch, returned on destruction.
class ScratchLease {
   public:
    ScratchLease() noexcept = default;
    ScratchLease(ScratchLease&& other) noexcept;
    ScratchLease& operator=(ScratchLease&& other) noexcept;
    ScratchLease(const ScratchLease&) = delete;
    ScratchLease& operator=(const ScratchLease&) = delete;
    ~ScratchLease();

    explicit operator bool() const noexcept { return grant_ != nullptr; }
    std::uint32_t slots() const noexcept;
    /// The i-th slot of the lease, i < slots().
    dstd::Span<std::uint8_t> slot(std::uint32_t i) const noexcept;

   private:
    friend class Grant;
    void release() noexcept;

    Grant* grant_ = nullptr;
    std::uint64_t mask_ = 0;
};

/// The size of each spill scratch slot and how many a grant reserves. Their
/// product must fit in std::size_t.
struct ScratchSpec {
    std::uint64_t slot_bytes = 0;
    std::uint32_t slots = 0;
};

class Spillable;

/**
 * @brief One operator's share of a query budget, the one admission point for
 * its state.
 *
 * Spillable when made with an owner: its fair share is the budget's limit
 * less the unspillable bytes and every grant's scratch, split over the
 * spillable operators that are active, and each active worker gets an equal
 * part of it. A worker is active from its first growth until its held bytes
 * drop to zero. An operator is active while a worker is or while it holds
 * shared state. Growth never waits for memory: it checks the share and the
 * budget limit, and refuses with a Refusal. The first growth of an operator
 * can wait while another caller of the same grant counts or uncounts the
 * operator, for one atomic add. The grant owns one pool, named for the
 * operator, which its blocks are charged to for attribution only. The budget
 * must outlive the grant, and the grant every Charge and ScratchLease taken
 * from it. Every member is thread safe; one worker's calls, and the release
 * of its charges, come from one thread at a time.
 */
class Grant {
   public:
    class Worker {
       public:
        /// Charge @p bytes of this worker's state; checks the worker's part,
        /// the operator's share and the budget limit. Takes from the worker's
        /// step cache first, so most growths touch no shared counter.
        dstd::Expected<Charge, Refusal> try_grow(std::uint64_t bytes);
        /// The worker freed @p bytes of kept state.
        void shrink(std::uint64_t bytes) noexcept;
        /// Give the step cache back to the grant.
        void flush() noexcept;
        /// The worker holds more than its part of the share.
        bool must_spill() const noexcept;
        /// Bytes of the worker's state: its charges and kept bytes. Read on
        /// the thread that makes the worker's calls.
        std::uint64_t held() const noexcept { return held_; }
        /// Bytes the worker took from the grant and has not charged yet.
        std::uint64_t cached() const noexcept { return cache_; }

       private:
        friend class Grant;
        friend class Charge;
        void give_back(std::uint64_t bytes) noexcept;

        std::uint64_t held_ = 0;
        std::uint64_t cache_ = 0;
        Grant* grant_ = nullptr;
        std::uint32_t index_ = 0;
        bool registered_ = false;
    };

   private:
    struct Key {
        explicit Key() = default;
    };

   public:
    /// Made by QueryBudget::grant().
    Grant(Key key, QueryBudget& budget, memory::PoolHandle pool,
          Spillable* owner, ScratchSpec scratch, std::uint32_t threads);
    Grant(const Grant&) = delete;
    Grant& operator=(const Grant&) = delete;
    ~Grant();

    /// Worker @p w, below the budget's thread count.
    Worker& worker(std::uint32_t w) noexcept;
    /// Charge @p bytes of shared operator state.
    dstd::Expected<Charge, Refusal> try_grow_shared(std::uint64_t bytes);
    /// Kept shared state of @p bytes was freed.
    void shrink_shared(std::uint64_t bytes) noexcept;
    /// Bytes the grant admitted: charges, kept state and worker caches.
    std::uint64_t held() const noexcept {
        return held_.load(std::memory_order_relaxed);
    }
    std::uint64_t fair_share() const noexcept;
    std::uint32_t active_workers() const noexcept {
        return active_workers_.load(std::memory_order_relaxed);
    }
    Spillable* owner() const noexcept { return owner_; }
    /// The pool the grant's blocks are charged to, for attribution only.
    memory::Pool& pool() const noexcept { return *pool_; }

    /// Take @p slots scratch slots at once, or none: an empty Optional when
    /// that many are not free now. Never blocks and never charges anew.
    dstd::Optional<ScratchLease> lease_scratch(std::uint32_t slots = 1);
    std::uint32_t scratch_slots() const noexcept { return scratch_.slots; }

   private:
    friend class QueryBudget;
    friend class Charge;
    friend class ScratchLease;
    static constexpr std::uint32_t NO_WORKER = ~std::uint32_t{0};

    dstd::Result<void> reserve_scratch();
    dstd::Expected<void, Refusal> admit(Worker* w, std::uint64_t bytes);
    std::uint64_t draw_for(std::uint64_t need) const noexcept;
    void release_held(std::uint64_t bytes, bool shared) noexcept;
    void add_user() noexcept;
    void drop_user() noexcept;
    void return_slots(std::uint64_t mask) noexcept;

    QueryBudget* budget_;
    memory::PoolHandle pool_;
    Spillable* owner_;
    ScratchSpec scratch_;
    // slot_bytes times slots, checked when the grant is made.
    std::uint64_t scratch_bytes_ = 0;
    dstd::UniquePtr<Worker[]> workers_;
    std::atomic<std::uint64_t> held_{0};
    std::atomic<std::uint64_t> shared_held_{0};
    std::atomic<std::uint64_t> free_slots_{0};
    std::uint8_t* scratch_buf_ = nullptr;
    std::atomic<std::uint32_t> active_workers_{0};
    // Active workers, plus one while an operator's shared state is held.
    std::atomic<std::uint32_t> users_{0};
};

/**
 * @brief One memory budget per query execution.
 *
 * Made at the outer entry point and passed through nested() to every nested
 * plan, join side and subplan. Holds the limit, the total of every grant's
 * held bytes and scratch, and the count of active spillable operators. A zero
 * limit is no limit. Its room in the pool tree, counted in the process
 * budget, grows in QUERY_ROOM_STEP steps to cover the total, or by the exact
 * need when the pool tree or the cap has no room for a step, and shrinks back
 * to one step past it, so the pool tree sees at most one step more than the
 * budget holds. After cancel() every growth is refused with Cancelled.
 */
class QueryBudget {
    struct Key {
        explicit Key() = default;
    };

   public:
    /// Made by open() and process().
    QueryBudget(Key key, std::uint64_t limit, std::uint32_t threads,
                memory::PoolHandle pool, memory::Pool& reserve_in);

    /// A budget of @p limit bytes for @p threads workers (zero: the usable
    /// processors), with its first room step taken, or threads times
    /// QUERY_MIN_WORKER_BYTES when the pool tree or the cap has no room for
    /// a step. Fails when the limit is below that floor or the pool tree
    /// refuses the floor too.
    static dstd::Result<dstd::SharedPtr<QueryBudget>> open(
        std::uint64_t limit, std::uint32_t threads = 0);
    /// The process budget: no limit of its own, static, no setup. Its room
    /// still meets the process budget and the hard cap.
    static QueryBudget& process();

    QueryBudget(const QueryBudget&) = delete;
    QueryBudget& operator=(const QueryBudget&) = delete;
    ~QueryBudget();

    /**
     * @brief A grant for one operator, with a pool named @p name.
     *
     * @p owner null makes it unspillable: its bytes then shrink every fair
     * share. The scratch is charged and allocated here, once, so a spill or a
     * replay reader at the cap still finds it. Fails with a typed error when
     * the scratch does not fit or no pool slot is free.
     */
    dstd::Result<dstd::UniquePtr<Grant>> grant(dstd::StringView name,
                                               Spillable* owner,
                                               ScratchSpec scratch = {});
    /// The same budget, for a subplan.
    QueryBudget& nested() noexcept { return *this; }

    void cancel() noexcept;
    bool cancelled() const noexcept {
        return cancelled_.load(std::memory_order_acquire);
    }

    std::uint64_t limit() const noexcept { return limit_; }
    std::uint32_t threads() const noexcept { return threads_; }
    /// Held bytes of every grant plus every grant's scratch.
    std::uint64_t total() const noexcept {
        return total_.load(std::memory_order_relaxed);
    }
    /// The budget's room in the pool tree.
    std::uint64_t room() const noexcept {
        return room_bytes_.load(std::memory_order_relaxed);
    }
    std::uint64_t unspillable() const noexcept {
        return unspillable_.load(std::memory_order_relaxed);
    }
    std::uint64_t scratch() const noexcept {
        return scratch_.load(std::memory_order_relaxed);
    }
    std::uint32_t active_operators() const noexcept {
        return active_ops_.load(std::memory_order_relaxed);
    }
    /// (limit - unspillable - scratch) / active spillable operators.
    std::uint64_t fair_share() const noexcept;

   private:
    friend class Grant;
    friend class Charge;
    dstd::Expected<void, Refusal> charge(std::uint64_t bytes) noexcept;
    void uncharge(std::uint64_t bytes) noexcept;
    // A fixed need is the room the caller must have. A live need is a total
    // a charge saw, which releases can lower before the room grows.
    enum class RoomNeed : std::uint8_t { Fixed, Live };
    dstd::Expected<void, Refusal> grow_room(std::uint64_t need,
                                            RoomNeed kind) noexcept;
    void trim_room() noexcept;
    std::uint64_t room_for(std::uint64_t total) const noexcept;

    std::uint64_t limit_;
    std::uint32_t threads_;
    memory::PoolHandle own_pool_;
    memory::Pool* pool_;
    std::atomic<std::uint64_t> total_{0};
    std::atomic<std::uint64_t> room_bytes_{0};
    std::atomic<std::uint64_t> unspillable_{0};
    std::atomic<std::uint64_t> scratch_{0};
    std::atomic<std::uint32_t> active_ops_{0};
    std::atomic<bool> cancelled_{false};
    // Serializes the room's changes, once per step.
    std::mutex room_mutex_;
    memory::Reservation room_;
};

class ActiveGuard;
class ReaderGuard;
class QuiesceRequest;
class QuiescentLock;

#if DFTRACER_UTILS_TEST_PROBES
/// Points inside a guard's entry where a test runs code to force a schedule.
enum class GuardProbe : std::uint8_t {
    /// The entrant saw the gate open and has not counted itself in yet.
    GateSeenOpen,
    /// The entrant counted itself in, found the gate closed and left again.
    BackedOff,
    /// The entrant found the gate closed and is about to wait.
    GateSeenClosed,
    /// An admission checked the budget total and has not swapped it yet.
    BudgetRead,
    /// A first user counted its operator and has not published the user yet.
    FirstUserCounted,
    /// A caller saw another caller of its grant claim the first or the last
    /// user and waits for it to publish.
    FirstUserWait,
    /// A last user uncounted its operator and has not published zero users.
    LastUserUncounted,
    /// A room trim read the total and has not cut the room yet.
    TrimRead,
    /// A growth wrote a counter that other threads write too.
    SharedWrite,
    /// A first shared growth charged its bytes and has not published them.
    SharedPublish,
    /// A charge found its total past the room and has not grown the room yet.
    RoomRead,
    /// A live room growth found no room for its target, holds the room lock
    /// and has not read the total again.
    RoomRefused,
};
using GuardProbeHook = void (*)(GuardProbe point) noexcept;
/// Null removes the hook.
void set_guard_probe(GuardProbeHook hook) noexcept;
#endif

/**
 * @brief An operator whose state can leave memory.
 *
 * Workers and readers hold an ActiveGuard or a ReaderGuard only around state
 * access; a parked or blocked worker holds none. Two ways to spill:
 * spill_worker() for one worker's private state, by that worker at a safe
 * point while the others run, and spill() for shared state, only under a
 * QuiescentLock. To get one, a worker drops its guard, takes a
 * request_quiesce() (new guards then wait at their safe points), and calls
 * try_lock_quiescent() until no worker and no reader is inside. The request
 * clears on destruction, also on cancel or error, and the waiters go on.
 * A thread drops every guard it holds on an operator before it enters
 * another guarded section of the same operator: a guard that waits while
 * the thread holds another would wait for itself.
 */
class Spillable {
   public:
    Spillable() = default;
    Spillable(const Spillable&) = delete;
    Spillable& operator=(const Spillable&) = delete;
    virtual ~Spillable() = default;

    virtual std::uint64_t spillable_bytes() const = 0;
    /// Worker-local state of worker @p w, called by w itself at a safe point.
    virtual dstd::Result<std::uint64_t> spill_worker(std::uint32_t w,
                                                     std::uint64_t target);
    /// Shared state, under this operator's quiescent lock; a lock of another
    /// operator is an InvalidArgument error.
    dstd::Result<std::uint64_t> spill(const QuiescentLock& lock,
                                      std::uint64_t target);

    /// Waits while a quiesce is requested or held.
    ActiveGuard enter_active();
    ReaderGuard enter_reading();
    QuiesceRequest request_quiesce();
    /// The lock, once no worker and no reader is inside; never waits. Empty
    /// also when @p request is not a live request of this operator.
    dstd::Optional<QuiescentLock> try_lock_quiescent(
        const QuiesceRequest& request);

   protected:
    /// The shared spill; spill() checked the lock.
    virtual dstd::Result<std::uint64_t> spill_shared(const QuiescentLock& lock,
                                                     std::uint64_t target) = 0;

   private:
    friend class ActiveGuard;
    friend class ReaderGuard;
    friend class QuiesceRequest;
    friend class QuiescentLock;
    void enter(std::atomic<std::uint32_t>& count);
    void leave(std::atomic<std::uint32_t>& count) noexcept;
    bool gate_closed() const noexcept;
    void open_gate() noexcept;

    std::atomic<std::uint32_t> active_{0};
    std::atomic<std::uint32_t> readers_{0};
    std::atomic<std::uint32_t> requests_{0};
    std::atomic<bool> locked_{false};
    // Bumped each time the gate may have opened, for the waiters.
    std::atomic<std::uint32_t> gate_{0};
};

/// One worker inside a Spillable's state, until destruction.
class ActiveGuard {
   public:
    ActiveGuard(ActiveGuard&& other) noexcept : owner_(other.owner_) {
        other.owner_ = nullptr;
    }
    ActiveGuard& operator=(ActiveGuard&&) = delete;
    ActiveGuard(const ActiveGuard&) = delete;
    ActiveGuard& operator=(const ActiveGuard&) = delete;
    ~ActiveGuard();

   private:
    friend class Spillable;
    explicit ActiveGuard(Spillable* owner) noexcept : owner_(owner) {}
    Spillable* owner_;
};

/// One reader of a Spillable's state, until destruction.
class ReaderGuard {
   public:
    ReaderGuard(ReaderGuard&& other) noexcept : owner_(other.owner_) {
        other.owner_ = nullptr;
    }
    ReaderGuard& operator=(ReaderGuard&&) = delete;
    ReaderGuard(const ReaderGuard&) = delete;
    ReaderGuard& operator=(const ReaderGuard&) = delete;
    ~ReaderGuard();

   private:
    friend class Spillable;
    explicit ReaderGuard(Spillable* owner) noexcept : owner_(owner) {}
    Spillable* owner_;
};

/// A writer-preferring request to quiesce; cleared on destruction.
class QuiesceRequest {
   public:
    QuiesceRequest(QuiesceRequest&& other) noexcept : owner_(other.owner_) {
        other.owner_ = nullptr;
    }
    QuiesceRequest& operator=(QuiesceRequest&&) = delete;
    QuiesceRequest(const QuiesceRequest&) = delete;
    QuiesceRequest& operator=(const QuiesceRequest&) = delete;
    ~QuiesceRequest();

   private:
    friend class Spillable;
    explicit QuiesceRequest(Spillable* owner) noexcept : owner_(owner) {}
    Spillable* owner_;
};

/// No worker and no reader is inside until destruction.
class QuiescentLock {
   public:
    QuiescentLock(QuiescentLock&& other) noexcept : owner_(other.owner_) {
        other.owner_ = nullptr;
    }
    QuiescentLock& operator=(QuiescentLock&&) = delete;
    QuiescentLock(const QuiescentLock&) = delete;
    QuiescentLock& operator=(const QuiescentLock&) = delete;
    ~QuiescentLock();

   private:
    friend class Spillable;
    explicit QuiescentLock(Spillable* owner) noexcept : owner_(owner) {}
    Spillable* owner_;
};

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_QUERY_BUDGET_H
