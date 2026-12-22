// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/common/query_budget.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>

#include <algorithm>
#include <cstddef>
#include <limits>
#include <utility>

namespace dftracer::utils::common {

namespace {

constexpr std::uint64_t UNLIMITED = std::numeric_limits<std::uint64_t>::max();
// users_ while its first user counts the operator, or its last user uncounts
// it, and has not published the new count. A user count never reaches it.
constexpr std::uint32_t USERS_CLAIMED =
    std::numeric_limits<std::uint32_t>::max();

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<GuardProbeHook> g_guard_probe{nullptr};

void guard_probe(GuardProbe point) noexcept {
    if (GuardProbeHook hook = g_guard_probe.load(std::memory_order_acquire))
        hook(point);
}
#endif

}  // namespace

#if DFTRACER_UTILS_TEST_PROBES
void set_guard_probe(GuardProbeHook hook) noexcept {
    g_guard_probe.store(hook, std::memory_order_release);
}
#define DFTRACER_UTILS_SHARED_WRITE() guard_probe(GuardProbe::SharedWrite)
#else
#define DFTRACER_UTILS_SHARED_WRITE() static_cast<void>(0)
#endif

namespace {

// Ends the claim of `users`: counts the operator in `ops` when a user joined,
// else uncounts it, then publishes the one user or none.
void publish_claimed(std::atomic<std::uint32_t>& users,
                     std::atomic<std::uint32_t>& ops, bool joined) noexcept {
    DFTRACER_UTILS_SHARED_WRITE();
    if (joined) {
        ops.fetch_add(1, std::memory_order_relaxed);
    } else {
        ops.fetch_sub(1, std::memory_order_relaxed);
    }
    DFTRACER_UTILS_SHARED_WRITE();
#if DFTRACER_UTILS_TEST_PROBES
    guard_probe(joined ? GuardProbe::FirstUserCounted
                       : GuardProbe::LastUserUncounted);
#endif
    users.store(joined ? 1 : 0, std::memory_order_release);
    DFTRACER_UTILS_SHARED_WRITE();
    users.notify_all();
}

}  // namespace

Charge::Charge(Charge&& other) noexcept
    : grant_(std::exchange(other.grant_, nullptr)),
      worker_(other.worker_),
      bytes_(std::exchange(other.bytes_, 0)) {}

Charge& Charge::operator=(Charge&& other) noexcept {
    if (this != &other) {
        release();
        grant_ = std::exchange(other.grant_, nullptr);
        worker_ = other.worker_;
        bytes_ = std::exchange(other.bytes_, 0);
    }
    return *this;
}

Charge::~Charge() { release(); }

void Charge::release() noexcept {
    if (grant_ != nullptr && bytes_ != 0) {
        if (worker_ == Grant::NO_WORKER) {
            grant_->release_held(bytes_, true);
        } else {
            grant_->worker(worker_).give_back(bytes_);
        }
    }
    grant_ = nullptr;
    bytes_ = 0;
}

void Charge::keep() noexcept {
    grant_ = nullptr;
    bytes_ = 0;
}

// The charge already holds the budget's bytes, so only the allocator can
// refuse here: its cap, or the system.
dstd::Expected<void*, Refusal> Charge::allocate(std::size_t align) noexcept {
    if (grant_ == nullptr) return static_cast<void*>(nullptr);
    memory::Status why = memory::Status::Ok;
    void* p = memory::detail::try_allocate_at(
        static_cast<std::size_t>(bytes_), align, grant_->pool(), nullptr, why);
    if (p == nullptr) {
        release();
        return dstd::Unexpected(Refusal::ProcessCap);
    }
    return p;
}

ScratchLease::ScratchLease(ScratchLease&& other) noexcept
    : grant_(std::exchange(other.grant_, nullptr)),
      mask_(std::exchange(other.mask_, 0)) {}

ScratchLease& ScratchLease::operator=(ScratchLease&& other) noexcept {
    if (this != &other) {
        release();
        grant_ = std::exchange(other.grant_, nullptr);
        mask_ = std::exchange(other.mask_, 0);
    }
    return *this;
}

ScratchLease::~ScratchLease() { release(); }

void ScratchLease::release() noexcept {
    if (grant_ != nullptr) grant_->return_slots(mask_);
    grant_ = nullptr;
    mask_ = 0;
}

std::uint32_t ScratchLease::slots() const noexcept {
    return static_cast<std::uint32_t>(dstd::bits::popcount_u64(mask_));
}

dstd::Span<std::uint8_t> ScratchLease::slot(std::uint32_t i) const noexcept {
    std::uint64_t m = mask_;
    for (std::uint32_t k = 0; k < i; ++k) m &= m - 1;
    const auto index = static_cast<std::uint64_t>(dstd::bits::ctz_u64(m));
    const std::uint64_t size = grant_->scratch_.slot_bytes;
    return {grant_->scratch_buf_ + index * size,
            static_cast<std::size_t>(size)};
}

Grant::Grant(Key, QueryBudget& budget, memory::PoolHandle pool,
             Spillable* owner, ScratchSpec scratch, std::uint32_t threads)
    : budget_(&budget),
      pool_(std::move(pool)),
      owner_(owner),
      scratch_(scratch),
      scratch_bytes_(scratch.slot_bytes * scratch.slots),
      workers_(dstd::make_unique<Worker[]>(threads)) {
    for (std::uint32_t w = 0; w < threads; ++w) {
        workers_[w].grant_ = this;
        workers_[w].index_ = w;
    }
}

Grant::~Grant() {
    for (std::uint32_t w = 0; w < budget_->threads_; ++w) {
        Worker& worker = workers_[w];
        if (worker.cache_ != 0) release_held(worker.cache_, false);
        worker.cache_ = 0;
    }
    if (scratch_buf_ != nullptr) {
        memory::detail::deallocate(scratch_buf_,
                                   static_cast<std::size_t>(scratch_bytes_));
        budget_->uncharge(scratch_bytes_);
        budget_->scratch_.fetch_sub(scratch_bytes_, std::memory_order_relaxed);
    }
    // State an operator kept until it ended leaves with it.
    const std::uint64_t left = held_.load(std::memory_order_relaxed);
    if (left != 0) {
        budget_->uncharge(left);
        if (owner_ == nullptr)
            budget_->unspillable_.fetch_sub(left, std::memory_order_relaxed);
    }
    if (owner_ != nullptr && users_.load(std::memory_order_relaxed) != 0)
        budget_->active_ops_.fetch_sub(1, std::memory_order_relaxed);
}

dstd::Result<void> Grant::reserve_scratch() {
    const std::uint64_t bytes = scratch_bytes_;
    if (bytes == 0) return {};
    if (!budget_->charge(bytes)) {
        return make_error<"spill scratch of {} bytes does not fit the budget">(
            ErrorCode::MemoryBudgetExceeded, bytes);
    }
    void* buf = memory::detail::try_allocate_at(static_cast<std::size_t>(bytes),
                                                64, *pool_, nullptr);
    if (buf == nullptr) {
        budget_->uncharge(bytes);
        return make_error<"spill scratch of {} bytes does not fit in memory">(
            ErrorCode::MemoryBudgetExceeded, bytes);
    }
    scratch_buf_ = static_cast<std::uint8_t*>(buf);
    budget_->scratch_.fetch_add(bytes, std::memory_order_relaxed);
    free_slots_.store(scratch_.slots == MAX_SCRATCH_SLOTS
                          ? ~std::uint64_t{0}
                          : (std::uint64_t{1} << scratch_.slots) - 1,
                      std::memory_order_release);
    return {};
}

Grant::Worker& Grant::worker(std::uint32_t w) noexcept { return workers_[w]; }

std::uint64_t Grant::fair_share() const noexcept {
    return owner_ == nullptr ? UNLIMITED : budget_->fair_share();
}

// The first user claims users_, counts the operator and publishes one. The
// last user claims it, uncounts the operator and publishes zero. So a caller
// that sees a user sees its operator in the fair share, and a caller that sees
// the claim waits for it, for one atomic add.
void Grant::add_user() noexcept {
    std::uint32_t cur = users_.load(std::memory_order_acquire);
    while (true) {
        if (cur == USERS_CLAIMED) {
#if DFTRACER_UTILS_TEST_PROBES
            guard_probe(GuardProbe::FirstUserWait);
#endif
            users_.wait(USERS_CLAIMED, std::memory_order_acquire);
            cur = users_.load(std::memory_order_acquire);
            continue;
        }
        if (cur == 0 && owner_ != nullptr) {
            if (!users_.compare_exchange_weak(cur, USERS_CLAIMED,
                                              std::memory_order_acquire,
                                              std::memory_order_acquire))
                continue;
            publish_claimed(users_, budget_->active_ops_, true);
            return;
        }
        if (users_.compare_exchange_weak(cur, cur + 1,
                                         std::memory_order_acq_rel,
                                         std::memory_order_acquire)) {
            DFTRACER_UTILS_SHARED_WRITE();
            return;
        }
    }
}

// A user holds a count, so users_ is never claimed while it runs.
void Grant::drop_user() noexcept {
    std::uint32_t cur = users_.load(std::memory_order_acquire);
    while (true) {
        if (cur == 1 && owner_ != nullptr) {
            if (!users_.compare_exchange_weak(cur, USERS_CLAIMED,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire))
                continue;
            publish_claimed(users_, budget_->active_ops_, false);
            return;
        }
        if (users_.compare_exchange_weak(cur, cur - 1,
                                         std::memory_order_acq_rel,
                                         std::memory_order_acquire)) {
            DFTRACER_UTILS_SHARED_WRITE();
            return;
        }
    }
}

// Charges @p bytes to the grant and its budget, for worker @p w or for shared
// state. A worker's bytes go to its cache; the caller moves them to state.
dstd::Expected<void, Refusal> Grant::admit(Worker* w, std::uint64_t bytes) {
    if (budget_->cancelled()) return dstd::Unexpected(Refusal::Cancelled);
    // A worker counts from its first growth, and shared state from before
    // its share check, so the growth's own share sees it.
    const bool joined = w != nullptr && !w->registered_;
    if (joined) {
        w->registered_ = true;
        active_workers_.fetch_add(1, std::memory_order_relaxed);
        DFTRACER_UTILS_SHARED_WRITE();
        add_user();
    }
    // An operator's shared state is one user while it holds bytes. A growth
    // that finds bytes held joins them, whose user is counted and published;
    // the first growth counts the user before its share check.
    const bool shared = w == nullptr && owner_ != nullptr;
    bool joined_shared = false;
    if (shared) {
        std::uint64_t cur = shared_held_.load(std::memory_order_acquire);
        do {
            // A join that would wrap the held bytes is refused before it
            // writes, so no other growth sees a wrapped count.
            if (cur != 0 && bytes > UNLIMITED - cur)
                return dstd::Unexpected(Refusal::QueryLimit);
        } while (cur != 0 && !shared_held_.compare_exchange_weak(
                                 cur, cur + bytes, std::memory_order_acq_rel,
                                 std::memory_order_acquire));
        joined_shared = cur != 0;
        if (joined_shared) DFTRACER_UTILS_SHARED_WRITE();
        if (!joined_shared) add_user();
    }
    auto refuse = [&](Refusal why) -> dstd::Expected<void, Refusal> {
        if (joined && w->held() == 0 && w->cache_ == 0) {
            w->registered_ = false;
            active_workers_.fetch_sub(1, std::memory_order_relaxed);
            DFTRACER_UTILS_SHARED_WRITE();
            drop_user();
        }
        if (joined_shared) {
            DFTRACER_UTILS_SHARED_WRITE();
            if (shared_held_.fetch_sub(bytes, std::memory_order_acq_rel) ==
                bytes)
                drop_user();
        } else if (shared) {
            drop_user();
        }
        return dstd::Unexpected(why);
    };
    if (owner_ != nullptr) {
        const std::uint64_t share = budget_->fair_share();
        if (w != nullptr) {
            const std::uint64_t part =
                share / std::max<std::uint32_t>(
                            active_workers_.load(std::memory_order_relaxed), 1);
            const std::uint64_t have = w->held() + w->cache_;
            if (have > part || bytes > part - have)
                return refuse(Refusal::Share);
        }
        std::uint64_t cur = held_.load(std::memory_order_relaxed);
        do {
            if (cur > share || bytes > share - cur)
                return refuse(Refusal::Share);
        } while (!held_.compare_exchange_weak(cur, cur + bytes,
                                              std::memory_order_relaxed));
    } else {
        held_.fetch_add(bytes, std::memory_order_relaxed);
    }
    DFTRACER_UTILS_SHARED_WRITE();
    if (auto charged = budget_->charge(bytes); !charged) {
        held_.fetch_sub(bytes, std::memory_order_relaxed);
        DFTRACER_UTILS_SHARED_WRITE();
        return refuse(charged.error());
    }
    if (owner_ == nullptr) {
        budget_->unspillable_.fetch_add(bytes, std::memory_order_relaxed);
        DFTRACER_UTILS_SHARED_WRITE();
    }
    // The first shared bytes keep the user counted above; bytes that came
    // after them give it back, so held shared state counts once. A count a
    // join filled meanwhile refuses them, as the join check does.
    if (shared && !joined_shared) {
#if DFTRACER_UTILS_TEST_PROBES
        guard_probe(GuardProbe::SharedPublish);
#endif
        std::uint64_t cur = shared_held_.load(std::memory_order_acquire);
        do {
            if (bytes > UNLIMITED - cur) {
                held_.fetch_sub(bytes, std::memory_order_relaxed);
                DFTRACER_UTILS_SHARED_WRITE();
                budget_->uncharge(bytes);
                DFTRACER_UTILS_SHARED_WRITE();
                return refuse(Refusal::QueryLimit);
            }
        } while (!shared_held_.compare_exchange_weak(
            cur, cur + bytes, std::memory_order_acq_rel,
            std::memory_order_acquire));
        DFTRACER_UTILS_SHARED_WRITE();
        if (cur != 0) drop_user();
    }
    return {};
}

// One step, or the exact need when the limit leaves no room for a step or
// the step needs room the need does not: a step that fails writes shared
// counters and takes them back.
std::uint64_t Grant::draw_for(std::uint64_t need) const noexcept {
    const std::uint64_t step = std::max(need, WORKER_STEP);
    if (step == need) return step;
    const std::uint64_t total = budget_->total_.load(std::memory_order_relaxed);
    const std::uint64_t limit = budget_->limit_;
    if (limit != 0 && (total > limit || step > limit - total)) return need;
    const std::uint64_t room =
        budget_->room_bytes_.load(std::memory_order_relaxed);
    if (total > room || step <= room - total) return step;
    return need <= room - total ? need : step;
}

void Grant::release_held(std::uint64_t bytes, bool shared) noexcept {
    if (bytes == 0) return;
    held_.fetch_sub(bytes, std::memory_order_relaxed);
    budget_->uncharge(bytes);
    if (owner_ == nullptr)
        budget_->unspillable_.fetch_sub(bytes, std::memory_order_relaxed);
    if (shared && owner_ != nullptr &&
        shared_held_.fetch_sub(bytes, std::memory_order_acq_rel) == bytes)
        drop_user();
}

dstd::Expected<Charge, Refusal> Grant::try_grow_shared(std::uint64_t bytes) {
    Charge out;
    out.worker_ = NO_WORKER;
    if (bytes != 0) {
        if (auto admitted = admit(nullptr, bytes); !admitted)
            return dstd::Unexpected(admitted.error());
    } else if (budget_->cancelled()) {
        return dstd::Unexpected(Refusal::Cancelled);
    }
    out.grant_ = this;
    out.bytes_ = bytes;
    return out;
}

void Grant::shrink_shared(std::uint64_t bytes) noexcept {
    release_held(bytes, true);
}

dstd::Optional<ScratchLease> Grant::lease_scratch(std::uint32_t slots) {
    if (slots == 0 || slots > scratch_.slots || scratch_buf_ == nullptr)
        return dstd::nullopt;
    std::uint64_t cur = free_slots_.load(std::memory_order_acquire);
    std::uint64_t take = 0;
    do {
        if (static_cast<std::uint32_t>(dstd::bits::popcount_u64(cur)) < slots)
            return dstd::nullopt;
        take = 0;
        std::uint64_t left = cur;
        for (std::uint32_t i = 0; i < slots; ++i) {
            take |= left & (~left + 1);
            left &= left - 1;
        }
    } while (!free_slots_.compare_exchange_weak(cur, cur & ~take,
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire));
    ScratchLease lease;
    lease.grant_ = this;
    lease.mask_ = take;
    return lease;
}

void Grant::return_slots(std::uint64_t mask) noexcept {
    free_slots_.fetch_or(mask, std::memory_order_acq_rel);
}

// From the cache first; else one step from the grant, or the exact need when
// the step does not fit.
dstd::Expected<Charge, Refusal> Grant::Worker::try_grow(std::uint64_t bytes) {
    if (grant_->budget_->cancelled())
        return dstd::Unexpected(Refusal::Cancelled);
    Charge out;
    out.worker_ = index_;
    if (bytes > cache_) {
        const std::uint64_t need = bytes - cache_;
        std::uint64_t draw = grant_->draw_for(need);
        auto admitted = grant_->admit(this, draw);
        if (!admitted && draw != need &&
            admitted.error() != Refusal::Cancelled) {
            draw = need;
            admitted = grant_->admit(this, draw);
        }
        if (!admitted) return dstd::Unexpected(admitted.error());
        cache_ += draw;
    }
    cache_ -= bytes;
    held_ += bytes;
    out.grant_ = grant_;
    out.bytes_ = bytes;
    return out;
}

// Freed bytes go back to the cache, which keeps at most two steps. A worker
// with no state left gives its whole cache back and leaves.
void Grant::Worker::give_back(std::uint64_t bytes) noexcept {
    if (bytes == 0) return;
    held_ -= bytes;
    const std::uint64_t left = held_;
    cache_ += bytes;
    if (left == 0) {
        flush();
    } else if (cache_ > 2 * WORKER_STEP) {
        grant_->release_held(cache_ - WORKER_STEP, false);
        cache_ = WORKER_STEP;
    }
}

void Grant::Worker::shrink(std::uint64_t bytes) noexcept { give_back(bytes); }

void Grant::Worker::flush() noexcept {
    if (cache_ != 0) grant_->release_held(cache_, false);
    cache_ = 0;
    if (registered_ && held() == 0) {
        registered_ = false;
        grant_->active_workers_.fetch_sub(1, std::memory_order_relaxed);
        grant_->drop_user();
    }
}

bool Grant::Worker::must_spill() const noexcept {
    const std::uint64_t share = grant_->fair_share();
    if (grant_->held() > share) return true;
    const std::uint64_t workers =
        std::max<std::uint32_t>(grant_->active_workers(), 1);
    return held() > share / workers;
}

QueryBudget::QueryBudget(Key, std::uint64_t limit, std::uint32_t threads,
                         memory::PoolHandle pool, memory::Pool& reserve_in)
    : limit_(limit),
      threads_(threads),
      own_pool_(std::move(pool)),
      pool_(own_pool_ ? own_pool_.get() : &reserve_in) {}

QueryBudget::~QueryBudget() = default;

dstd::Result<dstd::SharedPtr<QueryBudget>> QueryBudget::open(
    std::uint64_t limit, std::uint32_t threads) {
    if (threads == 0)
        threads = static_cast<std::uint32_t>(hardware_concurrency());
    const std::uint64_t floor = threads * QUERY_MIN_WORKER_BYTES;
    if (limit != 0 && limit < floor) {
        return make_error<
            "a budget of {} bytes is below the {} bytes {} threads need">(
            ErrorCode::MemoryBudgetExceeded, limit, floor, threads);
    }
    memory::Pool& parent = memory::detail::current_pool();
    auto budget = dstd::make_shared<QueryBudget>(Key{}, limit, threads,
                                                 parent.child("query"), parent);
    if (!budget->grow_room(floor, RoomNeed::Fixed)) {
        return make_error<"the pool tree refused a budget's first {} bytes">(
            ErrorCode::MemoryBudgetExceeded, floor);
    }
    return budget;
}

QueryBudget& QueryBudget::process() {
    static dstd::NoDestructor<QueryBudget> budget(
        Key{}, 0, static_cast<std::uint32_t>(hardware_concurrency()),
        memory::PoolHandle{}, memory::detail::Manager::get().general());
    return *budget;
}

dstd::Result<dstd::UniquePtr<Grant>> QueryBudget::grant(dstd::StringView name,
                                                        Spillable* owner,
                                                        ScratchSpec scratch) {
    if (scratch.slots > MAX_SCRATCH_SLOTS) {
        return make_error<"a grant holds at most {} scratch slots, not {}">(
            ErrorCode::InvalidArgument, MAX_SCRATCH_SLOTS, scratch.slots);
    }
    constexpr std::uint64_t MAX_BYTES = std::numeric_limits<std::size_t>::max();
    if (scratch.slots != 0 && scratch.slot_bytes > MAX_BYTES / scratch.slots) {
        return make_error<
            "spill scratch of {} slots of {} bytes passes the address space">(
            ErrorCode::MemoryBudgetExceeded, scratch.slots, scratch.slot_bytes);
    }
    memory::PoolHandle pool = pool_->child(name);
    if (!pool) {
        return make_error<"no pool slot is free for the grant {}">(
            error_code_of(pool.status()), name);
    }
    auto g = dstd::make_unique<Grant>(Grant::Key{}, *this, std::move(pool),
                                      owner, scratch, threads_);
    DFTRACER_UTILS_TRY_VOID(g->reserve_scratch());
    return g;
}

void QueryBudget::cancel() noexcept {
    cancelled_.store(true, std::memory_order_release);
}

std::uint64_t QueryBudget::fair_share() const noexcept {
    if (limit_ == 0) return UNLIMITED;
    const std::uint64_t fixed = unspillable() + scratch();
    if (fixed >= limit_) return 0;
    const std::uint64_t ops = std::max<std::uint32_t>(active_operators(), 1);
    return (limit_ - fixed) / ops;
}

// At least one step, a whole number of steps past @p total, at most the limit.
std::uint64_t QueryBudget::room_for(std::uint64_t total) const noexcept {
    std::uint64_t room = QUERY_ROOM_STEP;
    if (total > QUERY_ROOM_STEP)
        room = total > UNLIMITED - (QUERY_ROOM_STEP - 1)
                   ? UNLIMITED
                   : (total + QUERY_ROOM_STEP - 1) / QUERY_ROOM_STEP *
                         QUERY_ROOM_STEP;
    return limit_ != 0 ? std::min(room, limit_) : room;
}

// The total meets the limit first, and with no limit the largest total it
// can count; its room is taken only when the total passes it, once per step.
dstd::Expected<void, Refusal> QueryBudget::charge(
    std::uint64_t bytes) noexcept {
    const std::uint64_t limit = limit_ != 0 ? limit_ : UNLIMITED;
    std::uint64_t cur = total_.load(std::memory_order_relaxed);
#if DFTRACER_UTILS_TEST_PROBES
    bool probed = false;
#endif
    // The total's swap and the room's read are seq_cst: they pair with the
    // room's store and the total's read in trim_room().
    do {
        if (cur > limit || bytes > limit - cur)
            return dstd::Unexpected(Refusal::QueryLimit);
#if DFTRACER_UTILS_TEST_PROBES
        if (!probed) {
            probed = true;
            guard_probe(GuardProbe::BudgetRead);
        }
#endif
    } while (!total_.compare_exchange_weak(cur, cur + bytes,
                                           std::memory_order_seq_cst,
                                           std::memory_order_relaxed));
    const std::uint64_t now = cur + bytes;
    DFTRACER_UTILS_SHARED_WRITE();
    if (now > room_bytes_.load(std::memory_order_seq_cst)) {
#if DFTRACER_UTILS_TEST_PROBES
        guard_probe(GuardProbe::RoomRead);
#endif
        if (auto grown = grow_room(now, RoomNeed::Live); !grown) {
            uncharge(bytes);
            DFTRACER_UTILS_SHARED_WRITE();
            return grown;
        }
    }
    return {};
}

void QueryBudget::uncharge(std::uint64_t bytes) noexcept {
    const std::uint64_t now =
        total_.fetch_sub(bytes, std::memory_order_relaxed) - bytes;
    if (room_for(now) < room_bytes_.load(std::memory_order_relaxed))
        trim_room();
}

// A step first; when the pool tree or the cap has no room for it, the exact
// @p need, so a small cap or one nearly full still admits what fits it. A
// live need drops to the total under the lock, as other grants can release
// between the charge's room read and the lock.
dstd::Expected<void, Refusal> QueryBudget::grow_room(std::uint64_t need,
                                                     RoomNeed kind) noexcept {
    const std::lock_guard<std::mutex> lock(room_mutex_);
    const std::uint64_t total = total_.load(std::memory_order_relaxed);
    if (kind == RoomNeed::Live) need = std::min(need, total);
    const std::uint64_t have = room_bytes_.load(std::memory_order_relaxed);
    if (need <= have && have != 0) return {};
    auto take = [&](std::uint64_t room) {
        const auto more = static_cast<std::size_t>(room - have);
        if (room_) return memory::detail::PoolAccess::try_grow(room_, more);
        room_ = pool_->try_reserve(more);
        return room_.status();
    };
    std::uint64_t want = room_for(std::max(need, total));
    memory::Status status = take(want);
    if ((status == memory::Status::OverCap ||
         status == memory::Status::OverBudget) &&
        need > have && need < want) {
        want = need;
        status = take(want);
    }
    // Other grants can release while the takes run: a live need reads the
    // total again and fits the room it holds, or grows to the total once.
    if (status != memory::Status::Ok && kind == RoomNeed::Live) {
#if DFTRACER_UTILS_TEST_PROBES
        guard_probe(GuardProbe::RoomRefused);
#endif
        const std::uint64_t now = total_.load(std::memory_order_relaxed);
        if (now <= have && have != 0) return {};
        if (now > have && now < want) {
            status = take(now);
            if (status == memory::Status::Ok) want = now;
        }
    }
    if (status != memory::Status::Ok) {
        return dstd::Unexpected(status == memory::Status::OverCap
                                    ? Refusal::ProcessCap
                                    : Refusal::PoolFailure);
    }
    room_bytes_.store(want, std::memory_order_release);
    return {};
}

// The trim stores the smaller room before it reads the total again, and a
// charge swaps the total before it reads the room. So a charge either sees
// the smaller room and grows it under the lock, or this second read sees the
// charge, and the room never drops below the admitted total.
void QueryBudget::trim_room() noexcept {
    const std::lock_guard<std::mutex> lock(room_mutex_);
    const std::uint64_t have = room_bytes_.load(std::memory_order_relaxed);
    std::uint64_t want = room_for(total_.load(std::memory_order_relaxed));
    if (want >= have) return;
#if DFTRACER_UTILS_TEST_PROBES
    guard_probe(GuardProbe::TrimRead);
#endif
    room_bytes_.store(want, std::memory_order_seq_cst);
    want = std::min(
        have, std::max(want, room_for(total_.load(std::memory_order_seq_cst))));
    if (want < have) {
        memory::Reservation freed;
        memory::detail::PoolAccess::take_from(
            freed, room_, static_cast<std::size_t>(have - want));
    }
    room_bytes_.store(want, std::memory_order_release);
}

dstd::Result<std::uint64_t> Spillable::spill_worker(std::uint32_t,
                                                    std::uint64_t) {
    return std::uint64_t{0};
}

dstd::Result<std::uint64_t> Spillable::spill(const QuiescentLock& lock,
                                             std::uint64_t target) {
    if (lock.owner_ != this) {
        return make_error<"a quiescent lock of another operator">(
            ErrorCode::InvalidArgument);
    }
    return spill_shared(lock, target);
}

bool Spillable::gate_closed() const noexcept {
    return requests_.load(std::memory_order_seq_cst) != 0 ||
           locked_.load(std::memory_order_seq_cst);
}

void Spillable::open_gate() noexcept {
    gate_.fetch_add(1, std::memory_order_release);
    gate_.notify_all();
}

// Count in first, then look at the gate: the quiescent lock sets the gate
// first, then looks at the counts, so one of the two always sees the other.
void Spillable::enter(std::atomic<std::uint32_t>& count) {
    for (;;) {
        const std::uint32_t seen = gate_.load(std::memory_order_acquire);
        if (!gate_closed()) {
#if DFTRACER_UTILS_TEST_PROBES
            guard_probe(GuardProbe::GateSeenOpen);
#endif
            count.fetch_add(1, std::memory_order_seq_cst);
            if (!gate_closed()) return;
            leave(count);
#if DFTRACER_UTILS_TEST_PROBES
            guard_probe(GuardProbe::BackedOff);
#endif
        }
#if DFTRACER_UTILS_TEST_PROBES
        guard_probe(GuardProbe::GateSeenClosed);
#endif
        gate_.wait(seen, std::memory_order_acquire);
    }
}

void Spillable::leave(std::atomic<std::uint32_t>& count) noexcept {
    count.fetch_sub(1, std::memory_order_seq_cst);
}

ActiveGuard Spillable::enter_active() {
    enter(active_);
    return ActiveGuard(this);
}

ReaderGuard Spillable::enter_reading() {
    enter(readers_);
    return ReaderGuard(this);
}

QuiesceRequest Spillable::request_quiesce() {
    requests_.fetch_add(1, std::memory_order_seq_cst);
    return QuiesceRequest(this);
}

// The caller's live request keeps the gate closed after a failed try, so the
// try wakes no waiter: the request's end opens the gate.
dstd::Optional<QuiescentLock> Spillable::try_lock_quiescent(
    const QuiesceRequest& request) {
    if (request.owner_ != this) return dstd::nullopt;
    bool expected = false;
    if (!locked_.compare_exchange_strong(expected, true,
                                         std::memory_order_seq_cst))
        return dstd::nullopt;
    if (active_.load(std::memory_order_seq_cst) == 0 &&
        readers_.load(std::memory_order_seq_cst) == 0)
        return QuiescentLock(this);
    locked_.store(false, std::memory_order_seq_cst);
    return dstd::nullopt;
}

ActiveGuard::~ActiveGuard() {
    if (owner_ != nullptr) owner_->leave(owner_->active_);
}

ReaderGuard::~ReaderGuard() {
    if (owner_ != nullptr) owner_->leave(owner_->readers_);
}

QuiesceRequest::~QuiesceRequest() {
    if (owner_ != nullptr &&
        owner_->requests_.fetch_sub(1, std::memory_order_seq_cst) == 1)
        owner_->open_gate();
}

QuiescentLock::~QuiescentLock() {
    if (owner_ == nullptr) return;
    owner_->locked_.store(false, std::memory_order_seq_cst);
    owner_->open_gate();
}

}  // namespace dftracer::utils::common
