// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_GOVERNOR_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_GOVERNOR_H

#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

// Only construction runs in the query pool. Leave it before any await.
template <class Make>
auto make_in_pool(memory::Pool& pool, Make make) {
    memory::detail::Scope scope{pool};
    return make();
}

// Governor state of a stateful cursor. It holds a Scratch pool below the
// query run's pool, a Reservation following the resident state and a
// ReclaimSlot for requests. The cursor spills on its own thread when check()
// returns nonzero. Inactive (every call a no-op) when the pool table is full.
class Governor final : public memory::detail::Reclaimer {
   public:
    explicit Governor(dstd::StringView name) {
        pool_ = run_.child(name);
        if (!pool_) return;
        reservation_ = memory::detail::PoolAccess::reserve(*pool_, 0);
        slot_ = memory::detail::PoolAccess::attach(*pool_, *this);
    }
    Governor(const Governor&) = delete;
    Governor& operator=(const Governor&) = delete;

    // `resident` is what the cursor holds and a spill would free. Returns the
    // bytes to free now, zero for none. That is what another holder asked for,
    // or all of `resident` when the reservation could not grow.
    std::uint64_t check(std::uint64_t resident) noexcept {
        return check(resident, resident);
    }

    // As check(resident), when a spill would free only `spillable` of it. With
    // zero, the state is reserved but never offered, and the call returns
    // nonzero only when the grow is refused, once for each refusal. While a
    // refusal stands, each quarter of growth that still does not fit orders a
    // spill of what can leave. A nonzero charge_limit bounds the rounded
    // charge, including any growth ahead of the resident bytes.
    std::uint64_t check(std::uint64_t resident, std::uint64_t spillable,
                        std::uint64_t charge_limit = 0) noexcept {
        if (charge_limit && memory::detail::quantize(resident) > charge_limit)
            return resident;
        if (!slot_) return 0;
        offer(resident, spillable, reservation_.bytes());
        // An order that no spill followed is dropped.
        slot_.answer(ordered_);
        // It stays in the slot until the spill ends, so a holder that asks in
        // between is not sent to the same bytes.
        const std::uint64_t asked = ordered_ = slot_.request(spillable);
        denied_at_ = std::min(denied_at_, resident);
        // The spill for a request comes first; the next check grows.
        if (asked != 0 || resident <= reservation_.bytes()) return asked;
        const std::uint64_t refused =
            grow_to(resident, spillable, charge_limit);
        offer(resident, spillable, reservation_.bytes());
        return refused;
    }

    // After a spill or a drop that leaves `resident` bytes held.
    void spilled(std::uint64_t resident) noexcept {
        spilled(resident, resident);
    }

    // As spilled(resident), when a later spill would free only `spillable` of
    // it. A part that is still not reserved keeps its refusal.
    void spilled(std::uint64_t resident, std::uint64_t spillable) noexcept {
        if (!slot_) return;
        step_denied_at_ = 0;
        const std::uint64_t held = reservation_.bytes();
        // Before the release, which wakes holders that read the offer. The
        // offer goes first, so no holder sees these bytes free to ask for.
        offer(resident, spillable, std::min(held, resident));
        slot_.answer(std::max(ordered_, held - std::min(held, resident)));
        ordered_ = 0;
        if (held > resident) {
            memory::Reservation freed;
            memory::detail::PoolAccess::take_from(freed, reservation_,
                                                  held - resident);
        }
        denied_at_ = resident <= held ? 0 : std::min(denied_at_, resident);
    }

    // As spilled(), when the rows left with the output and no spill was made. A
    // request for more than they held stays while a spill can give the rest.
    void gave_out(std::uint64_t resident, std::uint64_t spillable) noexcept {
        if (spillable != 0) ordered_ = 0;
        spilled(resident, spillable);
    }

    // The state is read back or given out from here on, so a spill frees only
    // `spillable` of it, and no more is on offer until the next check.
    void settle(std::uint64_t spillable = 0) noexcept {
        slot_.set_reclaimable(
            std::min<std::uint64_t>(spillable, reservation_.bytes()));
    }

    std::uint64_t reserved() const noexcept { return reservation_.bytes(); }
    /// The Scratch pool, for state that never leaves the cursor. Null when
    /// the pool table was full.
    memory::Pool* pool() const noexcept { return pool_.get(); }
    memory::Pool& run() const noexcept { return run_; }

    // Nothing calls reclaim(), as the cursor spills from check() on its own
    // thread.
    std::size_t reclaimable() const override { return 0; }
    std::size_t reclaim(std::size_t) override { return 0; }

   private:
    // Reserves all of `resident`. Returns zero, or `resident` when the caller
    // must spill.
    std::uint64_t grow_to(std::uint64_t resident, std::uint64_t spillable,
                          std::uint64_t charge_limit) noexcept {
        const std::uint64_t need = resident - reservation_.bytes();
        if (denied_at_ != 0) {
            // A failed try can trim the heap, so a refused grow is tried again
            // after a quarter of growth or when the process or query has room.
            const bool grew = grew_a_quarter(resident, denied_at_);
            const std::uint64_t total = root_reserved() + need;
            const auto local = run_.reserved();
            if (!grew && total >= denied_total_ && local >= denied_run_)
                return 0;
            if (try_grow(need)) {
                denied_at_ = 0;
                step_denied_at_ = 0;
                return 0;
            }
            denied_total_ = std::max(total, root_reserved() + need);
            denied_run_ = std::max(local, run_.reserved());
            if (!grew) return 0;
            denied_at_ = resident;
            return spillable == 0 ? 0 : resident;
        }
        // Grow a quarter ahead, so a reservation that tracks a growing state
        // reserves once per quarter, not once per morsel. Only the exact need
        // below asks other holders to spill.
        if (grew_a_quarter(resident, step_denied_at_)) {
            if ((!charge_limit ||
                 memory::detail::quantize(resident + resident / 4) <=
                     charge_limit) &&
                try_grow(need + resident / 4))
                return 0;
            step_denied_at_ = resident;
        }
        // Read before and after the grow: bytes given back while it is refused,
        // or after a reserve that came in between, count as room that came
        // back.
        const std::uint64_t total = root_reserved() + need;
        const auto local = run_.reserved();
        if (memory::detail::PoolAccess::grow(reservation_, need, slot_) ==
            memory::Status::Ok)
            return 0;
        denied_at_ = resident;
        denied_total_ = std::max(total, root_reserved() + need);
        denied_run_ = std::max(local, run_.reserved());
        return resident;
    }
    // A spill gives back what is `held` past the part that stays.
    void offer(std::uint64_t resident, std::uint64_t spillable,
               std::uint64_t held) noexcept {
        const std::uint64_t stays = resident - std::min(resident, spillable);
        slot_.set_reclaimable(held > stays ? std::min(spillable, held - stays)
                                           : 0);
    }
    static bool grew_a_quarter(std::uint64_t resident,
                               std::uint64_t since) noexcept {
        return resident > since && resident - since > since / 4;
    }
    static std::uint64_t root_reserved() noexcept {
        return memory::detail::Manager::get().root().reserved();
    }
    bool try_grow(std::uint64_t bytes) noexcept {
        return memory::detail::PoolAccess::try_grow(reservation_, bytes) ==
               memory::Status::Ok;
    }

    memory::Pool& run_ = memory::detail::current_pool();
    memory::PoolHandle pool_;
    memory::Reservation reservation_;
    memory::detail::ReclaimSlot slot_;
    // The size a quarter of growth counts from while a refusal stands, else
    // zero: the smallest since the refusal or since the last try for growth.
    // Then the reserved bytes of the process that the last failed try would
    // have made.
    std::uint64_t denied_at_ = 0;
    std::uint64_t denied_total_ = 0;
    std::uint64_t denied_run_ = 0;
    // The request that the last check() returned, until its spill.
    std::uint64_t ordered_ = 0;
    // The resident size of the last refused step ahead.
    std::uint64_t step_denied_at_ = 0;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_GOVERNOR_H
