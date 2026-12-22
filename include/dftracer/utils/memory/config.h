// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_CONFIG_H
#define DFTRACER_UTILS_MEMORY_CONFIG_H

#include <dftracer/utils/memory/detail/constants.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::memory {

enum class Backend : std::uint8_t {
    PageHeap,
    /// The C library allocator with a header per block, for sanitizers and
    /// A/B runs.
    System,
};

/// Config::hard_cap value for no cap at all.
inline constexpr std::size_t NO_HARD_CAP = ~std::size_t{0};

struct Config {
    Backend backend = Backend::PageHeap;
    /// Milliseconds idle memory stays backed. detail::constants::DECAY_MS_ENV
    /// sets it.
    std::uint32_t decay_ms = detail::constants::DEFAULT_DECAY_MS;
    /// The sum of reservations the root accepts. Zero is a third of the
    /// available memory.
    std::size_t budget = 0;
    /**
     * Bytes of heap the process may hold from the operating system. Zero is
     * the default, detail::constants::DEFAULT_HARD_CAP_PERCENT of the process
     * limit (the cgroup limit, else the memory of the machine), in force from
     * the first allocation with no configure() call. @ref NO_HARD_CAP turns the
     * cap off. config() reports the value the caller passed.
     *
     * The cap covers this library's heap: every block of both backends, the
     * system backend's with its header and alignment prefix. It does not
     * cover mapped files, Python objects or libraries that allocate outside
     * this heap, so a ceiling for a whole job needs an operating system limit
     * on top of it.
     *
     * Each thread on the system backend may hold up to 2 x 64 KiB of credit,
     * charged inside the cap. A new cap applies at each thread's next draw;
     * an allocation that already read the old cap may finish under it. The
     * page heap checks the cap when it backs pages. Under the default cap it
     * keeps transparent huge pages on, so resident memory may pass the count
     * by the untouched pages of its 4 MiB spans. A cap below what is held
     * frees nothing. It refuses new reservations and fallible allocations
     * until enough is given back, and an infallible allocation it refuses
     * ends the process with a message. A reservation is checked against the
     * backed bytes but not counted in them.
     */
    std::size_t hard_cap = 0;
    /// Bytes below the process limit where under_pressure turns on. Zero is
    /// 5% of the limit and at least 256 MiB.
    std::size_t limit_headroom = 0;
    /// Bytes past the budget a reclaiming pool may reserve. Zero is 2% of the
    /// budget and at least 32 MiB.
    std::size_t spill_headroom = 0;
};

/**
 * @brief The configuration in effect.
 *
 * The backend and the decay time are fixed at the first call to any function
 * in this header. detail::constants::MEMORY_BACKEND_ENV and
 * detail::constants::DECAY_MS_ENV pick them. The other fields hold resolved
 * values, except hard_cap: the value the caller passed, so a saved config
 * restores the same cap, the default or off.
 */
Config config() noexcept;

/// The hard cap the caller set with configure(): zero for the default cap
/// and for @ref NO_HARD_CAP. Cheaper than config().
std::size_t explicit_hard_cap() noexcept;

/**
 * @brief Set the budget, the hard cap and the two headrooms.
 *
 * Every one of those fields is applied and a zero selects its default, so a
 * default Config restores them all. The backend and the decay time are
 * ignored. Safe to call while other threads allocate.
 */
void configure(const Config& config) noexcept;

}  // namespace dftracer::utils::memory

#endif  // DFTRACER_UTILS_MEMORY_CONFIG_H
