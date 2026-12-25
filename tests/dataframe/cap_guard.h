// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_CAP_GUARD_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_CAP_GUARD_H

#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/settings.h>

#include <cstddef>

// Sets the hard cap and the budget to `cap` until the guard ends.
struct CapGuard {
    explicit CapGuard(std::size_t cap) {
        dftracer::utils::memory::Config capped;
        capped.hard_cap = cap;
        capped.budget = cap;
        dftracer::utils::memory::configure(capped);
    }
    ~CapGuard() {
        dftracer::utils::memory::configure(dftracer::utils::memory::Config{});
    }
    CapGuard(const CapGuard&) = delete;
    CapGuard& operator=(const CapGuard&) = delete;
};

// The hard cap of which data can take `bytes`. The heap keeps the rest back,
// which is more on a machine with more processors.
inline std::size_t cap_for(std::size_t bytes) {
    using dftracer::utils::memory::detail::fallible_cap_for;
    std::size_t cap = bytes;
    while (fallible_cap_for(cap) < bytes) cap += bytes - fallible_cap_for(cap);
    return cap;
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_CAP_GUARD_H
