// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_CAP_GUARD_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_CAP_GUARD_H

#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/settings.h>

#include <cstddef>

// Sets the memory configuration until the guard ends, then puts back the one
// before it.
struct ConfigGuard {
    explicit ConfigGuard(const dftracer::utils::memory::Config& config)
        : before_(dftracer::utils::memory::config()) {
        dftracer::utils::memory::configure(config);
    }
    ~ConfigGuard() { dftracer::utils::memory::configure(before_); }
    ConfigGuard(const ConfigGuard&) = delete;
    ConfigGuard& operator=(const ConfigGuard&) = delete;

   private:
    dftracer::utils::memory::Config before_;
};

// Sets the hard cap and the budget to `cap` until the guard ends.
struct CapGuard : ConfigGuard {
    explicit CapGuard(std::size_t cap) : ConfigGuard(with(cap, cap)) {}

    static dftracer::utils::memory::Config with(std::size_t hard_cap,
                                                std::size_t budget) {
        dftracer::utils::memory::Config config;
        config.hard_cap = hard_cap;
        config.budget = budget;
        return config;
    }
};

// Sets the cap that holds when no hard cap is configured until the guard ends.
struct DefaultCapGuard : ConfigGuard {
    explicit DefaultCapGuard(std::size_t cap)
        : ConfigGuard(dftracer::utils::memory::Config{}) {
        dftracer::utils::memory::detail::set_default_hard_cap(cap);
    }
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
