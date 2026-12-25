// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_PEAK_SAMPLER_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_PEAK_SAMPLER_H

#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <atomic>
#include <cstddef>

namespace dftu_utils_test {

inline std::size_t live() {
    return dftracer::utils::memory::detail::Manager::get().root().live();
}

// The highest live() a thread polling it sees while the object exists.
class PeakSampler {
   public:
    PeakSampler() : peak_(live()), thread_([this] { run(); }) {}
    ~PeakSampler() { stop(); }
    std::size_t stop() {
        if (thread_.joinable()) {
            stop_.store(true, std::memory_order_release);
            thread_.join();
        }
        return peak_.load(std::memory_order_acquire);
    }

   private:
    void run() {
        std::size_t high = peak_.load(std::memory_order_relaxed);
        while (!stop_.load(std::memory_order_acquire)) {
            high = std::max(high, live());
            peak_.store(high, std::memory_order_release);
            DFTRACER_UTILS_CPU_PAUSE();
        }
    }
    std::atomic<bool> stop_{false};
    std::atomic<std::size_t> peak_;
    dftracer::utils::dstd::Thread thread_;
};

// The most bytes live beyond those live now while `work` runs. The runtime
// starts first, so the first call of a process does not count it.
template <class Work>
std::size_t peak_of(Work&& work) {
    dftracer::utils::default_runtime().wait_all();
    const std::size_t before = live();
    PeakSampler sampler;
    work();
    return std::max(sampler.stop(), before) - before;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_PEAK_SAMPLER_H
