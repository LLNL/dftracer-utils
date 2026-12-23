// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_READING_CACHE_H
#define DFTRACER_UTILS_MEMORY_READING_CACHE_H

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::memory::detail {

/// A slow reading and the time it was taken, held as one snapshot. A reader
/// sees a value with the time of that value, never the value of one refresh
/// under the time of another, and a refresh older than the one held is dropped.
/// A seqlock, not a mutex, so a fork cannot leave a lock held in the child.
class ReadingCache {
   public:
    explicit constexpr ReadingCache(std::uint64_t max_age) noexcept
        : max_age_(max_age) {}

    /// The held value when it is younger than the maximum age at `now`, else
    /// the result of `read()`, held with `now`. `now` is nonzero and from a
    /// monotonic clock; a refresh that took longer than the age is held with
    /// its start time.
    template <class Read>
    std::size_t get(std::uint64_t now, Read&& read) {
        std::size_t value = 0;
        if (fresh(now, value)) return value;
        value = static_cast<std::size_t>(read());
        publish(now, value);
        return value;
    }

   private:
    bool fresh(std::uint64_t now, std::size_t& value) const noexcept {
        const std::uint64_t before = seq_.load(std::memory_order_acquire);
        if ((before & 1U) != 0) return false;
        const std::uint64_t at = at_.load(std::memory_order_relaxed);
        const std::size_t held = value_.load(std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_acquire);
        if (seq_.load(std::memory_order_relaxed) != before) return false;
        if (at == 0 || (now >= at && now - at >= max_age_)) return false;
        value = held;
        return true;
    }

    void publish(std::uint64_t now, std::size_t value) noexcept {
        std::uint64_t seq = seq_.load(std::memory_order_relaxed);
        if ((seq & 1U) != 0 || !seq_.compare_exchange_strong(
                                   seq, seq + 1, std::memory_order_acquire,
                                   std::memory_order_relaxed))
            return;
        std::atomic_thread_fence(std::memory_order_release);
        if (at_.load(std::memory_order_relaxed) < now) {
            at_.store(now, std::memory_order_relaxed);
            value_.store(value, std::memory_order_relaxed);
        }
        seq_.store(seq + 2, std::memory_order_release);
    }

    const std::uint64_t max_age_;
    std::atomic<std::uint64_t> seq_{0};
    std::atomic<std::uint64_t> at_{0};
    std::atomic<std::size_t> value_{0};
};

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_READING_CACHE_H
