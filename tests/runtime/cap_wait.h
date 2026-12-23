// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_RUNTIME_CAP_WAIT_H
#define DFTRACER_UTILS_TESTS_RUNTIME_CAP_WAIT_H

// Plumbing for tests in which a reservation waits for room under the hard cap
// while blocks on another thread hold it.

#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <thread>
#include <utility>

namespace dftracer::utils::cap_wait {

constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::size_t KIB = std::size_t{1} << 10;

/// Polls @p done until it holds or @p limit passes.
template <class Fn>
bool until(Fn done,
           std::chrono::milliseconds limit = std::chrono::seconds(30)) {
    const auto end = dstd::steady_now() + limit;
    while (!done()) {
        if (dstd::steady_now() > end) return false;
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    return true;
}

/// A thread that is no worker. It runs one step at a time and is blocked
/// between two steps, so what its heap keeps stays there.
class StepThread {
   public:
    StepThread() : thread_([this] { loop(); }) {}
    ~StepThread() { join(); }
    StepThread(const StepThread&) = delete;
    StepThread& operator=(const StepThread&) = delete;

    /// Runs @p step on the thread and returns when it ended.
    void run(dstd::Function<void()> step) {
        std::unique_lock<std::mutex> lock(mutex_);
        step_ = std::move(step);
        ready_ = true;
        cv_.notify_all();
        cv_.wait(lock, [this] { return !ready_; });
    }
    /// The thread exits.
    void join() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
            cv_.notify_all();
        }
        thread_.join();
    }

   private:
    void loop() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (true) {
            cv_.wait(lock, [this] { return ready_ || stop_; });
            if (!ready_) return;
            step_();
            ready_ = false;
            cv_.notify_all();
        }
    }

    std::mutex mutex_;
    std::condition_variable cv_;
    dstd::Function<void()> step_;
    bool ready_ = false;
    bool stop_ = false;
    dstd::Thread thread_;
};

/// A hard cap, open to fallible requests as a whole, that leaves @p room
/// beside the backed bytes and the open reservations. No cap after.
struct CapRoom {
    explicit CapRoom(std::size_t room) {
        memory::detail::set_fallible_reserve_max(0);
        memory::Config c;
        c.budget = 1024 * MIB;
        c.hard_cap = memory::NO_HARD_CAP;
        memory::configure(c);
        memory::detail::trim(memory::detail::Mode::All);
        memory::detail::set_hard_cap(memory::detail::backed_total() +
                                     memory::detail::admitted_reservations() +
                                     room);
    }
    ~CapRoom() {
        memory::configure(memory::Config{});
        memory::detail::set_fallible_reserve_max(64 * MIB);
    }
    CapRoom(const CapRoom&) = delete;
    CapRoom& operator=(const CapRoom&) = delete;
};

/// A short stall window until destruction.
struct StallWindow {
    explicit StallWindow(std::chrono::milliseconds window) {
        memory::detail::set_cap_stall_ms(
            static_cast<std::uint64_t>(window.count()));
    }
    ~StallWindow() { memory::detail::set_cap_stall_ms(0); }
    StallWindow(const StallWindow&) = delete;
    StallWindow& operator=(const StallWindow&) = delete;
};

/// Touched blocks of one size. free_all() and the allocation run on the
/// calling thread.
class Blocks {
   public:
    Blocks() = default;
    ~Blocks() { free_all(); }
    Blocks(const Blocks&) = delete;
    Blocks& operator=(const Blocks&) = delete;

    void add(std::size_t count, std::size_t size) {
        list_.reserve(list_.size() + count);
        for (std::size_t i = 0; i < count; ++i) {
            auto* p = static_cast<char*>(memory::detail::allocate(size, 16));
            for (std::size_t at = 0; at < size; at += 4096) p[at] = 1;
            list_.push_back(p);
        }
    }
    void free_all() {
        for (void* p : list_) memory::detail::deallocate(p);
        list_.clear();
    }

   private:
    dstd::Vector<void*> list_;
};

/// SPANS spans of the calling thread's page heap, each with 3 MiB that
/// `idle` holds and a run beside it that `live` keeps, so a span never empties
/// and only its own thread can give the freed runs back.
constexpr std::size_t SPANS = 10;
inline void fill_spans(Blocks& idle, Blocks& live) {
    for (std::size_t i = 0; i < SPANS; ++i) {
        idle.add(3, MIB);
        live.add(1, 15 * 64 * KIB);
    }
}

}  // namespace dftracer::utils::cap_wait

#endif  // DFTRACER_UTILS_TESTS_RUNTIME_CAP_WAIT_H
