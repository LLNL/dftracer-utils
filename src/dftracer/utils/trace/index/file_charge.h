// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_FILE_CHARGE_H
#define DFTRACER_UTILS_TRACE_INDEX_FILE_CHARGE_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::memory {
class Pool;
}  // namespace dftracer::utils::memory

namespace dftracer::utils::trace::index {

class Claim;

#if DFTRACER_UTILS_TEST_PROBES
namespace audit {
/// While set, each allowance takes an exact read as it ends. For tests.
inline std::atomic<bool> g_unit_reads{false};
/// The most a file's exact use passed its cap plus the allowances open then,
/// over those reads. For tests.
inline std::atomic<std::int64_t> g_unit_over{
    std::numeric_limits<std::int64_t>::min()};
/// Calls of FileCharge::due(). For tests.
inline std::atomic<std::uint64_t> g_due_reads{0};
/// Trims of a build's idle bytes that due() ran. For tests.
inline std::atomic<std::uint64_t> g_due_trims{0};
/// While set, each piece edge calls FileCharge::audit_pools(), which keeps
/// the most the general pool, a build's first pool and the pools below it
/// that no meter names held. For tests.
inline std::atomic<bool> g_pool_audit{false};
inline std::atomic<std::int64_t> g_general_peak{0};
inline std::atomic<std::int64_t> g_build_root_peak{0};
inline std::atomic<std::int64_t> g_unnamed_peak{0};
/// While set, FileCharge::open() refuses every unit, so each one takes the
/// build's token. For tests.
inline std::atomic<bool> g_refuse_open{false};
/// The most bytes one unit opened. For tests.
inline std::atomic<std::uint64_t> g_largest_unit{0};
}  // namespace audit

/// Runs in lift() after it reads the parent, so a test can move the parent at
/// that point.
inline std::atomic<void (*)()> g_lift_probe{nullptr};
/// Runs in publish() between its two updates. For tests.
inline std::atomic<void (*)()> g_publish_probe{nullptr};
#endif

/// What gives a file's room back when a unit of the file finds none.
class Relief {
   public:
    /// Releases what the file can give, in a fixed order, until @p want more
    /// bytes fit. No event is lost or steps out of order. The caller has no
    /// room open. @p held is the claim it has on the file's build, or null.
    /// An error is one that a release met, not a lack of room. A call from
    /// inside a release does nothing.
    virtual coro::CoroTask<dstd::Result<void>> release_for(std::uint64_t want,
                                                           Claim* held) = 0;

   protected:
    ~Relief() = default;
};

/// The memory of one file's build, measured, against its ticket. A file's
/// state lives in one pool: the meter reads that pool's counter, not what its
/// folds say they hold. A file publishes each exact read to its build,
/// whose use is the sum of its files' and the pools of the state that
/// outlives a file. A unit of work with no bound by construction opens an
/// allowance before it starts, and starts only when the measured use, the
/// allowances open and its own fit. Thread safe.
class FileCharge {
   public:
    enum class Level : std::uint8_t { Build, File };

    /// A unit's room, open until it ends. Moves, never copies.
    class Allowance {
       public:
        Allowance() noexcept = default;
        Allowance(Allowance&& o) noexcept
            : charge_(std::exchange(o.charge_, nullptr)),
              bytes_(std::exchange(o.bytes_, 0)),
              token_(std::exchange(o.token_, false)) {}
        Allowance& operator=(Allowance&& o) noexcept {
            if (this != &o) {
                end();
                charge_ = std::exchange(o.charge_, nullptr);
                bytes_ = std::exchange(o.bytes_, 0);
                token_ = std::exchange(o.token_, false);
            }
            return *this;
        }
        Allowance(const Allowance&) = delete;
        Allowance& operator=(const Allowance&) = delete;
        ~Allowance() { end(); }

        std::uint64_t bytes() const noexcept { return bytes_; }
        /// Closes the room. The unit is at its edge.
        void end() noexcept;

       private:
        friend class FileCharge;
        Allowance(FileCharge* charge, std::uint64_t bytes, bool token) noexcept
            : charge_(charge), bytes_(bytes), token_(token) {}

        FileCharge* charge_ = nullptr;
        std::uint64_t bytes_ = 0;
        bool token_ = false;
    };

    /// @p cap is the ticket's bytes, or memory::NO_SPILL_BUDGET for none.
    explicit FileCharge(std::uint64_t cap,
                        dstd::SharedPtr<FileCharge> parent = {},
                        Level level = Level::File) noexcept;
    ~FileCharge();
    FileCharge(const FileCharge&) = delete;
    FileCharge& operator=(const FileCharge&) = delete;

    /// A file: the pool its state lives in, or null once that pool goes,
    /// which takes the file's use out of its build. A build: one more pool of
    /// state that outlives a file, at most MAX_POOLS, once however many
    /// threads add it. The pool must stay open while it is measured.
    void measure(memory::Pool* pool) noexcept;
    static constexpr std::size_t MAX_POOLS = 8;
    /// Adds @p bytes to what the build uses outside every pool, or takes them
    /// back when they are below 0.
    void count_outside(std::int64_t bytes) noexcept;
    /// A build: @p trim frees what the build keeps idle and @p bytes reads how
    /// much that is, both with no wait and from any thread. A unit that does
    /// not fit trims before it is refused. @p owner must live as long as units
    /// open.
    void trim_with(std::uint64_t (*bytes)(void* owner),
                   void (*trim)(void* owner), void* owner) noexcept {
        idle_owner_ = owner;
        idle_bytes_ = bytes;
        trim_.store(trim, std::memory_order_release);
    }
    /// Frees what the build keeps idle.
    void trim_idle() noexcept;
    /// A file: unit_room() asks @p relief to release before it refuses a unit.
    /// Null for none. Only the task that runs the file's units sets and reads
    /// it.
    void relieve_with(Relief* relief) noexcept { relief_ = relief; }
    Relief* relief() const noexcept { return relief_; }
    /// The threads that may hold a pool's bytes unflushed. Call on the build.
    void set_threads(std::size_t threads) noexcept;

    /// The measured use, one load per pool, off by at most slack().
    std::uint64_t fast() const noexcept;
    /// The measured use with what every thread holds unflushed. A file
    /// publishes it to its build.
    std::uint64_t exact() noexcept;
    /// What fast() may miss.
    std::uint64_t slack() const noexcept;

    /// The file or its build is past its mark: the file should release.
    /// A file publishes its fast read to its build first. O(1) while the fast
    /// read with its slack is under the mark, else one exact read confirms it.
    /// Trims the build's idle bytes first when they pass a share of its cap.
    bool due() noexcept;
    /// Whether @p bytes more fit the cap and the build's, on the measured
    /// use. A file past its estimate takes room its build has.
    bool fits(std::uint64_t bytes) noexcept;
    /// The exact use with the open allowances is under the mark, the file's
    /// and its build's: relief can stop.
    bool under_mark() noexcept;

    /// Opens a unit's @p bytes when they fit with the open allowances: on
    /// the fast read, else on the exact one, else with room the build has.
    /// O(1) while the fast read shows room. Empty when they do not fit. Two
    /// files that open at the same moment may pass the build's cap together,
    /// by at most one unit each.
    dstd::Optional<Allowance> open(std::uint64_t bytes) noexcept;
    /// open() for a caller that cannot wait: a refusal frees what the build
    /// keeps idle and asks again, then is a MemoryBudgetExceeded error that
    /// names @p unit.
    dstd::Result<Allowance> open_now(std::uint64_t bytes,
                                     dstd::StringView unit) noexcept;
    /// For a unit past what its file can hold once the file released what it
    /// could: opens @p bytes on room the build has. The caller holds the
    /// build's token(), which the allowance gives back. Else a
    /// MemoryBudgetExceeded error that names @p unit; the token stays held.
    dstd::Result<Allowance> open_oversized(std::uint64_t bytes,
                                           dstd::StringView unit) noexcept;
    /// The one token of the build an oversized unit holds while it runs.
    coro::AsyncSemaphore& token() noexcept { return root_->token_; }

    /// The last step of the ladder, at the edge of a unit once the file
    /// released what it could. Fine when the file and its build fit, or pass
    /// them by at most @p allowance, the unit's (counted). A file past its
    /// cap while its build has room takes that room. Else
    /// MemoryBudgetExceeded, naming @p where.
    dstd::Result<void> settle(std::uint64_t allowance,
                              dstd::StringView where) noexcept;

    /// Starts relief at least @p bytes below the cap: what lands after
    /// relief starts and before it frees anything. A smaller value than the
    /// last keeps the last. At most a PIECE_ROOM_DIVISOR share of the cap.
    void set_headroom(std::uint64_t bytes) noexcept;
    /// The line relief starts at: the cap less its headroom.
    std::uint64_t mark() const noexcept {
        const std::uint64_t cap = this->cap();
        const std::uint64_t room = headroom_.load(std::memory_order_relaxed);
        return cap > room ? cap - room : 0;
    }
    const dstd::SharedPtr<FileCharge>& parent() const noexcept {
        return parent_;
    }
    std::uint64_t cap() const noexcept {
        return cap_.load(std::memory_order_relaxed);
    }
    /// The allowances open now.
    std::uint64_t open_bytes() const noexcept {
        return open_.load(std::memory_order_relaxed);
    }
    /// The most an exact read saw.
    std::uint64_t peak() const noexcept {
        return peak_.load(std::memory_order_relaxed);
    }
#if DFTRACER_UTILS_TEST_PROBES
    /// Reads the general pool, the build's first pool and the pools below it
    /// that no meter names, and keeps the most each held in
    /// audit::g_general_peak, g_build_root_peak and g_unnamed_peak.
    void audit_pools() noexcept;
#endif

   private:
    template <class Read>
    std::uint64_t sum_pools(Read read) const noexcept;
    std::uint64_t pool_fast() const noexcept;
    std::uint64_t pool_exact() const noexcept;
    // Publishes the use of a file to its build.
    void publish(std::uint64_t used) noexcept;
    void note_peak(std::uint64_t used) noexcept;
    // Whether `bytes` more fit with the open allowances when `used` is the
    // use, here and in the build.
    bool room_for(std::uint64_t used, std::uint64_t bytes) const noexcept;
    std::uint64_t parent_fast() const noexcept;
    // What the files of a build published, at least 0.
    std::uint64_t files() const noexcept;
    std::uint64_t outside() const noexcept;
    dstd::Unexpected<dstd::Error> refused(std::uint64_t build_used,
                                          std::uint64_t bytes,
                                          dstd::StringView unit) const noexcept;
    // Raises a file's cap to `need` and a quarter more when its build, read
    // exactly, has that room. Retries when another file moved the cap.
    bool lift(std::uint64_t need) noexcept;
    Allowance grant(std::uint64_t bytes, bool token) noexcept;
    void close(std::uint64_t bytes, bool token) noexcept;

    std::atomic<std::uint64_t> cap_;
    std::atomic<std::uint64_t> headroom_{0};
    const dstd::SharedPtr<FileCharge> parent_;
    const Level level_;
    // The charge of the build this one is in, itself when it has no parent.
    FileCharge* const root_;
    std::array<std::atomic<memory::Pool*>, MAX_POOLS> pools_{};
    std::atomic<std::size_t> pool_count_{0};
    std::atomic<std::uint64_t> published_{0};
    // A build: the sum its files published. Two publishes of one file may
    // add in the other order than they exchanged, so it is below 0 for a
    // moment.
    std::atomic<std::int64_t> files_{0};
    std::atomic<std::int64_t> outside_{0};
    std::atomic<void (*)(void*)> trim_{nullptr};
    std::uint64_t (*idle_bytes_)(void*) = nullptr;
    void* idle_owner_ = nullptr;
    Relief* relief_ = nullptr;
    std::atomic<std::uint64_t> open_{0};
    std::atomic<std::uint64_t> peak_{0};
    std::atomic<std::uint64_t> threads_{1};
    coro::AsyncSemaphore token_{1};
};

/// The bytes of a spill run of @p base bytes after @p runs runs: it doubles
/// every SPILL_RUNS_PER_DOUBLING runs, up to MAX_SPILL_DOUBLINGS times, so a
/// tier writes few large runs.
std::uint64_t doubled_run_bytes(std::uint64_t base, std::size_t runs) noexcept;

/// The units that passed a cap by at most their allowance, and the times a
/// file past its cap took room from its build, over the process.
std::uint64_t passed_items() noexcept;
std::uint64_t extended_caps() noexcept;

}  // namespace dftracer::utils::trace::index

#endif  // DFTRACER_UTILS_TRACE_INDEX_FILE_CHARGE_H
