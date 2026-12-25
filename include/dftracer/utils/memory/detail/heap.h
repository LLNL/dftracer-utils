// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_DETAIL_HEAP_H
#define DFTRACER_UTILS_MEMORY_DETAIL_HEAP_H

#include <dftracer/utils/memory/config.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::memory {
class Pool;
class Reservation;
enum class Status : std::uint8_t;
}  // namespace dftracer::utils::memory

namespace dftracer::utils::memory::detail {

enum class Mode : std::uint8_t {
    /// Purge only memory idle for longer than the decay time.
    Decayed,
    /// Purge all idle memory of the shared cache, the calling thread's heap and
    /// heaps no thread holds. Heaps of other running threads are not reached.
    /// Their owner purges them at its slow paths or when it exits.
    All,
};

/**
 * @brief Allocate @p size bytes aligned to @p align.
 *
 * @p align is a power of two. The page heap aborts above 2 MiB. Zero @p size
 * still needs a free. Ends the process when memory is not available or the hard
 * cap would be passed. Free only with this library's deallocate().
 */
void* allocate(std::size_t size, std::size_t align);

/**
 * @brief Allocate like allocate() and charge the block to @p pool, as a Scope
 * of @p pool would, whatever the scope of the calling thread.
 *
 * The pool must be open.
 */
void* allocate(std::size_t size, std::size_t align, Pool& pool);

/**
 * @brief Allocate like allocate(size, align, pool), but name @p site as the
 * caller in the debug mode, for a wrapper such as the global operator new
 * whose own address says nothing.
 */
void* allocate_at(std::size_t size, std::size_t align, Pool& pool, void* site);

/**
 * @brief Allocate like allocate() and return null instead of ending the
 * process.
 *
 * Null means the hard cap or the operating system refused. A bad alignment
 * still aborts.
 */
void* try_allocate(std::size_t size, std::size_t align) noexcept;

/// Like try_allocate(size, align) and charged to @p pool and @p site as
/// allocate_at() does.
void* try_allocate_at(std::size_t size, std::size_t align, Pool& pool,
                      void* site) noexcept;
/// Like try_allocate_at(), and on null sets @p refusal from this
/// allocation's own failure: OverCap when the hard cap refused it, else
/// OverBudget.
void* try_allocate_at(std::size_t size, std::size_t align, Pool& pool,
                      void* site, Status& refusal) noexcept;

/// Registers every fork handler of the memory library, once, and allocates
/// nothing. A C library can hold its handler list while it runs prepare
/// handlers, so none may be registered later under a lock that one of them
/// takes. Prepare handlers run last registered first, so a lock whose holder
/// allocates registers its own handler after this call.
void install_fork_hooks() noexcept;

/// How many forks made this process since the heap's first pool use, so code
/// that runs on in a forked child can tell. A handler of the caller can run
/// before the count goes up.
std::uint32_t fork_count() noexcept;

/**
 * @brief Report that @p size bytes are not available and abort.
 *
 * The message names the hard limit variable, the cap and the backed bytes
 * when the hard cap refused the thread's last backing.
 */
[[noreturn]] void out_of_memory(std::size_t size) noexcept;

/// Charge @p bytes of anonymous memory mapped outside the heap, such as an
/// io_uring ring, within the fallible cap. Charge the whole mapping, rounded
/// up to the page. False charges nothing.
bool try_charge_mapped(std::size_t bytes) noexcept;
/// Give back what try_charge_mapped() charged.
void uncharge_mapped(std::size_t bytes) noexcept;

/// Report a byte count that overflows std::size_t and abort.
[[noreturn]] void size_overflow() noexcept;

/// Free a block from allocate(); null is a no-op.
void deallocate(void* p) noexcept;

/// Blocks handed out since the process started, a resize counted as one. Zero
/// unless the debug mode (DFTRACER_UTILS_MEMORY_DEBUG=1) is on.
std::uint64_t debug_allocation_count() noexcept;

/**
 * @brief Free a block from allocate() whose requested size is @p size.
 *
 * Debug builds abort when @p size differs from the size passed to allocate().
 */
void deallocate(void* p, std::size_t size) noexcept;

/**
 * @brief Free a block like deallocate(), for a coroutine frame.
 *
 * With constants::DEBUG_ENV on, the block is filled with the freed pattern and
 * not reused until its pool closes or the process exits. The pool counts it
 * until then. Without the debug mode this is deallocate().
 */
void deallocate_retained(void* p, std::size_t size) noexcept;

/**
 * @brief Resize a block from allocate() whose requested size is @p old_size.
 *
 * Returns @p p if it fits, else a copy of the first min(@p old_size, @p
 * new_size) bytes and frees @p p. Null @p p is allocate(). Ends the process
 * when memory is not available. Debug builds abort on a wrong @p old_size.
 */
void* reallocate(void* p, std::size_t old_size, std::size_t new_size,
                 std::size_t align);

/**
 * @brief Give idle memory back to the operating system.
 *
 * Purged memory stays mapped. Mode::All also returns the calling thread's
 * system backend credit; another thread's credit stays until it trims, parks
 * or exits. Safe to call from any thread while other threads allocate and
 * free.
 */
void trim(Mode mode) noexcept;

/**
 * @brief Set the most the hard cap keeps back from fallible requests for the
 * fatal allocations around them, 64 MiB by default. A test lowers it to see
 * an under-count that the default would hide.
 */
void set_fallible_reserve_max(std::size_t bytes) noexcept;

/**
 * @brief Give back every idle page of the calling thread's heap at once.
 *
 * For a thread about to sit idle: no other thread may purge its heap, so
 * without this its freed pages stay backed until it runs again or exits.
 */
void trim_thread() noexcept;

/**
 * @brief Give the calling thread's system heap credit back to the counters.
 *
 * For a thread about to park: credit it keeps stays counted against the hard
 * cap while it sleeps. Cheap when the thread holds none.
 */
void return_thread_credit() noexcept;

/**
 * @brief malloc and free for a C library that takes allocation hooks, such as
 * zlib-ng, zstd and libdeflate, so its memory is tracked like ours.
 *
 * c_malloc returns null when the memory is not available. c_free takes null.
 */
void* c_malloc(std::size_t size) noexcept;
void c_free(void* p) noexcept;

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_DETAIL_HEAP_H
