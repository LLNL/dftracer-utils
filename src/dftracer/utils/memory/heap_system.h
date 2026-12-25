// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_HEAP_SYSTEM_H
#define DFTRACER_UTILS_MEMORY_HEAP_SYSTEM_H

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace dftracer::utils::memory::detail {

/// Sits right before the user pointer of a system block.
struct SystemHeader {
    std::uint64_t size;
    /// Bytes from the start of the C library block to the user pointer.
    std::uint32_t offset;
    std::uint16_t pool_id;
};
static_assert(sizeof(SystemHeader) == 16);

inline constexpr std::size_t SYSTEM_HEADER_SIZE = sizeof(SystemHeader);

inline SystemHeader* system_header(void* p) noexcept {
    return static_cast<SystemHeader*>(p) - 1;
}

/// Registers the fork handlers of this heap, once.
void install_system_fork_hooks() noexcept;

void* system_allocate(std::size_t size, std::size_t align);
/// Like system_allocate, but null when the memory is not available. The other
/// ends the process.
void* system_try_allocate(std::size_t size, std::size_t align);
void system_deallocate(void* p) noexcept;
void system_deallocate(void* p, std::size_t size) noexcept;

/// Resize a block from system_allocate as reallocate() describes. Ends the
/// process when the memory is not available.
void* system_reallocate(void* p, std::size_t old_size, std::size_t new_size,
                        std::size_t align);

/// A small block is charged from its thread's credit: bytes already in both
/// counters, drawn a chunk at a time within the cap. A thread holds at most
/// two chunks.
inline constexpr std::size_t SYSTEM_CREDIT_CHUNK = std::size_t{64} << 10;

/// Give the calling thread's unused credit back to the counters. Another
/// thread's credit stays where it is.
void system_return_credit() noexcept;
/// The credit no block uses yet, of every thread and of the calling one.
/// For stats and tests: no check reads them, and the sum is exact only while
/// no other thread allocates or frees.
std::size_t system_credit_total() noexcept;
std::size_t system_thread_credit() noexcept;

[[noreturn]] void abort_with(std::string_view message) noexcept;

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_HEAP_SYSTEM_H
