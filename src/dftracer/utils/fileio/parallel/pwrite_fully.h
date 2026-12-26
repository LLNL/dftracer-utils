// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_PARALLEL_PWRITE_FULLY_H
#define DFTRACER_UTILS_FILEIO_PARALLEL_PWRITE_FULLY_H

#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/runtime/io/io.h>

#include <cerrno>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::fileio::parallel {

/// Drain a full buffer to fd at the given absolute offset via pwrite, retrying
/// short writes. Returns 0 on success, negative errno on error, which the
/// caller logs with its path.
inline coro::CoroTask<int> pwrite_fully(int fd, const std::uint8_t* bytes,
                                        std::size_t size, off_t offset) {
    std::size_t written = 0;
    while (written < size) {
        auto n = co_await ::dftracer::utils::runtime::io::pwrite(
            fd, bytes + written, size - written,
            offset + static_cast<off_t>(written));
        if (n <= 0) co_return n < 0 ? static_cast<int>(n) : -EIO;
        written += static_cast<std::size_t>(n);
    }
    co_return 0;
}

}  // namespace dftracer::utils::fileio::parallel

#endif  // DFTRACER_UTILS_FILEIO_PARALLEL_PWRITE_FULLY_H
