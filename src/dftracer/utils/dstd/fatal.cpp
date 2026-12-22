// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <cstdio>
#include <cstdlib>

#if __has_include(<execinfo.h>)
#include <execinfo.h>
#include <unistd.h>
#define DFTRACER_UTILS_DSTD_HAS_BACKTRACE 1
#endif

namespace dftracer::utils::dstd {

namespace {
constexpr int FRAME_LIMIT = 64;
}  // namespace

void fatal(StringView what, StringView detail) noexcept {
    const int fd = memory::detail::fatal_fd();
    std::fflush(stderr);
    const int what_size = static_cast<int>(what.size());
    if (!detail.empty()) {
        ::dprintf(fd, "dftracer-utils fatal: %.*s: %.*s\n", what_size,
                  what.data(), static_cast<int>(detail.size()), detail.data());
    } else {
        ::dprintf(fd, "dftracer-utils fatal: %.*s\n", what_size, what.data());
    }
#ifdef DFTRACER_UTILS_DSTD_HAS_BACKTRACE
    void* frames[FRAME_LIMIT];
    const int count = ::backtrace(frames, FRAME_LIMIT);
    ::backtrace_symbols_fd(frames, count, fd);
#endif
    std::abort();
}

}  // namespace dftracer::utils::dstd
