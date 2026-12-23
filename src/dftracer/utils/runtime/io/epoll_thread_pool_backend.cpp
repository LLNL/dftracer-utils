// SPDX-License-Identifier: MIT
#ifdef __linux__

#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/runtime/io/epoll_thread_pool_backend.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>

namespace dftracer::utils::runtime::io {

EpollThreadPoolBackend::EpollThreadPoolBackend(std::size_t pool_size,
                                               unsigned batch_threshold,
                                               IoPoolOptions pool_options)
    : ThreadPoolFileOps(pool_size, batch_threshold, pool_options) {}

EpollThreadPoolBackend::~EpollThreadPoolBackend() = default;

dstd::Result<void> EpollThreadPoolBackend::start() {
    if (auto started = pool_.start(); !started) return started;

    epoll_fd_.reset(::epoll_create1(EPOLL_CLOEXEC));
    if (!epoll_fd_.valid()) {
        DFTRACER_UTILS_LOG_ERROR(
            "{}", dstd::internal::errno_error(errno, "epoll_create1 failed")
                      .message());
        return {};
    }

    event_fd_.reset(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if (!event_fd_.valid()) {
        DFTRACER_UTILS_LOG_ERROR(
            "{}",
            dstd::internal::errno_error(errno, "eventfd failed").message());
        epoll_fd_.reset();
        return {};
    }

    // Register the eventfd with epoll for shutdown wakeup.
    struct epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = event_fd_.get();
    if (::epoll_ctl(epoll_fd_.get(), EPOLL_CTL_ADD, event_fd_.get(), &ev) < 0) {
        DFTRACER_UTILS_LOG_ERROR("{}", dstd::internal::errno_error(
                                           errno, "epoll_ctl(eventfd) failed")
                                           .message());
    }

    DFTRACER_UTILS_LOG_DEBUG(
        "epoll+threadpool backend started (epoll_fd={}, event_fd={})",
        epoll_fd_.get(), event_fd_.get());

    if (auto started = completion_thread_.start([this] { epoll_loop(); });
        !started) {
        stop();
        return started;
    }
    return {};
}

void EpollThreadPoolBackend::stop() {
    // Signal the completion thread to exit.
    completion_thread_.signal_stop();

    // Wake epoll_wait by writing to eventfd.
    if (event_fd_.valid()) {
        std::uint64_t val = 1;
        [[maybe_unused]] auto r = ::write(event_fd_.get(), &val, sizeof(val));
    }

    completion_thread_.join();
    pool_.stop();

    epoll_fd_.reset();
    event_fd_.reset();
}

void EpollThreadPoolBackend::epoll_loop() {
    constexpr int MAX_EVENTS = 64;
    struct epoll_event events[MAX_EVENTS];

    while (completion_thread_.running()) {
        int n = ::epoll_wait(epoll_fd_.get(), events, MAX_EVENTS, 100);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }

        for (int i = 0; i < n; ++i) {
            if (events[i].data.fd == event_fd_.get()) {
                // Shutdown signal -- drain the eventfd and exit.
                std::uint64_t val = 0;
                [[maybe_unused]] auto r =
                    ::read(event_fd_.get(), &val, sizeof(val));
                // Don't break immediately; process any other events first.
                continue;
            }

            // Future: dispatch socket I/O events here.
            // For now, only the eventfd is registered.
        }
    }
}

}  // namespace dftracer::utils::runtime::io

#endif  // __linux__
