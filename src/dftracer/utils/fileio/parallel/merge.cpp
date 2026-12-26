// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/parallel/merge.h>
#include <dftracer/utils/runtime/io/io.h>
#include <fcntl.h>

#include <cerrno>

namespace dftracer::utils::fileio::parallel {

namespace {

constexpr std::size_t COPY_BUFFER_BYTES = 256 * 1024;

coro::CoroTask<int> stream_shard_to_fd(int out_fd, dstd::CStringView shard,
                                       dstd::Path* failed_shard) {
    const auto input_error = [&](ssize_t rc) {
        if (failed_shard) *failed_shard = dstd::Path(shard);
        return static_cast<int>(rc);
    };
    ssize_t in_fd = co_await ::dftracer::utils::runtime::io::open(shard.c_str(),
                                                                  O_RDONLY, 0);
    if (in_fd < 0) {
        DFTRACER_UTILS_LOG_ERROR("merge_shards: failed to open shard: {}",
                                 shard);
        co_return input_error(in_fd);
    }
    dstd::Vector<char> buf(COPY_BUFFER_BYTES);
    while (true) {
        auto n = co_await ::dftracer::utils::runtime::io::read(
            static_cast<int>(in_fd), buf.data(), buf.size());
        if (n == 0) break;
        if (n < 0) {
            co_await ::dftracer::utils::runtime::io::close(
                static_cast<int>(in_fd));
            DFTRACER_UTILS_LOG_ERROR("merge_shards: read failed on {}", shard);
            co_return input_error(n);
        }
        std::size_t remaining = static_cast<std::size_t>(n);
        const char* ptr = buf.data();
        while (remaining > 0) {
            auto w = co_await ::dftracer::utils::runtime::io::write(out_fd, ptr,
                                                                    remaining);
            if (w <= 0) {
                co_await ::dftracer::utils::runtime::io::close(
                    static_cast<int>(in_fd));
                DFTRACER_UTILS_LOG_ERROR(
                    "merge_shards: write failed while draining {}", shard);
                co_return w < 0 ? static_cast<int>(w) : -EIO;
            }
            remaining -= static_cast<std::size_t>(w);
            ptr += w;
        }
    }
    const auto closed =
        co_await ::dftracer::utils::runtime::io::close(static_cast<int>(in_fd));
    co_return closed < 0 ? input_error(closed) : 0;
}

}  // namespace

coro::CoroTask<int> merge_shards(dstd::CStringView target,
                                 dstd::Vector<dstd::Path> shards,
                                 dstd::Path* failed_shard) {
    if (shards.empty()) co_return 0;

    ssize_t out_fd = co_await ::dftracer::utils::runtime::io::open(
        target.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out_fd < 0) {
        DFTRACER_UTILS_LOG_ERROR("merge_shards: failed to open target: {}",
                                 target);
        co_return static_cast<int>(out_fd);
    }

    for (const auto& shard : shards) {
        const auto stream_shard_to_fd_rc = co_await stream_shard_to_fd(
            static_cast<int>(out_fd), shard, failed_shard);
        if (stream_shard_to_fd_rc != 0) {
            co_await ::dftracer::utils::runtime::io::close(
                static_cast<int>(out_fd));
            co_return stream_shard_to_fd_rc;
        }
    }

    const auto closed = co_await ::dftracer::utils::runtime::io::close(
        static_cast<int>(out_fd));
    if (closed < 0) co_return static_cast<int>(closed);

    for (const auto& shard : shards) {
        dstd::fs::remove(shard).discard();
    }
    co_return 0;
}

}  // namespace dftracer::utils::fileio::parallel
