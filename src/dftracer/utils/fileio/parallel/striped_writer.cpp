// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/parallel/parallel_writer.h>
#include <dftracer/utils/fileio/parallel/pwrite_fully.h>
#include <dftracer/utils/runtime/io/io.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdint>

namespace dftracer::utils::fileio::parallel {

namespace {

class StripedWriter final : public ParallelWriter {
   public:
    coro::CoroTask<int> open(dstd::Path path, std::size_t worker_count,
                             bool /*gzip_extension*/,
                             coro::Scope* /*scope*/) override {
        ssize_t fd = co_await ::dftracer::utils::runtime::io::open(
            path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            DFTRACER_UTILS_LOG_ERROR("Failed to open striped output: {}",
                                     path.str());
            co_return static_cast<int>(fd);
        }
        fd_ = static_cast<int>(fd);
        output_ = make_output_file(std::move(path), fd_);
        offset_.store(0, std::memory_order_relaxed);
        per_worker_layout_.assign(std::max<std::size_t>(worker_count, 1),
                                  dstd::Vector<MemberSpan>{});
        merged_layout_.clear();
        merged_layout_built_ = false;
        co_return 0;
    }

    coro::CoroTask<int> write_header(dstd::ByteView data) override {
        co_return co_await pwrite_all(data);
    }

    coro::CoroTask<int> write_chunk(std::size_t worker_idx,
                                    dstd::ByteView data) override {
        if (data.size() == 0) co_return 0;
        const auto base =
            offset_.fetch_add(data.size(), std::memory_order_relaxed);
        // Each worker is sequential (one write_chunk in flight per worker), so
        // no lock needed when appending to its own bucket.
        if (worker_idx < per_worker_layout_.size()) {
            per_worker_layout_[worker_idx].push_back({base, data.size()});
        }
        const int rc = co_await pwrite_fully(
            fd_, reinterpret_cast<const std::uint8_t*>(data.data()),
            data.size(), static_cast<off_t>(base));
        if (rc != 0)
            DFTRACER_UTILS_LOG_ERROR("pwrite failed on {} at offset {}",
                                     output_->path.str(),
                                     static_cast<long long>(base));
        co_return rc;
    }

    coro::CoroTask<int> write_footer(dstd::ByteView data) override {
        co_return co_await pwrite_all(data);
    }

    coro::CoroTask<int> close() override {
        if (fd_ < 0) co_return 0;
        auto rc = co_await ::dftracer::utils::runtime::io::close(fd_);
        fd_ = -1;
        co_return static_cast<int>(rc);
    }

    dstd::Vector<OutputFile> output_files() const override {
        if (!output_) return {};
        return {*output_};
    }

    dstd::Optional<MemberSpan> last_member(
        std::size_t worker_idx) const override {
        if (worker_idx >= per_worker_layout_.size()) return dstd::nullopt;
        const auto& v = per_worker_layout_[worker_idx];
        if (v.empty()) return dstd::nullopt;
        return v.back();
    }

    dstd::Span<const MemberSpan> member_layout() const override {
        // Lazy merge after close: per-worker vectors -> single offset-sorted
        // vector. Caller contract: only invoked after `close()`, no concurrent
        // writers.
        if (!merged_layout_built_) {
            std::size_t total = 0;
            for (const auto& v : per_worker_layout_) total += v.size();
            merged_layout_.clear();
            merged_layout_.reserve(total);
            for (const auto& v : per_worker_layout_) {
                merged_layout_.insert(merged_layout_.end(), v.begin(), v.end());
            }
            std::sort(merged_layout_.begin(), merged_layout_.end(),
                      [](const MemberSpan& a, const MemberSpan& b) {
                          return a.offset < b.offset;
                      });
            merged_layout_built_ = true;
        }
        return dstd::Span<const MemberSpan>(merged_layout_);
    }

   private:
    coro::CoroTask<int> pwrite_all(dstd::ByteView data) {
        if (data.size() == 0) co_return 0;
        const auto base =
            offset_.fetch_add(data.size(), std::memory_order_relaxed);
        const int rc = co_await pwrite_fully(
            fd_, reinterpret_cast<const std::uint8_t*>(data.data()),
            data.size(), static_cast<off_t>(base));
        if (rc != 0)
            DFTRACER_UTILS_LOG_ERROR("pwrite failed on {} at offset {}",
                                     output_->path.str(),
                                     static_cast<long long>(base));
        co_return rc;
    }

    dstd::Optional<OutputFile> output_;
    int fd_ = -1;
    std::atomic<std::uint64_t> offset_{0};
    dstd::Vector<dstd::Vector<MemberSpan>> per_worker_layout_;
    mutable dstd::Vector<MemberSpan> merged_layout_;
    mutable bool merged_layout_built_ = false;
};

}  // namespace

dstd::UniquePtr<ParallelWriter> make_striped_writer() {
    return dstd::make_unique<StripedWriter>();
}

}  // namespace dftracer::utils::fileio::parallel
