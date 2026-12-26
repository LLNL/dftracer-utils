// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_READER_INTERNAL_STREAMS_GZIP_STREAM_H
#define DFTRACER_UTILS_TRACE_READER_INTERNAL_STREAMS_GZIP_STREAM_H

#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/reader/error.h>
#include <dftracer/utils/trace/reader/internal/inflater.h>
#include <dftracer/utils/trace/reader/internal/streams/stream.h>

#include <algorithm>
#include <cinttypes>
#include <cstring>

namespace dftracer::utils::trace::reader::internal {

class GzipStream : public StreamBase {
   protected:
    dstd::File fd_;
    mutable off_t file_offset_ = 0;
    mutable ReaderInflater inflater_;
    std::size_t current_position_;
    std::size_t target_end_bytes_;
    std::size_t max_file_bytes_;
    bool is_active_;
    bool is_finished_;
    bool decompression_initialized_;
    bool use_member_;
    bool small_window_ = false;
    /// The stream starts at a restart piece whose first byte is inside a line.
    bool mid_line_start_ = false;

    // Less frequently accessed members
    dstd::Path current_gz_path_;
    dftracer::utils::trace::index::gzip::CheckpointIndexer *indexer_ = nullptr;
    std::size_t start_bytes_;
    dftracer::utils::trace::index::gzip::GzipMemberRecord member_;

    // Backing buffer and copy-based read cursor, shared by the copy-drain
    // read_async(char*, size_t) below. Derived classes fill buffer_ via their
    // zero-copy read_async() override.
    static constexpr std::size_t DEFAULT_BUFFER_SIZE = 64 * 1024;  // 64KB
    dstd::RawBuffer<char> buffer_;
    std::size_t valid_bytes_;
    std::size_t buffer_pos_;  // Current position in buffer for copy-based reads

   public:
    explicit GzipStream(std::size_t buffer_size = DEFAULT_BUFFER_SIZE)
        : StreamBase(),
          file_offset_(0),
          current_position_(0),
          target_end_bytes_(0),
          max_file_bytes_(0),
          is_active_(false),
          is_finished_(false),
          decompression_initialized_(false),
          use_member_(false),
          start_bytes_(0),
          buffer_(buffer_size),
          valid_bytes_(0),
          buffer_pos_(0) {}

    virtual ~GzipStream() { reset(); }

    bool matches(dstd::PathView gz_path, std::size_t /*start_bytes*/,
                 std::size_t end_bytes) const {
        // Reuse the stream if same file and same end position.
        // For POSIX-style sequential reads, the stream continues from
        // current_position_ regardless of start_bytes (which is unused).
        return current_gz_path_.str() == gz_path.str() &&
               target_end_bytes_ == end_bytes;
    }

    bool done() const override { return is_finished_; }

    void set_small_window(bool v) { small_window_ = v; }

    coro::CoroTask<dstd::Result<dstd::Span<const char>>> read_async() override =
        0;

    // Copy-drain adapter over the zero-copy read_async(): serves the caller's
    // buffer from buffer_, refilling via the derived read_async() when empty.
    coro::CoroTask<dstd::Result<std::size_t>> read_async(
        char *buffer, std::size_t buffer_size) override {
        dstd::bits::prefetch_write(buffer);

        // Check if we have unconsumed data from previous read
        if (buffer_pos_ < valid_bytes_) {
            std::size_t remaining = valid_bytes_ - buffer_pos_;
            std::size_t copy_size = std::min(remaining, buffer_size);
            std::memcpy(buffer, buffer_.data() + buffer_pos_, copy_size);
            buffer_pos_ += copy_size;

            DFTRACER_UTILS_LOG_DEBUG(
                "Copied {} bytes from existing buffer (pos {}/{})", copy_size,
                buffer_pos_, valid_bytes_);

            co_return copy_size;
        }

        // Buffer exhausted, get new chunk via zero-copy read
        auto chunk = co_await read_async();
        if (!chunk.has_value()) {
            co_return chunk.error();
        }
        const dstd::Span<const char> span = *chunk;
        if (span.empty()) {
            co_return std::size_t{0};
        }

        // Update our tracking of the buffer state
        valid_bytes_ = span.size();
        buffer_pos_ = 0;

        std::size_t copy_size = std::min(valid_bytes_, buffer_size);
        std::memcpy(buffer, span.data(), copy_size);
        buffer_pos_ = copy_size;

        DFTRACER_UTILS_LOG_DEBUG(
            "Got new chunk via zero-copy, copied {} bytes (total in buffer: "
            "{})",
            copy_size, valid_bytes_);

        co_return copy_size;
    }

    void reset() override {
        current_gz_path_ = {};
        indexer_ = nullptr;
        start_bytes_ = 0;
        current_position_ = 0;
        target_end_bytes_ = 0;
        max_file_bytes_ = 0;
        is_active_ = false;
        is_finished_ = false;
        fd_.close().discard();
        file_offset_ = 0;
        inflater_.reset();
        member_ = dftracer::utils::trace::index::gzip::GzipMemberRecord();
        use_member_ = false;
        mid_line_start_ = false;
        decompression_initialized_ = false;
    }

   protected:
    dstd::Result<dstd::File> open_file(dstd::PathView path) {
        auto file = dstd::File::open(path, {});
        if (!file) {
            return reader_error<ReaderErrorType::FileIoError,
                                "Failed to open file: {}: {}">(
                path.str(), file.error().message());
        }
        file->advise(dstd::Advice::Sequential).discard();
        return std::move(*file);
    }

    /// Records the request only. Opening and seeking happen on the first
    /// read, so a stream is built without blocking a caller who is going to
    /// await the data anyway.
    void initialize(dstd::Path gz_path, std::size_t start_bytes,
                    std::size_t end_bytes,
                    dftracer::utils::trace::index::gzip::CheckpointIndexer
                        &indexer) override {
        if (is_active_) {
            reset();
        }
        current_gz_path_ = std::move(gz_path);
        start_bytes_ = start_bytes;
        target_end_bytes_ = end_bytes;
        indexer_ = &indexer;
        max_file_bytes_ = indexer.max_bytes();
        is_active_ = true;
        is_finished_ = false;
    }

    coro::CoroTask<dstd::Result<void>> ensure_initialized() {
        if (decompression_initialized_ || !is_active_)
            co_return dstd::Result<void>{};

        auto opened = open_file(current_gz_path_);
        if (!opened.has_value()) co_return opened.error();
        fd_ = std::move(*opened);
        file_offset_ = 0;

        // Share member decodes across concurrent readers when a process-level
        // cache is configured (server). Keyed by a stable per-path token so
        // different fds to the same file coalesce.
        if (auto *cache =
                small_window_ ? nullptr : global_member_decode_cache()) {
            inflater_.set_cache(
                cache, dstd::Hash<dstd::StringView>{}(current_gz_path_.str()));
        }

        if (indexer_) {
            inflater_.set_member_bound(
                small_window_ ? 0 : indexer_->checkpoint_size());
            inflater_.set_index_hint(indexer_->piece_heads());
            inflater_.set_file_end(indexer_->compressed_end());
        }

        // A range starting past the end of the file yields nothing, so skip
        // the seek entirely rather than decoding up to EOF to discover that.
        if (max_file_bytes_ > 0 && start_bytes_ >= max_file_bytes_) {
            is_finished_ = true;
            decompression_initialized_ = true;
            co_return dstd::Result<void>{};
        }

        // Inlined rather than a helper coroutine: GCC 12's coroutine frontend
        // miscompiles this small frame's resume-index dispatch, so the co_await
        // stays in the caller's frame. See docs/concepts/coroutine-caveats.
        use_member_ = false;
        if (indexer_ && indexer_->find_member(start_bytes_, member_)) {
            use_member_ = co_await inflater_.seek_to_member(
                fd_.native_handle(), file_offset_, member_, member_window(),
                expected_out_bytes());
            mid_line_start_ = use_member_ && piece_starts_mid_line();
            if (use_member_)
                DFTRACER_UTILS_LOG_DEBUG(
                    "Using member {} at uncompressed offset {} for target {}",
                    member_.member_idx, member_.uc_offset, start_bytes_);
        }

        if (!use_member_ &&
            member_.kind !=
                dftracer::utils::trace::index::gzip::GzipRecordKind::Member) {
            co_return reader_error<ReaderErrorType::CompressionError,
                                   "Failed to start at a restart point of {}">(
                current_gz_path_.str());
        }
        if (!use_member_) {
            const auto initialize_ok = co_await inflater_.initialize(
                fd_.native_handle(), file_offset_, 0,
                common::constants::indexer::ZLIB_GZIP_WINDOW_BITS,
                expected_out_bytes());
            if (!initialize_ok) {
                co_return reader_error(ReaderErrorType::CompressionError,
                                       "Failed to initialize inflater");
            }
        }

        decompression_initialized_ = true;
        auto initialized = co_await on_initialized();
        if (!initialized.has_value()) co_return initialized.error();
        co_return dstd::Result<void>{};
    }

    /// Hook for derived streams to seek to their own start once the base
    /// stream is positioned.
    virtual coro::CoroTask<dstd::Result<void>> on_initialized() {
        co_return dstd::Result<void>{};
    }

    /// Uncompressed offset the stream sits at right after a seek, and the
    /// base every skip measures from. Derived streams must ask here rather
    /// than reach for the member record directly.
    std::size_t seek_anchor_offset() const { return member_.uc_offset; }

    coro::CoroTask<void> skip(std::size_t target_position) {
        std::size_t current_pos = seek_anchor_offset();
        if (target_position > current_pos) {
            co_await inflater_.skip_bytes(fd_.native_handle(), file_offset_,
                                          target_position - current_pos);
        }
    }

    bool is_at_target_end() const {
        return current_position_ >= target_end_bytes_;
    }

    /// A restart piece starts where the inflater stopped, and the byte before
    /// it is the last of its window. It is inside a line unless that byte is a
    /// newline.
    bool piece_starts_mid_line() const {
        if (member_.kind !=
            dftracer::utils::trace::index::gzip::GzipRecordKind::Restart)
            return false;
        const dstd::String window = member_window();
        return window.empty() || window.back() != '\n';
    }

    dstd::String member_window() const {
        using dftracer::utils::trace::index::gzip::GzipRecordKind;
        return member_.kind == GzipRecordKind::Restart
                   ? indexer_->restart_window(member_.member_idx)
                   : dstd::String();
    }

    // Decode-buffer size hint (uncompressed span); 0 for an unbounded end.
    std::size_t expected_out_bytes() const {
        if (target_end_bytes_ <= start_bytes_) return 0;
        const std::size_t span = target_end_bytes_ - start_bytes_;
        if (max_file_bytes_ == 0 || span > max_file_bytes_) return 0;
        return span;
    }

    coro::CoroTask<dstd::Result<void>> restart_compression() {
        inflater_.reset();
        if (use_member_) {
            // GCC 12 lays the frame out differently in the ramp and the
            // actor when a temporary lives in the condition of an `if` across
            // the co_await, so the result goes through a local.
            const bool restarted = co_await inflater_.seek_to_member(
                fd_.native_handle(), file_offset_, member_, member_window(),
                expected_out_bytes());
            if (!restarted) {
                co_return reader_error(ReaderErrorType::CompressionError,
                                       "Failed to reinitialize from member");
            }
        } else {
            const auto initialize_ok = co_await inflater_.initialize(
                fd_.native_handle(), file_offset_, 0,
                common::constants::indexer::ZLIB_GZIP_WINDOW_BITS,
                expected_out_bytes());
            if (!initialize_ok) {
                co_return reader_error(ReaderErrorType::CompressionError,
                                       "Failed to initialize inflater");
            }
        }
        co_return dstd::Result<void>{};
    }
};

}  // namespace dftracer::utils::trace::reader::internal

#endif  // DFTRACER_UTILS_TRACE_READER_INTERNAL_STREAMS_GZIP_STREAM_H
