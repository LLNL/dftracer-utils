// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_PARALLEL_PARALLEL_WRITER_H
#define DFTRACER_UTILS_FILEIO_PARALLEL_PARALLEL_WRITER_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/parallel/layout.h>
#include <dftracer/utils/fileio/parallel/output_file.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::coro {
class Scope;
}  // namespace dftracer::utils::coro

namespace dftracer::utils::fileio::parallel {

/// Parallel file writer interface. Concrete impls (striped, sharded) hide the
/// on-disk layout; for gzip output the caller must feed standalone gzip
/// members so chunks stay valid at any offset. I/O calls return zero on success
/// and negative errno on failure.
class ParallelWriter {
   public:
    virtual ~ParallelWriter() = default;

    /// Create/truncate backing storage. `scope` may be null for layouts that
    /// don't spawn internal coroutines; padded-striped requires a non-null
    /// scope that outlives close().
    virtual coro::CoroTask<int> open(dstd::Path path, std::size_t worker_count,
                                     bool gzip_extension,
                                     coro::Scope* scope) = 0;

    /// Prologue, written before any worker chunk.
    virtual coro::CoroTask<int> write_header(dstd::ByteView data) = 0;

    /// Striped: placed at an atomic offset. Sharded: appended to shard N.
    virtual coro::CoroTask<int> write_chunk(std::size_t worker_idx,
                                            dstd::ByteView data) = 0;

    /// Epilogue, written after all workers drain.
    virtual coro::CoroTask<int> write_footer(dstd::ByteView data) = 0;

    virtual coro::CoroTask<int> close() = 0;

    /// The shard of a failed write, or of a failed open or close when
    /// no worker is given. Empty for a single output file.
    virtual dstd::PathView failed_shard(
        dstd::Optional<std::size_t> = dstd::nullopt) const {
        return {};
    }

    /// The files that open() made or cut to zero, so none for a file that it
    /// could not open. One for striped, N (in read order) for sharded.
    virtual dstd::Vector<OutputFile> output_files() const = 0;

    /// Per-write_chunk layout entry: byte offset + length of one independently
    /// decompressable gzip member (or raw chunk for non-gzip layouts).
    struct MemberSpan {
        std::uint64_t offset;
        std::uint64_t length;
    };

    /// Member offsets recorded by `write_chunk`, sorted by ascending offset.
    /// Returned span is owned by the writer; valid until destruction.
    /// Must be called after `close()` (no concurrent writes).
    /// Empty for layouts that don't expose member boundaries.
    virtual dstd::Span<const MemberSpan> member_layout() const { return {}; }

    /// Span of the most recent `write_chunk(worker_idx, ...)` call on this
    /// worker. Caller must invoke immediately after `co_await write_chunk()`
    /// returns; subsequent calls overwrite. For sharded layouts the offset
    /// is shard-local; remap with `shard_base_offsets()` after close.
    virtual dstd::Optional<MemberSpan> last_member(
        std::size_t /*worker_idx*/) const {
        return dstd::nullopt;
    }

    /// Per-worker base offset to add to a shard-local `MemberSpan.offset` to
    /// get the merged-file offset. Empty by default (no remap needed for
    /// single-stream layouts). Call after `close()`.
    virtual dstd::Vector<std::uint64_t> shard_base_offsets() const {
        return {};
    }
};

struct WriterConfig {
    FileLayout layout = FileLayout::Striped;
    std::size_t stripe_size = 0;  ///< PFS stripe; 0 disables padded layout
    bool gzip = false;
};

dstd::UniquePtr<ParallelWriter> make_writer(const WriterConfig& cfg);
dstd::UniquePtr<ParallelWriter> make_striped_writer();
dstd::UniquePtr<ParallelWriter> make_sharded_writer();
dstd::UniquePtr<ParallelWriter> make_padded_striped_writer(
    std::size_t stripe_size);

/// Everything needed to build a writer for a target path in one place.
struct WriterRequest {
    dstd::Path path;
    std::size_t baseline_workers;
    std::size_t default_flush_bytes;
    std::size_t buffer_headroom_bytes;
    bool gzip;
};

/// A configured (but not yet opened) writer plus the resolved layout and
/// sizing, so the caller can open() with the right worker count and remap
/// member offsets.
struct ConfiguredWriter {
    dstd::UniquePtr<ParallelWriter> writer;
    LayoutInfo layout;  ///< resolved layout (striped-with-no-stripe -> sharded)
    WriterSizing sizing;  ///< worker_count / flush_threshold / buffer_capacity
};

/// Detect the target filesystem's layout, apply the padded-vs-atomic gate and
/// sizing policy, and build the matching writer - the whole detect_layout +
/// compute_writer_sizing + make_writer dance in one call. The caller still
/// opens the writer (it owns the scope and gzip-extension choice).
ConfiguredWriter make_writer_for_path(const WriterRequest& req);

}  // namespace dftracer::utils::fileio::parallel

#endif  // DFTRACER_UTILS_FILEIO_PARALLEL_PARALLEL_WRITER_H
