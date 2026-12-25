// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_PLUGIN_FILEIO_H
#define DFTRACER_UTILS_PLUGINS_PLUGIN_FILEIO_H

#include <dftracer/utils/dataframe/plugin_error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/plugin/async.h>
#include <dftracer/utils/plugins/plugin/map.h>
#include <dftracer/utils/plugins/plugin/types.h>

#include <coroutine>
#include <cstdint>
#include <utility>

namespace dftracer::utils::plugins {

/// An @ref AsyncOp whose awaited result is built from the task's status.
/// Awaiting it fails the @ref dftracer::utils::plugins::Task as the op does;
/// `co_await v.expected()` gives a @ref dstd::Result instead.
template <class T, class Finish>
class [[nodiscard]] AsyncValue {
   public:
    AsyncValue(AsyncOp op, Finish finish)
        : op_(std::move(op)), finish_(std::move(finish)) {}

    detail::Settled<AsyncValue> expected() & noexcept {
        return detail::Settled<AsyncValue>(*this);
    }
    detail::Settled<AsyncValue> expected() && noexcept {
        return detail::Settled<AsyncValue>(*this);
    }

    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<Task::promise_type> h) noexcept {
        op_.await_suspend(h);
    }
    T await_resume() { return finish_(op_.settle_status()); }

    bool resolved() const noexcept { return op_.resolved(); }
    dstd::Result<T> resume_expected() {
        DFTRACER_UTILS_TRY_VOID(op_.resume_expected());
        return finish_(op_.settle_status());
    }

   private:
    AsyncOp op_;
    Finish finish_;
};

namespace detail {

/// The open reader of the fileio service and the slot its batches land in,
/// shared by @ref LineReader and @ref ChunkReader. Closes in the destructor.
template <class Raw, class Slot, void (*dftu_svc_fileio::*Close)(void*, Raw*)>
class ReaderState {
   public:
    ReaderState() = default;
    ReaderState(ReaderState&& o) noexcept
        : h_(o.h_),
          ctx_(o.ctx_),
          e_(o.e_),
          r_(std::exchange(o.r_, nullptr)),
          slot_(std::move(o.slot_)) {}
    ReaderState& operator=(ReaderState&& o) noexcept {
        if (this != &o) {
            close();
            h_ = o.h_;
            ctx_ = o.ctx_;
            e_ = o.e_;
            r_ = std::exchange(o.r_, nullptr);
            slot_ = std::move(o.slot_);
        }
        return *this;
    }
    ReaderState(const ReaderState&) = delete;
    ReaderState& operator=(const ReaderState&) = delete;
    ~ReaderState() { close(); }

    void close() noexcept {
        if (r_ != nullptr) (e_->*Close)(h_->h, r_);
        r_ = nullptr;
    }

    explicit operator bool() const noexcept { return r_ != nullptr; }

   protected:
    ReaderState(const dftu_plugin_host* h, dftu_ctx* ctx,
                const dftu_svc_fileio* e, Raw* r)
        : h_(h), ctx_(ctx), e_(e), r_(r), slot_(dstd::make_unique<Slot>()) {}

    const dftu_plugin_host* h_ = nullptr;
    dftu_ctx* ctx_ = nullptr;
    const dftu_svc_fileio* e_ = nullptr;
    Raw* r_ = nullptr;
    dstd::UniquePtr<Slot> slot_;
};

}  // namespace detail

/// Up to `max_lines` lines of a @ref LineReader, borrowed from the host until
/// the next `next()` or the close of that reader.
class LineBatch {
   public:
    class Iterator {
       public:
        dstd::StringView operator*() const {
            return dstd::StringView(static_cast<const char*>(p_->data),
                                    static_cast<std::size_t>(p_->len));
        }
        Iterator& operator++() {
            ++p_;
            return *this;
        }
        bool operator!=(const Iterator& other) const { return p_ != other.p_; }

       private:
        friend class LineBatch;

        explicit Iterator(const dftu_bytes* p) : p_(p) {}

        const dftu_bytes* p_;
    };

    /// The 1-based number of the first line.
    std::uint64_t first_line() const noexcept { return raw_.first_line; }
    std::size_t size() const noexcept { return raw_.count; }
    dstd::StringView operator[](std::size_t i) const {
        return *Iterator(raw_.lines + i);
    }
    Iterator begin() const { return Iterator(raw_.lines); }
    Iterator end() const { return Iterator(raw_.lines + raw_.count); }

   private:
    friend class LineReader;

    explicit LineBatch(const dftu_line_batch& raw) : raw_(raw) {}

    dftu_line_batch raw_;
};

/// Reads the lines of a plain or gzip file in batches. `co_await next()` gives
/// the next batch, or nullopt at the end of the file. Closes in the
/// destructor. One `next()` at a time.
class LineReader : public detail::ReaderState<dftu_line_reader, dftu_line_batch,
                                              &dftu_svc_fileio::lines_close> {
   public:
    LineReader() = default;

    /// The batch is valid until the next `next()` or `close()`. A read error
    /// fails the await.
    auto next(std::uint32_t max_lines = 0) {
        dftu_task* t = nullptr;
        const dftu_status st =
            e_->lines_next(ctx_, h_->h, r_, max_lines, slot_.get(), &t);
        const dftu_line_batch* slot = slot_.get();
        auto finish = [slot](dftu_status status) {
            return status == DFTU_END
                       ? dstd::Optional<LineBatch>()
                       : dstd::Optional<LineBatch>(LineBatch(*slot));
        };
        return AsyncValue<dstd::Optional<LineBatch>, decltype(finish)>(
            detail::started(h_, st, t), finish);
    }

   private:
    friend class Fileio;
    LineReader(const dftu_plugin_host* h, dftu_ctx* ctx,
               const dftu_svc_fileio* e, dftu_line_reader* r)
        : ReaderState(h, ctx, e, r) {}
};

/// Reads a file in chunks. `co_await next()` gives the next chunk, borrowed
/// until the next `next()` or the close, or nullopt at the end of the file.
/// Closes in the destructor. One `next()` at a time.
class ChunkReader : public detail::ReaderState<dftu_chunk_reader, dftu_bytes,
                                               &dftu_svc_fileio::chunks_close> {
   public:
    ChunkReader() = default;

    auto next() {
        dftu_task* t = nullptr;
        const dftu_status st =
            e_->chunks_next(ctx_, h_->h, r_, slot_.get(), &t);
        const dftu_bytes* slot = slot_.get();
        auto finish = [slot](dftu_status status) {
            using Chunk = dstd::Optional<dstd::StringView>;
            return status == DFTU_END
                       ? Chunk()
                       : Chunk(dstd::StringView(
                             static_cast<const char*>(slot->data),
                             static_cast<std::size_t>(slot->len)));
        };
        return AsyncValue<dstd::Optional<dstd::StringView>, decltype(finish)>(
            detail::started(h_, st, t), finish);
    }

   private:
    friend class Fileio;
    ChunkReader(const dftu_plugin_host* h, dftu_ctx* ctx,
                const dftu_svc_fileio* e, dftu_chunk_reader* r)
        : ReaderState(h, ctx, e, r) {}
};

/// Options of @ref Fileio::gz; 0 is the library default.
struct GzOptions {
    std::int32_t level = 0;
    std::uint64_t member_size = 0;
    std::uint32_t workers = 0;
};

namespace detail {

/// @see GzSummary: the only code that names a summary slot.
struct GzSummaryAccess;

}  // namespace detail

/// What a @ref GzWriter::close reports: the files, members, lines and bytes it
/// wrote.
class GzSummary {
   public:
    std::uint64_t parts() const noexcept { return raw_.parts; }
    std::uint64_t members() const noexcept { return raw_.members; }
    std::uint64_t lines() const noexcept { return raw_.lines; }
    /// Uncompressed bytes.
    std::uint64_t uc_bytes() const noexcept { return raw_.uc_bytes; }
    /// Compressed bytes.
    std::uint64_t c_bytes() const noexcept { return raw_.c_bytes; }

   private:
    friend struct detail::GzSummaryAccess;

    dftu_gz_summary raw_{};
};
static_assert(sizeof(GzSummary) == sizeof(dftu_gz_summary));

namespace detail {

struct GzSummaryAccess {
    static dftu_gz_summary* raw(GzSummary& summary) noexcept {
        return &summary.raw_;
    }
};

}  // namespace detail

/// A gzip line writer. `co_await open()` once, then `append()` whole lines and
/// `co_await close()` for the summary. The host owns the writer: one that is
/// not closed is aborted at the end of the fold and its files are removed.
class GzWriter {
   public:
    GzWriter() = default;
    GzWriter(GzWriter&&) noexcept = default;
    GzWriter(const GzWriter&) = delete;
    GzWriter& operator=(const GzWriter&) = delete;

    /// The task that opens the file; co_await it before `append()`. It can be
    /// taken once.
    AsyncOp open() {
        AsyncOp op = std::move(*open_op_);
        open_op_.reset();
        return op;
    }

    /// Copies `lines`, which must end with '\n'; DFTU_E_INVALID otherwise.
    dstd::Result<void> append(dstd::StringView lines) const {
        return detail::reported(
            e_->gz_append(ctx_, h_->h, w_, lines.data(), lines.size()));
    }

    /// Finishes the file; the awaited value is its summary.
    auto close() const {
        dftu_task* t = nullptr;
        const dftu_status st = e_->gz_close(
            ctx_, h_->h, w_, detail::GzSummaryAccess::raw(*summary_.get()), &t);
        const GzSummary* summary = summary_.get();
        auto finish = [summary](dftu_status) { return *summary; };
        return AsyncValue<GzSummary, decltype(finish)>(
            detail::started(h_, st, t), finish);
    }

    explicit operator bool() const noexcept { return w_ != nullptr; }

   private:
    friend class Fileio;
    GzWriter(const dftu_plugin_host* h, dftu_ctx* ctx, const dftu_svc_fileio* e,
             dftu_gz_writer* w, AsyncOp open_op)
        : h_(h),
          ctx_(ctx),
          e_(e),
          w_(w),
          summary_(dstd::make_unique<GzSummary>()) {
        open_op_.emplace(std::move(open_op));
    }

    const dftu_plugin_host* h_ = nullptr;
    dftu_ctx* ctx_ = nullptr;
    const dftu_svc_fileio* e_ = nullptr;
    dftu_gz_writer* w_ = nullptr;
    dstd::UniquePtr<GzSummary> summary_;
    dstd::Optional<AsyncOp> open_op_;
};

/// Typed wrapper over the fileio service (see abi/fileio.h). A call the host
/// refuses, or a host without the service, returns its error; one that starts
/// a task gives an @ref AsyncOp that fails when awaited, as does a failed task.
class Fileio {
   public:
    /// Lines `start_line` to `end_line` (1-based; 0 is the first and the last
    /// line) of a plain or gzip file. DFTU_E_NOT_FOUND for a missing file.
    dstd::Result<LineReader> lines(dstd::CStringView path,
                                   std::uint64_t start_line = 0,
                                   std::uint64_t end_line = 0) const {
        if (!e_) return unsupported();
        dftu_line_reader* r = nullptr;
        DFTRACER_UTILS_TRY_VOID(detail::reported(e_->lines_open(
            ctx_, h_->h, path.c_str(), start_line, end_line, &r)));
        return LineReader(h_, ctx_, e_, r);
    }

    dstd::Result<ChunkReader> chunks(dstd::CStringView path,
                                     std::uint64_t chunk_size = 0) const {
        if (!e_) return unsupported();
        dftu_chunk_reader* r = nullptr;
        DFTRACER_UTILS_TRY_VOID(detail::reported(
            e_->chunks_open(ctx_, h_->h, path.c_str(), chunk_size, &r)));
        return ChunkReader(h_, ctx_, e_, r);
    }

    dstd::Result<GzWriter> gz(dstd::CStringView path,
                              const GzOptions& options = {}) const {
        if (!e_) return unsupported();
        dftu_gz_options raw{sizeof(dftu_gz_options), options.level,
                            options.member_size, options.workers};
        dftu_gz_writer* w = nullptr;
        dftu_task* t = nullptr;
        DFTRACER_UTILS_TRY_VOID(detail::reported(
            e_->gz_open(ctx_, h_->h, path.c_str(), &raw, &w, &t)));
        return GzWriter(h_, ctx_, e_, w, detail::async_op(t, h_));
    }

    /// `*out_size` receives the output size; it must outlive the await.
    AsyncOp compress(dstd::CStringView in_path, dstd::CStringView out_path,
                     std::uint64_t* out_size, std::int32_t level = 0,
                     std::uint64_t member_size = 0) const {
        return start(&dftu_svc_fileio::compress, in_path.c_str(),
                     out_path.c_str(), level, member_size, out_size);
    }
    AsyncOp decompress(dstd::CStringView in_path, dstd::CStringView out_path,
                       std::uint64_t* out_size) const {
        return start(&dftu_svc_fileio::decompress, in_path.c_str(),
                     out_path.c_str(), out_size);
    }

    /// The absolute normalized path; DFTU_E_NOT_FOUND for a missing file.
    dstd::Result<dstd::String> logical_path(dstd::CStringView path) const {
        if (!e_) return unsupported();
        dftu_bytes out{};
        DFTRACER_UTILS_TRY_VOID(detail::reported(
            e_->logical_path(ctx_, h_->h, path.c_str(), &out)));
        dstd::String text(static_cast<const char*>(out.data),
                          static_cast<std::size_t>(out.len));
        if (out.free_fn) out.free_fn(const_cast<void*>(out.data), out.ud);
        return text;
    }
    dstd::Result<std::int64_t> mtime(dstd::CStringView path) const {
        return query<std::int64_t>(&dftu_svc_fileio::mtime, path);
    }
    dstd::Result<std::uint64_t> size(dstd::CStringView path) const {
        return query<std::uint64_t>(&dftu_svc_fileio::size, path);
    }
    dstd::Result<std::uint64_t> sampled_hash(dstd::CStringView path) const {
        return query<std::uint64_t>(&dftu_svc_fileio::sampled_hash, path);
    }

   private:
    friend class Host;

    Fileio(const dftu_plugin_host* h, dftu_ctx* ctx)
        : h_(h),
          ctx_(ctx),
          e_(detail::service_table<dftu_svc_fileio>(h, DFTU_SVC_FILEIO)) {}

    static dstd::Error unsupported() noexcept {
        return make_error(dstd::Condition::Unsupported,
                          "host lacks dftu.svc.fileio");
    }

    // Starts the table slot `slot` with `args`; the task it writes is the op.
    template <class Slot, class... Args>
    AsyncOp start(Slot slot, Args... args) const {
        if (!e_) return AsyncOp{unsupported()};
        dftu_task* t = nullptr;
        return detail::started(h_, (e_->*slot)(ctx_, h_->h, args..., &t), t);
    }

    // The value `slot` writes for `path`.
    template <class T, class Slot>
    dstd::Result<T> query(Slot slot, dstd::CStringView path) const {
        if (!e_) return unsupported();
        T value{};
        DFTRACER_UTILS_TRY_VOID(
            detail::reported((e_->*slot)(ctx_, h_->h, path.c_str(), &value)));
        return value;
    }

    const dftu_plugin_host* h_;
    dftu_ctx* ctx_;
    const dftu_svc_fileio* e_;
};

inline Fileio Host::fileio() const { return Fileio{h_, ctx_}; }

}  // namespace dftracer::utils::plugins

#endif /* DFTRACER_UTILS_PLUGINS_PLUGIN_FILEIO_H */
