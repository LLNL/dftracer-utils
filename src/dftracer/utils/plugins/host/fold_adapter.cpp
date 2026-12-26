// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/fnv1a.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/gzip_line_writer.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/plugins/abi_context.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/host/fold_adapter/ext.h>
#include <dftracer/utils/plugins/host/fold_adapter/state.h>
#include <dftracer/utils/plugins/host/frame_check.h>
#include <dftracer/utils/plugins/host/port_hub.h>
#include <dftracer/utils/plugins/task_abi.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view.h>
#include <sys/stat.h>
#include <sys/types.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <new>
#include <string>
#include <utility>
#include <vector>

namespace dftracer::utils::plugins::host {

namespace {

using duql::Query;
using trace::RecordPhase;

const char* host_resolve(void* h, dftu_str id, std::uint32_t* out_size) {
    if (out_size) *out_size = 0;
    if (id == DFTU_STR_NONE ||
        id >= dftracer::utils::dstd::StringIntern::FAST_CAPACITY)
        return nullptr;
    auto& intern = static_cast<PluginFold*>(h)->intern_table();
    dstd::StringView sv = intern.resolve(id);
    if (out_size) *out_size = static_cast<std::uint32_t>(sv.size());
    // Interned bytes are stable for the scan, so they outlive the call.
    return sv.data();
}

dftu_str host_intern(void* h, const char* s, std::uint32_t len) {
    if (!s) return DFTU_STR_NONE;
    auto& intern = static_cast<PluginFold*>(h)->intern_table();
    return intern.get_or_insert(dstd::StringView{s, len});
}

// Route a plugin's log line through our logger, tagged with the plugin name, so
// it honors the configured (compile-time and runtime) level.
void host_log(void* h, std::uint8_t level, const char* s, std::uint32_t n) {
    const auto* pf = static_cast<const PluginFold*>(h);
    detail::log_plugin_line(
        pf ? dstd::StringView(pf->plugin_name()) : dstd::StringView(), level,
        s ? dstd::StringView(s, n) : dstd::StringView());
}

// dftu_dataframe_new takes ownership of the column handles, so it gets shared
// copies (a refcount bump, no data copy) and `df` keeps its own.
dftu_dataframe* share_as_c_frame(const dataframe::DataFrame& df) {
    dstd::Vector<dftu_series*> handles;
    handles.reserve(df.columns.size());
    dstd::Vector<const char*> names;
    names.reserve(df.names.size());
    for (const auto& c : df.columns)
        handles.push_back(dftu_series_share(c.handle()));
    for (const auto& n : df.names) names.push_back(n.c_str());
    return dftu_dataframe_new(names.data(), handles.data(),
                              static_cast<std::int32_t>(handles.size()));
}

// A negative result is -errno from the I/O layer; it fails the task as
// DFTU_E_IO (DFTU_E_NOT_FOUND for ENOENT, DFTU_E_INVALID for EINVAL and EBADF,
// DFTU_E_UNSUPPORTED for ENOSYS, EOPNOTSUPP and ENOTSUP).
bool io_ok(plugins::AbiTask* task, dstd::StringView op, std::int64_t result) {
    if (result >= 0) return true;
    const int err = static_cast<int>(-result);
    dftu_status status = DFTU_E_IO;
    if (err == ENOENT) {
        status = DFTU_E_NOT_FOUND;
    } else if (err == EINVAL || err == EBADF) {
        status = DFTU_E_INVALID;
    } else if (err == ENOSYS || err == EOPNOTSUPP
#if ENOTSUP != EOPNOTSUPP
               || err == ENOTSUP
#endif
    ) {
        status = DFTU_E_UNSUPPORTED;
    }
    const dstd::String text = dstd::fmt<"{} (errno {})">(
        dstd::internal::errno_error(err, op).message(), err);
    task->fail(status, text);
    return false;
}

// Runs one I/O call and stores its non-negative result in `slot`, if any.
template <class Slot, class Make>
coro::CoroTask<void> io_body(plugins::AbiTask* task, dstd::String op,
                             Slot* slot, Make make) {
    const std::int64_t result = static_cast<std::int64_t>(co_await make());
    if (io_ok(task, op, result) && slot != nullptr)
        *slot = static_cast<Slot>(result);
}

template <class Make>
dftu_status start_task(::dftu_ctx* ctx, ::dftu_task** out, Make&& make) {
    if (out == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "the task slot is NULL");
    *out = plugins::make_abi_task(std::forward<Make>(make));
    return DFTU_OK;
}

// The caller's result slot must outlive the task.
template <class Slot, class Make>
dftu_status io_start(::dftu_ctx* ctx, ::dftu_task** out, dstd::String op,
                     Slot* slot, Make make) {
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return io_body<Slot>(task, op, slot, make);
    });
}

// The path is copied into the task: the plugin's buffer need not outlive the
// call. `make(copy)` gives the I/O call.
template <class Slot, class Make>
dftu_status io_path_start(::dftu_ctx* ctx, ::dftu_task** out, dstd::String op,
                          dstd::StringView path, Slot* slot, Make make) {
    if (path.data() == nullptr)
        return host_fail(ctx, DFTU_E_INVALID,
                         dstd::fmt<"{}: path is NULL">(op));
    const dstd::String copy(path);
    return io_start(ctx, out, op, slot, [=] { return make(copy); });
}

// The same for a call on two paths.
template <class Make>
dftu_status io_paths_start(::dftu_ctx* ctx, ::dftu_task** out, dstd::String op,
                           dstd::StringView first, dstd::StringView second,
                           Make make) {
    if (first.data() == nullptr || second.data() == nullptr)
        return host_fail(ctx, DFTU_E_INVALID,
                         dstd::fmt<"{}: a path is NULL">(op));
    const dstd::String first_copy(first);
    const dstd::String second_copy(second);
    return io_start(ctx, out, op, static_cast<std::int64_t*>(nullptr),
                    [=] { return make(first_copy, second_copy); });
}

dftu_status io_open(::dftu_ctx* ctx, void*, const char* path,
                    std::int32_t flags, std::int32_t mode, std::int32_t* out_fd,
                    ::dftu_task** out) {
    return io_path_start(
        ctx, out, "open", view_of(path), out_fd, [=](dstd::CStringView copy) {
            return runtime::io::open(copy, flags, static_cast<mode_t>(mode));
        });
}

dftu_status io_close(::dftu_ctx* ctx, void*, std::int32_t fd,
                     ::dftu_task** out) {
    return io_start(ctx, out, "close", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::close(fd); });
}

dftu_status io_read(::dftu_ctx* ctx, void*, std::int32_t fd, void* buf,
                    std::uint64_t len, std::int64_t* out_n, ::dftu_task** out) {
    return io_start(ctx, out, "read", out_n, [=] {
        return runtime::io::read(fd, buf, static_cast<std::size_t>(len));
    });
}

dftu_status io_write(::dftu_ctx* ctx, void*, std::int32_t fd, const void* buf,
                     std::uint64_t len, std::int64_t* out_n,
                     ::dftu_task** out) {
    return io_start(ctx, out, "write", out_n, [=] {
        return runtime::io::write(fd, buf, static_cast<std::size_t>(len));
    });
}

dftu_status io_pread(::dftu_ctx* ctx, void*, std::int32_t fd, void* buf,
                     std::uint64_t len, std::uint64_t off, std::int64_t* out_n,
                     ::dftu_task** out) {
    return io_start(ctx, out, "pread", out_n, [=] {
        return runtime::io::pread(fd, buf, static_cast<std::size_t>(len), off);
    });
}

dftu_status io_pwrite(::dftu_ctx* ctx, void*, std::int32_t fd, const void* buf,
                      std::uint64_t len, std::uint64_t off, std::int64_t* out_n,
                      ::dftu_task** out) {
    return io_start(ctx, out, "pwrite", out_n, [=] {
        return runtime::io::pwrite(fd, buf, static_cast<std::size_t>(len), off);
    });
}

dftu_status io_fsync(::dftu_ctx* ctx, void*, std::int32_t fd,
                     ::dftu_task** out) {
    return io_start(ctx, out, "fsync", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::fsync(fd); });
}

dftu_status io_ftruncate(::dftu_ctx* ctx, void*, std::int32_t fd,
                         std::uint64_t len, ::dftu_task** out) {
    return io_start(ctx, out, "ftruncate", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::ftruncate(fd, len); });
}

coro::CoroTask<void> fstat_body(plugins::AbiTask* task, std::int32_t fd,
                                dftu_stat* out) {
    struct stat st{};
    const ssize_t rc = co_await runtime::io::fstat(fd, &st);
    if (!io_ok(task, "fstat", rc) || out == nullptr) co_return;
    out->size = static_cast<std::uint64_t>(st.st_size);
#if defined(__APPLE__)
    const struct timespec& mt = st.st_mtimespec;
#else
    const struct timespec& mt = st.st_mtim;
#endif
    out->mtime_ns = static_cast<std::uint64_t>(mt.tv_sec) * 1000000000ull +
                    static_cast<std::uint64_t>(mt.tv_nsec);
    out->mode = static_cast<std::uint32_t>(st.st_mode);
}

dftu_status io_fstat(::dftu_ctx* ctx, void*, std::int32_t fd, dftu_stat* out_st,
                     ::dftu_task** out) {
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return fstat_body(task, fd, out_st);
    });
}

dftu_status io_readv(::dftu_ctx* ctx, void*, std::int32_t fd,
                     const struct iovec* iov, std::int32_t iovcnt,
                     std::int64_t* out_n, ::dftu_task** out) {
    return io_start(ctx, out, "readv", out_n,
                    [=] { return runtime::io::readv(fd, iov, iovcnt); });
}

dftu_status io_writev(::dftu_ctx* ctx, void*, std::int32_t fd,
                      const struct iovec* iov, std::int32_t iovcnt,
                      std::int64_t* out_n, ::dftu_task** out) {
    return io_start(ctx, out, "writev", out_n,
                    [=] { return runtime::io::writev(fd, iov, iovcnt); });
}

dftu_status io_preadv(::dftu_ctx* ctx, void*, std::int32_t fd,
                      const struct iovec* iov, std::int32_t iovcnt,
                      std::uint64_t off, std::int64_t* out_n,
                      ::dftu_task** out) {
    return io_start(ctx, out, "preadv", out_n,
                    [=] { return runtime::io::preadv(fd, iov, iovcnt, off); });
}

dftu_status io_pwritev(::dftu_ctx* ctx, void*, std::int32_t fd,
                       const struct iovec* iov, std::int32_t iovcnt,
                       std::uint64_t off, std::int64_t* out_n,
                       ::dftu_task** out) {
    return io_start(ctx, out, "pwritev", out_n,
                    [=] { return runtime::io::pwritev(fd, iov, iovcnt, off); });
}

dftu_status io_lseek(::dftu_ctx* ctx, void*, std::int32_t fd, std::int64_t off,
                     std::int32_t whence, std::int64_t* out_off,
                     ::dftu_task** out) {
    return io_start(ctx, out, "lseek", out_off,
                    [=] { return runtime::io::lseek(fd, off, whence); });
}

dftu_status io_sendfile(::dftu_ctx* ctx, void*, std::int32_t out_fd,
                        std::int32_t in_fd, std::uint64_t off,
                        std::uint64_t count, std::int64_t* out_n,
                        ::dftu_task** out) {
    return io_start(ctx, out, "sendfile", out_n, [=] {
        return runtime::io::sendfile(out_fd, in_fd, off,
                                     static_cast<std::size_t>(count));
    });
}

dftu_status io_accept(::dftu_ctx* ctx, void*, std::int32_t fd,
                      struct sockaddr* addr, socklen_t* addrlen,
                      std::int32_t* out_fd, ::dftu_task** out) {
    return io_start(ctx, out, "accept", out_fd,
                    [=] { return runtime::io::accept(fd, addr, addrlen); });
}

dftu_status io_recv(::dftu_ctx* ctx, void*, std::int32_t fd, void* buf,
                    std::uint64_t len, std::int32_t flags, std::int64_t* out_n,
                    ::dftu_task** out) {
    return io_start(ctx, out, "recv", out_n, [=] {
        return runtime::io::recv(fd, buf, static_cast<std::size_t>(len), flags);
    });
}

dftu_status io_send(::dftu_ctx* ctx, void*, std::int32_t fd, const void* buf,
                    std::uint64_t len, std::int32_t flags, std::int64_t* out_n,
                    ::dftu_task** out) {
    return io_start(ctx, out, "send", out_n, [=] {
        return runtime::io::send(fd, buf, static_cast<std::size_t>(len), flags);
    });
}

dftu_status io_unlink(::dftu_ctx* ctx, void*, const char* path,
                      ::dftu_task** out) {
    return io_path_start(
        ctx, out, "unlink", view_of(path), static_cast<std::int64_t*>(nullptr),
        [](dstd::CStringView copy) { return runtime::io::unlink(copy); });
}

dftu_status io_rmdir(::dftu_ctx* ctx, void*, const char* path,
                     ::dftu_task** out) {
    return io_path_start(
        ctx, out, "rmdir", view_of(path), static_cast<std::int64_t*>(nullptr),
        [](dstd::CStringView copy) { return runtime::io::rmdir(copy); });
}

dftu_status io_rename(::dftu_ctx* ctx, void*, const char* from, const char* to,
                      ::dftu_task** out) {
    return io_paths_start(
        ctx, out, "rename", view_of(from), view_of(to),
        [](dstd::CStringView from_copy, dstd::CStringView to_copy) {
            return runtime::io::rename(from_copy, to_copy);
        });
}

dftu_status io_mkdir(::dftu_ctx* ctx, void*, const char* path,
                     std::int32_t mode, ::dftu_task** out) {
    return io_path_start(
        ctx, out, "mkdir", view_of(path), static_cast<std::int64_t*>(nullptr),
        [=](dstd::CStringView copy) {
            return runtime::io::mkdir(copy, static_cast<mode_t>(mode));
        });
}

dftu_status io_fadvise(::dftu_ctx* ctx, void*, std::int32_t fd,
                       std::uint64_t off, std::uint64_t len,
                       std::int32_t advice, ::dftu_task** out) {
    return io_start(ctx, out, "fadvise", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::fadvise(fd, off, len, advice); });
}

dftu_status io_linkat(::dftu_ctx* ctx, void*, std::int32_t from_dirfd,
                      const char* from, std::int32_t to_dirfd, const char* to,
                      std::int32_t flags, ::dftu_task** out) {
    return io_paths_start(
        ctx, out, "linkat", view_of(from), view_of(to),
        [=](dstd::CStringView from_copy, dstd::CStringView to_copy) {
            return runtime::io::linkat(from_dirfd, from_copy, to_dirfd, to_copy,
                                       flags);
        });
}

dftu_status io_symlinkat(::dftu_ctx* ctx, void*, const char* target,
                         std::int32_t dirfd, const char* link,
                         ::dftu_task** out) {
    return io_paths_start(
        ctx, out, "symlinkat", view_of(target), view_of(link),
        [=](dstd::CStringView target_copy, dstd::CStringView link_copy) {
            return runtime::io::symlinkat(target_copy, dirfd, link_copy);
        });
}

dftu_status io_socket(::dftu_ctx* ctx, void*, std::int32_t domain,
                      std::int32_t type, std::int32_t protocol,
                      std::int32_t* out_fd, ::dftu_task** out) {
    return io_start(ctx, out, "socket", out_fd, [=] {
        return runtime::io::socket(domain, type, protocol);
    });
}

// The address is copied into the task: the plugin's buffer need not outlive
// the call.
bool copy_sockaddr(::dftu_ctx* ctx, dstd::StringView op,
                   const struct sockaddr* addr, socklen_t addrlen,
                   struct sockaddr_storage* out) {
    if (addr == nullptr || addrlen > sizeof(*out)) {
        host_fail(ctx, DFTU_E_INVALID,
                  dstd::fmt<"{}: the socket address is NULL or too long">(op));
        return false;
    }
    std::memset(out, 0, sizeof(*out));
    std::memcpy(out, addr, addrlen);
    return true;
}

// The socket-address calls: copy the address, then run the call as a task.
template <class Call>
dftu_status sockaddr_start(::dftu_ctx* ctx, std::int32_t fd,
                           const struct sockaddr* addr, socklen_t addrlen,
                           ::dftu_task** out, dstd::StringView op, Call call) {
    struct sockaddr_storage ss;
    if (!copy_sockaddr(ctx, op, addr, addrlen, &ss)) return DFTU_E_INVALID;
    return io_start(
        ctx, out, dstd::String(op), static_cast<std::int64_t*>(nullptr), [=] {
            return call(fd, reinterpret_cast<const struct sockaddr*>(&ss),
                        addrlen);
        });
}

dftu_status io_connect(::dftu_ctx* ctx, void*, std::int32_t fd,
                       const struct sockaddr* addr, socklen_t addrlen,
                       ::dftu_task** out) {
    return sockaddr_start(ctx, fd, addr, addrlen, out, "connect",
                          runtime::io::connect);
}

dftu_status io_bind(::dftu_ctx* ctx, void*, std::int32_t fd,
                    const struct sockaddr* addr, socklen_t addrlen,
                    ::dftu_task** out) {
    return sockaddr_start(ctx, fd, addr, addrlen, out, "bind",
                          runtime::io::bind);
}

dftu_status io_listen(::dftu_ctx* ctx, void*, std::int32_t fd,
                      std::int32_t backlog, ::dftu_task** out) {
    return io_start(ctx, out, "listen", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::listen(fd, backlog); });
}

dftu_status io_shutdown(::dftu_ctx* ctx, void*, std::int32_t fd,
                        std::int32_t how, ::dftu_task** out) {
    return io_start(ctx, out, "shutdown", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::shutdown(fd, how); });
}

dftu_status io_sendmsg(::dftu_ctx* ctx, void*, std::int32_t fd,
                       const struct msghdr* msg, std::int32_t flags,
                       std::int64_t* out_n, ::dftu_task** out) {
    if (msg == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "sendmsg: msg is NULL");
    return io_start(ctx, out, "sendmsg", out_n,
                    [=] { return runtime::io::sendmsg(fd, msg, flags); });
}

dftu_status io_recvmsg(::dftu_ctx* ctx, void*, std::int32_t fd,
                       struct msghdr* msg, std::int32_t flags,
                       std::int64_t* out_n, ::dftu_task** out) {
    if (msg == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "recvmsg: msg is NULL");
    return io_start(ctx, out, "recvmsg", out_n,
                    [=] { return runtime::io::recvmsg(fd, msg, flags); });
}

dftu_status io_poll_add(::dftu_ctx* ctx, void*, std::int32_t fd,
                        std::uint32_t events, std::uint32_t* out_events,
                        ::dftu_task** out) {
    return io_start(ctx, out, "poll_add", out_events,
                    [=] { return runtime::io::poll_add(fd, events); });
}

#ifdef __linux__

std::int64_t timestamp_ns(const runtime::io::StatxTimestamp& t) {
    return t.sec * 1000000000ll + static_cast<std::int64_t>(t.nsec);
}

coro::CoroTask<void> statx_body(plugins::AbiTask* task, std::int32_t dirfd,
                                dstd::String path, std::int32_t flags,
                                std::uint32_t mask, dftu_statx* out) {
    runtime::io::Statx st{};
    const ssize_t rc =
        co_await runtime::io::statx(dirfd, path, flags, mask, &st);
    if (!io_ok(task, "statx", rc) || out == nullptr) co_return;
    out->attributes = st.attributes;
    out->ino = st.ino;
    out->size = st.size;
    out->blocks = st.blocks;
    out->attributes_mask = st.attributes_mask;
    out->atime_ns = timestamp_ns(st.atime);
    out->btime_ns = timestamp_ns(st.btime);
    out->ctime_ns = timestamp_ns(st.ctime);
    out->mtime_ns = timestamp_ns(st.mtime);
    out->mask = st.mask;
    out->blksize = st.blksize;
    out->nlink = st.nlink;
    out->uid = st.uid;
    out->gid = st.gid;
    out->mode = st.mode;
    out->rdev_major = st.rdev_major;
    out->rdev_minor = st.rdev_minor;
    out->dev_major = st.dev_major;
    out->dev_minor = st.dev_minor;
}

dftu_status io_statx(::dftu_ctx* ctx, void*, std::int32_t dirfd,
                     const char* path, std::int32_t flags, std::uint32_t mask,
                     dftu_statx* out_st, ::dftu_task** out) {
    if (path == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "statx: path is NULL");
    dstd::String copy(path);
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return statx_body(task, dirfd, copy, flags, mask, out_st);
    });
}

dftu_status io_fallocate(::dftu_ctx* ctx, void*, std::int32_t fd,
                         std::int32_t mode, std::uint64_t off,
                         std::uint64_t len, ::dftu_task** out) {
    return io_start(ctx, out, "fallocate", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::fallocate(fd, mode, off, len); });
}

dftu_status io_sync_file_range(::dftu_ctx* ctx, void*, std::int32_t fd,
                               std::uint64_t off, std::uint64_t len,
                               std::uint32_t flags, ::dftu_task** out) {
    return io_start(
        ctx, out, "sync_file_range", static_cast<std::int64_t*>(nullptr),
        [=] { return runtime::io::sync_file_range(fd, off, len, flags); });
}

coro::CoroTask<void> splice_body(plugins::AbiTask* task, std::int32_t in_fd,
                                 std::int64_t* in_off, std::int32_t out_fd,
                                 std::int64_t* out_off, std::uint64_t len,
                                 std::uint32_t flags, std::int64_t* out_n) {
    const std::int64_t from = in_off != nullptr ? *in_off : -1;
    const std::int64_t to = out_off != nullptr ? *out_off : -1;
    const std::int64_t result =
        static_cast<std::int64_t>(co_await runtime::io::splice(
            in_fd, from, out_fd, to, static_cast<std::size_t>(len), flags));
    if (!io_ok(task, "splice", result)) co_return;
    if (in_off != nullptr) *in_off += result;
    if (out_off != nullptr) *out_off += result;
    if (out_n != nullptr) *out_n = result;
}

dftu_status io_splice(::dftu_ctx* ctx, void*, std::int32_t in_fd,
                      std::int64_t* in_off, std::int32_t out_fd,
                      std::int64_t* out_off, std::uint64_t len,
                      std::uint32_t flags, std::int64_t* out_n,
                      ::dftu_task** out) {
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return splice_body(task, in_fd, in_off, out_fd, out_off, len, flags,
                           out_n);
    });
}

coro::CoroTask<void> openat2_body(plugins::AbiTask* task, std::int32_t dirfd,
                                  dstd::String path, dftu_open_how how,
                                  std::int32_t* out_fd) {
    const runtime::io::OpenHow open_how{how.flags, how.mode, how.resolve};
    const std::int64_t result = static_cast<std::int64_t>(
        co_await runtime::io::openat2(dirfd, path, open_how));
    if (io_ok(task, "openat2", result) && out_fd != nullptr)
        *out_fd = static_cast<std::int32_t>(result);
}

dftu_status io_openat2(::dftu_ctx* ctx, void*, std::int32_t dirfd,
                       const char* path, const dftu_open_how* how,
                       std::int32_t* out_fd, ::dftu_task** out) {
    if (path == nullptr || how == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "openat2: path or how is NULL");
    const dstd::String copy(path);
    const dftu_open_how how_copy = *how;
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return openat2_body(task, dirfd, copy, how_copy, out_fd);
    });
}

enum class XattrKind { Get, Set, FGet, FSet };

// The name and the arguments live in the frame until the await ends.
coro::CoroTask<void> xattr_body(plugins::AbiTask* task, XattrKind kind,
                                dstd::String op, dstd::String path,
                                std::int32_t fd, dstd::String name, void* value,
                                std::uint64_t size, std::int32_t flags,
                                std::int64_t* out_n) {
    const runtime::io::XattrArgs args{name.c_str(), value,
                                      static_cast<std::size_t>(size), flags};
    std::int64_t result = 0;
    switch (kind) {
        case XattrKind::Get:
            result = static_cast<std::int64_t>(
                co_await runtime::io::getxattr(path, args));
            break;
        case XattrKind::Set:
            result = static_cast<std::int64_t>(
                co_await runtime::io::setxattr(path, args));
            break;
        case XattrKind::FGet:
            result = static_cast<std::int64_t>(
                co_await runtime::io::fgetxattr(fd, args));
            break;
        case XattrKind::FSet:
            result = static_cast<std::int64_t>(
                co_await runtime::io::fsetxattr(fd, args));
            break;
    }
    if (io_ok(task, op, result) && out_n != nullptr) *out_n = result;
}

dftu_status xattr_null(::dftu_ctx* ctx, dstd::StringView op) {
    return host_fail(ctx, DFTU_E_INVALID,
                     dstd::fmt<"{}: the path or name is NULL">(op));
}

dftu_status xattr_start(::dftu_ctx* ctx, XattrKind kind, dstd::String op,
                        dstd::StringView path, std::int32_t fd,
                        dstd::StringView name, void* value, std::uint64_t size,
                        std::int32_t flags, std::int64_t* out_n,
                        ::dftu_task** out) {
    const dstd::String path_copy(path);
    const dstd::String name_copy(name);
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return xattr_body(task, kind, op, path_copy, fd, name_copy, value, size,
                          flags, out_n);
    });
}

dftu_status io_getxattr(::dftu_ctx* ctx, void*, const char* path,
                        const char* name, void* value, std::uint64_t size,
                        std::int64_t* out_n, ::dftu_task** out) {
    if (path == nullptr || name == nullptr) return xattr_null(ctx, "getxattr");
    return xattr_start(ctx, XattrKind::Get, "getxattr", path, -1, name, value,
                       size, 0, out_n, out);
}

dftu_status io_setxattr(::dftu_ctx* ctx, void*, const char* path,
                        const char* name, const void* value, std::uint64_t size,
                        std::int32_t flags, ::dftu_task** out) {
    if (path == nullptr || name == nullptr) return xattr_null(ctx, "setxattr");
    return xattr_start(ctx, XattrKind::Set, "setxattr", path, -1, name,
                       const_cast<void*>(value), size, flags, nullptr, out);
}

dftu_status io_fgetxattr(::dftu_ctx* ctx, void*, std::int32_t fd,
                         const char* name, void* value, std::uint64_t size,
                         std::int64_t* out_n, ::dftu_task** out) {
    if (name == nullptr) return xattr_null(ctx, "fgetxattr");
    return xattr_start(ctx, XattrKind::FGet, "fgetxattr", {}, fd, name, value,
                       size, 0, out_n, out);
}

dftu_status io_fsetxattr(::dftu_ctx* ctx, void*, std::int32_t fd,
                         const char* name, const void* value,
                         std::uint64_t size, std::int32_t flags,
                         ::dftu_task** out) {
    if (name == nullptr) return xattr_null(ctx, "fsetxattr");
    return xattr_start(ctx, XattrKind::FSet, "fsetxattr", {}, fd, name,
                       const_cast<void*>(value), size, flags, nullptr, out);
}

dftu_status io_tee(::dftu_ctx* ctx, void*, std::int32_t in_fd,
                   std::int32_t out_fd, std::uint64_t len, std::uint32_t flags,
                   std::int64_t* out_n, ::dftu_task** out) {
    return io_start(ctx, out, "tee", out_n, [=] {
        return runtime::io::tee(in_fd, out_fd, static_cast<std::size_t>(len),
                                flags);
    });
}

dftu_status io_pipe(::dftu_ctx* ctx, void*, std::int32_t fds[2],
                    std::int32_t flags, ::dftu_task** out) {
    if (fds == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "pipe: fds is NULL");
    return io_start(ctx, out, "pipe", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::pipe(fds, flags); });
}

#else

dftu_status io_unsupported(::dftu_ctx* ctx, dstd::StringView op) {
    return host_fail(ctx, DFTU_E_UNSUPPORTED,
                     dstd::fmt<"{}: not supported on this platform">(op));
}

dftu_status io_statx(::dftu_ctx* ctx, void*, std::int32_t, const char*,
                     std::int32_t, std::uint32_t, dftu_statx*, ::dftu_task**) {
    return io_unsupported(ctx, "statx");
}

dftu_status io_fallocate(::dftu_ctx* ctx, void*, std::int32_t, std::int32_t,
                         std::uint64_t, std::uint64_t, ::dftu_task**) {
    return io_unsupported(ctx, "fallocate");
}

dftu_status io_sync_file_range(::dftu_ctx* ctx, void*, std::int32_t,
                               std::uint64_t, std::uint64_t, std::uint32_t,
                               ::dftu_task**) {
    return io_unsupported(ctx, "sync_file_range");
}

dftu_status io_splice(::dftu_ctx* ctx, void*, std::int32_t, std::int64_t*,
                      std::int32_t, std::int64_t*, std::uint64_t, std::uint32_t,
                      std::int64_t*, ::dftu_task**) {
    return io_unsupported(ctx, "splice");
}

dftu_status io_openat2(::dftu_ctx* ctx, void*, std::int32_t, const char*,
                       const dftu_open_how*, std::int32_t*, ::dftu_task**) {
    return io_unsupported(ctx, "openat2");
}

dftu_status io_getxattr(::dftu_ctx* ctx, void*, const char*, const char*, void*,
                        std::uint64_t, std::int64_t*, ::dftu_task**) {
    return io_unsupported(ctx, "getxattr");
}

dftu_status io_setxattr(::dftu_ctx* ctx, void*, const char*, const char*,
                        const void*, std::uint64_t, std::int32_t,
                        ::dftu_task**) {
    return io_unsupported(ctx, "setxattr");
}

dftu_status io_fgetxattr(::dftu_ctx* ctx, void*, std::int32_t, const char*,
                         void*, std::uint64_t, std::int64_t*, ::dftu_task**) {
    return io_unsupported(ctx, "fgetxattr");
}

dftu_status io_fsetxattr(::dftu_ctx* ctx, void*, std::int32_t, const char*,
                         const void*, std::uint64_t, std::int32_t,
                         ::dftu_task**) {
    return io_unsupported(ctx, "fsetxattr");
}

dftu_status io_tee(::dftu_ctx* ctx, void*, std::int32_t, std::int32_t,
                   std::uint64_t, std::uint32_t, std::int64_t*, ::dftu_task**) {
    return io_unsupported(ctx, "tee");
}

dftu_status io_pipe(::dftu_ctx* ctx, void*, std::int32_t[2], std::int32_t,
                    ::dftu_task**) {
    return io_unsupported(ctx, "pipe");
}

#endif

const dftu_io g_io = {sizeof(dftu_io),
                      io_open,
                      io_close,
                      io_read,
                      io_write,
                      io_pread,
                      io_pwrite,
                      io_fsync,
                      io_ftruncate,
                      io_fstat,
                      io_readv,
                      io_writev,
                      io_preadv,
                      io_pwritev,
                      io_lseek,
                      io_sendfile,
                      io_accept,
                      io_recv,
                      io_send,
                      io_unlink,
                      io_rmdir,
                      io_rename,
                      io_mkdir,
                      io_fadvise,
                      io_linkat,
                      io_symlinkat,
                      io_socket,
                      io_connect,
                      io_bind,
                      io_listen,
                      io_shutdown,
                      io_sendmsg,
                      io_recvmsg,
                      io_poll_add,
                      io_statx,
                      io_fallocate,
                      io_sync_file_range,
                      io_splice,
                      io_openat2,
                      io_getxattr,
                      io_setxattr,
                      io_fgetxattr,
                      io_fsetxattr,
                      io_tee,
                      io_pipe};

// DDSketch lacks a mean, so the box tracks the running weighted sum.
struct SketchBox : dstd::HeapObject {
    dataframe::DDSketch sketch;
    double sum = 0.0;
};

::dftu_sketch* host_sketch_create(void*) {
    return reinterpret_cast<::dftu_sketch*>(new (std::nothrow) SketchBox());
}

void host_sketch_add(void*, ::dftu_sketch* s, double v, double w) {
    if (!s) return;
    auto* b = reinterpret_cast<SketchBox*>(s);
    b->sketch.add(v, w);
    b->sum += v * w;
}

void host_sketch_merge(void*, ::dftu_sketch* into, const ::dftu_sketch* other) {
    if (!into || !other) return;
    auto* a = reinterpret_cast<SketchBox*>(into);
    const auto* b = reinterpret_cast<const SketchBox*>(other);
    a->sketch.merge(b->sketch);
    a->sum += b->sum;
}

::dftu_quantiles host_sketch_result(void*, const ::dftu_sketch* s) {
    ::dftu_quantiles q{};
    if (!s) return q;
    const auto* b = reinterpret_cast<const SketchBox*>(s);
    q.count = b->sketch.count();
    q.min = b->sketch.min();
    q.max = b->sketch.max();
    q.mean = q.count ? b->sum / static_cast<double>(q.count) : 0.0;
    q.p50 = b->sketch.quantile(0.5);
    q.p90 = b->sketch.quantile(0.9);
    q.p95 = b->sketch.quantile(0.95);
    q.p99 = b->sketch.quantile(0.99);
    return q;
}

void host_sketch_free(void*, ::dftu_sketch* s) {
    delete reinterpret_cast<SketchBox*>(s);
}

// Named-column access to a batch's dyn arg columns, resolved once per
// dftu_dataframe (not per row): each ("args.<key>", column) pair the frame
// carries. Used only for serializing a whole row's args (trace_write), which
// needs every dyn column, not a lookup by name (see utils::plugins::Batch's
// per-batch column cache for the per-row-loop counterpart).
struct DynCols {
    dstd::Vector<dstd::Pair<dstd::String, dftu_series*>> cols;

    explicit DynCols(const dftu_dataframe* df) {
        static constexpr dstd::StringView ARGS_PREFIX = "args.";
        const std::int32_t n = dftu_dataframe_num_columns(df);
        for (std::int32_t i = 0; i < n; ++i) {
            const char* name = dftu_dataframe_column_name(df, i);
            if (!name) continue;
            dstd::StringView nv{name};
            if (!nv.starts_with(ARGS_PREFIX)) continue;
            cols.emplace_back(dftracer::utils::trace::views::detail::column_key(
                                  nv.substr(ARGS_PREFIX.size())),
                              dftu_dataframe_column(df, name));
        }
    }
    ~DynCols() {
        for (auto& [name, c] : cols) dftu_series_free(c);
    }
    DynCols(const DynCols&) = delete;
    DynCols& operator=(const DynCols&) = delete;
};

void serialize_row(dstd::String& out, const dftu_dataframe* df,
                   const DynCols& dyn, std::int64_t row, std::uint64_t id) {
    auto str_col = [&](dstd::CStringView name, dstd::StringView* out_sv) {
        dftu_series* c = dftu_dataframe_column(df, name.c_str());
        if (!c) return;
        if (dftu_series_type(c) == DFTU_TYPE_STRING) {
            std::int64_t n = 0;
            if (const char* p = dftu_series_string_at(c, row, &n))
                *out_sv = {p, static_cast<std::size_t>(n)};
        }
        dftu_series_free(c);
    };
    auto u64_col = [&](dstd::CStringView name) -> std::uint64_t {
        dftu_series* c = dftu_dataframe_column(df, name.c_str());
        if (!c) return 0;
        std::uint64_t v = 0;
        if (dftu_series_type(c) == DFTU_TYPE_UINT64 &&
            !dftu_series_is_null(c, row))
            v = static_cast<const std::uint64_t*>(dftu_series_data(c))[row];
        dftu_series_free(c);
        return v;
    };
    auto i64_col = [&](dstd::CStringView name, bool* present) -> std::int64_t {
        dftu_series* c = dftu_dataframe_column(df, name.c_str());
        if (!c) return 0;
        std::int64_t v = 0;
        if (dftu_series_type(c) == DFTU_TYPE_INT64 &&
            !dftu_series_is_null(c, row)) {
            v = static_cast<const std::int64_t*>(dftu_series_data(c))[row];
            if (present) *present = true;
        }
        dftu_series_free(c);
        return v;
    };

    dstd::StringView name_v, cat_v;
    str_col("name", &name_v);
    str_col("cat", &cat_v);
    bool has_ph = false;
    const std::int64_t ph = i64_col("ph", &has_ph);
    const std::uint64_t pid = u64_col("pid");
    const std::uint64_t tid = u64_col("tid");
    const std::uint64_t ts = u64_col("ts");
    const std::uint64_t dur = u64_col("dur");

    out += "{\"id\":";
    out += dstd::to_string(id);
    out += ",\"name\":\"";
    json::append_json_escaped_no_bf(out, name_v);
    out += "\",\"cat\":\"";
    json::append_json_escaped_no_bf(out, cat_v);
    out += "\",\"ph\":";
    out += dstd::to_string(has_ph ? ph
                                  : static_cast<std::int64_t>(DFTU_PH_UNKNOWN));
    out += ",\"pid\":";
    out += dstd::to_string(pid);
    out += ",\"tid\":";
    out += dstd::to_string(tid);
    out += ",\"ts\":";
    out += dstd::to_string(ts);
    if (has_ph && ph == DFTU_PH_COMPLETE) {
        out += ",\"dur\":";
        out += dstd::to_string(dur);
    }
    bool args_open = false;
    for (const auto& [key, c] : dyn.cols) {
        if (dftu_series_is_null(c, row)) continue;
        if (!args_open) {
            out += ",\"args\":{";
            args_open = true;
        } else {
            out += ',';
        }
        out += '"';
        json::append_json_escaped_no_bf(out, key);
        out += "\":";
        switch (dftu_series_type(c)) {
            case DFTU_TYPE_STRING: {
                std::int64_t n = 0;
                const char* p = dftu_series_string_at(c, row, &n);
                const dstd::StringView sv =
                    p ? dstd::StringView{p, static_cast<std::size_t>(n)}
                      : dstd::StringView{};
                out += '"';
                json::append_json_escaped_no_bf(out, sv);
                out += '"';
                break;
            }
            case DFTU_TYPE_INT64:
                out += dstd::to_string(
                    static_cast<const std::int64_t*>(dftu_series_data(c))[row]);
                break;
            case DFTU_TYPE_FLOAT64: {
                char b[32];
                char* end = dstd::to_chars_general(
                    b, b + sizeof(b),
                    static_cast<const double*>(dftu_series_data(c))[row], 17);
                out.append(b, end);
                break;
            }
            default:
                out += "null";
                break;
        }
    }
    if (args_open) out += '}';
    out += "}\n";
}

dftu_status host_trace_open_write(::dftu_ctx* ctx, void* h, const char* path,
                                  ::dftu_trace_writer** out) {
    if (!path || !out) {
        return host_fail(ctx, DFTU_E_INVALID,
                         "trace_open_write: the path and out must be set");
    }
    *out = static_cast<PluginFold*>(h)->make_trace_writer(
        dstd::Path(dstd::StringView(path)));
    return DFTU_OK;
}

dftu_status host_trace_write(::dftu_ctx* ctx, void*, ::dftu_trace_writer* w,
                             const dftu_dataframe* df) {
    if (!w || !df) {
        return host_fail(ctx, DFTU_E_INVALID,
                         "trace_write: the writer and the frame must be set");
    }
    auto* tw = reinterpret_cast<PluginTraceWriter*>(w);
    DynCols dyn(df);
    const std::int64_t n = dftu_dataframe_num_rows(df);
    for (std::int64_t i = 0; i < n; ++i)
        serialize_row(tw->buffer, df, dyn, i, tw->next_id++);
    return DFTU_OK;
}

dftu_status host_trace_close(::dftu_ctx* ctx, void* h, ::dftu_trace_writer* w) {
    const dstd::Result<void> closed =
        static_cast<PluginFold*>(h)->close_trace_writer(w);
    if (!closed) return host_fail(ctx, closed.error());
    return DFTU_OK;
}

const dftu_svc_sketch g_sketch = {sizeof(dftu_svc_sketch), host_sketch_create,
                                  host_sketch_add,         host_sketch_merge,
                                  host_sketch_result,      host_sketch_free};

dftu_status host_trace_read(::dftu_ctx* ctx, void* h, const char* path,
                            dftu_stream_item_fn on_batch, void* ud) {
    if (!path || !on_batch) {
        return host_fail(ctx, DFTU_E_INVALID,
                         "trace_read: the path and on_batch must be set");
    }
    auto& intern = static_cast<PluginFold*>(h)->intern_table();
    const dstd::Path p{dstd::StringView(path)};
    dftu_status failed = DFTU_OK;
    const auto ran = dftracer::utils::default_runtime().block_on(coro::named(
        "dft-plugin-trace-read", [&]() -> coro::CoroTask<dstd::Result<void>> {
            dftracer::utils::json::Document document;
            dftracer::utils::dstd::InternCache cache(intern);
            trace::views::detail::FoldEventBuffer batch_events;
            trace::views::detail::DecodeHints hints;
            auto detected = trace::index::detect_file_schema(p);
            if (!detected) co_return detected.error();
            const trace::index::RecordSchema& schema = **detected;
            const bool by_path = schema.decoder == trace::index::Decoder::Path;
            const trace::index::RecordSchema* declared =
                schema.fields.empty() ? nullptr : &schema;
            const trace::views::detail::DecodeOptions by_path_options{
                .capture_schema = false,
                .record_schema = declared,
                .hints = &hints};
            trace::views::View v = trace::views::View::from_file(p);
            auto scanned = co_await v.for_each_batch(
                [&](std::size_t, dstd::Span<const dstd::StringView> events) {
                    if (failed != DFTU_OK) return;
                    batch_events.clear();
                    for (dstd::StringView ev : events) {
                        auto parsed = document.parse(ev);
                        if (!parsed) continue;
                        json::Value& record = *parsed;
                        trace::views::detail::FoldEvent& fe =
                            batch_events.append();
                        if (by_path)
                            trace::views::detail::decode_record_into(
                                fe, record, intern, by_path_options, &cache);
                        else
                            trace::views::detail::extract_fold_event_into(
                                fe, record, intern, /*needs_args=*/true, &cache,
                                nullptr, false, &hints);
                        if (json::detail::ValueAccess::broken(record))
                            batch_events.discard_last();
                    }
                    if (batch_events.empty()) return;
                    dataframe::DataFrame df =
                        trace::views::detail::build_row_frame(
                            batch_events.events(), intern, {}, 1.0, by_path);
                    dftu_dataframe* cdf = share_as_c_frame(df);
                    failed = on_batch(ctx, cdf, ud);
                    dftu_dataframe_free(cdf);
                },
                /*slot_count=*/1, /*limit=*/0);
            if (!scanned) co_return scanned.error();
            co_return dstd::Result<void>{};
        }()));
    if (!ran) return host_fail(ctx, ran.error());
    return failed;
}

const dftu_svc_trace g_trace = {sizeof(dftu_svc_trace), host_trace_open_write,
                                host_trace_write, host_trace_close,
                                host_trace_read};

dftu_status host_query_compile(::dftu_ctx* ctx, void* h, const char* src,
                               std::uint32_t len, dftu_duql** out) {
    if (!src || !out) {
        return host_fail(ctx, DFTU_E_INVALID,
                         "duql_compile: the source and out must be set");
    }
    auto compiled =
        static_cast<PluginFold*>(h)->compile_query(dstd::StringView{src, len});
    if (!compiled) {
        return host_fail(ctx, DFTU_E_PARSE, compiled.error().message());
    }
    *out = *compiled;
    return DFTU_OK;
}

std::int32_t host_query_matches(void* h, const dftu_duql* q,
                                const dftu_dataframe* df, std::int64_t row) {
    if (!q || !df) return 0;
    return static_cast<PluginFold*>(h)->match_query(
        *reinterpret_cast<const Query*>(q), df, row);
}

const dftu_svc_duql g_query = {sizeof(dftu_svc_duql), host_query_compile,
                               host_query_matches};

// The tables of the services that need a scan share one instance across all
// folds (each fn takes h); detail::stateless_service has the rest.
const void* host_get_service(void*, const char* ext_id_c) {
    if (!ext_id_c) return nullptr;
    const dstd::StringView ext_id{ext_id_c};
    if (ext_id == DFTU_SVC_TASK) return detail::task_ext_vtable();
    if (ext_id == DFTU_SVC_DUQL) return &g_query;
    if (ext_id == DFTU_SVC_FILEIO) return detail::fileio_ext_vtable();
    if (ext_id == DFTU_SVC_TRACE) return &g_trace;
    if (ext_id == DFTU_SVC_PORTS) return detail::ports_ext_vtable();
    if (ext_id == DFTU_SVC_RESULT) return detail::result_ext_vtable();
    if (ext_id == DFTU_SVC_AGG) return detail::agg_ext_vtable();
    if (ext_id == DFTU_SVC_MEMORY) return detail::memory_ext_vtable();
    if (ext_id == DFTU_SVC_STORE) return detail::store_ext_vtable();
    return detail::stateless_service(ext_id);
}

}  // namespace

const void* detail::stateless_service(dstd::StringView ext_id) {
    if (ext_id == DFTU_SVC_IO) return &g_io;
    if (ext_id == DFTU_SVC_SKETCH) return &g_sketch;
    if (ext_id == DFTU_SVC_OPS) return detail::ops_ext_vtable();
    if (ext_id == DFTU_SVC_PROVIDERS) return detail::providers_ext_vtable();
    if (ext_id == DFTU_SVC_FILE_FORMATS)
        return detail::file_formats_ext_vtable();
    if (ext_id == DFTU_SVC_NODES) return detail::nodes_ext_vtable();
    if (ext_id == DFTU_SVC_INDEX) return detail::index_ext_vtable();
    if (ext_id == DFTU_SVC_FS) return detail::fs_ext_vtable();
    if (ext_id == DFTU_SVC_JSON) return detail::json_ext_vtable();
    if (ext_id == DFTU_SVC_YAML) return detail::yaml_ext_vtable();
    return nullptr;
}

void detail::log_plugin_line(dstd::StringView plugin, std::uint8_t level,
                             dstd::StringView msg) {
    const dstd::StringView name =
        plugin.empty() ? dstd::StringView("plugin") : plugin;
    switch (level) {
        case DFTU_LOG_ERROR:
            DFTRACER_UTILS_LOG_ERROR("[plugin:{}] {}", name, msg);
            break;
        case DFTU_LOG_WARN:
            DFTRACER_UTILS_LOG_WARN("[plugin:{}] {}", name, msg);
            break;
        case DFTU_LOG_DEBUG:
            DFTRACER_UTILS_LOG_DEBUG("[plugin:{}] {}", name, msg);
            break;
        case DFTU_LOG_TRACE:
            DFTRACER_UTILS_LOG_TRACE("[plugin:{}] {}", name, msg);
            break;
        default:
            DFTRACER_UTILS_LOG_INFO("[plugin:{}] {}", name, msg);
            break;
    }
}

PluginHandle* PluginFold::adopt_handle(dstd::UniquePtr<PluginHandle> handle) {
    std::lock_guard<std::mutex> lock(handles_mutex_);
    handles_.push_back(std::move(handle));
    return handles_.back().get();
}

void PluginFold::release_handle(const void* raw) {
    dstd::UniquePtr<PluginHandle> released;
    {
        std::lock_guard<std::mutex> lock(handles_mutex_);
        for (auto it = handles_.begin(); it != handles_.end(); ++it) {
            if (static_cast<const void*>(it->get()) == raw) {
                released = std::move(*it);
                handles_.erase(it);
                break;
            }
        }
    }
}

::dftu_trace_writer* PluginFold::make_trace_writer(dstd::Path path) {
    auto tw = dstd::make_unique<PluginTraceWriter>();
    tw->path = std::move(path);
    trace_writers_.push_back(std::move(tw));
    return reinterpret_cast<::dftu_trace_writer*>(trace_writers_.back().get());
}

namespace {
// Compress the buffered NDJSON into whole-line gzip members and write a
// re-indexable .pfw.gz. The index is built lazily on first read, not here.
dstd::Result<void> write_trace_file(const PluginTraceWriter& tw) {
    fileio::GzipWriterOptions opts;
    opts.member_size = common::constants::indexer::DEFAULT_CHECKPOINT_SIZE;
    const std::size_t member_size = opts.member_size;
    auto opened =
        fileio::GzipLineWriterBlocking::open(tw.path, std::move(opts));
    if (!opened) {
        return common::make_error<"trace_close: cannot open '{}': {}">(
            common::errorcode_of(opened.error()), tw.path.str(),
            opened.error().message());
    }
    auto& writer = *opened;
    const dstd::StringView buf = tw.buffer;
    const std::size_t end = buf.rfind('\n') + 1;
    std::size_t pos = 0;
    while (pos < end) {
        std::size_t cut = buf.find('\n', pos + member_size);
        cut = cut == dstd::StringView::npos || cut >= end ? end : cut + 1;
        if (auto result = writer.append(buf.substr(pos, cut - pos)); !result) {
            return common::make_error<"trace_close: cannot write '{}': {}">(
                common::errorcode_of(result.error()), tw.path.str(),
                result.error().message());
        }
        pos = cut;
    }
    if (auto result = writer.close(buf.substr(end)); !result) {
        return common::make_error<"trace_close: cannot finish '{}': {}">(
            common::errorcode_of(result.error()), tw.path.str(),
            result.error().message());
    }
    return {};
}
}  // namespace

dstd::Result<void> PluginFold::close_trace_writer(::dftu_trace_writer* w) {
    auto* tw = reinterpret_cast<PluginTraceWriter*>(w);
    if (!tw) {
        return common::make_error<"trace_close: the writer is NULL">(
            common::ErrorCode::InvalidArgument);
    }
    dstd::Result<void> result = write_trace_file(*tw);
    for (auto it = trace_writers_.begin(); it != trace_writers_.end(); ++it) {
        if (it->get() == tw) {
            trace_writers_.erase(it);
            break;
        }
    }
    return result;
}

PluginFold::PluginFold(const dftu_plugin* plugin,
                       dftracer::utils::dstd::StringIntern& intern,
                       SharedResultRegistry* results,
                       utils::plugins::NamedResultRegistry* named_results,
                       dstd::String plugin_name, std::uint64_t memory_budget,
                       const StateRegistry* states,
                       dstd::SharedPtr<PluginMemory> memory)
    : plugin_(plugin),
      plugin_name_(std::move(plugin_name)),
      intern_(&intern),
      results_(results),
      named_results_(named_results),
      memory_budget_(memory_budget),
      memory_(std::move(memory)),
      states_(states) {
    if (!memory_) memory_ = dstd::make_shared<PluginMemory>(plugin_name_);
    if (states_) {
        state_accums_.reserve(states_->size());
        for (const RegisteredState& reg : *states_)
            state_accums_.push_back(dstd::make_unique<StateAccum>(
                reg, memory_budget_, plugin_label()));
    }

    if (plugin_->make_slice) {
        plugins::AbiContext ctx;
        void* made = nullptr;
        const dftu_status status =
            plugin_->make_slice(ctx.get(), plugin_->self, &made);
        if (status < 0) {
            slice_error_ = callback_error(plugin_label(), "make_slice", status,
                                          ctx.message());
        } else {
            slice_ = made;
        }
    }

    host_.struct_size = sizeof(dftu_plugin_host);
    host_.h = this;
    host_.get_service = host_get_service;
    host_.resolve = host_resolve;
    host_.intern = host_intern;
    host_.log = host_log;

    // An invalid filter is logged and left unset rather than aborting.
    const char* q =
        plugin_->plan_duql ? plugin_->plan_duql(plugin_->self) : nullptr;
    if (q && *q) {
        auto r = Query::from_string(q);
        if (r)
            query_ = std::move(*r);
        else
            DFTRACER_UTILS_LOG_ERROR("Plugin query '{}' is invalid: {}", q,
                                     r.error().message);
    }

    // Registered states are handed the SAME frame as the slice, and what they
    // read is invisible from the slice that declared the projection. A state
    // whose column was projected away would just see a NULL lookup and answer
    // wrongly, so a plugin with states keeps every column: a projection is an
    // optimisation, and losing it must never cost correctness.
    if (plugin_->reads && state_accums_.empty()) {
        const char* const* cols = plugin_->reads(plugin_->self);
        for (; cols && *cols; ++cols) projection_.emplace_back(*cols);
    }
}

void PluginFold::bind_ports(PortHub* hub, dstd::String port_namespace) {
    port_hub_ = hub;
    port_namespace_ = std::move(port_namespace);
    port_names_ = hub != nullptr
                      ? dstd::make_unique<PortNames>(hub, port_namespace_)
                      : nullptr;
}

PluginFold::~PluginFold() {
    if (::dftu_store_t* const store = store_.load(std::memory_order_acquire))
        ::dftu_store_free(store);
    if (slice_) plugin_->destroy_slice(slice_);
    memory_->release_tagged(this);
}

dstd::Result<::dftu_duql*> PluginFold::compile_query(dstd::StringView src) {
    auto r = Query::from_string(src);
    if (!r)
        return common::make_error(common::ErrorCode::Duql, r.error().message);
    compiled_queries_.push_back(std::move(*r));
    return reinterpret_cast<::dftu_duql*>(&compiled_queries_.back());
}

const PluginFold::MatchColumns& PluginFold::match_columns(
    const Query& q, const dftu_dataframe* df) {
    const std::uint64_t serial = dataframe::dataframe_handle_serial(df);
    if (serial != match_frame_serial_) {
        match_columns_.clear();
        match_frame_serial_ = serial;
    }
    for (const MatchColumns& m : match_columns_)
        if (m.query == &q) return m;

    const dataframe::DataFrame& frame = dataframe::dataframe_handle_view(df);
    MatchColumns m{&q, frame.num_rows(), {}};
    dstd::String args_name;
    for (dstd::StringView f : q.fields()) {
        // A path-decoded frame names each column by its path.
        dataframe::Series c = frame.column(f);
        const bool top = f == "cat" || f == "name" || f == "fhash" ||
                         f == "hhash" || f == "pid" || f == "tid" ||
                         f == "ts" || f == "dur";
        if (!c.valid() && !top) {
            args_name.assign("args.");
            args_name.append(common::strip_args_prefix(f));
            c = frame.column(args_name);
        }
        if (!c.valid()) continue;
        // Numbers are read from the value buffer, which only a FLAT column
        // has; strings read every encoding through string_at.
        if (!c.is_flat() && c.type() != dataframe::TypeId::String)
            c = c.materialize();
        m.columns.emplace_back(f, std::move(c));
    }
    match_columns_.push_back(std::move(m));
    return match_columns_.back();
}

int PluginFold::match_query(const Query& q, const dftu_dataframe* df,
                            std::int64_t row) {
    const MatchColumns& m = match_columns(q, df);
    if (row < 0 || row >= m.rows) return 0;
    match_qmap_.clear();
    for (const auto& [f, c] : m.columns) {
        if (c.is_null(row)) continue;
        switch (c.type()) {
            case dataframe::TypeId::Uint64:
                match_qmap_[f] = c.data<std::uint64_t>()[row];
                break;
            case dataframe::TypeId::Int64:
                match_qmap_[f] = c.data<std::int64_t>()[row];
                break;
            case dataframe::TypeId::Float64:
                match_qmap_[f] = c.data<double>()[row];
                break;
            case dataframe::TypeId::String:
                match_qmap_[f] = dstd::String(c.string_at(row));
                break;
            default:
                break;
        }
    }
    return q.evaluate(match_qmap_) ? 1 : 0;
}

dstd::Vector<dstd::String> PluginFold::extra_captures() const {
    dstd::Vector<dstd::String> reads = projection_;
    trace::views::detail::add_query_reads(query_, reads);
    return trace::views::detail::row_fold_extra_captures(reads);
}

// The same field reads as the scan's pod_matches, so plan_duql and
// duql_matches agree with it.
bool PluginFold::passes_query(const FoldEvent& ev) {
    return trace::views::detail::pod_matches(*query_, ev, *intern_, qmap_,
                                             qkeys_);
}

namespace {

bool is_data(const trace::views::detail::FoldEvent& event) {
    return event.phase != trace::RecordPhase::Metadata &&
           event.phase != trace::RecordPhase::Unknown;
}

}  // namespace

// Materialize the (query-passing, non-metadata) events of this batch into a
// native DataFrame and hand it across the ABI as a dftu_dataframe, so the
// plugin runs SIMD column ops instead of a per-event loop. build_row_frame is
// the same columnar materializer NativeRowFold uses.
dstd::Result<void> PluginFold::step(const FoldBatch& batch) {
    // Before the plugin's own filter, which does not choose the store.
    if (std::any_of(batch.events.begin(), batch.events.end(), is_data))
        note_events(batch.unit);
    else
        note_unit(batch.unit);
    if (slice_error_) return *slice_error_;
    // A transform steps by rewriting the batch; on_batch is not called
    // beside it (the transform accumulates inside its own call).
    const bool has_transform = slice_ && plugin_->transform;
    const bool has_on_batch = slice_ && plugin_->on_batch && !has_transform;
    if (!has_on_batch && !has_transform && state_accums_.empty()) return {};

    // A transform sees the whole batch, whatever it declared in reads.
    const dstd::Vector<dstd::String> every_column;
    const dstd::Vector<dstd::String>& projection =
        has_transform ? every_column : projection_;

    dataframe::DataFrame df;
    if (port_bus_ && port_bus_->frame) {
        df = rewritten_batch(*port_bus_->frame, projection);
    } else {
        col_scratch_.clear();
        for (const auto& fe : batch.events) {
            if (!is_data(fe)) continue;
            if (query_ && !passes_query(fe)) continue;
            col_scratch_.push_back(fe);
        }
        if (col_scratch_.empty()) return {};
        // An empty projection is build_row_frame's "every column", which for
        // a batch with many arg keys is a Series per key.
        df = trace::views::detail::build_row_frame(
            dstd::Span<const trace::views::detail::FoldEvent>(col_scratch_),
            *intern_, projection, 1.0, col_scratch_.front().by_path);
    }
    if (df.num_rows() == 0) return {};

    dftu_dataframe* cdf = share_as_c_frame(df);
    dstd::Result<void> stepped;
    BatchTxnScope open_batch(*txn_);
    dstd::Optional<dataframe::DataFrame> rewritten;
    if (has_transform) {
        plugins::AbiContext ctx;
        ::dftu_dataframe* out = nullptr;
        BatchCallbackScope in_batch;
        const dftu_status status =
            plugin_->transform(ctx.get(), slice_, cdf, &host_, &out);
        if (status < 0) {
            stepped = callback_error(plugin_label(), "transform", status,
                                     ctx.message());
            if (out) dftu_dataframe_free(out);
        } else if (out) {
            // Every fold after this one in the batch reads the rewrite; with
            // no bus (a fold driven alone) there is no one to hand it to.
            if (port_bus_) {
                rewritten = dataframe::dataframe_handle_take(out);
                // The label is built only while checking, which is off for a
                // shipped scan.
                if (dataframe::plugin_check_enabled())
                    stepped = check_plugin_frame(
                        *rewritten,
                        dstd::fmt<"plugin '{}' transform">(plugin_label()));
            } else {
                dftu_dataframe_free(out);
            }
        }
    } else if (has_on_batch) {
        plugins::AbiContext ctx;
        BatchCallbackScope in_batch;
        const dftu_status status =
            plugin_->on_batch(ctx.get(), slice_, cdf, &host_);
        if (status < 0) {
            stepped = callback_error(plugin_label(), "on_batch", status,
                                     ctx.message());
        }
    }
    if (stepped) stepped = commit_batch(cdf);
    if (stepped && rewritten) port_bus_->frame = std::move(rewritten);
    dftu_dataframe_free(cdf);
    poll_reclaim();
    return stepped;
}

void PluginFold::port_publish(std::uint64_t key, const void* data,
                              std::uint32_t len) {
    if (!port_bus_) return;
    if (!txn_->is_open()) {
        port_bus_->publish(key, data, len);
        return;
    }
    if (memory::explicit_hard_cap() != 0) {
        const std::size_t need = txn_->publish_room(len);
        if (!memory::detail::current_pool().try_reserve(need)) {
            txn_->fail(port_error(need));
            return;
        }
    }
    txn_->publish(key, data, len);
}

dstd::Error PluginFold::port_error(std::size_t need) const {
    return dstd::Error::from_format<
        "plugin '{}' port publish: no memory for {} bytes">(
        dstd::Condition::OutOfMemory, plugin_label(), need);
}

dstd::Result<void> PluginFold::commit_batch(const ::dftu_dataframe* df) {
    auto group = txn_->take_store_batches();
    if (!group) return group.error();
    for (AggAccum* acc : txn_->touched()) {
        if (auto ready = agg_prepare(*acc); !ready) return ready;
    }
    memory::Reservation port_room;
    if (txn_->port_bytes() != 0 && memory::explicit_hard_cap() != 0) {
        const std::size_t added = txn_->port_bytes();
        const std::size_t need = dstd::bits::add_sat(
            port_bus_->reserve_room(added), txn_->port_entry_bytes());
        port_room = memory::detail::current_pool().try_reserve(need);
        if (!port_room) return port_error(need);
        // Grown once here, so no publish grows it after the store commit.
        port_room.release();
        port_bus_->reserve(added);
        port_room = memory::detail::current_pool().try_reserve(
            txn_->port_entry_bytes());
        if (!port_room) return port_error(txn_->port_entry_bytes());
    }
    const bool states = df != nullptr && !state_accums_.empty();
    if (states) {
        // Last before the store, since nothing can take a batch back out of a
        // state that updated.
        BatchCallbackScope in_batch;
        if (auto updated = states_update(df); !updated) {
            states_fail(updated.error());
            return updated;
        }
    }
    if (!group->empty()) {
        if (auto stored = commit_store(std::move(*group)); !stored) {
            const dstd::Error error =
                callback_error(plugin_label(), "store commit",
                               common::to_status(stored.error().condition()),
                               stored.error().message());
            if (states) states_fail(error);
            return error;
        }
    }
    // Nothing from here on is refused: an accumulator holds a checked delta, or
    // frames that fold surely, and the room for either was asked under a hard
    // cap.
    for (AggAccum* acc : txn_->touched()) {
        if (auto applied = agg_apply(*acc); !applied) return applied;
    }
    port_room.release();
    txn_->each_publish(
        [this](std::uint64_t key, const void* data, std::uint32_t len) {
            port_bus_->publish(key, data, len);
        });
    return {};
}

void BatchTxn::open(bool takes_store) {
    publishes_.clear();
    port_bytes_.clear();
    open_ = true;
    std::lock_guard<std::mutex> lock(mutex_);
    error_.reset();
    takes_store_ = takes_store;
}

void BatchTxn::close() {
    // Only this thread writes the flag, and no other thread touches `store_`
    // once it is off, so a batch that committed needs no lock here.
    if (takes_store_) {
        std::lock_guard<std::mutex> lock(mutex_);
        takes_store_ = false;
    }
    store_.clear();
    retired_.clear();
    for (AggAccum* acc : touched_) {
        acc->staged.clear();
        acc->delta.reset();
        acc->next.reset();
        acc->room.release();
        acc->touched = false;
    }
    touched_.clear();
    open_ = false;
}

void BatchTxn::fail(const dstd::Error& error) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (takes_store_ && !error_) error_ = error;
}

dstd::Optional<dstd::Error> BatchTxn::error() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return error_;
}

bool BatchTxn::stage(dstd::Vector<StagedStoreBatch>& batches) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!takes_store_) return false;
    store_.reserve(store_.size() + batches.size());
    for (StagedStoreBatch& batch : batches) store_.push_back(std::move(batch));
    return true;
}

void BatchTxn::retire(dstd::UniquePtr<Owned> handle) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (takes_store_) retired_.push_back(std::move(handle));
}

dstd::Result<dstd::Vector<StagedStoreBatch>> BatchTxn::take_store_batches() {
    std::lock_guard<std::mutex> lock(mutex_);
    takes_store_ = false;
    if (error_) return *error_;
    return std::exchange(store_, {});
}

void BatchTxn::touch(AggAccum& acc) {
    if (acc.touched) return;
    acc.touched = true;
    touched_.push_back(&acc);
}

void BatchTxn::publish(std::uint64_t key, const void* data, std::uint32_t len) {
    const auto* bytes = static_cast<const std::byte*>(data);
    publishes_.push_back({key, port_bytes_.size(), len});
    port_bytes_.insert(port_bytes_.end(), bytes, bytes + len);
}

std::size_t BatchTxn::publish_room(std::size_t len) const {
    // The list of publishes is small beside a publish it is worth asking for.
    const std::size_t held = port_bytes_.size();
    const std::size_t capacity = port_bytes_.capacity();
    if (len <= capacity - held) return 0;
    // A vector grows to twice its size or, with some libraries, its capacity.
    return std::max(dstd::bits::mul_sat(capacity, std::size_t{2}),
                    dstd::bits::add_sat(held, len));
}

std::size_t BatchTxn::port_entry_bytes() const {
    // An entry of the bus and its slot, while its table grows.
    constexpr std::size_t ENTRY_BYTES = 128;
    return dstd::bits::mul_sat(publishes_.size(), ENTRY_BYTES);
}

const void* BatchTxn::consume(std::uint64_t key,
                              std::uint32_t* out_size) const {
    for (std::size_t i = publishes_.size(); i-- > 0;) {
        if (publishes_[i].key != key) continue;
        if (out_size) *out_size = publishes_[i].len;
        // Null would read as no publish, and an empty vector has no data.
        static constexpr std::byte NO_BYTES{};
        if (port_bytes_.empty()) return &NO_BYTES;
        return port_bytes_.data() + publishes_[i].offset;
    }
    return nullptr;
}

namespace {

thread_local BatchTxn* t_open_batch = nullptr;

}  // namespace

BatchTxnScope::BatchTxnScope(BatchTxn& txn)
    : txn_(txn), outer_(std::exchange(t_open_batch, &txn)) {
    txn_.open();
}

BatchTxnScope::~BatchTxnScope() {
    txn_.close();
    t_open_batch = outer_;
}

BatchTxn* BatchTxnScope::current() noexcept { return t_open_batch; }

void PluginFold::watch_memory_requests() { memory_watch_.watch(*memory_); }

void PluginFold::poll_reclaim() { memory_watch_.poll(*memory_, this); }

// The batch a transform earlier in this step rewrote, cut down to this
// plugin's projection (by name; a column the rewrite dropped is absent, as
// reads documents) and to its plan_duql, which the events path applied per
// event and here runs as a frame mask. A query the frame cannot evaluate
// (a field the rewrite removed, a pattern match) is reported once and the
// rows pass unfiltered rather than being dropped.
dataframe::DataFrame PluginFold::rewritten_batch(
    const dataframe::DataFrame& frame,
    dstd::Span<const dstd::String> projection) {
    dataframe::DataFrame df;
    if (projection.empty()) {
        df.names = frame.names;
        for (const dataframe::Series& c : frame.columns)
            df.columns.push_back(c.share());
    } else {
        for (const dstd::String& name : projection) {
            for (std::size_t i = 0; i < frame.names.size(); ++i) {
                if (dstd::StringView(frame.names[i]) != name) continue;
                df.names.emplace_back(name);
                df.columns.push_back(frame.columns[i].share());
                break;
            }
        }
    }
    if (!query_ || df.columns.empty()) return df;
    auto mask = df.mask(*query_);
    if (mask) return df.filter(*mask);
    if (!query_on_rewrite_refused_) {
        query_on_rewrite_refused_ = true;
        DFTRACER_UTILS_LOG_ERROR(
            "[plugin:{}] its query cannot be applied to a batch an earlier "
            "plugin rewrote ({}); the rewritten rows pass unfiltered",
            plugin_name().empty() ? "plugin" : plugin_name(),
            mask.error().message());
    }
    return df;
}

dstd::Result<void> PluginFold::merge(Fold& other) {
    auto& o = static_cast<PluginFold&>(other);
    // The slices saw the units, so the master takes the index root from them
    // and finalize can reach the store service.
    // The slices saw the units and each handed out its own handle over the one
    // writer of the directory, so the master takes the root and does the flush.
    take_store_notes(o);
    memory_->retag(&o, this);
    if (auto states = states_merge(o); !states) return states.error();
    if (!slice_) return {};
    if (o.slice_) {
        plugins::AbiContext ctx;
        const dftu_status status = plugin_->merge(ctx.get(), slice_, o.slice_);
        if (status < 0)
            return callback_error(plugin_label(), "merge", status,
                                  ctx.message());
    }
    if (memory_->held_by(this) != 0) watch_memory_requests();
    poll_reclaim();

    // Fold each worker's aggregation accumulators into this master by name via
    // the engine's single merge path (agg_merge). An accumulator new to the
    // master is moved in whole; a shared name merges the two AggStates.
    for (const auto& [key, idx] : o.aggs_.index()) {
        dstd::UniquePtr<AggAccum>& src = o.aggs_[idx];
        if (!src || !src->state) continue;
        dstd::UniquePtr<AggAccum>* dst = aggs_.find(key);
        if (!dst) {
            aggs_.push(key, std::move(src));
        } else if ((*dst)->state) {
            if (auto joined = agg_join(**dst, *src); !joined) return joined;
        }
    }
    return {};
}

coro::CoroTask<dstd::Result<bool>> PluginFold::finalize(const CoverageSet&) {
    // Every way out, including a failure, ends this plugin's sends, so a
    // receiver later in the order never waits on a channel it will not fill.
    struct SendsDone {
        PortHub* hub;
        const dstd::String& space;
        ~SendsDone() {
            if (hub) hub->sender_finished(space);
        }
    } sends_done{port_hub_, port_namespace_};
    if (slice_error_) co_return *slice_error_;
    // Publish before on_finalize so a plugin finalizing later in fold order can
    // read this one's merged accumulators via agg_result().
    publish_aggs();
    auto materialized = materialize_aggs();
    if (!materialized) co_return materialized.error();
    auto states = states_finalize();
    if (!states) co_return states.error();
    if (slice_ && plugin_->on_finalize) {
        const coro::CancelView cancel = co_await coro::this_coro::cancel_view;
        plugins::AbiContext ctx(cancel);
        ::dftu_task* pending = nullptr;
        const dftu_status status =
            plugin_->on_finalize(ctx.get(), slice_, &host_, &pending);
        if (status < 0) {
            if (pending) plugins::free_abi_task(pending);
            co_return callback_error(plugin_label(), "on_finalize", status,
                                     ctx.message());
        }
        if (pending && plugins::abi_task(pending)->awaited) {
            co_return callback_error(plugin_label(), "on_finalize",
                                     DFTU_E_INVALID,
                                     "pending is a task that was already "
                                     "awaited");
        }
        if (pending) {
            plugins::AbiTask* task = plugins::abi_task(pending);
            const dftu_status done = co_await plugins::run_abi_task(task);
            const dstd::Error failure =
                done < 0 ? plugins::abi_task_error(*task) : dstd::Error();
            plugins::free_abi_task(pending);
            if (done < 0) {
                co_return callback_error(plugin_label(), "on_finalize", done,
                                         failure.message());
            }
        }
    }
    auto flushed = store_flush();
    if (!flushed) co_return flushed.error();
    co_return false;
}

}  // namespace dftracer::utils::plugins::host
