// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>

#include <cerrno>
#include <cstring>

namespace dftracer::utils::dstd::internal {

namespace {

constexpr std::uint64_t NANOSECONDS_PER_SECOND = 1000000000ULL;

fs::FileKind kind_from_mode(std::uint32_t mode) noexcept {
    if (S_ISREG(mode)) return fs::FileKind::File;
    if (S_ISDIR(mode)) return fs::FileKind::Directory;
    if (S_ISLNK(mode)) return fs::FileKind::Symlink;
    return fs::FileKind::Other;
}

std::uint64_t mtime_nanoseconds(const struct stat& info) noexcept {
#if defined(__APPLE__)
    const auto& time = info.st_mtimespec;
#else
    const auto& time = info.st_mtim;
#endif
    return static_cast<std::uint64_t>(time.tv_sec) * NANOSECONDS_PER_SECOND +
           static_cast<std::uint64_t>(time.tv_nsec);
}

// strerror_r returns the text in glibc and a status in POSIX.
[[maybe_unused]] StringView error_text(StringView text, StringView) {
    return text;
}
[[maybe_unused]] StringView error_text(int status, StringView buffer) {
    return status == 0 ? buffer : StringView("unknown error");
}

}  // namespace

fs::FileStat make_file_stat(const struct stat& info) noexcept {
    fs::FileStat out;
    out.size = static_cast<std::uint64_t>(info.st_size);
    out.mtime_ns = mtime_nanoseconds(info);
    out.dev = static_cast<std::uint64_t>(info.st_dev);
    out.ino = static_cast<std::uint64_t>(info.st_ino);
    out.mode = static_cast<std::uint32_t>(info.st_mode);
    out.kind = kind_from_mode(out.mode);
    return out;
}

Condition condition_from_errno(int error) noexcept {
    if (error == ENOENT || error == ENOTDIR) return Condition::NotFound;
    if (error == EINVAL || error == ENAMETOOLONG) {
        return Condition::InvalidArgument;
    }
    if (error == ENOSPC || error == EDQUOT) return Condition::NoSpace;
    if (error == ENOMEM) return Condition::OutOfMemory;
    if (error == ENOTSUP || error == ENOSYS) return Condition::Unsupported;
#if ENOTSUP != EOPNOTSUPP
    if (error == EOPNOTSUPP) return Condition::Unsupported;
#endif
    // The lock table is full for now; a later try can work.
    if (error == ENOLCK) return Condition::Timeout;
    return Condition::Io;
}

String make_message(StringView first, StringView second, StringView text) {
    if (second.empty()) return fmt<"{}: {}">(first, text);
    return fmt<"{} -> {}: {}">(first, second, text);
}

String errno_text(int error) {
    char buffer[256] = {};
    // The call fills the buffer, so its result comes before the view of it.
    const auto result = ::strerror_r(error, buffer, sizeof(buffer));
    return String(error_text(result, buffer));
}

Error errno_error(int error, StringView first, StringView second) {
    return Error(condition_from_errno(error),
                 make_message(first, second, errno_text(error)));
}

Error unlink_failed(File file, StringView path, int error) {
    Error result = errno_error(error, path);
    file.close().discard();
    fs::remove(PathView(path)).discard();
    return result;
}

Span<const ByteView> skip_written(Span<const ByteView> data,
                                  std::size_t& bytes) noexcept {
    while (!data.empty() && bytes >= data.front().size()) {
        bytes -= data.front().size();
        data = data.subspan(1);
    }
    return data;
}

}  // namespace dftracer::utils::dstd::internal
