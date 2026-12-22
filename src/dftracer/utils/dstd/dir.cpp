// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/os.h>
#include <dirent.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdint>

namespace dftracer::utils::dstd {

using internal::errno_error;
using internal::PathCString;
namespace {
fs::FileKind kind_from_dtype(unsigned char type) noexcept {
    switch (type) {
        case DT_REG:
            return fs::FileKind::File;
        case DT_DIR:
            return fs::FileKind::Directory;
        case DT_LNK:
            return fs::FileKind::Symlink;
        case DT_UNKNOWN:
            return fs::FileKind::Unknown;
        default:
            return fs::FileKind::Other;
    }
}

}  // namespace
DirEntries::DirEntries(void* listing) noexcept : listing_(listing) {
    advance();
}

DirEntries::DirEntries(DirEntries&& other) noexcept
    : listing_(other.listing_), current_(other.current_), error_(other.error_) {
    other.listing_ = nullptr;
    other.current_ = {};
}

DirEntries& DirEntries::operator=(DirEntries&& other) noexcept {
    if (this != &other) {
        if (listing_ != nullptr) ::closedir(static_cast<DIR*>(listing_));
        listing_ = other.listing_;
        current_ = other.current_;
        error_ = other.error_;
        other.listing_ = nullptr;
        other.current_ = {};
    }
    return *this;
}

DirEntries::~DirEntries() {
    if (listing_ != nullptr) ::closedir(static_cast<DIR*>(listing_));
}

void DirEntries::advance() {
    current_ = {};
    error_ = 0;
    if (listing_ == nullptr) return;
    DIR* dir = static_cast<DIR*>(listing_);
    for (;;) {
        errno = 0;
        const struct dirent* entry = ::readdir(dir);
        if (entry == nullptr) {
            error_ = errno;
            return;
        }
        const StringView name(entry->d_name);
        if (name == "." || name == "..") continue;
        current_.name = name;
        current_.kind = kind_from_dtype(entry->d_type);
        return;
    }
}

DirEntries::iterator& DirEntries::iterator::operator++() {
    owner_->advance();
    if (owner_->current_.name.data() == nullptr) owner_ = nullptr;
    return *this;
}

DirEntries::iterator DirEntries::begin() {
    if (current_.name.data() == nullptr) return end();
    return iterator(this);
}

DirEntries::iterator DirEntries::end() noexcept { return iterator(); }

Expected<Dir, Error> Dir::open(PathView path) {
    const PathCString name(path.str());
    const int fd = ::open(name.c_str(), O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (fd < 0) return Unexpected(errno_error(errno, path.str()));
    return Dir(ScopedFd(fd));
}

Expected<Dir, Error> Dir::open_fd(int fd) {
    const int copy = ::openat(fd, ".", O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (copy < 0) return Unexpected(errno_error(errno, "openat"));
    return Dir(ScopedFd(copy));
}

Expected<fs::FileStat, Error> Dir::stat(StringView name) const {
    const PathCString relative(name);
    struct stat info;
    if (::fstatat(fd_.get(), relative.c_str(), &info, 0) != 0) {
        return Unexpected(errno_error(errno, name));
    }
    return internal::make_file_stat(info);
}

Expected<fs::FileStat, Error> Dir::lstat(StringView name) const {
    const PathCString relative(name);
    struct stat info;
    if (::fstatat(fd_.get(), relative.c_str(), &info, AT_SYMLINK_NOFOLLOW) !=
        0) {
        return Unexpected(errno_error(errno, name));
    }
    return internal::make_file_stat(info);
}

Expected<Dir, Error> Dir::open_dir(StringView name) const {
    const PathCString relative(name);
    const int fd = ::openat(fd_.get(), relative.c_str(),
                            O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (fd < 0) return Unexpected(errno_error(errno, name));
    return Dir(ScopedFd(fd));
}

Expected<Dir, Error> Dir::open_dir_nofollow(StringView name) const {
    const PathCString relative(name);
    const int fd = ::openat(fd_.get(), relative.c_str(),
                            O_RDONLY | O_CLOEXEC | O_DIRECTORY | O_NOFOLLOW);
    if (fd < 0) return Unexpected(errno_error(errno, name));
    return Dir(ScopedFd(fd));
}

Expected<ScopedFd, Error> Dir::open_file(StringView name, int flags,
                                         int mode) const {
    const PathCString relative(name);
    const int fd =
        ::openat(fd_.get(), relative.c_str(), flags | O_CLOEXEC, mode);
    if (fd < 0) return Unexpected(errno_error(errno, name));
    return ScopedFd(fd);
}

Expected<bool, Error> Dir::make_dir(StringView name, int mode) const {
    const PathCString relative(name);
    if (::mkdirat(fd_.get(), relative.c_str(), static_cast<mode_t>(mode)) ==
        0) {
        return true;
    }
    if (errno == EEXIST) return false;
    return Unexpected(errno_error(errno, name));
}

Expected<String, Error> Dir::make_unique_dir(StringView prefix) const {
    static constexpr StringView LETTERS =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    static constexpr std::size_t SUFFIX_CHARS = 6;
    static constexpr int ATTEMPTS = 128;
    static std::atomic<std::uint64_t> counter{0};
    for (int attempt = 0; attempt < ATTEMPTS; ++attempt) {
        // splitmix64 of the pid, the clock and a counter of this process.
        std::uint64_t mixed = hash::splitmix64(
            (static_cast<std::uint64_t>(::getpid()) << 32) ^ steady_now_ns() ^
            (counter.fetch_add(1, std::memory_order_relaxed) *
             hash::GOLDEN_RATIO));
        String name(prefix);
        for (std::size_t i = 0; i < SUFFIX_CHARS; ++i) {
            name.push_back(LETTERS[mixed % LETTERS.size()]);
            mixed /= LETTERS.size();
        }
        auto made = make_dir(name, 0700);
        if (!made.has_value()) return Unexpected(made.error());
        if (*made) return name;
    }
    return Unexpected(errno_error(EEXIST, prefix));
}

Expected<void, Error> Dir::rename(StringView name, const Dir& to,
                                  StringView to_name) const {
    const PathCString from(name);
    const PathCString target(to_name);
    if (::renameat(fd_.get(), from.c_str(), to.fd(), target.c_str()) != 0) {
        return Unexpected(errno_error(errno, name, to_name));
    }
    return {};
}

Expected<bool, Error> Dir::rename_no_replace(StringView name, const Dir& to,
                                             StringView to_name) const {
    const PathCString from(name);
    const PathCString target(to_name);
#if defined(__APPLE__)
    const int status = ::renameatx_np(fd_.get(), from.c_str(), to.fd(),
                                      target.c_str(), RENAME_EXCL);
#else
    const int status = ::renameat2(fd_.get(), from.c_str(), to.fd(),
                                   target.c_str(), RENAME_NOREPLACE);
#endif
    if (status == 0) return true;
    const int error = errno;
    if (error == EEXIST) return false;
    if (error == EINVAL || error == ENOSYS || error == ENOTSUP) {
        return Unexpected(
            Error(Condition::Unsupported,
                  internal::make_message(
                      name, to_name,
                      "the file system cannot rename without replacing")));
    }
    return Unexpected(errno_error(error, name, to_name));
}

Expected<bool, Error> Dir::link(StringView name, const Dir& to,
                                StringView to_name) const {
    const PathCString from(name);
    const PathCString target(to_name);
    if (::linkat(fd_.get(), from.c_str(), to.fd(), target.c_str(), 0) == 0) {
        return true;
    }
    const int error = errno;
    if (error == EEXIST) return false;
    if (error == EPERM || error == ENOTSUP || error == EOPNOTSUPP ||
        error == EXDEV || error == EMLINK || error == ENOSYS) {
        return Unexpected(
            Error(Condition::Unsupported,
                  internal::make_message(
                      name, to_name, "the file system cannot link the file")));
    }
    return Unexpected(errno_error(error, name, to_name));
}

Expected<void, Error> Dir::unlink(StringView name) const {
    const PathCString relative(name);
    if (::unlinkat(fd_.get(), relative.c_str(), 0) != 0) {
        return Unexpected(errno_error(errno, name));
    }
    return {};
}

Expected<bool, Error> Dir::remove_dir(StringView name) const {
    const PathCString relative(name);
    if (::unlinkat(fd_.get(), relative.c_str(), AT_REMOVEDIR) == 0) return true;
    if (errno == ENOTEMPTY || errno == EEXIST) return false;
    return Unexpected(errno_error(errno, name));
}

Expected<DirEntries, Error> Dir::entries() const {
    const int copy =
        ::openat(fd_.get(), ".", O_RDONLY | O_CLOEXEC | O_DIRECTORY);
    if (copy < 0) return Unexpected(errno_error(errno, "openat"));
    DIR* dir = ::fdopendir(copy);
    if (dir == nullptr) {
        const int error = errno;
        ::close(copy);
        return Unexpected(errno_error(error, "fdopendir"));
    }
    return DirEntries(static_cast<void*>(dir));
}

}  // namespace dftracer::utils::dstd
