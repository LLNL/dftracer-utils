// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/vector.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <ctime>

namespace dftracer::utils::dstd::fs {

using internal::errno_error;
using internal::make_message;
using internal::PathCString;

namespace {

constexpr std::uint64_t NANOSECONDS_PER_SECOND = 1000000000ULL;
constexpr std::size_t COPY_BUFFER_SIZE = 64 * 1024;
constexpr std::uint32_t PERMISSION_BITS = 017777;

Error not_a_directory_error(PathView path) {
    return Error(Condition::Io,
                 make_message(path.str(), {}, "exists and is not a directory"));
}

Error invalid_error(StringView what) {
    return Error(Condition::InvalidArgument, what);
}

/// The path without trailing separators, so lstat names a symlink itself and
/// not its target. A bare root keeps its separator.
StringView strip_trailing_separators(StringView path) noexcept {
    const std::size_t root = path_detail::root_size(path, HOST_PATH_STYLE);
    std::size_t end = path.size();
    while (end > root && end > 1 &&
           path_detail::is_separator(path[end - 1], HOST_PATH_STYLE)) {
        --end;
    }
    return path.substr(0, end);
}

Expected<Dir, Error> open_dir_nofollow(int parent, StringView name,
                                       StringView shown) {
    const PathCString relative(name);
    const int fd = ::openat(parent, relative.c_str(),
                            O_RDONLY | O_CLOEXEC | O_DIRECTORY | O_NOFOLLOW);
    if (fd < 0) return Unexpected(errno_error(errno, shown));
    return Dir(ScopedFd(fd));
}

struct NamedEntry {
    std::size_t offset;
    std::size_t size;
    FileKind kind;
};

/// Entry names of one directory, packed in one buffer.
struct Listing {
    String names;
    Vector<NamedEntry> entries;

    StringView name(const NamedEntry& entry) const {
        return StringView(names).substr(entry.offset, entry.size);
    }
};

/// Reads every entry of dir into out and closes the listing, so a caller
/// that descends holds one descriptor per level.
Expected<void, Error> list_entries(const Dir& dir, StringView shown,
                                   Listing& out) {
    Expected<DirEntries, Error> entries = dir.entries();
    if (!entries) return Unexpected(entries.error());
    for (const DirEntry& entry : *entries) {
        out.entries.push_back(
            NamedEntry{out.names.size(), entry.name.size(), entry.kind});
        out.names.append(entry.name);
    }
    if (entries->error() != 0) {
        return Unexpected(errno_error(entries->error(), shown));
    }
    return {};
}

struct WalkState {
    FunctionRef<WalkAction(PathView, FileKind)> fn;
    String* path;
    std::uint64_t count = 0;
    bool stopped = false;
    /// A child that is gone between the listing and its stat is an error.
    bool strict = false;
};

Expected<void, Error> walk_children(const Dir& dir, WalkState& state) {
    const std::size_t parent_size = state.path->size();
    Listing listing;
    const Expected<void, Error> listed =
        list_entries(dir, StringView(*state.path), listing);
    if (!listed) return listed;
    for (const NamedEntry& entry : listing.entries) {
        if (state.stopped) break;
        const StringView name = listing.name(entry);
        FileKind kind = entry.kind;
        if (kind == FileKind::Unknown) {
            const Expected<FileStat, Error> found = dir.lstat(name);
            if (!found) {
                if (found.error().is(Condition::NotFound) && !state.strict) {
                    continue;
                }
                return Unexpected(found.error());
            }
            kind = found->kind;
        }
        state.path->push_back(PATH_SEPARATOR);
        state.path->append(name);
        ++state.count;
        const WalkAction action = state.fn(PathView(*state.path), kind);
        if (action == WalkAction::Stop) {
            state.stopped = true;
        } else if (kind == FileKind::Directory &&
                   action != WalkAction::SkipDir) {
            Expected<Dir, Error> child =
                open_dir_nofollow(dir.fd(), name, StringView(*state.path));
            if (!child) return Unexpected(child.error());
            const Expected<void, Error> below = walk_children(*child, state);
            if (!below) return below;
        }
        state.path->resize(parent_size);
    }
    return {};
}

/// Removes everything below dir by name relative to the held descriptor, so a
/// subdirectory swapped for a symlink during the run is never followed.
Expected<std::uint64_t, Error> remove_children(Dir& dir, String& shown) {
    Listing listing;
    const Expected<void, Error> listed =
        list_entries(dir, StringView(shown), listing);
    if (!listed) return Unexpected(listed.error());
    std::uint64_t count = 0;
    const std::size_t parent_size = shown.size();
    for (const NamedEntry& entry : listing.entries) {
        const StringView name = listing.name(entry);
        shown.push_back(PATH_SEPARATOR);
        shown.append(name);
        const PathCString relative{name};
        struct stat info;
        if (::fstatat(dir.fd(), relative.c_str(), &info, AT_SYMLINK_NOFOLLOW) !=
            0) {
            const int error = errno;
            if (error == ENOENT) {
                shown.resize(parent_size);
                continue;
            }
            return Unexpected(errno_error(error, StringView(shown)));
        }
        if (S_ISDIR(info.st_mode)) {
            Expected<Dir, Error> child =
                open_dir_nofollow(dir.fd(), name, StringView(shown));
            if (!child) return Unexpected(child.error());
            const Expected<std::uint64_t, Error> below =
                remove_children(*child, shown);
            if (!below) return below;
            count += *below;
            if (::unlinkat(dir.fd(), relative.c_str(), AT_REMOVEDIR) != 0 &&
                errno != ENOENT) {
                return Unexpected(errno_error(errno, StringView(shown)));
            }
        } else if (::unlinkat(dir.fd(), relative.c_str(), 0) != 0 &&
                   errno != ENOENT) {
            return Unexpected(errno_error(errno, StringView(shown)));
        }
        ++count;
        shown.resize(parent_size);
    }
    return count;
}

Expected<void, Error> copy_entry(PathView from, PathView to, CopyMode mode) {
    const Expected<FileStat, Error> found = lstat(from);
    if (!found) return Unexpected(found.error());
    if (found->kind == FileKind::Directory) {
        const PathCString target(to.str());
        if (::mkdir(target.c_str(), 0777) != 0) {
            const int error = errno;
            if (error != EEXIST || mode == CopyMode::FailIfExists) {
                return Unexpected(errno_error(error, to.str()));
            }
            const Expected<bool, Error> is_dir = is_directory(to);
            if (!is_dir.has_value()) return Unexpected(is_dir.error());
            if (!*is_dir) return Unexpected(not_a_directory_error(to));
        }
        const Expected<Dir, Error> dir = Dir::open(from);
        if (!dir) return Unexpected(dir.error());
        Expected<DirEntries, Error> listing = dir->entries();
        if (!listing) return Unexpected(listing.error());
        for (const DirEntry& entry : *listing) {
            const Path child_from = from / entry.name;
            const Path child_to = to / entry.name;
            const Expected<void, Error> copied =
                copy_entry(child_from.view(), child_to.view(), mode);
            if (!copied) return copied;
        }
        if (listing->error() != 0) {
            return Unexpected(errno_error(listing->error(), from.str()));
        }
        if (::chmod(target.c_str(), found->mode & 07777) != 0) {
            return Unexpected(errno_error(errno, to.str()));
        }
        return {};
    }
    if (found->kind != FileKind::Symlink) return copy_file(from, to, mode);
    const PathCString source(from.str());
    char target_text[PATH_MAX];
    const ssize_t length =
        ::readlink(source.c_str(), target_text, sizeof target_text - 1);
    if (length < 0) return Unexpected(errno_error(errno, from.str()));
    target_text[length] = '\0';
    const PathCString link(to.str());
    if (::symlink(target_text, link.c_str()) == 0) return {};
    const int error = errno;
    if (error != EEXIST || mode == CopyMode::FailIfExists) {
        return Unexpected(errno_error(error, to.str()));
    }
    if (::unlink(link.c_str()) != 0 ||
        ::symlink(target_text, link.c_str()) != 0) {
        return Unexpected(errno_error(errno, to.str()));
    }
    return {};
}

}  // namespace

Expected<FileStat, Error> stat(PathView path) {
    const PathCString name(path.str());
    struct stat info;
    if (::stat(name.c_str(), &info) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return internal::make_file_stat(info);
}

Expected<FileStat, Error> lstat(PathView path) {
    const PathCString name(path.str());
    struct stat info;
    if (::lstat(name.c_str(), &info) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return internal::make_file_stat(info);
}

Expected<bool, Error> exists(PathView path) {
    const PathCString name(path.str());
    struct stat info;
    if (::stat(name.c_str(), &info) == 0) return true;
    const int error = errno;
    if (error == ENOENT || error == ENOTDIR) return false;
    return Unexpected(errno_error(error, path.str()));
}

namespace {

Expected<bool, Error> is_kind(PathView path, FileKind kind) {
    const Expected<FileStat, Error> found = stat(path);
    if (found) return found->kind == kind;
    if (found.error().is(Condition::NotFound)) return false;
    return Unexpected(found.error());
}

}  // namespace

Expected<bool, Error> is_directory(PathView path) {
    return is_kind(path, FileKind::Directory);
}

Expected<bool, Error> is_regular_file(PathView path) {
    return is_kind(path, FileKind::File);
}

Expected<bool, Error> create_directory(PathView path) {
    const PathCString name(path.str());
    if (::mkdir(name.c_str(), 0777) == 0) return true;
    const int error = errno;
    if (error != EEXIST) return Unexpected(errno_error(error, path.str()));
    const Expected<FileStat, Error> found = stat(path);
    if (!found) return Unexpected(found.error());
    if (found->kind != FileKind::Directory) {
        return Unexpected(not_a_directory_error(path));
    }
    return false;
}

Expected<bool, Error> create_directories(PathView path) {
    const StringView bytes = path.str();
    if (bytes.empty()) {
        return Unexpected(invalid_error("empty path, no directory to create"));
    }
    const std::size_t root = path_detail::root_size(bytes, HOST_PATH_STYLE);
    std::size_t end = bytes.size();
    while (end > root &&
           path_detail::is_separator(bytes[end - 1], HOST_PATH_STYLE)) {
        --end;
    }
    bool created = false;
    for (std::size_t at = root + 1; at <= end; ++at) {
        if (at < end &&
            !path_detail::is_separator(bytes[at], HOST_PATH_STYLE)) {
            continue;
        }
        const StringView prefix = bytes.substr(0, at);
        if (prefix.size() <= root) continue;
        const Expected<bool, Error> made = create_directory(PathView(prefix));
        if (!made.has_value()) return Unexpected(made.error());
        created = created || *made;
    }
    return created;
}

Expected<bool, Error> remove(PathView path) {
    const StringView bytes = strip_trailing_separators(path.str());
    const Expected<FileStat, Error> found = lstat(PathView(bytes));
    if (!found) {
        if (found.error().is(Condition::NotFound)) return false;
        return Unexpected(found.error());
    }
    const PathCString name(bytes);
    const int failed = found->kind == FileKind::Directory
                           ? ::rmdir(name.c_str())
                           : ::unlink(name.c_str());
    if (failed == 0) return true;
    const int error = errno;
    if (error == ENOENT || error == ENOTDIR) return false;
    return Unexpected(errno_error(error, path.str()));
}

Expected<std::uint64_t, Error> remove_all(PathView path) {
    const StringView bytes = strip_trailing_separators(path.str());
    const Expected<FileStat, Error> found = lstat(PathView(bytes));
    if (!found) {
        if (found.error().is(Condition::NotFound)) return std::uint64_t{0};
        return Unexpected(found.error());
    }
    if (found->kind != FileKind::Directory) {
        const Expected<bool, Error> removed = remove(PathView(bytes));
        if (!removed.has_value()) return Unexpected(removed.error());
        return static_cast<std::uint64_t>(*removed);
    }
    Expected<Dir, Error> dir = open_dir_nofollow(AT_FDCWD, bytes, bytes);
    if (!dir) {
        if (dir.error().is(Condition::NotFound)) return std::uint64_t{0};
        return Unexpected(dir.error());
    }
    String shown(bytes);
    const Expected<std::uint64_t, Error> below = remove_children(*dir, shown);
    if (!below) return below;
    const PathCString name(bytes);
    if (::rmdir(name.c_str()) != 0) {
        const int error = errno;
        if (error == ENOENT) return *below;
        return Unexpected(errno_error(error, bytes));
    }
    return *below + 1;
}

Expected<void, Error> rename(PathView from, PathView to) {
    const PathCString source(from.str());
    const PathCString target(to.str());
    if (::rename(source.c_str(), target.c_str()) != 0) {
        return Unexpected(errno_error(errno, from.str(), to.str()));
    }
    return {};
}

Expected<bool, Error> rename_no_replace(PathView from, PathView to) {
    const PathCString source(from.str());
    const PathCString target(to.str());
#if defined(__APPLE__)
    const int status =
        ::renamex_np(source.c_str(), target.c_str(), RENAME_EXCL);
#else
    const int status = ::renameat2(AT_FDCWD, source.c_str(), AT_FDCWD,
                                   target.c_str(), RENAME_NOREPLACE);
#endif
    if (status == 0) return true;
    const int error = errno;
    if (error == EEXIST) return false;
    if (error == EINVAL || error == ENOSYS || error == ENOTSUP) {
        return Unexpected(Error(
            Condition::Unsupported,
            make_message(from.str(), to.str(),
                         "the file system cannot rename without replacing")));
    }
    return Unexpected(errno_error(error, from.str(), to.str()));
}

Expected<void, Error> rename_exchange(PathView a, PathView b) {
    const PathCString first(a.str());
    const PathCString second(b.str());
#if defined(__APPLE__)
    const int status = ::renamex_np(first.c_str(), second.c_str(), RENAME_SWAP);
#else
    const int status = ::renameat2(AT_FDCWD, first.c_str(), AT_FDCWD,
                                   second.c_str(), RENAME_EXCHANGE);
#endif
    if (status == 0) return {};
    const int error = errno;
    if (error == EINVAL || error == ENOSYS || error == ENOTSUP) {
        return Unexpected(
            Error(Condition::Unsupported,
                  make_message(a.str(), b.str(),
                               "the file system cannot swap two entries")));
    }
    return Unexpected(errno_error(error, a.str(), b.str()));
}

Expected<void, Error> copy_file(PathView from, PathView to, CopyMode mode) {
    const PathCString source(from.str());
    const PathCString target(to.str());
    ScopedFd in(::open(source.c_str(), O_RDONLY | O_CLOEXEC));
    if (!in.valid()) return Unexpected(errno_error(errno, from.str()));
    constexpr int WRITE_FLAGS = O_WRONLY | O_CLOEXEC;
    bool created = true;
    ScopedFd out;
    if (mode == CopyMode::FailIfExists) {
        out.reset(::open(target.c_str(), WRITE_FLAGS | O_CREAT | O_EXCL, 0644));
    } else {
        out.reset(::open(target.c_str(), WRITE_FLAGS));
        created = false;
        if (!out.valid() && errno == ENOENT) {
            out.reset(
                ::open(target.c_str(), WRITE_FLAGS | O_CREAT | O_EXCL, 0644));
            created = true;
        }
    }
    if (!out.valid()) return Unexpected(errno_error(errno, to.str()));
    const auto fail = [&](Error error) -> Expected<void, Error> {
        if (created) ::unlink(target.c_str());
        return Unexpected(std::move(error));
    };
    struct stat in_info;
    struct stat out_info;
    if (::fstat(in.get(), &in_info) != 0) {
        return fail(errno_error(errno, from.str()));
    }
    if (::fstat(out.get(), &out_info) != 0) {
        return fail(errno_error(errno, to.str()));
    }
    if (in_info.st_dev == out_info.st_dev &&
        in_info.st_ino == out_info.st_ino) {
        return fail(invalid_error("source and target are the same file"));
    }
    if (::fchmod(out.get(), in_info.st_mode & 07777) != 0) {
        return fail(errno_error(errno, to.str()));
    }
    if (!created && ::ftruncate(out.get(), 0) != 0) {
        return fail(errno_error(errno, to.str()));
    }
    char buffer[COPY_BUFFER_SIZE];
    for (;;) {
        const ssize_t got = ::read(in.get(), buffer, sizeof buffer);
        if (got < 0) {
            if (errno == EINTR) continue;
            return fail(errno_error(errno, from.str()));
        }
        if (got == 0) break;
        std::size_t done = 0;
        const std::size_t total = static_cast<std::size_t>(got);
        while (done < total) {
            const ssize_t put = ::write(out.get(), buffer + done, total - done);
            if (put < 0) {
                if (errno == EINTR) continue;
                return fail(errno_error(errno, to.str()));
            }
            done += static_cast<std::size_t>(put);
        }
    }
    return {};
}

Expected<void, Error> copy_tree(PathView from, PathView to, CopyMode mode) {
    return copy_entry(from, to, mode);
}

Expected<void, Error> set_permissions(PathView path, std::uint32_t mode) {
    if ((mode & ~PERMISSION_BITS) != 0) {
        return Unexpected(invalid_error("mode has a bit above 017777"));
    }
    const PathCString name(path.str());
    if (::chmod(name.c_str(), static_cast<mode_t>(mode)) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return {};
}

Expected<void, Error> create_symlink(PathView target, PathView link) {
    const PathCString to(target.str());
    const PathCString from(link.str());
    if (::symlink(to.c_str(), from.c_str()) != 0) {
        return Unexpected(errno_error(errno, link.str(), target.str()));
    }
    return {};
}

Expected<Path, Error> absolute(PathView path) {
    if (path_detail::is_absolute(path.str(), HOST_PATH_STYLE)) {
        return Path(path);
    }
    char cwd[PATH_MAX];
    if (::getcwd(cwd, sizeof cwd) == nullptr) {
        return Unexpected(errno_error(errno, "getcwd"));
    }
    return PathView(StringView(cwd)) / path.str();
}

Expected<Path, Error> canonical(PathView path) {
    const PathCString name(path.str());
    // Not a null buffer: in a forked child under TSan, realpath is the oldest
    // one of glibc, which refuses it.
    char resolved[PATH_MAX];
    if (::realpath(name.c_str(), resolved) == nullptr) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return Path(resolved);
}

Expected<String, Error> read_file(PathView path) {
    const PathCString name(path.str());
    ScopedFd fd(::open(name.c_str(), O_RDONLY | O_CLOEXEC));
    if (!fd.valid()) return Unexpected(errno_error(errno, path.str()));
    String out;
    char chunk[COPY_BUFFER_SIZE];
    for (;;) {
        const ssize_t got = ::read(fd.get(), chunk, sizeof chunk);
        if (got < 0) {
            if (errno == EINTR) continue;
            return Unexpected(errno_error(errno, path.str()));
        }
        if (got == 0) break;
        out.append(chunk, static_cast<std::size_t>(got));
    }
    return out;
}

namespace {

Expected<void, Error> write_with_flags(PathView path, StringView data,
                                       int flags) {
    const PathCString name(path.str());
    ScopedFd fd(
        ::open(name.c_str(), flags | O_WRONLY | O_CREAT | O_CLOEXEC, 0644));
    if (!fd.valid()) return Unexpected(errno_error(errno, path.str()));
    const char* p = data.data();
    std::size_t left = data.size();
    while (left > 0) {
        const ssize_t put = ::write(fd.get(), p, left);
        if (put < 0) {
            if (errno == EINTR) continue;
            return Unexpected(errno_error(errno, path.str()));
        }
        p += put;
        left -= static_cast<std::size_t>(put);
    }
    return {};
}

}  // namespace

bool match_name(StringView pattern, StringView name) noexcept {
    std::size_t at = 0;
    std::size_t in = 0;
    std::size_t star = StringView::npos;
    std::size_t resume = 0;
    while (in < name.size()) {
        if (at < pattern.size() && pattern[at] == '*') {
            star = at++;
            resume = in;
        } else if (at < pattern.size() && name[in] != '/' &&
                   (pattern[at] == '?' || pattern[at] == name[in])) {
            ++at;
            ++in;
        } else if (at < pattern.size() && pattern[at] == '/' &&
                   name[in] == '/') {
            ++at;
            ++in;
        } else if (star != StringView::npos && name[resume] != '/') {
            at = star + 1;
            in = ++resume;
        } else {
            return false;
        }
    }
    while (at < pattern.size() && pattern[at] == '*') ++at;
    return at == pattern.size();
}

bool has_glob_chars(StringView pattern) noexcept {
    for (const char c : pattern)
        if (c == '*' || c == '?' || c == '[') return true;
    return false;
}

namespace {

// Matches one class that starts at pattern[at] == '[' against ch. Sets `next`
// to the index after its ']' and returns false in `closed` when there is none.
bool match_class(StringView pattern, std::size_t at, char ch, bool& closed,
                 std::size_t& next) noexcept {
    std::size_t i = at + 1;
    const bool negate =
        i < pattern.size() && (pattern[i] == '!' || pattern[i] == '^');
    if (negate) ++i;
    const std::size_t first = i;
    bool hit = false;
    for (; i < pattern.size(); ++i) {
        if (pattern[i] == ']' && i > first) {
            closed = true;
            next = i + 1;
            return hit != negate;
        }
        if (i + 2 < pattern.size() && pattern[i + 1] == '-' &&
            pattern[i + 2] != ']') {
            if (static_cast<unsigned char>(pattern[i]) <=
                    static_cast<unsigned char>(ch) &&
                static_cast<unsigned char>(ch) <=
                    static_cast<unsigned char>(pattern[i + 2]))
                hit = true;
            i += 2;
        } else if (pattern[i] == ch) {
            hit = true;
        }
    }
    closed = false;
    return false;
}

}  // namespace

bool glob_match_name(StringView pattern, StringView name) noexcept {
    std::size_t at = 0;
    std::size_t in = 0;
    std::size_t star = StringView::npos;
    std::size_t resume = 0;
    for (;;) {
        if (in < name.size() || at < pattern.size()) {
            if (at < pattern.size() && pattern[at] == '*') {
                star = at++;
                resume = in;
                continue;
            }
            if (in < name.size() && at < pattern.size()) {
                const char ch = name[in];
                if (pattern[at] == '[') {
                    bool closed = false;
                    std::size_t next = 0;
                    const bool hit = match_class(pattern, at, ch, closed, next);
                    if (closed) {
                        if (hit && ch != '/') {
                            at = next;
                            ++in;
                            continue;
                        }
                    } else if (ch == '[') {
                        ++at;
                        ++in;
                        continue;
                    }
                } else if (pattern[at] == '?' ? ch != '/' : pattern[at] == ch) {
                    ++at;
                    ++in;
                    continue;
                }
            }
            if (star != StringView::npos && resume < name.size() &&
                name[resume] != '/') {
                at = star + 1;
                in = ++resume;
                continue;
            }
            return false;
        }
        return true;
    }
}

Expected<void, Error> write_file(PathView path, StringView data) {
    return write_with_flags(path, data, O_TRUNC);
}

Expected<void, Error> append_file(PathView path, StringView data) {
    return write_with_flags(path, data, O_APPEND);
}

Expected<Path, Error> weakly_canonical(PathView path) {
    if (path.empty()) return Path();
    StringView head = strip_trailing_separators(path.str());
    String tail;
    for (;;) {
        const Expected<Path, Error> resolved = canonical(PathView(head));
        if (resolved) {
            Path joined = *resolved;
            if (!tail.empty()) joined /= StringView(tail);
            return normalize(joined.view());
        }
        if (!resolved.error().is(Condition::NotFound)) {
            return Unexpected(resolved.error());
        }
        const PathView view{head};
        const StringView name = view.filename();
        // "." is the current directory, so a failure there ends the climb.
        if (name.empty() || name == ".") return Unexpected(resolved.error());
        tail = tail.empty() ? String(name) : fmt<"{}/{}">(name, tail);
        head = view.parent().str();
        if (head.empty()) head = ".";
    }
}

Path temp_directory() {
    // dstd sits below common, so TMPDIR is read here and not through Env.
    const char* dir = std::getenv("TMPDIR");
    if (dir != nullptr && dir[0] != '\0') return Path(StringView(dir));
    return Path(StringView("/tmp"));
}

Expected<Path, Error> current_path() {
    char buffer[PATH_MAX];
    if (::getcwd(buffer, sizeof buffer) == nullptr) {
        return Unexpected(errno_error(errno, "getcwd"));
    }
    return Path(StringView(buffer));
}

Expected<SpaceInfo, Error> space(PathView path) {
    const PathCString name(path.str());
    struct statvfs info;
    if (::statvfs(name.c_str(), &info) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    const std::uint64_t unit =
        info.f_frsize != 0 ? info.f_frsize : info.f_bsize;
    SpaceInfo out;
    out.capacity = static_cast<std::uint64_t>(info.f_blocks) * unit;
    out.free = static_cast<std::uint64_t>(info.f_bfree) * unit;
    out.available = static_cast<std::uint64_t>(info.f_bavail) * unit;
    return out;
}

Expected<std::uint64_t, Error> file_size(PathView path) {
    const Expected<FileStat, Error> found = stat(path);
    if (!found) return Unexpected(found.error());
    return found->size;
}

Expected<std::uint64_t, Error> mtime_ns(PathView path) {
    const Expected<FileStat, Error> found = stat(path);
    if (!found) return Unexpected(found.error());
    return found->mtime_ns;
}

Expected<void, Error> resize_file(PathView path, std::uint64_t size) {
    const PathCString name(path.str());
    if (::truncate(name.c_str(), static_cast<off_t>(size)) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return {};
}

Expected<void, Error> set_mtime_ns(PathView path, std::uint64_t ns) {
    const PathCString name(path.str());
    struct timespec times[2];
    times[0].tv_sec = 0;
    times[0].tv_nsec = UTIME_OMIT;
    times[1].tv_sec = static_cast<time_t>(ns / NANOSECONDS_PER_SECOND);
    times[1].tv_nsec = static_cast<long>(ns % NANOSECONDS_PER_SECOND);
    if (::utimensat(AT_FDCWD, name.c_str(), times, 0) != 0) {
        return Unexpected(errno_error(errno, path.str()));
    }
    return {};
}

Expected<std::uint64_t, Error> walk(
    PathView root, FunctionRef<WalkAction(PathView path, FileKind kind)> fn) {
    const StringView bytes = strip_trailing_separators(root.str());
    const Expected<FileStat, Error> found = lstat(PathView(bytes));
    if (!found) return Unexpected(found.error());
    String path(bytes);
    WalkState state{fn, &path, 0, false};
    ++state.count;
    const WalkAction action = state.fn(PathView(path), found->kind);
    if (action == WalkAction::Stop) return state.count;
    if (found->kind != FileKind::Directory) return state.count;
    if (action == WalkAction::SkipDir) return state.count;
    Expected<Dir, Error> dir = open_dir_nofollow(AT_FDCWD, bytes, bytes);
    if (!dir) return Unexpected(dir.error());
    const Expected<void, Error> below = walk_children(*dir, state);
    if (!below) return Unexpected(below.error());
    return state.count;
}

Expected<std::uint64_t, Error> walk_strict(
    const Dir& dir, PathView shown,
    FunctionRef<WalkAction(PathView path, FileKind kind)> fn) {
    String path(strip_trailing_separators(shown.str()));
    WalkState state{fn, &path, 0, false, true};
    const Expected<void, Error> below = walk_children(dir, state);
    if (!below) return Unexpected(below.error());
    return state.count;
}

}  // namespace dftracer::utils::dstd::fs
