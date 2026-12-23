// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_DIR_H
#define DFTRACER_UTILS_DSTD_DIR_H
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/scoped_fd.h>

#include <iterator>
#include <utility>

namespace dftracer::utils::dstd {
/// One entry of a listing, from readdir alone. name is a view of the entry name
/// only, and it stays valid until the iterator that produced it is incremented
/// or the @ref DirEntries is destroyed. kind is Unknown when the platform
/// reports no d_type for it, so a caller that needs the kind must fstatat it.
struct DirEntry {
    StringView name;
    fs::FileKind kind;
};

/// A directory handle. Every lookup by name is relative to it, so it works on a
/// directory the process cannot open by full path, and a rename of an ancestor
/// does not change what it names.
class Dir;

/// An input range over the entries of a directory, opened by Dir::entries. It
/// holds its own listing handle, so two of them, or one beside a still open
/// Dir, do not disturb each other.
class DirEntries {
   public:
    class iterator;

    DirEntries() noexcept = default;
    DirEntries(DirEntries&& other) noexcept;
    DirEntries& operator=(DirEntries&& other) noexcept;
    DirEntries(const DirEntries&) = delete;
    DirEntries& operator=(const DirEntries&) = delete;
    ~DirEntries();

    iterator begin();
    iterator end() noexcept;

    /// The errno that ended the listing early, 0 when it ended normally.
    int error() const noexcept { return error_; }

   private:
    friend class Dir;
    explicit DirEntries(void* listing) noexcept;
    void advance();

    void* listing_ = nullptr;
    DirEntry current_{};
    int error_ = 0;
};

class DirEntries::iterator {
   public:
    using iterator_category = std::input_iterator_tag;
    using value_type = DirEntry;
    using difference_type = std::ptrdiff_t;
    using pointer = const DirEntry*;
    using reference = const DirEntry&;

    iterator() noexcept = default;

    reference operator*() const noexcept { return owner_->current_; }
    pointer operator->() const noexcept { return &owner_->current_; }

    iterator& operator++();

    void operator++(int) { ++*this; }

    friend bool operator==(const iterator& a, const iterator& b) noexcept {
        return a.owner_ == b.owner_;
    }

   private:
    friend class DirEntries;
    explicit iterator(DirEntries* owner) noexcept : owner_(owner) {}

    DirEntries* owner_ = nullptr;
};

class Dir {
   public:
    Dir() noexcept = default;
    explicit Dir(ScopedFd fd) noexcept : fd_(std::move(fd)) {}
    Dir(Dir&&) noexcept = default;
    Dir& operator=(Dir&&) noexcept = default;
    Dir(const Dir&) = delete;
    Dir& operator=(const Dir&) = delete;

    static Expected<Dir, Error> open(PathView path);
    /// A descriptor of its own for the directory open as fd, which stays
    /// the caller's.
    static Expected<Dir, Error> open_fd(int fd);

    int fd() const noexcept { return fd_.get(); }
    bool valid() const noexcept { return fd_.valid(); }

    /// fstatat on name relative to this directory, following a symlink.
    Expected<fs::FileStat, Error> stat(StringView name) const;
    /// fstatat on name relative to this directory, not following a symlink.
    Expected<fs::FileStat, Error> lstat(StringView name) const;
    Expected<Dir, Error> open_dir(StringView name) const;
    /// open_dir() that fails on a symlink at name instead of following it.
    Expected<Dir, Error> open_dir_nofollow(StringView name) const;
    Expected<ScopedFd, Error> open_file(StringView name, int flags,
                                        int mode = 0644) const;
    /// mkdirat: true when the directory was made, false when name exists.
    Expected<bool, Error> make_dir(StringView name, int mode = 0777) const;
    /// Makes a new directory named prefix and 6 random letters or digits,
    /// mode 0700, and returns its name.
    Expected<String, Error> make_unique_dir(StringView prefix) const;
    /// renameat of name to to_name in the directory to, replacing an entry
    /// there.
    Expected<void, Error> rename(StringView name, const Dir& to,
                                 StringView to_name) const;
    /// renameat of name to to_name in to only when to_name does not exist,
    /// in one step. True when renamed, false when to_name exists, an error
    /// with Condition::Unsupported when the file system cannot do it.
    Expected<bool, Error> rename_no_replace(StringView name, const Dir& to,
                                            StringView to_name) const;
    /// linkat of name to to_name in to, never following a symlink. True when
    /// linked, false when to_name exists, an error with
    /// Condition::Unsupported when the file system has no hard links there.
    Expected<bool, Error> link(StringView name, const Dir& to,
                               StringView to_name) const;
    /// unlinkat of the file or symlink name.
    Expected<void, Error> unlink(StringView name) const;
    /// unlinkat of the directory name, in one step: true when removed,
    /// false when it is not empty.
    Expected<bool, Error> remove_dir(StringView name) const;
    /// Opens a new directory description for the listing, so the caller may
    /// keep using *this and may list it again.
    Expected<DirEntries, Error> entries() const;

   private:
    ScopedFd fd_;
};

namespace fs {

/// walk() of the entries below the open directory dir, shown as shown in
/// the paths handed to fn. A child that leaves the tree while it is read is
/// an error, so a walk that ends well saw every entry.
Expected<std::uint64_t, Error> walk_strict(
    const Dir& dir, PathView shown,
    FunctionRef<WalkAction(PathView path, FileKind kind)> fn);

}  // namespace fs

}  // namespace dftracer::utils::dstd
#endif
