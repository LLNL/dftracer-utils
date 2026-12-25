// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_FILESYSTEM_INFO_H
#define DFTRACER_UTILS_COMMON_FILESYSTEM_INFO_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#if DFTRACER_UTILS_TEST_PROBES
#include <atomic>
#endif
#include <cstddef>

namespace dftracer::utils::common {

enum class FilesystemKind {
    Unknown,
    Local,  ///< disk-backed local FS: ext4, xfs, btrfs, apfs, ...
    Tmpfs,  ///< RAM-backed: tmpfs / ramfs (e.g. /dev/shm)
    Nfs,
    Lustre,
    Gpfs,
    Beegfs,
};

/// True for networked or parallel stores (NFS/Lustre/GPFS/BeeGFS), where
/// metadata- and fsync-heavy work such as index construction is slow.
inline bool is_network_filesystem(FilesystemKind kind) noexcept {
    return kind == FilesystemKind::Nfs || kind == FilesystemKind::Lustre ||
           kind == FilesystemKind::Gpfs || kind == FilesystemKind::Beegfs;
}

/// True for node-local filesystems (disk or RAM) that make good scratch space.
inline bool is_local_filesystem(FilesystemKind kind) noexcept {
    return kind == FilesystemKind::Local || kind == FilesystemKind::Tmpfs;
}

/// True for RAM-backed filesystems (tmpfs/ramfs). Fastest scratch, but its
/// capacity competes with process memory, so callers should size accordingly.
inline bool is_memory_filesystem(FilesystemKind kind) noexcept {
    return kind == FilesystemKind::Tmpfs;
}

/// Classify the filesystem backing `path` via statfs. When `path` does not
/// exist yet its nearest existing parent is probed instead (a file inherits its
/// directory's filesystem on creation). Never throws; returns UNKNOWN only when
/// statfs itself fails or the platform is unsupported.
FilesystemKind filesystem_kind(dstd::PathView path) noexcept;

/// The mount point that backs `path` (the longest mounted prefix), or "" when
/// it cannot be determined. `path` need not exist; its nearest existing parent
/// is used. Never throws.
dstd::Path find_mountpoint(dstd::PathView path) noexcept;

struct MountInfo {
    dstd::Path mountpoint;
    FilesystemKind kind;
    /// Comma-separated, empty where the OS table has none.
    dstd::String options;
};

/// The mounts of a table in the format of /proc/mounts, in its order.
dstd::Vector<MountInfo> parse_mount_table(dstd::StringView text);

/// Every current mount and its filesystem kind, read from the OS mount table
/// (Linux /proc/mounts, BSD getmntinfo) without a statfs per entry so a stale
/// network mount cannot stall. Empty when the table is unavailable.
dstd::Vector<MountInfo> list_mounts() noexcept;

/// Whether each node that can open the files below the real path `path` sees
/// their flock locks: the mount is a local one, or a network one whose options
/// prove it (Lustre with `flock`, NFS that sends its locks to the server).
/// False for every other mount and without one.
bool has_cluster_flock(dstd::PathView path, dstd::Span<const MountInfo> mounts);
/// The same with the mounts of this host.
bool has_cluster_flock(dstd::PathView path);

#if DFTRACER_UTILS_TEST_PROBES
/// Replaces the mount table of the OS in has_cluster_flock() when set.
inline std::atomic<const char*> g_mount_table{nullptr};
#endif

struct StripeInfo {
    std::size_t size = 0;   ///< bytes per stripe, 0 if unknown/not striped
    std::size_t count = 0;  ///< number of stripes, 0 if unknown/not striped
};

/// Lustre stripe geometry for `path` (or its parent when absent): the largest
/// stripe size over the layout components and that component's stripe count.
/// Returns an all-zero @ref StripeInfo off Lustre or when the query is
/// unavailable.
StripeInfo lustre_stripe(dstd::PathView path) noexcept;

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_FILESYSTEM_INFO_H
