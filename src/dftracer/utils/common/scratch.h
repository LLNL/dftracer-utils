// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SCRATCH_H
#define DFTRACER_UTILS_COMMON_SCRATCH_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::common {

/// The best node-local scratch root discovered from the OS mount table (RAM
/// tmpfs preferred over local disk, larger free space breaks ties), or "" when
/// none is usable or staging is disabled. $DFTRACER_UTILS_INDEX_SCRATCH
/// overrides the choice; set it to "off"/"none"/"0" to disable staging
/// entirely. Cached; this no-argument form ignores capacity, so use it only to
/// test availability.
const dstd::Path& scratch_root() noexcept;

/// `<base>/<user>/dftracer-utils/spill`, created if missing. The base is the
/// writable place on a local disk with the most free space: a mount root,
/// /var/tmp or an existing ~/.cache. A new ~/.cache is made only when nothing
/// else is writable. "" when there is none. RAM-backed (tmpfs) and network
/// mounts never qualify: spill files there would count against the memory
/// limit or be slow. Cached. Independent of $DFTRACER_UTILS_INDEX_SCRATCH.
const dstd::Path& local_spill_root() noexcept;

/// Whether an artifact whose final home is `dest` should be built on local
/// scratch and copied back. True when a scratch root exists and either the
/// destination is a network/parallel filesystem (the default "smart" policy) or
/// $DFTRACER_UTILS_INDEX_STAGE=always. Set $DFTRACER_UTILS_INDEX_STAGE=never to
/// force off.
bool should_stage(dstd::CStringView dest) noexcept;

/// A per-invocation scratch working directory:
///   `<scratch_root>/<user>/dftracer-utils/<unique-id>/`
/// meant to hold all build artifacts for one run (e.g. `.dftindex` plus any
/// per-worker subdirs) so cleanup is a single directory removal. The directory
/// is removed on destruction unless release() is called.
class ScratchSession {
   public:
    /// Creates the session directory on the best scratch mount that has room
    /// for `estimated_bytes` (plus headroom); tmpfs is additionally bounded by
    /// free RAM. `valid()` is false when no mount qualifies or the directory
    /// could not be created; callers then build in place.
    explicit ScratchSession(std::uint64_t estimated_bytes = 0);
    ScratchSession(const ScratchSession&) = delete;
    ScratchSession& operator=(const ScratchSession&) = delete;
    ScratchSession(ScratchSession&& other) noexcept;
    ScratchSession& operator=(ScratchSession&&) = delete;
    ~ScratchSession();

    bool valid() const noexcept { return !dir_.empty(); }
    const dstd::Path& dir() const noexcept { return dir_; }

    /// Keep the directory on destruction instead of removing it.
    void release() noexcept { keep_ = true; }

   private:
    dstd::Path dir_;
    bool keep_ = false;
};

/// A scratch directory to build the index of `files` in, sized from their bytes
/// times $DFTRACER_UTILS_INDEX_SIZE_FACTOR, or nullopt when no scratch mount
/// has room. The caller installs the store it builds there with
/// trace::index::install_store_dir.
dstd::Optional<ScratchSession> staged_build_scratch(
    dstd::Span<const dstd::Path> files);

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_SCRATCH_H
