// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FILE_PROBE_H
#define DFTRACER_UTILS_DSTD_FILE_PROBE_H

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
#include <cstdint>

namespace dftracer::utils::dstd::detail {

/// The positioned writes of every File take `bytes` more bytes, and a write
/// that needs more fails with ENOSPC, as on a full disk. Below zero turns it
/// off.
void set_disk_room(std::int64_t bytes) noexcept;

}  // namespace dftracer::utils::dstd::detail
#endif

#endif  // DFTRACER_UTILS_DSTD_FILE_PROBE_H
