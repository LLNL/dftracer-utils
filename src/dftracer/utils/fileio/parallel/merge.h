// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_PARALLEL_MERGE_H
#define DFTRACER_UTILS_FILEIO_PARALLEL_MERGE_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/parallel/output_file.h>

namespace dftracer::utils::fileio::parallel {

/// Concatenate `shards` into `target` (truncating) and unlink the shards on
/// success. Valid for any format whose bytes concatenate cleanly (plain
/// JSON/NDJSON, gzip members). On a failure the shards are left in
/// place, and a target that was opened is removed.
/// Returns 0 on success, negative errno on I/O failure. On an input
/// failure, stores the path in `failed_shard` if supplied. `merged` gets the
/// target when all is well.
coro::CoroTask<int> merge_shards(dstd::CStringView target,
                                 dstd::Vector<dstd::Path> shards,
                                 dstd::Path* failed_shard = nullptr,
                                 OutputFile* merged = nullptr);

}  // namespace dftracer::utils::fileio::parallel

#endif  // DFTRACER_UTILS_FILEIO_PARALLEL_MERGE_H
