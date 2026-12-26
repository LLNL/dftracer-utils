// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_PARALLEL_OUTPUT_FILE_H
#define DFTRACER_UTILS_FILEIO_PARALLEL_OUTPUT_FILE_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>

namespace dftracer::utils::fileio::parallel {

/// A file that an open for writing made or cut to zero.
struct OutputFile {
    dstd::Path path;       ///< as the caller wrote it
    dstd::Path real_path;  ///< its canonical path right after the open
    dstd::fs::FileStat stat;
};

/// `fd` is what the open of `path` gave; the caller keeps it.
OutputFile make_output_file(dstd::Path path, int fd);

/// Remove an output that a failed write leaves, when one of its paths still
/// leads to that same file. A pipe or a device stays. Of a symbolic link the
/// file goes and the link stays, so a new write through it makes the file
/// again. A file that is already gone is fine.
void remove_partial_output(const OutputFile& file);

}  // namespace dftracer::utils::fileio::parallel

#endif  // DFTRACER_UTILS_FILEIO_PARALLEL_OUTPUT_FILE_H
