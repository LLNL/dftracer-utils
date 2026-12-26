// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/fileio/parallel/output_file.h>
#include <sys/stat.h>

#include <utility>

namespace dftracer::utils::fileio::parallel {

OutputFile make_output_file(dstd::Path path, int fd) {
    OutputFile out;
    struct stat info{};
    if (::fstat(fd, &info) == 0)
        out.stat = dstd::internal::make_file_stat(info);
    out.real_path = dstd::fs::canonical(path).value_or(path);
    out.path = std::move(path);
    return out;
}

void remove_partial_output(const OutputFile& file) {
    if (file.stat.kind != dstd::fs::FileKind::File) return;
    for (const auto* path : {&file.real_path, &file.path}) {
        const auto now = dstd::fs::stat(*path);
        if (!now || now->dev != file.stat.dev || now->ino != file.stat.ino)
            continue;
        dstd::fs::remove(dstd::fs::canonical(*path).value_or(*path)).discard();
        return;
    }
}

}  // namespace dftracer::utils::fileio::parallel
