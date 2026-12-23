// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_OS_H
#define DFTRACER_UTILS_DSTD_OS_H

#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <limits.h>
#include <sys/stat.h>

#include <cstring>

namespace dftracer::utils::dstd::internal {

/// Maps OS errors to portable conditions.
Condition condition_from_errno(int error) noexcept;

/// "first -> second: text", with the arrow part only when @p second is set.
String make_message(StringView first, StringView second, StringView text);

/// The system's text for @p error, safe to call from several threads.
String errno_text(int error);

/// An error with the condition of @p error and its system text.
Error errno_error(int error, StringView first, StringView second = {});

/// The error of an unlink that failed on the new temporary file at @p path.
/// Closes @p file and tries once more to remove the path. The result is the
/// first unlink error, also when the second removal fails.
Error unlink_failed(File file, StringView path, int error);

/// Drops the leading buffers of @p data that @p bytes covers whole. @p bytes
/// is left as the count already taken from the first buffer that remains.
Span<const ByteView> skip_written(Span<const ByteView> data,
                                  std::size_t& bytes) noexcept;

fs::FileStat make_file_stat(const struct stat& info) noexcept;

/// A path as a syscall needs it, '\0'-terminated. A PathView promises no
/// terminator, so short paths are copied into one stack buffer and long ones
/// into one dstd::String.
class PathCString {
   public:
    explicit PathCString(StringView path) noexcept : size_(path.size()) {
        if (path.size() < PATH_MAX) {
            if (!path.empty()) std::memcpy(stack_, path.data(), path.size());
            stack_[path.size()] = '\0';
        } else {
            heap_.assign(path);
        }
    }

    const char* c_str() const noexcept {
        return heap_.empty() ? stack_ : heap_.c_str();
    }

    CStringView view() const noexcept {
        return CStringView::unchecked(StringView(c_str(), size_));
    }

   private:
    String heap_;
    std::size_t size_;
    char stack_[PATH_MAX];
};

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_OS_H
