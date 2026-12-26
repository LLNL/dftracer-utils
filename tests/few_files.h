// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FEW_FILES_H
#define DFTRACER_UTILS_TESTS_FEW_FILES_H

#include <doctest/doctest.h>
#include <fcntl.h>
#include <sys/resource.h>

#include <algorithm>
#include <cstdint>

namespace dftu_utils_test {

// No more than count() files can be open while this lives: `most`, or fewer
// when the process may not have so many.
class FewFiles {
   public:
    explicit FewFiles(rlim_t most = 256) {
        REQUIRE(::getrlimit(RLIMIT_NOFILE, &old_) == 0);
        rlimit low = old_;
        low.rlim_cur = std::min<rlim_t>(old_.rlim_max, most);
        REQUIRE(::setrlimit(RLIMIT_NOFILE, &low) == 0);
        count_ = static_cast<std::int64_t>(low.rlim_cur);
    }
    ~FewFiles() { ::setrlimit(RLIMIT_NOFILE, &old_); }
    FewFiles(const FewFiles&) = delete;
    FewFiles& operator=(const FewFiles&) = delete;

    std::int64_t count() const { return count_; }
    // The files that can still be opened now.
    std::int64_t free_count() const {
        std::int64_t free = 0;
        for (std::int64_t fd = 0; fd < count_; ++fd)
            if (::fcntl(static_cast<int>(fd), F_GETFD) == -1) ++free;
        return free;
    }

   private:
    rlimit old_{};
    std::int64_t count_ = 0;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_FEW_FILES_H
