// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_SMALL_FILES_H
#define DFTRACER_UTILS_TESTS_SMALL_FILES_H

#include <doctest/doctest.h>
#include <signal.h>
#include <sys/resource.h>

namespace dftu_utils_test {

// No file of this process grows past `bytes` until the guard ends.
struct SmallFiles {
    rlimit before{};
    struct sigaction action{};
    explicit SmallFiles(rlim_t bytes) {
        REQUIRE(::getrlimit(RLIMIT_FSIZE, &before) == 0);
        rlimit small = before;
        small.rlim_cur = bytes;
        struct sigaction ignored{};
        ignored.sa_handler = SIG_IGN;
        REQUIRE(::sigaction(SIGXFSZ, &ignored, &action) == 0);
        const bool is_limited = ::setrlimit(RLIMIT_FSIZE, &small) == 0;
        if (!is_limited) ::sigaction(SIGXFSZ, &action, nullptr);
        REQUIRE(is_limited);
    }
    ~SmallFiles() {
        ::setrlimit(RLIMIT_FSIZE, &before);
        ::sigaction(SIGXFSZ, &action, nullptr);
    }
    SmallFiles(const SmallFiles&) = delete;
    SmallFiles& operator=(const SmallFiles&) = delete;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_SMALL_FILES_H
