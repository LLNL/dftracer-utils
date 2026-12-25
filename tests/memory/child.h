// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_CHILD_H
#define DFTRACER_UTILS_TESTS_MEMORY_CHILD_H

#include <fcntl.h>
#include <no_core_dump.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

namespace memory_test {

/// The wait status of a forked child that runs @p body with its output
/// discarded, or -1 when the fork fails. The child leaves with _exit, so the
/// exit check does not run there. With @p seconds a child that hangs ends by
/// SIGALRM, and so does this process a little later when the fork or the wait
/// hangs.
inline int run_in_child(void (*body)(), unsigned seconds = 0) {
    const unsigned outer = seconds != 0 ? ::alarm(seconds + 10) : 0;
    pid_t pid = ::fork();
    if (pid == 0) {
        if (seconds != 0) ::alarm(seconds);
        no_core_dump::disable();
        int null = ::open("/dev/null", O_WRONLY);
        ::dup2(null, STDERR_FILENO);
        ::dup2(null, STDOUT_FILENO);
        ::signal(SIGABRT, SIG_DFL);
        body();
        ::_exit(0);
    }
    int status = -1;
    ::waitpid(pid, &status, 0);
    if (seconds != 0) ::alarm(outer);
    return status;
}

}  // namespace memory_test

#endif  // DFTRACER_UTILS_TESTS_MEMORY_CHILD_H
