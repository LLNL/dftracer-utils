// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FILEIO_PARALLEL_WRITER_SUPPORT_H
#define DFTRACER_UTILS_TESTS_FILEIO_PARALLEL_WRITER_SUPPORT_H

// Helpers shared by the parallel writer tests.

#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/parallel/parallel_writer.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstddef>
#include <cstdint>

namespace writer_test {

inline dftracer::utils::dstd::Path tmp_path(
    dftracer::utils::dstd::StringView name) {
    return dftu_utils_test::make_unique_test_path(name);
}

inline dftracer::utils::dstd::ByteView sv(dftracer::utils::dstd::StringView s) {
    return dftracer::utils::dstd::ByteView(s.data(), s.size());
}

/// One write call of a writer.
struct Write {
    enum class Part { Header, Chunk, Footer };
    Part part;
    std::size_t worker;
    dftracer::utils::dstd::ByteView data;
};

inline Write header(dftracer::utils::dstd::ByteView data) {
    return Write{Write::Part::Header, 0, data};
}

inline Write chunk(std::size_t worker, dftracer::utils::dstd::ByteView data) {
    return Write{Write::Part::Chunk, worker, data};
}

inline Write footer(dftracer::utils::dstd::ByteView data) {
    return Write{Write::Part::Footer, 0, data};
}

/// What a run of writes opens and records.
struct Run {
    std::size_t workers = 1;
    bool gzip = false;
    /// Whether open() gets the scope the run is in.
    bool scoped = false;
    /// When set, receives the paths of output_files() before the close.
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path>* paths = nullptr;
};

/// Opens the writer that @p make gives at @p path, makes each of @p writes and
/// closes it, on a runtime of two threads. Gives 0, or the number of the step
/// that failed: 1 for the open, then one for each write and for the close.
template <class Make>
int run_writes(Make make, dftracer::utils::dstd::PathView path, Run run,
               dftracer::utils::dstd::Span<const Write> writes,
               dftracer::utils::dstd::StringView name) {
    dftracer::utils::Runtime runtime(2);
    int result = -1;
    auto body = [&](dftracer::utils::coro::Scope& s)
        -> dftracer::utils::coro::CoroTask<void> {
        auto w = make();
        auto opening = w->open(dftracer::utils::dstd::Path(path), run.workers,
                               run.gzip, run.scoped ? &s : nullptr);
        auto open_result = co_await opening;
        if (open_result != 0) {
            result = 1;
            co_return;
        }
        for (std::size_t i = 0; i < writes.size(); ++i) {
            const Write& one = writes[i];
            auto writing = one.part == Write::Part::Header
                               ? w->write_header(one.data)
                           : one.part == Write::Part::Footer
                               ? w->write_footer(one.data)
                               : w->write_chunk(one.worker, one.data);
            const int written = co_await std::move(writing);
            if (written != 0) {
                result = static_cast<int>(i) + 2;
                auto closing = w->close();
                static_cast<void>(co_await closing);
                co_return;
            }
        }
        if (run.paths)
            for (const auto& file : w->output_files())
                run.paths->push_back(file.path);
        auto close_result = co_await w->close();
        result = close_result == 0 ? 0 : static_cast<int>(writes.size()) + 2;
    };
    dftu_utils_test::ok(runtime
                            .submit(dftracer::utils::coro::with_scope(body),
                                    dftracer::utils::dstd::String(name))
                            .get());
    return result;
}

}  // namespace writer_test

#endif  // DFTRACER_UTILS_TESTS_FILEIO_PARALLEL_WRITER_SUPPORT_H
