// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_MORSEL_STREAM_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_MORSEL_STREAM_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <task_result.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

inline coro::CoroTask<dstd::Vector<DataFrame>> stream_all(
    LazyFrame lf, std::int64_t max_rows, dstd::Function<void()> each) {
    dstd::Vector<DataFrame> out;
    auto g = lf.stream(max_rows);
    while (true) {
        auto df = co_await g.next();
        if (!df) break;
        out.push_back(dftu_utils_test::ok(std::move(*df)));
        if (each) each();
    }
    co_return out;
}

/// Every morsel that `lf` streams, with at most `max_rows` rows in each. Calls
/// `each` after each one.
inline dstd::Vector<DataFrame> morsels(const LazyFrame& lf,
                                       std::int64_t max_rows = 1'000'000,
                                       dstd::Function<void()> each = {}) {
    return dftu_utils_test::ok(
        default_runtime()
            .submit(stream_all(lf, max_rows, std::move(each)))
            .get());
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_MORSEL_STREAM_H
