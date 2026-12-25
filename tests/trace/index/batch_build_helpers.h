// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_BATCH_BUILD_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_BATCH_BUILD_HELPERS_H
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <testing_utilities.h>

#include <cstddef>

namespace batch_build_helpers {

// The batch build of `files` under `index_dir` on `workers` workers, inside
// `rt`, as the task `name`.
inline dftracer::utils::trace::index::build::IndexBuildBatchResult
build_batch_in(
    dftracer::utils::Runtime& rt,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::Path> files,
    dftracer::utils::dstd::PathView index_dir, std::size_t workers,
    dftracer::utils::dstd::StringView name) {
    dftracer::utils::trace::index::build::IndexBuildBatchResult result;
    auto task = dftracer::utils::coro::with_scope(
        [&](dftracer::utils::coro::Scope&)
            -> dftracer::utils::coro::CoroTask<void> {
            auto config = dftracer::utils::dstd::make_shared<
                dftracer::utils::trace::index::build::IndexBuildBatchConfig>();
            config->file_paths.assign(files.begin(), files.end());
            config->index_dir = dftracer::utils::dstd::Path(index_dir);
            config->parallelism = workers;
            result = co_await dftracer::utils::trace::index::build::
                BatchBuilder::process(std::move(config));
        });
    dftu_utils_test::ok(rt.submit(std::move(task), name).wait());
    return result;
}

}  // namespace batch_build_helpers

#endif  // DFTRACER_UTILS_TESTS_TRACE_INDEX_BATCH_BUILD_HELPERS_H
