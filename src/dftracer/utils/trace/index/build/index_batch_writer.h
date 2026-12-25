// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_BUILD_INDEX_BATCH_WRITER_H
#define DFTRACER_UTILS_TRACE_INDEX_BUILD_INDEX_BATCH_WRITER_H

#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/trace/index/build/file_admission.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/extensions/extension_registry.h>
#include <dftracer/utils/trace/index/extensions/rowset_fold.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/tables.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::trace::index::build {

using trace::index::extensions::BloomFold;
using trace::index::extensions::CatalogFold;
using trace::index::extensions::RowSetFold;
using trace::index::schemas::dft::agg::AggregationFold;

#if DFTRACER_UTILS_TEST_PROBES
/// When not 0, the string table of a file takes a text of this many bytes
/// after the last write of its folds. For tests.
inline std::atomic<std::uint64_t> g_final_stray_bytes{0};
#endif

/// What the parse of one file gives the index.
struct FileFolds {
    trace::index::gzip::GzipBuildArtifacts artifacts;
    // The folds' intern, destroyed after them.
    dstd::UniquePtr<dftracer::utils::dstd::StringIntern> intern;
    dstd::UniquePtr<BloomFold> bloom_fold;
    dstd::UniquePtr<RowSetFold> rowset_fold;
    /// The path catalog of a build with no bloom tier.
    dstd::UniquePtr<CatalogFold> catalog_fold;
    dstd::UniquePtr<AggregationFold> agg_fold;
    dstd::UniquePtr<trace::index::extensions::ExtensionBuilders>
        plugin_builders;
    /// The schema the file was decoded with; written with its members.
    const trace::index::RecordSchema* schema = nullptr;
};

struct ParsedIndexJob : FileFolds {
    /// Set for new members of a file that this snapshot holds: the keys add to
    /// it. Must outlive the job.
    const trace::index::Snapshot* appended_to = nullptr;
    dstd::Path file_path;
    /// The members, windows and metadata are in the build already.
    bool members_written = false;
    bool success = true;
    /// Write only the bloom fold's tier; see IndexBuildBatchConfig::tier_only.
    bool tier_only = false;
    /// An error that a write before fill_index_job() met fails the job there.
    dstd::String error_message;
};

struct BatchWriterMetrics {
    std::atomic<std::uint64_t> write_ns{0};
    std::atomic<std::uint64_t> schema_ns{0};
    std::atomic<std::size_t> files_written{0};
    std::atomic<std::size_t> batches_committed{0};
};

/// Puts every fold of `job` into `build`, the one it spilled into.
inline dstd::Result<void> fill_file_build(trace::index::FileBuild& build,
                                          ParsedIndexJob& job) {
    if (!job.tier_only) {
        if (!job.members_written)
            trace::index::gzip::persist_gzip_index_artifacts(build,
                                                             job.artifacts);
        if (job.schema) {
            trace::index::put_profile(build, job.schema->id);
            build.finish(trace::index::store::IndexExtension::Profile,
                         job.schema->params_hash());
        }
    }
    if (job.bloom_fold) {
        auto written = job.bloom_fold->write(build);
        if (!written) return written.error();
    }
    if (job.catalog_fold) {
        auto written = job.catalog_fold->write(build);
        if (!written) return written.error();
    }
    if (job.plugin_builders) job.plugin_builders->write(build);
    if (job.rowset_fold) {
        auto written = job.rowset_fold->write(build);
        if (!written) return written.error();
    }
    if (job.agg_fold) {
        auto written = job.agg_fold->write(build);
        if (!written) return written.error();
    }
    if (job.appended_to != nullptr) {
        // A row set frame holds the whole file, and these members are not in
        // it. Queries scan until a rebuild writes it again.
        build.keep_older_copies(*job.appended_to);
        build.clear(trace::index::store::IndexExtension::Rowset);
        return {};
    }
    if (job.tier_only) return {};
    // The build numbers the chunks anew, so a copy it does not write would
    // describe other ones. Another process may have indexed a new file too.
    trace::index::clear_unwritten(build);
    return {};
}

/// Writes `job` into `build`, the one its folds spilled into, for the caller
/// to commit with the other builds of its group. The folds go once the build
/// holds their data and `charge`, the file's meter or null, found the file
/// within its budget with all of them held. The caller keeps the file's
/// ticket until the build is staged. Returns false, with `job.error_message`
/// set, when a write failed, also one before this, or the file is past its
/// budget, and the build must not be committed.
inline bool fill_index_job(trace::index::FileBuild& build, ParsedIndexJob& job,
                           trace::index::FileCharge* charge = nullptr) {
    dstd::String failure = job.error_message;
    auto filled =
        failure.empty() ? fill_file_build(build, job) : dstd::Result<void>{};
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t n = g_final_stray_bytes.load(); n && job.intern)
        job.intern->get_or_insert(
            dstd::String(static_cast<std::size_t>(n), 's'));
#endif
    // The last edge before the publish, while all of the file's state lives.
    if (failure.empty() && filled && charge != nullptr) {
        filled = charge->settle(0, "the final write");
        if (!filled) {
            charge->trim_idle();
            filled = charge->settle(0, "the final write");
        }
    }
    if (!filled) failure = dstd::String(filled.error().message());
    job.artifacts = {};
    job.bloom_fold.reset();
    job.rowset_fold.reset();
    job.catalog_fold.reset();
    job.agg_fold.reset();
    job.plugin_builders.reset();
    job.intern.reset();
    if (failure.empty()) return true;
    job.success = false;
    job.error_message = failure;
    DFTRACER_UTILS_LOG_ERROR(
        "Failed to write index for {}: {}; file dropped from index",
        job.file_path, failure);
    return false;
}

}  // namespace dftracer::utils::trace::index::build

#endif  // DFTRACER_UTILS_TRACE_INDEX_BUILD_INDEX_BATCH_WRITER_H
