// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/fileio/hash/hasher_utility.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/index_root.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/metadata_collector_utility.h>
#include <dftracer/utils/trace/reader/indexed_file_reader_utility.h>
#include <dftracer/utils/trace/reader/streaming_line_reader.h>

#include <cinttypes>
#include <mutex>

namespace dftracer::utils::trace {

using namespace fileio::lines;

coro::CoroTask<MetadataCollectorUtilityOutput>
MetadataCollectorUtility::operator()(
    const MetadataCollectorUtilityInput& input) {
    MetadataCollectorUtilityOutput meta;
    meta.file_path = input.file_path;
    meta.success = false;

    const dstd::StringView file_path = input.file_path.str();
    if (file_path.size() <= 3 || !file_path.ends_with(".gz")) {
        const dstd::String message = dstd::fmt<
            "Not a gzip trace: {} (dftracer traces must be gzip-compressed)">(
            file_path);
        DFTRACER_UTILS_LOG_ERROR("Failed to collect metadata for {}: {}",
                                 file_path, message);
        meta.error_message = message;
        co_return meta;
    }

    MetadataCollectorUtilityInput modified_input = input;
    if (modified_input.index_path.empty()) {
        modified_input.index_path =
            internal::determine_index_path(input.file_path);
    } else {
        modified_input.index_path =
            dftracer::utils::trace::index::normalize_index_root(
                modified_input.index_path);
    }
    meta.index_path = modified_input.index_path;
    co_return co_await process_compressed(modified_input);
}

namespace {

// The index record of `file` when the index holds it unchanged since the stat
// the caller read, or a prefix of it. Only a file that grew is opened again.
dstd::Optional<internal::IndexedFile> fresh_index_record(
    dstd::PathView index_path, dstd::PathView file,
    const dftracer::utils::common::InputFileStat& st, bool& is_prefix) {
    auto snapshot = trace::index::plan::open_snapshot(index_path);
    if (!snapshot) {
        DFTRACER_UTILS_LOG_DEBUG("Index of {} unreadable ({})", file.str(),
                                 snapshot.error().message());
        return dstd::nullopt;
    }
    const auto logical = fileio::get_logical_path(file);
    const bool is_current =
        snapshot->freshness(logical,
                            trace::index::SourceStat{
                                static_cast<std::uint64_t>(st.mtime),
                                st.size}) == trace::index::Freshness::Current;
    const auto ref = snapshot->file(logical);
    if (!ref) return dstd::nullopt;
    // A clean append keeps its index, which stops at the verified end. A
    // full rebuild here would read the member still being written.
    if (!is_current && !trace::index::is_append_of(file, st.size, ref->stat()))
        return dstd::nullopt;
    const auto meta = trace::index::file_metadata(*snapshot, *ref);
    if (!meta) {
        DFTRACER_UTILS_LOG_DEBUG("Index of {} unreadable ({})", file.str(),
                                 meta.error().message());
        return dstd::nullopt;
    }
    if (!*meta || (*meta)->checkpoint_size == 0) return dstd::nullopt;
    if (!is_current && ((*meta)->truncated || (*meta)->has_open_line))
        return dstd::nullopt;
    const auto members = trace::index::members(*snapshot, *ref);
    if (!members) {
        DFTRACER_UTILS_LOG_DEBUG("Index of {} unreadable ({})", file.str(),
                                 members.error().message());
        return dstd::nullopt;
    }
    is_prefix = !is_current;
    return internal::IndexedFile{{st.mtime, st.size},
                                 (*meta)->line_count,
                                 (*meta)->max_bytes,
                                 (*meta)->checkpoint_size,
                                 members->size()};
}

// Reads the metadata of `input` into `meta`; the error is why it cannot be
// read, which the caller keeps as the output's error message.
coro::CoroTask<dstd::Result<void>> read_metadata(
    const MetadataCollectorUtilityInput& input,
    MetadataCollectorUtilityOutput& meta) {
    meta.format = dftracer::utils::trace::index::gzip::
        CheckpointIndexerFactory::detect_format(input.file_path);
    dftracer::utils::common::InputFileStat input_stat;
    if (!dftracer::utils::common::stat_input(input.file_path, input_stat))
        co_return common::make_error<"cannot stat {}">(common::ErrorCode::Io,
                                                       input.file_path.str());
    meta.compressed_size = input_stat.size;

    const dstd::SharedPtr<internal::IndexRoot> root =
        internal::index_root(input.index_path);
    const dstd::Pair<std::int64_t, std::uint64_t> stamp{input_stat.mtime,
                                                        input_stat.size};
    const dstd::String file_key(input.file_path.str());

    using dftracer::utils::trace::index::gzip::CheckpointIndexer;
    using dftracer::utils::trace::index::gzip::CheckpointIndexerFactory;
    auto take = [&](const CheckpointIndexer& indexer)
        -> dstd::Result<internal::IndexedFile> {
        if (auto loaded = indexer.load(); !loaded) return loaded.error();
        meta.has_index = true;
        const internal::IndexedFile seen{
            stamp, indexer.line_count(), indexer.max_bytes(),
            indexer.checkpoint_size(), indexer.members().size()};
        std::lock_guard<std::mutex> lock(root->current_mutex);
        root->current[file_key] = seen;
        return seen;
    };
    auto known = [&]() -> dstd::Optional<internal::IndexedFile> {
        std::lock_guard<std::mutex> lock(root->current_mutex);
        const auto it = root->current.find(file_key);
        if (it == root->current.end() || it->second.stamp != stamp)
            return dstd::nullopt;
        meta.has_index = true;
        return it->second;
    };

    // A file this process built or read is not opened again.
    dstd::Optional<internal::IndexedFile> seen;
    if (!input.force_rebuild) seen = known();
    // A check that meets a writer reads the index as stale and takes the
    // slow path below, which decides again under the writer permits.
    if (!seen && !input.force_rebuild) {
        co_await root->gate.acquire(1);
        const internal::RootPermit reading(*root, 1);
        if (common::input_exists(
                dftracer::utils::trace::index::store_of(input.index_path))) {
            // A same-size fill of a hole keeps this stat, so a record of a
            // prefix is not kept past this read.
            bool is_prefix = false;
            seen = fresh_index_record(input.index_path, input.file_path,
                                      input_stat, is_prefix);
            if (seen && !is_prefix) {
                std::lock_guard<std::mutex> lock(root->current_mutex);
                root->current[file_key] = *seen;
            }
        }
    }
    if (!seen) {
        // Scans of one file that start together would each build or
        // rebuild its index and remove the other's files.
        co_await root->gate.acquire(internal::IndexRoot::ALL_PERMITS);
        const internal::RootPermit writing(*root,
                                           internal::IndexRoot::ALL_PERMITS);
        if (!input.force_rebuild) seen = known();
        if (!seen) {
            meta.has_index = common::input_exists(
                dftracer::utils::trace::index::store_of(input.index_path));
            dstd::SharedPtr<CheckpointIndexer> indexer;
            const bool rebuild = !meta.has_index || input.force_rebuild;
            if (rebuild && input.force_rebuild && meta.has_index) {
                DFTRACER_UTILS_LOG_DEBUG("Removing existing index: {}",
                                         input.index_path.str());
                dftracer::utils::trace::index::release_root(input.index_path);
                const dstd::Path store =
                    dftracer::utils::trace::index::store_of(input.index_path);
                auto removed =
                    dftracer::utils::trace::index::remove_store_dir(store);
                if (!removed.has_value()) co_return removed.error();
                common::forget_input(store);
            }
            if (rebuild)
                DFTRACER_UTILS_LOG_DEBUG("Building index for: {}",
                                         input.file_path.str());
            // The root can exist without this file in it, as when a
            // concurrent first-touch bootstrap reserved the file id. The
            // build returns at once for a fresh record.
            auto created = CheckpointIndexerFactory::try_create(
                input.file_path, input.index_path, input.checkpoint_size,
                rebuild);
            if (!created) co_return created.error();
            indexer = std::move(*created);
            auto built = co_await indexer->try_build_async();
            if (!built) co_return built.error();
            auto taken = take(*indexer);
            if (!taken) co_return taken.error();
            seen = *taken;
        }
    }
    const std::size_t total_lines = seen->line_count;
    meta.uncompressed_size = seen->max_bytes;
    meta.checkpoint_size = seen->checkpoint_size;
    meta.checkpoint_count = seen->checkpoint_count;
    meta.index_valid = true;
    meta.line_count = total_lines;

    if (total_lines == 0) {
        DFTRACER_UTILS_LOG_DEBUG("File {} has no lines", input.file_path.str());
        meta.success = true;
        co_return dstd::Result<void>{};
    }

    std::size_t file_size_bytes = input_stat.size;
    double size_mb = static_cast<double>(file_size_bytes) / (1024.0 * 1024.0);

    meta.valid_events = (total_lines > 2) ? (total_lines - 2) : 0;
    meta.event_hash = 0;

    if (input.compute_hash) {
        std::size_t content_hash = 0;
        std::size_t actual_valid_events = 0;
        fileio::hash::HasherUtility hasher;
        {
            auto line_gen = reader::StreamingLineReader::read_async(
                reader::StreamingLineReaderConfig()
                    .with_file(input.file_path)
                    .with_index(input.index_path)
                    .with_line_range(1, total_lines));
            for (;;) {
                auto line_opt = co_await line_gen.next();
                if (!line_opt) break;
                if (!*line_opt) co_return line_opt->error();
                const auto& line = **line_opt;
                dstd::StringView trimmed;
                if (json::trim_and_validate_with_comma(line.content, trimmed) &&
                    trimmed.size() > 8) {
                    hasher.reset();
                    hasher.update(trimmed);
                    content_hash += hasher.hash().value;
                    actual_valid_events++;
                }
            }
        }
        meta.valid_events = actual_valid_events;
        meta.event_hash = content_hash;
    }

    meta.size_mb = size_mb;
    meta.start_line = 1;
    meta.end_line = total_lines;
    meta.size_per_line = (meta.valid_events > 0)
                             ? size_mb / static_cast<double>(meta.valid_events)
                             : 0;
    meta.success = true;

    DFTRACER_UTILS_LOG_DEBUG(
        "File {}: {:.2f} MB, {} valid events from {} lines, {:.8f} "
        "MB/event",
        input.file_path.str(), meta.size_mb, meta.valid_events, total_lines,
        meta.size_per_line);
    co_return dstd::Result<void>{};
}

}  // namespace

coro::CoroTask<MetadataCollectorUtilityOutput>
MetadataCollectorUtility::process_compressed(
    const MetadataCollectorUtilityInput& input) {
    MetadataCollectorUtilityOutput meta;
    meta.file_path = input.file_path;
    meta.index_path = input.index_path;

    auto read = co_await read_metadata(input, meta);
    if (!read) {
        meta.error_message = read.error().c_str();
        meta.success = false;
    }
    co_return meta;
}

}  // namespace dftracer::utils::trace
