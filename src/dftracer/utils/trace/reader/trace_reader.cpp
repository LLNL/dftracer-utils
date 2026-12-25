// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/archive_format.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/fileio/lines/sources/async_streaming_gz_line_generator.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prefilter.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/reader/error.h>
#include <dftracer/utils/trace/reader/internal/reader.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <dftracer/utils/trace/reader/internal/stream.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <dftracer/utils/trace/reader/internal/stream_type.h>
#include <dftracer/utils/trace/reader/internal/trace_reader_shared.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <dftracer/utils/trace/time_metric_event.h>
#include <simdjson.h>

#include <algorithm>
#include <cstring>
#include <type_traits>

namespace dftracer::utils::trace::reader {

using dftracer::utils::trace::index::gzip::CheckpointIndexerFactory;
using duql::Query;
using json::JsonValue;

using internal::read_chunks_indexed;
using internal::strip_ndjson_bookends;

namespace {

thread_local dftracer::utils::json::RecordParser t_parser;

/// Traces must be gzip. A bare .pfw is rejected rather than read, so a file
/// that was never compressed fails at the reader instead of silently taking
/// a path with no index, no pruning and no random access.
dstd::Result<void> reject_unless_gzip(common::ArchiveFormat format,
                                      dstd::PathView file_path) {
    if (format == common::ArchiveFormat::Gzip) return {};
    return reader_error<ReaderErrorType::InvalidArgument,
                        "Not a gzip trace: {} (dftracer traces must be "
                        "gzip-compressed)">(file_path);
}

bool line_matches_query(const Query& q, dstd::StringView content) {
    auto result = t_parser.parse(content.data(), content.size());
    if (result.error()) result = json::parse_refused(t_parser, content);
    if (result.error()) return false;
    auto root = result.value_unsafe();
    if (!root.is_object()) return false;
    JsonValue json(root);
    return duql::evaluate(duql::detail::QueryAccess::root(q), json);
}

struct LineRange {
    std::size_t start_line;
    std::size_t end_line;
};

coro::AsyncGenerator<dstd::Result<Line>> yield_lines_from_stream(
    dstd::UniquePtr<internal::ReaderStream> stream, std::size_t start_line_num,
    const Query* query, bool chunk_prune_only = false,
    const trace::index::plan::Prefilter* prefilter = nullptr) {
    std::size_t line_num = start_line_num;
    while (!stream->done()) {
        auto read = co_await stream->read_async();
        if (!read.has_value()) {
            co_yield dstd::Result<Line>(read.error());
            co_return;
        }
        const auto chunk = *read;
        if (chunk.empty()) break;
        const char* data = chunk.data();
        std::size_t len = chunk.size();

        // Chunk-level pre-filter: if any required literal is absent from this
        // entire buffer, no line within it can match. Skip without splitting.
        // Line numbers must stay correct for subsequent chunks.
        if (prefilter && !prefilter->empty() &&
            !prefilter->may_match(dstd::StringView(data, len))) {
            line_num += std::count(data, data + len, '\n');
            continue;
        }

        std::size_t pos = 0;
        while (pos < len) {
            const void* nl_ptr = std::memchr(data + pos, '\n', len - pos);
            std::size_t end_pos =
                nl_ptr ? static_cast<const char*>(nl_ptr) - data : len;
            if (end_pos > pos) {
                auto line_sv = dstd::StringView(data + pos, end_pos - pos);
                bool accept = chunk_prune_only || !query ||
                              line_matches_query(*query, line_sv);
                if (accept && prefilter && !prefilter->empty() &&
                    !prefilter->may_match(line_sv)) {
                    accept = false;
                }
                if (accept) {
                    co_yield Line(line_sv, line_num);
                }
                ++line_num;
            } else {
                ++line_num;
            }
            pos = end_pos + 1;
        }
    }
}

// Whether [start, end] holds anything once `end` is clamped to the size of
// `reader`; a zero line start is the first line.
bool clamp_range(internal::Reader& reader, internal::RangeType type,
                 std::size_t& start, std::size_t& end) {
    if (type == internal::RangeType::LineRange) {
        const auto total_lines = reader.line_count();
        if (start == 0) start = 1;
        if (end == 0 || end > total_lines) end = total_lines;
        return start <= total_lines;
    }
    const auto max_bytes = reader.max_bytes();
    if (end == 0 || end > max_bytes) end = max_bytes;
    return start < max_bytes;
}

struct PrunedFile {
    trace::index::Snapshot snapshot;
    trace::index::plan::PruneResult result;
};

// The index snapshot of `file_path` and what `query` prunes of it.
coro::CoroTask<dstd::Result<PrunedFile>> prune_with_index(dstd::Path index_path,
                                                          dstd::Path file_path,
                                                          Query query) {
    auto opened = trace::index::plan::open_snapshot(index_path);
    if (!opened.has_value()) co_return opened.error();
    auto snapshot = std::move(*opened);
    // GCC 12 destroys a temporary built inside co_await twice.
    trace::index::plan::PruneRequest prune_req{
        .index_path = std::move(index_path),
        .file_path = std::move(file_path),
        .query = &query,
        .snapshot = &snapshot,
        .metadata = trace::index::plan::MetadataUse::All,
        .reads_raw = true,
        .reads_args = true};
    auto pruning = trace::index::plan::prune_file(std::move(prune_req));
    auto pruned = co_await pruning;
    if (!pruned.has_value()) co_return pruned.error();
    co_return PrunedFile{std::move(snapshot), std::move(*pruned)};
}

trace::index::plan::Prefilter prefilter_of(const dstd::Optional<Query>& query) {
    return query ? trace::index::plan::Prefilter(*query)
                 : trace::index::plan::Prefilter{};
}

// The line ranges of the candidate checkpoints that `keep` accepts, with
// neighbors joined.
template <class Candidates, class Keep>
dstd::Vector<LineRange> candidate_ranges(
    dstd::Span<const trace::index::gzip::ChunkSpan> spans,
    const Candidates& candidates, Keep&& keep) {
    dstd::Vector<LineRange> ranges;
    std::uint64_t prev_idx = UINT64_MAX;
    for (auto ckpt_idx : candidates) {
        if (ckpt_idx >= spans.size()) continue;
        const auto& ckpt = spans[ckpt_idx];
        if (!keep(ckpt)) continue;
        if (ranges.empty() || ckpt_idx != prev_idx + 1) {
            ranges.push_back({ckpt.first_line_num, ckpt.last_line_num});
        } else {
            ranges.back().end_line = ckpt.last_line_num;
        }
        prev_idx = ckpt_idx;
    }
    return ranges;
}

struct ReadWindow {
    internal::RangeType range_type;
    std::size_t start;
    std::size_t end;
};

// The range of `config`: lines when it names a line range, else bytes.
ReadWindow read_window(const ReadConfig& config) {
    if (config.has_line_range())
        return {internal::RangeType::LineRange, config.start_line,
                config.end_line};
    return {internal::RangeType::ByteRange, config.start_byte, config.end_byte};
}

// The checkpoint spans of `file_path` in `snapshot`; none when the index does
// not hold the file.
dstd::Result<dstd::Optional<dstd::Vector<trace::index::gzip::ChunkSpan>>>
indexed_spans(const trace::index::Snapshot& snapshot,
              dstd::PathView file_path) {
    const auto file = snapshot.file(fileio::get_logical_path(file_path));
    if (!file)
        return dstd::Optional<dstd::Vector<trace::index::gzip::ChunkSpan>>{};
    auto spans = trace::index::spans(snapshot, *file);
    if (!spans) return spans.error();
    return dstd::Optional<dstd::Vector<trace::index::gzip::ChunkSpan>>(
        std::move(*spans));
}

struct PrunedSpans {
    trace::index::plan::PruneResult result;
    dstd::Optional<dstd::Vector<trace::index::gzip::ChunkSpan>> spans;
    bool may_match;
};

// What `query` prunes of `file_path`. `spans` is set when the prune leaves
// fewer chunks than the file holds and the index has their checkpoints.
coro::CoroTask<dstd::Result<PrunedSpans>> prune_to_spans(dstd::Path index_path,
                                                         dstd::Path file_path,
                                                         Query query) {
    auto pruning =
        prune_with_index(std::move(index_path), file_path, std::move(query));
    auto pruned_file = co_await pruning;
    if (!pruned_file.has_value()) co_return pruned_file.error();
    PrunedSpans out{std::move(pruned_file->result), {}, true};
    if (!out.result.file_may_match) {
        out.may_match = false;
        co_return out;
    }
    if (!out.result.all_chunks &&
        out.result.candidates.size() < out.result.total_chunks) {
        auto spans = indexed_spans(pruned_file->snapshot, file_path);
        if (!spans.has_value()) co_return spans.error();
        out.spans = std::move(*spans);
    }
    co_return out;
}

// The stream of the lines of `range`.
auto open_line_range(internal::Reader& reader, const LineRange& range,
                     std::size_t buffer_size) {
    return reader.stream(internal::StreamConfig()
                             .stream_type(internal::StreamType::MultiLines)
                             .range_type(internal::RangeType::LineRange)
                             .from(range.start_line)
                             .to(range.end_line)
                             .buffer_size(buffer_size));
}

coro::AsyncGenerator<dstd::Result<Line>> yield_lines_from_ranges(
    dstd::SharedPtr<internal::Reader> reader, dstd::Vector<LineRange> ranges,
    std::size_t buffer_size, Query query, bool chunk_prune_only = false,
    trace::index::plan::Prefilter prefilter = {}) {
    for (const auto& range : ranges) {
        auto stream = open_line_range(*reader, range, buffer_size);
        if (!stream.has_value()) {
            co_yield dstd::Result<Line>(stream.error());
            co_return;
        }
        auto gen =
            yield_lines_from_stream(std::move(*stream), range.start_line,
                                    &query, chunk_prune_only, &prefilter);
        for (;;) {
            auto line = co_await gen.next();
            if (!line) break;
            const bool failed = !line->has_value();
            co_yield std::move(*line);
            if (failed) co_return;
        }
    }
}

// Raw-chunk variants of the yield/read helpers. Same pruning logic as the
// line-yielding flavors but emit dstd::Span<const char> buffers untouched
// (multi-line boundary respected by stream type). Used by read_json to run
// parse each line of a chunk in place instead of reading line by line.
coro::AsyncGenerator<dstd::Result<dstd::Span<const char>>>
yield_chunks_from_stream(
    dstd::Result<dstd::UniquePtr<internal::ReaderStream>> opened,
    const trace::index::plan::Prefilter* prefilter = nullptr) {
    if (!opened.has_value()) {
        co_yield dstd::Result<dstd::Span<const char>>(opened.error());
        co_return;
    }
    auto stream = std::move(*opened);
    while (!stream->done()) {
        auto read = co_await stream->read_async();
        if (!read.has_value()) {
            co_yield dstd::Result<dstd::Span<const char>>(read.error());
            co_return;
        }
        const auto chunk = *read;
        if (chunk.empty()) break;
        if (prefilter && !prefilter->empty() &&
            !prefilter->may_match(
                dstd::StringView(chunk.data(), chunk.size()))) {
            continue;
        }
        co_yield chunk;
    }
}

coro::AsyncGenerator<dstd::Result<dstd::Span<const char>>>
yield_chunks_from_ranges(dstd::SharedPtr<internal::Reader> reader,
                         dstd::Vector<LineRange> ranges,
                         std::size_t buffer_size,
                         trace::index::plan::Prefilter prefilter = {}) {
    for (const auto& range : ranges) {
        auto gen = yield_chunks_from_stream(
            open_line_range(*reader, range, buffer_size), &prefilter);
        for (;;) {
            auto chunk = co_await gen.next();
            if (!chunk) break;
            const bool failed = !chunk->has_value();
            co_yield std::move(*chunk);
            if (failed) co_return;
        }
    }
}

coro::AsyncGenerator<dstd::Result<Line>> read_lines_indexed(
    dstd::SharedPtr<internal::Reader> reader, dstd::Path index_path,
    dstd::Path file_path, ReadConfig config, dstd::Optional<Query> query,
    bool chunk_prune_only = false) {
    trace::index::plan::Prefilter prefilter = prefilter_of(query);
    auto [range_type, start, end] = read_window(config);

    if (!clamp_range(*reader, range_type, start, end)) co_return;

    if (query && !index_path.empty() &&
        range_type == internal::RangeType::ByteRange) {
        auto pruning = prune_to_spans(index_path, file_path, *query);
        auto pruned_spans = co_await pruning;
        if (!pruned_spans.has_value()) {
            co_yield dstd::Result<Line>(pruned_spans.error());
            co_return;
        }
        const auto* pruned = &pruned_spans->result;
        if (!pruned_spans->may_match) co_return;

        if (pruned_spans->spans) {
            const auto& spans = *pruned_spans->spans;

            auto ranges = candidate_ranges(
                spans, pruned->candidates,
                [](const trace::index::gzip::ChunkSpan&) { return true; });

            auto gen = yield_lines_from_ranges(reader, std::move(ranges),
                                               config.buffer_size, *query,
                                               chunk_prune_only, prefilter);
            for (;;) {
                auto line = co_await gen.next();
                if (!line) break;
                const bool failed = !line->has_value();
                co_yield std::move(*line);
                if (failed) co_return;
            }
            co_return;
        }
    }

    auto stream =
        reader->stream(internal::StreamConfig()
                           .stream_type(internal::StreamType::MultiLines)
                           .range_type(range_type)
                           .from(start)
                           .to(end)
                           .buffer_size(config.buffer_size));
    if (!stream.has_value()) {
        co_yield dstd::Result<Line>(stream.error());
        co_return;
    }

    auto gen = yield_lines_from_stream(std::move(*stream), start,
                                       query ? &*query : nullptr,
                                       chunk_prune_only, &prefilter);
    for (;;) {
        auto line = co_await gen.next();
        if (!line) break;
        const bool failed = !line->has_value();
        co_yield std::move(*line);
        if (failed) co_return;
    }
}

coro::AsyncGenerator<dstd::Result<Line>> read_lines_gz(
    dstd::Path file_path, ReadConfig config, dstd::Optional<Query> query,
    bool chunk_prune_only = false) {
    std::size_t start = config.has_line_range() ? config.start_line : 0;
    std::size_t end = config.has_line_range() ? config.end_line : 0;
    const bool byte_range = config.has_byte_range();
    // Offsets are into the uncompressed stream, as everywhere else. A line
    // starting before the range is a partial and is dropped; one starting
    // inside it is emitted whole, so the range completes its last line.
    std::size_t byte_pos = 0;

    auto gen =
        fileio::lines::sources::async_streaming_gz_lines(file_path, start, end);
    for (;;) {
        auto next = co_await gen.next();
        if (!next) break;
        if (!*next) {
            co_yield dstd::Result<Line>(next->error());
            co_return;
        }
        const Line& line = **next;
        const std::size_t line_start = byte_pos;
        byte_pos += line.content.size() + 1;

        if (byte_range) {
            if (line_start < config.start_byte) continue;
            if (config.end_byte > 0 && line_start >= config.end_byte) break;
        }
        if (chunk_prune_only || !query ||
            line_matches_query(*query, line.content)) {
            co_yield Line(line);
        }
    }
}

}  // namespace

namespace internal {

coro::AsyncGenerator<dstd::Result<dstd::Span<const char>>> read_chunks_indexed(
    dstd::SharedPtr<internal::Reader> reader, dstd::Path index_path,
    dstd::Path file_path, ReadConfig config, dstd::Optional<Query> query,
    bool extend_to_line_boundary) {
    trace::index::plan::Prefilter prefilter = prefilter_of(query);
    auto [range_type, start, end] = read_window(config);

    if (!clamp_range(*reader, range_type, start, end)) co_return;

    if (query && !index_path.empty() && !config.skip_pruning) {
        auto pruning = prune_to_spans(index_path, file_path, *query);
        auto pruned_spans = co_await pruning;
        if (!pruned_spans.has_value()) {
            co_yield dstd::Result<dstd::Span<const char>>(pruned_spans.error());
            co_return;
        }
        const auto* pruned = &pruned_spans->result;
        if (!pruned_spans->may_match) co_return;

        if (pruned_spans->spans) {
            const auto& spans = *pruned_spans->spans;

            // Intersect with the caller's window (byte or line) so
            // chunk-level parallel work items stay disjoint.
            auto ranges = candidate_ranges(
                spans, pruned->candidates,
                [&](const trace::index::gzip::ChunkSpan& ckpt) {
                    if (range_type == internal::RangeType::ByteRange)
                        return ckpt.uc_offset + ckpt.uc_size > start &&
                               ckpt.uc_offset < end;
                    return ckpt.last_line_num >= start &&
                           ckpt.first_line_num <= end;
                });

            if (ranges.empty()) {
                co_return;
            }

            auto gen = yield_chunks_from_ranges(reader, std::move(ranges),
                                                config.buffer_size, prefilter);
            for (;;) {
                auto chunk = co_await gen.next();
                if (!chunk) break;
                const bool failed = !chunk->has_value();
                co_yield std::move(*chunk);
                if (failed) co_return;
            }
            co_return;
        }
    }

    auto stream_type = (range_type == internal::RangeType::ByteRange)
                           ? internal::StreamType::MultiLinesBytes
                           : internal::StreamType::MultiLines;
    auto stream =
        reader->stream(internal::StreamConfig()
                           .stream_type(stream_type)
                           .range_type(range_type)
                           .from(start)
                           .to(end)
                           .buffer_size(config.buffer_size)
                           .extend_to_line_boundary(
                               extend_to_line_boundary &&
                               range_type == internal::RangeType::ByteRange));

    auto gen = yield_chunks_from_stream(std::move(stream), &prefilter);
    for (;;) {
        auto chunk = co_await gen.next();
        if (!chunk) break;
        const bool failed = !chunk->has_value();
        co_yield std::move(*chunk);
        if (failed) co_return;
    }
}

}  // namespace internal

TraceReader::TraceReader(TraceReaderConfig config)
    : config_(std::move(config)) {
    probe_index();
}

void TraceReader::probe_index() {
    format_ = CheckpointIndexerFactory::detect_format(config_.file_path);
    index_path_ = trace::internal::determine_index_path(config_.file_path,
                                                        config_.index_dir);
    if (format_ == common::ArchiveFormat::Gzip) {
        auto exists = dstd::fs::exists(dstd::PathView(
            dftracer::utils::trace::index::store_dir(index_path_)));
        if (exists.has_value()) {
            has_index_ = *exists;
        } else {
            probe_error_ = exists.error();
        }
    }
    // Do not trust an index whose source changed since it was built; fall back
    // to a raw read rather than serving stale data. Uses the shared stat-based
    // freshness predicate, so a record with no stored stat is treated as stale
    // rather than trusted on existence alone.
    if (has_index_) {
        auto snapshot =
            dftracer::utils::trace::index::plan::open_snapshot(index_path_);
        if (snapshot) {
            dftracer::utils::common::InputFileStat st;
            dftracer::utils::trace::index::SourceStat now;
            if (dftracer::utils::common::stat_input(config_.file_path, st)) {
                now.mtime = static_cast<std::uint64_t>(st.mtime);
                now.size = st.size;
            }
            if (snapshot->freshness(fileio::get_logical_path(config_.file_path),
                                    now) !=
                dftracer::utils::trace::index::Freshness::Current) {
                has_index_ = false;
            }
        }
    }
}

bool TraceReader::has_index() const { return has_index_; }

dstd::Result<void> TraceReader::ensure_metadata_cached() {
    if (probe_error_) return *probe_error_;
    if (metadata_cached_) return {};

    if (has_index_) {
        auto reader = make_indexed_reader();
        if (!reader.has_value()) return reader.error();
        cached_max_bytes_ = (*reader)->max_bytes();
        cached_line_count_ = (*reader)->line_count();
    } else {
        cached_max_bytes_ = 0;
        cached_line_count_ = 0;
    }
    metadata_cached_ = true;
    return {};
}

coro::CoroTask<dstd::Result<trace::TimeMetric>> TraceReader::read_time_metric(
    std::size_t max_lines) {
    using trace::DFTracerEvent;
    using trace::TimeMetric;

    ReadConfig probe;
    probe.end_line = max_lines;
    auto gen = read_lines(probe);
    dftracer::utils::json::RecordParser parser;
    TimeMetric metric = TimeMetric::Us;
    for (;;) {
        auto line_opt = co_await gen.next();
        if (!line_opt) break;
        if (!line_opt->has_value()) co_return line_opt->error();
        const Line& line = **line_opt;
        dstd::StringView trimmed;
        if (!json::trim_and_validate_with_comma(line.content, trimmed))
            continue;
        auto doc = parser.parse(trimmed.data(), trimmed.size());
        if (doc.error()) doc = json::parse_refused(parser, trimmed);
        if (doc.error()) continue;
        DFTracerEvent event;
        if (!DFTracerEvent::parse(json::JsonValue(doc.value_unsafe()), event))
            continue;
        if (trace::extract_time_metric(event, metric)) break;
        // CM precedes timeline events; stop once past the metadata header.
        if (event.is_event()) break;
    }
    co_return metric;
}

dstd::Result<std::size_t> TraceReader::max_bytes() {
    auto cached = ensure_metadata_cached();
    if (!cached.has_value()) return cached.error();
    return cached_max_bytes_;
}

dstd::Result<std::size_t> TraceReader::line_count() {
    auto cached = ensure_metadata_cached();
    if (!cached.has_value()) return cached.error();
    return cached_line_count_;
}

std::size_t TraceReader::dropped_line_count() const noexcept {
    return dropped_lines_.load(std::memory_order_relaxed);
}

void TraceReader::count_dropped(std::size_t& local,
                                std::size_t count) noexcept {
    local += count;
    dropped_lines_.fetch_add(count, std::memory_order_relaxed);
}

void TraceReader::warn_dropped(std::size_t local) const {
    if (local == 0) return;
    DFTRACER_UTILS_LOG_WARN("{}: {} line(s) could not be read in full",
                            config_.file_path, local);
}

dstd::Result<dstd::SharedPtr<internal::Reader>>
TraceReader::make_indexed_reader() {
    auto indexer = CheckpointIndexerFactory::try_create(
        config_.file_path, index_path_, config_.checkpoint_size, false);
    if (!indexer) return indexer.error();
    return internal::ReaderFactory::create(std::move(*indexer));
}

internal::StreamType TraceReader::resolve_raw_stream_type(
    const ReadConfig& config) const {
    if (!config.line_aligned) return internal::StreamType::Bytes;
    if (config.multi_line) return internal::StreamType::MultiLinesBytes;
    return internal::StreamType::LineBytes;
}

internal::RangeType TraceReader::resolve_range_type(
    const ReadConfig& config) const {
    if (config.has_line_range()) return internal::RangeType::LineRange;
    return internal::RangeType::ByteRange;
}

coro::AsyncGenerator<dstd::Result<Line>> TraceReader::read_lines(
    ReadConfig config) {
    if (probe_error_) return internal::failed_generator<Line>(*probe_error_);
    dstd::Optional<Query> query;
    if (!config.query.empty()) {
        auto parsed = Query::from_string(config.query);
        if (!parsed)
            return internal::failed_generator<Line>(
                internal::query_parse_error(parsed.error()));
        query = std::move(*parsed);
    }

    bool cpo = config.chunk_prune_only;

    if (has_index_) {
        auto reader = make_indexed_reader();
        if (!reader.has_value())
            return internal::failed_generator<Line>(reader.error());
        return read_lines_indexed(std::move(*reader), index_path_,
                                  config_.file_path, std::move(config),
                                  std::move(query), cpo);
    }
    auto gzip = reject_unless_gzip(format_, config_.file_path);
    if (!gzip.has_value())
        return internal::failed_generator<Line>(gzip.error());
    return read_lines_gz(config_.file_path, std::move(config), std::move(query),
                         cpo);
}

coro::AsyncGenerator<dstd::Result<JsonLine>> TraceReader::read_json(
    ReadConfig config) {
    if (probe_error_) {
        co_yield dstd::Result<JsonLine>(*probe_error_);
        co_return;
    }
    dstd::Optional<Query> query;
    if (!config.query.empty()) {
        auto parsed = Query::from_string(config.query);
        if (!parsed) {
            co_yield dstd::Result<JsonLine>(
                internal::query_parse_error(parsed.error()));
            co_return;
        }
        query = std::move(*parsed);
    }

    // Whether any nested field is referenced by dotted path (e.g. "args.ret"),
    // in which case the ValueMap builders store the dotted key too.
    const bool query_has_dotted =
        query && internal::query_references_dotted(*query);

    // Fast path: indexed gz files go through a chunk generator with
    // per-line in-place parsing. Query is evaluated on the ondemand document
    // directly, so non-matching docs never hit the yield_parser.
    if (has_index_) {
        auto made = make_indexed_reader();
        if (!made.has_value()) {
            co_yield dstd::Result<JsonLine>(made.error());
            co_return;
        }
        auto reader = std::move(*made);
        const bool check_whole_lines = reader->has_damage();
        auto chunk_gen = read_chunks_indexed(reader, index_path_,
                                             config_.file_path, config, query);

        simdjson::ondemand::parser bulk_parser;
        simdjson::dom::parser dom_parser;
        json::Document whole_document;
        json::JsonParser yield_parser;
        // An expression may read a whole object or array, which the field map
        // cannot hold, so it runs on the record's DOM.
        dstd::StringArena event_strings;
        std::size_t dropped = 0;

        for (;;) {
            auto chunk_opt = co_await chunk_gen.next();
            if (!chunk_opt) break;
            if (!chunk_opt->has_value()) {
                warn_dropped(dropped);
                co_yield dstd::Result<JsonLine>(chunk_opt->error());
                co_return;
            }
            auto chunk = **chunk_opt;
            if (chunk.empty()) continue;
            auto trimmed = strip_ndjson_bookends(
                dstd::StringView(chunk.data(), chunk.size()));
            if (trimmed.empty()) continue;
            simdjson::padded_string padded(trimmed);

            internal::PaddedLines docs(
                bulk_parser, dstd::StringView(padded.data(), padded.size()));
            simdjson::ondemand::document_reference doc;
            dstd::StringView src;
            dstd::StringView text;
            while (docs.next(doc, src, text)) {
                if (check_whole_lines && !internal::is_whole_record(
                                             dom_parser, whole_document, src)) {
                    count_dropped(dropped);
                    continue;
                }
                if (query && query->has_expressions()) {
                    event_strings.clear();
                    const duql::OnDemandEvent event(doc, text, event_strings);
                    if (!duql::evaluate(duql::detail::QueryAccess::root(*query),
                                        event)) {
                        if (event.broken) count_dropped(dropped);
                        continue;
                    }
                } else if (query) {
                    duql::ValueMap fields;
                    // A syntax error stops the read and drops the line.
                    bool readable = true;
                    auto obj = doc.get_object();
                    if (obj.error()) {
                        if (obj.error() != simdjson::INCORRECT_TYPE)
                            count_dropped(dropped);
                        continue;
                    }
                    for (auto field : obj.value_unsafe()) {
                        if (field.error()) {
                            readable = false;
                            break;
                        }
                        const auto key_r = json::detail::get_key_or_raw(field);
                        if (!key_r) {
                            readable = false;
                            break;
                        }
                        auto val_r = field.value();
                        if (val_r.error()) {
                            readable = false;
                            break;
                        }
                        auto key = *key_r;
                        auto val = val_r.value_unsafe();
                        auto type_r = val.type();
                        if (type_r.error()) {
                            readable = false;
                            break;
                        }
                        auto type = type_r.value_unsafe();
                        if (type == simdjson::ondemand::json_type::object) {
                            auto nested = val.get_object();
                            if (nested.error()) {
                                readable = false;
                                break;
                            }
                            internal::hide_arg(fields, *query, key);
                            for (auto nf : nested.value_unsafe()) {
                                if (nf.error()) {
                                    readable = false;
                                    break;
                                }
                                const auto nk_r =
                                    json::detail::get_key_or_raw(nf);
                                auto nv_r = nf.value();
                                if (!nk_r || nv_r.error()) {
                                    readable = false;
                                    break;
                                }
                                if (!internal::store_referenced_nested(
                                        fields, *query, query_has_dotted, key,
                                        *nk_r, nv_r.value_unsafe())) {
                                    readable = false;
                                    break;
                                }
                            }
                            if (!readable) break;
                        } else {
                            if (!internal::store_referenced(fields, *query, key,
                                                            val, type)) {
                                readable = false;
                                break;
                            }
                        }
                    }
                    if (!readable) {
                        count_dropped(dropped);
                        continue;
                    }
                    if (!query->evaluate(fields)) continue;
                }

                // Matched (or no query): lend the line's document to
                // yield_parser without re-parsing.
                doc.rewind();
                if (internal::is_cropped_object(src)) count_dropped(dropped);
                yield_parser.set_borrowed_document(
                    simdjson::ondemand::document_reference(doc), text);
                co_yield JsonLine{src, 0, &yield_parser};
            }
            count_dropped(dropped, docs.failed());
        }
        warn_dropped(dropped);
        co_return;
    }

    // Fallback: non-indexed paths use the per-line pipeline unchanged.
    config.chunk_prune_only = true;
    auto line_gen = read_lines(config);

    json::JsonParser parser;
    dstd::StringArena event_strings;
    std::size_t dropped = 0;

    for (;;) {
        auto line_opt = co_await line_gen.next();
        if (!line_opt) break;
        if (!line_opt->has_value()) {
            warn_dropped(dropped);
            co_yield dstd::Result<JsonLine>(line_opt->error());
            co_return;
        }
        const Line& line = **line_opt;
        dstd::StringView trimmed;
        if (!dftracer::utils::json::trim_and_validate_with_comma(line.content,
                                                                 trimmed))
            continue;
        if (!parser.parse(trimmed)) {
            count_dropped(dropped);
            continue;
        }

        if (query && query->has_expressions()) {
            event_strings.clear();
            const duql::OnDemandEvent event(parser.raw_document(),
                                            parser.text(), event_strings);
            if (!duql::evaluate(duql::detail::QueryAccess::root(*query),
                                event)) {
                if (event.broken) count_dropped(dropped);
                continue;
            }
            parser.rewind();
        } else if (query) {
            duql::ValueMap fields;
            dstd::Vector<dstd::String> nested_keys;
            bool readable = true;
            parser.for_each_field(
                [&](dstd::StringView key, simdjson::ondemand::value val) {
                    if (!readable) return;
                    const auto type_r = val.type();
                    if (type_r.error()) {
                        readable = false;
                        return;
                    }
                    const auto type = type_r.value_unsafe();
                    if (type == simdjson::ondemand::json_type::object) {
                        internal::hide_arg(fields, *query, key);
                        nested_keys.emplace_back(key);
                    } else if (!internal::store_referenced(fields, *query, key,
                                                           val, type)) {
                        readable = false;
                    }
                });
            for (auto& nk : nested_keys) {
                if (!readable) break;
                parser.rewind();
                parser.for_each_field(nk, [&](dstd::StringView key,
                                              simdjson::ondemand::value val) {
                    if (readable &&
                        !internal::store_referenced_nested(
                            fields, *query, query_has_dotted, nk, key, val))
                        readable = false;
                });
            }
            if (!readable || !parser.raw_document().is_alive()) {
                count_dropped(dropped);
                continue;
            }
            if (!query->evaluate(fields)) continue;
            parser.rewind();
        }

        parser.rewind();
        if (internal::is_cropped_object(trimmed)) count_dropped(dropped);
        co_yield JsonLine{line.content, line.line_number, &parser};
    }
    warn_dropped(dropped);
}

coro::AsyncGenerator<dstd::Result<dstd::Span<const char>>>
TraceReader::read_raw(ReadConfig config) {
    using Chunk = dstd::Result<dstd::Span<const char>>;
    if (probe_error_) {
        co_yield Chunk(*probe_error_);
        co_return;
    }
    if (has_index_) {
        auto made = make_indexed_reader();
        if (!made.has_value()) {
            co_yield Chunk(made.error());
            co_return;
        }
        auto reader = std::move(*made);
        auto stream_type = resolve_raw_stream_type(config);
        auto range_type = resolve_range_type(config);
        std::size_t start =
            config.has_line_range() ? config.start_line : config.start_byte;
        std::size_t end =
            config.has_line_range() ? config.end_line : config.end_byte;

        if (!clamp_range(*reader, range_type, start, end)) co_return;

        if (!config.query.empty() && !index_path_.empty() &&
            range_type == internal::RangeType::ByteRange) {
            auto parsed = Query::from_string(config.query);
            if (!parsed) {
                co_yield Chunk(internal::query_parse_error(parsed.error()));
                co_return;
            }
            auto pruning = prune_with_index(index_path_, config_.file_path,
                                            std::move(*parsed));
            auto pruned_file = co_await pruning;
            if (!pruned_file.has_value()) {
                co_yield Chunk(pruned_file.error());
                co_return;
            }
            if (!pruned_file->result.file_may_match) co_return;
        }

        auto stream = reader->stream(internal::StreamConfig()
                                         .stream_type(stream_type)
                                         .range_type(range_type)
                                         .from(start)
                                         .to(end)
                                         .buffer_size(config.buffer_size));
        if (!stream.has_value()) {
            co_yield Chunk(stream.error());
            co_return;
        }

        while (!(*stream)->done()) {
            auto read = co_await (*stream)->read_async();
            if (!read.has_value()) {
                co_yield Chunk(read.error());
                co_return;
            }
            const auto chunk = *read;
            if (chunk.empty()) break;
            co_yield Chunk(chunk);
        }
    } else if (format_ == common::ArchiveFormat::Gzip) {
        auto gen =
            fileio::lines::sources::async_streaming_gz_lines(config_.file_path);
        std::size_t byte_pos = 0;
        for (;;) {
            auto next = co_await gen.next();
            if (!next) break;
            if (!*next) {
                co_yield Chunk(next->error());
                co_return;
            }
            const auto& line = **next;
            std::size_t line_end = byte_pos + line.content.size() + 1;
            if (config.end_byte > 0 && byte_pos >= config.end_byte) break;
            if (line_end > config.start_byte) {
                co_yield Chunk(dstd::Span<const char>(line.content.data(),
                                                      line.content.size()));
            }
            byte_pos = line_end;
        }
    }
}

}  // namespace dftracer::utils::trace::reader
