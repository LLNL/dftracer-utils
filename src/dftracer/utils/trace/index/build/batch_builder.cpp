// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/file_admission.h>
#include <dftracer/utils/trace/index/build/file_group.h>
#include <dftracer/utils/trace/index/build/index_batch_writer.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/build/new_members.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/event_cost.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/extensions/rowset_fold.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>

namespace dftracer::utils::trace::index::build {

using trace::internal::determine_index_path;

namespace {

// False when the inflate pass left a gap between the records, so a member after
// the gap is not proven to follow the ones before it.
bool covers_every_byte(const trace::index::gzip::GzipBuildArtifacts& arts,
                       std::uint64_t from, std::uint64_t to) {
    std::uint64_t at = from;
    if (const auto& written = arts.written; written.records != 0) {
        if (written.has_gap || written.c_begin != from) return false;
        at = written.c_end;
    }
    for (const auto& member : arts.members) {
        if (member.c_offset != at) return false;
        at += member.c_size;
    }
    return at == to;
}

struct PreparedFile {
    std::size_t index;
    dstd::Path file_path;
    dstd::String logical_path;
    dstd::Path index_path;
    std::uint64_t file_hash = 0;
    std::uint64_t file_mtime = 0;
    std::int64_t file_mtime_ns = 0;
    std::uint64_t file_size = 0;
    /// The parse worker takes the caller's open descriptor, if it passed one.
    dstd::SharedPtr<dstd::File> input_fd;
};

// The intern feeds the folds during the parse only; write reads the
// already-resolved chunk/dictionary state.
struct ParsedBloomJob : trace::index::build::FileFolds {
    PreparedFile identity;
    IndexBuildResult result;
    dstd::Optional<trace::index::schemas::dft::agg::AggFoldOutput> agg_output;
    /// The params hash of its aggregation rows.
    dstd::Optional<std::uint64_t> agg_params;
    /// The publish met a change of another build of the file.
    bool has_conflict = false;
};

// Takes a file's pool out of its meter before the pool closes: the build of
// the file outlives the pool in its group.
struct FilePoolMeter {
    dstd::SharedPtr<FileCharge> charge;
    FilePoolMeter() = default;
    FilePoolMeter(const FilePoolMeter&) = delete;
    FilePoolMeter& operator=(const FilePoolMeter&) = delete;
    ~FilePoolMeter() {
        if (charge) charge->measure(nullptr);
    }
};

PreparedFile prepare_file(std::size_t i, dstd::Path file_path,
                          dstd::Path index_path) {
    PreparedFile pf;
    pf.index = i;
    pf.logical_path = fileio::get_logical_path(file_path);
    pf.file_path = std::move(file_path);
    pf.index_path = std::move(index_path);
    return pf;
}

}  // namespace

/// How often a build has looked at its files. Each look after the first is for
/// the files that another build changed meanwhile.
enum class Look : std::uint8_t {
    First,
    Again,
    /// Appends to nothing, so another append of the file is no conflict.
    Last,
};

struct Admission {
    Admission(std::uint64_t budget, std::size_t workers,
              std::uint64_t sink_bytes_each, std::size_t sinks,
              std::size_t file_count)
        : files(budget, workers, sink_bytes_each * sinks, file_count) {}

    FileAdmission files;
    bool spill = false;
    /// RecordSchema id for every file; empty detects each file's.
    dstd::String schema;
    bool force_rebuild = false;
    Look look = Look::First;
    bool whole_members = false;
    bool walk_members = false;
    std::atomic<std::size_t> spilled{0};
    std::atomic<std::size_t> max_spill_runs{0};
    FoldBufferPool buffers;
    // The build's pool, which each file opens its own pool in, and the pool
    // the files' store batches grow and stage in.
    memory::Pool* build_pool = nullptr;
    memory::Pool* store_pool = nullptr;
};

struct BatchWriteState {
    dstd::SharedPtr<dstd::Vector<IndexBuildResult>> results;
    dstd::SharedPtr<dstd::Vector<dstd::Optional<ParsedBloomJob>>> parsed_jobs;
    dstd::SharedPtr<dstd::Vector<PreparedFile>> prepared;
    dstd::SharedPtr<dstd::Vector<dstd::String>> bloom_dims;
    dstd::Path index_path;
    IndexBuildBatchMetrics metrics;
    trace::index::build::ChunkIndexerConfig bloom_config;
    std::size_t file_count = 0;
    dstd::Vector<std::uint64_t> file_costs;
    std::size_t parallelism = 0;
    std::size_t checkpoint_size = 0;
    bool force_rebuild = false;
    bool whole_members = false;
    bool walk_members = false;
    bool build_bloom = true;
    bool tier_only = false;
    /// A look after the first starts from what other processes published.
    Look look = Look::First;
    std::uint64_t memory_budget = 0;
    dstd::String schema;
    IndexBuildBatchConfig::AggFoldFactory agg_fold_factory;
    IndexBuildBatchConfig::ProgressFn progress;
};

static dstd::String basename_of(dstd::PathView path) {
    return dstd::String(path.filename());
}

struct BlockWriter {
    const trace::index::Index* index = nullptr;
    /// The index as it was when the build started. New members add to it.
    const trace::index::Snapshot* snapshot = nullptr;
    trace::index::build::BatchWriterMetrics* metrics = nullptr;
};

static coro::CoroTask<void> commit_group(
    BlockWriter* writer, dstd::Vector<IndexBuildResult>* results,
    dstd::Vector<dstd::Optional<ParsedBloomJob>>* jobs,
    trace::index::build::FileGroup& group) {
    if (group.size() == 0) co_return;
    const auto w0 = dstd::steady_now();
    auto result = co_await group.commit();
    for (const auto& failure : result.failures) {
        (*results)[failure.tag].success = false;
        (*results)[failure.tag].error_message = failure.message;
        if (failure.is_conflict) {
            (*jobs)[failure.tag]->has_conflict = true;
            continue;
        }
        DFTRACER_UTILS_LOG_ERROR(
            "Failed to write index for {}: {}; file dropped from index",
            failure.path, failure.message);
    }
    writer->metrics->files_written.fetch_add(result.published,
                                             std::memory_order_relaxed);
    writer->metrics->batches_committed.fetch_add(result.publishes,
                                                 std::memory_order_relaxed);
    writer->metrics->write_ns.fetch_add(
        static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                dstd::steady_now() - w0)
                .count()),
        std::memory_order_relaxed);
}

static coro::CoroTask<void> parse_and_write_worker(
    std::atomic<std::size_t>* next_block_ptr,
    const dstd::Vector<std::size_t>* block_starts,
    std::atomic<std::size_t>* done_ptr,
    dstd::Vector<IndexBuildResult>* results_ptr,
    dstd::Vector<dstd::Optional<ParsedBloomJob>>* parsed_jobs_ptr,
    dstd::Vector<PreparedFile>* prepared_ptr, std::size_t checkpoint_size,
    trace::index::build::ChunkIndexerConfig bloom_config,
    std::atomic<std::uint64_t>* parse_ns_ptr,
    const IndexBuildBatchConfig::AggFoldFactory* agg_fold_factory_ptr,
    bool build_bloom, bool tier_only,
    const dstd::Vector<std::uint64_t>* costs_ptr,
    const IndexBuildBatchConfig::ProgressFn* progress_ptr, Admission* admission,
    BlockWriter* writer) {
    trace::index::build::FileGroup group;
    // The row sets of the schema read last: the files of a build mostly have
    // one, and to compile its source for each file costs more than a small
    // file.
    const trace::index::RecordSchema* rowset_schema = nullptr;
    dstd::Vector<trace::index::IndexedRowSet> rowsets;
    while (true) {
        const auto block =
            next_block_ptr->fetch_add(1, std::memory_order_relaxed);
        if (block + 1 >= block_starts->size()) break;
        const std::size_t block_begin = (*block_starts)[block];
        const std::size_t block_end = (*block_starts)[block + 1];

        for (std::size_t idx = block_begin; idx < block_end; ++idx) {
            auto& pf = (*prepared_ptr)[idx];
            dstd::SharedPtr<dstd::File> input_fd = std::move(pf.input_fd);
            struct stat input_stat{};
            FileAdmission::Ticket ticket;
            bool admitted = false;
            dstd::String admit_error;
            if (!costs_ptr->empty()) {
                auto got = co_await admission->files.admit(
                    FileAdmission::plaintext_estimate(0, (*costs_ptr)[idx]));
                if (got)
                    ticket = std::move(*got);
                else
                    admit_error = dstd::String(got.error().message());
                admitted = true;
            }
            if (!input_fd) {
                const dstd::OpenOptions open_options;
                auto opening = runtime::io::open_file(
                    dstd::PathView(pf.file_path), open_options);
                auto opened = co_await std::move(opening);
                if (opened)
                    input_fd =
                        dstd::make_shared<dstd::File>(std::move(*opened));
            }
            const int fd = input_fd ? input_fd->native_handle() : -1;
            ssize_t stat_result = -1;
            if (fd >= 0)
                stat_result = co_await runtime::io::fstat(fd, &input_stat);
            if (stat_result == 0) {
                pf.file_size = static_cast<std::uint64_t>(input_stat.st_size);
                pf.file_mtime = static_cast<std::uint64_t>(input_stat.st_mtime);
                pf.file_mtime_ns = common::stat_mtime_ns(input_stat);
            }
            if (!admitted) {
                auto got = co_await admission->files.admit(
                    FileAdmission::plaintext_estimate(0, pf.file_size));
                if (got)
                    ticket = std::move(*got);
                else
                    admit_error = dstd::String(got.error().message());
            }
            IndexBuildResult result;
            result.file_path = pf.file_path;
            result.index_path = pf.index_path;
            auto t0 = dstd::steady_now();

            // The file's pool, inside the build's: its reader, folds, seal and
            // final write run in it. First, so it closes last.
            memory::PoolHandle state_pool;
            // Below the file's pool: the reader's inflate and read buffers.
            // Their bound is the reader's ways and pieces, not the file's
            // state, so the file's meter does not read them.
            memory::PoolHandle read_pool;
            ParsedBloomJob job;
            FilePoolMeter measured;
            dstd::Optional<trace::index::FileBuild> build;
            bool parse_ok = false;
            bool is_appending = false;
            trace::index::gzip::GzipMemberSlice member_slice;
            dstd::Optional<trace::index::FileRef> appended_file;
            do {
                if (!admit_error.empty()) {
                    result.error_message = admit_error;
                    break;
                }
                if (fd < 0) {
                    result.error_message =
                        dstd::fmt<"cannot open {}">(pf.file_path);
                    break;
                }
                const trace::index::RecordSchema* schema_found = nullptr;
                const auto find_schema = [&]() -> dstd::Result<void> {
                    if (schema_found) return {};
                    const auto s0 = dstd::steady_now();
                    const auto found =
                        admission->schema.empty()
                            ? trace::index::detect_file_schema(
                                  pf.file_path, *input_fd, pf.file_size,
                                  pf.file_mtime_ns)
                            : trace::index::get_schema(admission->schema);
                    writer->metrics->schema_ns.fetch_add(
                        static_cast<std::uint64_t>(
                            std::chrono::duration_cast<
                                std::chrono::nanoseconds>(dstd::steady_now() -
                                                          s0)
                                .count()),
                        std::memory_order_relaxed);
                    if (!found) return found.error();
                    schema_found = *found;
                    return {};
                };
                state_pool =
                    (admission->build_pool ? *admission->build_pool
                                           : memory::detail::current_pool())
                        .child("index file", memory::PoolKind::Results);
                if (state_pool)
                    read_pool = state_pool->child("index read",
                                                  memory::PoolKind::Results);
                measured.charge = ticket.charge();
                if (measured.charge) measured.charge->measure(state_pool.get());
                {
                    dstd::Optional<memory::detail::Scope> file_scope;
                    if (state_pool) file_scope.emplace(*state_pool);
                    job.intern =
                        dstd::make_unique<dftracer::utils::dstd::StringIntern>(
                            trace::index::build::intern_pool());
                    if (agg_fold_factory_ptr && *agg_fold_factory_ptr)
                        job.agg_fold = (*agg_fold_factory_ptr)(*job.intern);
                }
                // A file that grew by whole members adds only those members.
                const auto known = writer->snapshot->file(pf.logical_path);
                dstd::Optional<trace::index::store::FileMetadataResult> stored;
                // The build that changed it meanwhile may have read it all.
                const bool may_be_current =
                    known && admission->look != Look::First &&
                    pf.file_size == known->stat().size &&
                    pf.file_mtime == known->stat().mtime;
                const bool may_append = known &&
                                        admission->look != Look::Last &&
                                        pf.file_size > known->stat().size;
                if ((may_be_current || may_append) && !tier_only &&
                    !admission->force_rebuild &&
                    trace::index::extensions::registered_extensions().empty()) {
                    auto meta =
                        trace::index::file_metadata(*writer->snapshot, *known);
                    if (!meta) {
                        result.error_message =
                            dstd::String(meta.error().message());
                        break;
                    }
                    stored = std::move(*meta);
                    if (stored && !stored->truncated &&
                        !stored->has_open_line &&
                        (checkpoint_size == 0 ||
                         stored->checkpoint_size == checkpoint_size) &&
                        fileio::calculate_file_hash(*input_fd,
                                                    known->stat().size) ==
                            known->stat().hash &&
                        stored->next_member_idx > 0) {
                        dstd::Result<bool> appends = false;
                        if (auto found = find_schema(); found) {
                            ChunkTiers tiers;
                            tiers.schema = schema_found;
                            if (build_bloom) tiers.bloom_config = bloom_config;
                            if (job.agg_fold)
                                tiers.aggregation = job.agg_fold->params_hash();
                            appends =
                                can_append(*writer->snapshot, *known, tiers);
                        } else {
                            appends = found.error();
                        }
                        if (!appends.has_value()) {
                            result.error_message =
                                dstd::String(appends.error().message());
                            break;
                        }
                        is_appending = *appends;
                    }
                }
                const bool whole_only =
                    is_appending || admission->whole_members;
                if (whole_only) {
                    const std::uint64_t from =
                        is_appending ? known->stat().size : 0;
                    auto finding = find_new_members_end(
                        fd, from, pf.file_size, admission->walk_members);
                    const auto found = co_await std::move(finding);
                    if (!found) {
                        result.error_message =
                            dstd::String(found.error().message());
                        break;
                    }
                    if (*found == from) {
                        result.success = true;
                        result.was_skipped = true;
                        break;
                    }
                    member_slice.c_begin = from;
                    member_slice.c_end = *found;
                    member_slice.idx_base =
                        is_appending ? stored->next_member_idx : 0;
                    pf.file_size = member_slice.c_end;
                }
                pf.file_hash =
                    fileio::calculate_file_hash(*input_fd, pf.file_size);
                job.identity = pf;
                if (auto found = find_schema(); !found) {
                    result.error_message =
                        dstd::String(found.error().message());
                    break;
                }
                const trace::index::RecordSchema& schema = *schema_found;
                // The build exists before the folds, so one that spills
                // writes its runs into the file it is parsing.
                auto started = writer->index->build(
                    pf.logical_path,
                    trace::index::SourceStat{pf.file_mtime, pf.file_size,
                                             pf.file_hash});
                if (!started) {
                    result.error_message =
                        dstd::String(started.error().message());
                } else {
                    build.emplace(std::move(*started));
                    trace::index::charge_to(*build, ticket.charge());
                    trace::index::stage_in(*build, admission->store_pool);
                    if (!is_appending)
                        build->refuse_shorter(
                            known ? known->stat() : trace::index::SourceStat{});
                    trace::index::gzip::CheckpointIndexer::VisitorList visitors;
                    job.schema = &schema;
                    const auto file_config =
                        trace::index::build::for_schema(bloom_config, schema);

                    dstd::Vector<trace::views::detail::Fold*> fold_ptrs;
                    dstd::Optional<trace::index::build::IndexFoldDriver> driver;
                    // Kept from file to file, so outside the file's pool.
                    const bool has_rowsets = !tier_only && !is_appending;
                    if (has_rowsets && rowset_schema != &schema) {
                        rowsets = trace::index::indexed_rowsets(schema);
                        rowset_schema = &schema;
                    }
                    {
                        dstd::Optional<memory::detail::Scope> file_scope;
                        if (state_pool) file_scope.emplace(*state_pool);
                        if (build_bloom) {
                            job.bloom_fold = dstd::make_unique<
                                trace::index::extensions::BloomFold>(
                                *job.intern, file_config);
                            job.bloom_fold->set_file_bytes(pf.file_size);
                            if (is_appending) {
                                appended_file = known;
                                job.bloom_fold->continue_file(
                                    &*writer->snapshot, &*appended_file,
                                    member_slice.idx_base);
                            }
                            if (admission->spill)
                                job.bloom_fold->enable_spill(
                                    ticket.elastic_bytes(), *build);
                            job.bloom_fold->charge_to(ticket.charge());
                            fold_ptrs.push_back(job.bloom_fold.get());
                        }
                        // The bloom tier writes the path catalog; without it
                        // the build still lists the paths, so a schema call
                        // never has to scan for them. An append adds the new
                        // members' paths to the stored catalog.
                        if (!build_bloom && !tier_only) {
                            job.catalog_fold = dstd::make_unique<
                                trace::index::extensions::CatalogFold>(
                                *job.intern, file_config.params_hash(
                                                 trace::index::store::
                                                     IndexExtension::Catalog));
                            if (is_appending) {
                                appended_file = known;
                                job.catalog_fold->continue_file(
                                    &*writer->snapshot, &*appended_file);
                            }
                            fold_ptrs.push_back(job.catalog_fold.get());
                        }
                        if (has_rowsets) {
                            job.rowset_fold = dstd::make_unique<
                                trace::index::extensions::RowSetFold>(
                                *job.intern, rowsets);
                            fold_ptrs.push_back(job.rowset_fold.get());
                        }
                        if (job.agg_fold) {
                            if (is_appending) {
                                auto continued = job.agg_fold->continue_file(
                                    *writer->snapshot, *known);
                                if (!continued) {
                                    result.error_message = dstd::String(
                                        continued.error().message());
                                    break;
                                }
                            }
                            job.agg_fold->write_through(*build);
                            job.agg_fold->charge_to(ticket.charge());
                            fold_ptrs.push_back(job.agg_fold.get());
                        }
                        driver.emplace(*job.intern, fold_ptrs, pf.file_path,
                                       pf.index_path);
                        driver->set_record_schema(schema);
                        driver->share_buffers(admission->buffers);
                        driver->set_parse_gate(admission->files.gate());
                        driver->charge_to(ticket.charge());
                        driver->stage_to(*build);
                        if (build_bloom) {
                            auto exts = trace::index::extensions::
                                registered_extensions();
                            if (!exts.empty()) {
                                job.plugin_builders =
                                    dstd::make_unique<trace::index::extensions::
                                                          ExtensionBuilders>(
                                        std::move(exts));
                                driver->set_plugin_builders(
                                    job.plugin_builders.get());
                            }
                        }
                        visitors.emplace_back(*driver);
                    }

                    trace::index::gzip::MemberSink member_sink;
                    member_sink.pool = state_pool.get();
                    member_sink.charge = ticket.charge().get();
                    // A tier build leaves the records the file has.
                    if (!tier_only) member_sink.build = &*build;
                    if (is_appending) {
                        member_sink.uc_base = stored->max_bytes;
                        member_sink.line_base = stored->line_count;
                    }
                    // The tasks of this scope borrow the file's folds, driver
                    // and pools, so a stop leaves this frame only after them.
                    const auto read_file = [&](coro::Scope& file_scope) {
                        return trace::index::gzip::build_gzip_index_artifacts(
                            fd, pf.file_path,
                            is_appending ? stored->checkpoint_size
                                         : checkpoint_size,
                            visitors, &file_scope,
                            whole_only ? &member_slice : nullptr,
                            admission->files.inflate_ways(), member_sink);
                    };
                    // The reader keeps its pool across its waits. The driver
                    // parses and folds in the file's pool.
                    auto building = [&] {
                        dstd::Optional<memory::detail::Scope> reader_scope;
                        if (read_pool) reader_scope.emplace(*read_pool);
                        return coro::with_scope(read_file);
                    }();
                    auto arts = co_await std::move(building);
                    // A false header or a hole in the new bytes is a
                    // Compression error or a truncated build. The walk finds
                    // the part that is whole.
                    const bool not_whole =
                        whole_only &&
                        (arts.has_value()
                             ? (arts->truncated ||
                                !covers_every_byte(*arts, member_slice.c_begin,
                                                   member_slice.c_end))
                             : arts.error().is_code(
                                   common::ErrorCode::Compression));
                    if (not_whole) {
                        result.needs_member_walk = !admission->walk_members;
                        result.error_message =
                            "a new gzip member of the file is not whole";
                    } else if (!arts) {
                        result.error_message =
                            dstd::String(arts.error().message());
                    } else {
                        if (is_appending) {
                            for (auto& m : arts->members) {
                                m.uc_offset += stored->max_bytes;
                                m.first_line_num += stored->line_count;
                                m.last_line_num += stored->line_count;
                            }
                            arts->total_lines += stored->line_count;
                            arts->total_uc_size += stored->max_bytes;
                            arts->has_mid_line_chunk |=
                                stored->has_mid_line_chunk;
                        }
                        job.artifacts = std::move(*arts);
                        result.total_lines =
                            static_cast<std::size_t>(job.artifacts.total_lines);
                        result.chunks_processed =
                            job.artifacts.written.records +
                            job.artifacts.members.size();
                        // Publish the dictionary's pending entries now that
                        // every member is parsed. Bloom needs none.
                        if (driver) {
                            dstd::Optional<memory::detail::Scope> seal_scope;
                            if (state_pool) seal_scope.emplace(*state_pool);
                            trace::index::event_cost::note_max(
                                trace::index::event_cost::g_build_intern_bytes,
                                driver->intern_charged());
                            if (job.agg_fold)
                                trace::index::event_cost::note_max(
                                    trace::index::event_cost::g_agg_table_bytes,
                                    job.agg_fold->table_charged());
                            driver->seal();
                            if (!is_appending)
                                job.artifacts.table_rows_complete =
                                    driver->table_rows_complete(
                                        job.artifacts.total_lines);
                            result.dropped_lines = driver->dropped_lines();
                            if (result.dropped_lines > 0)
                                DFTRACER_UTILS_LOG_WARN(
                                    "{}: {} line(s) could not be read in full",
                                    pf.file_path, result.dropped_lines);
                        }
                        if (job.bloom_fold) {
                            result.events_processed = static_cast<std::size_t>(
                                job.bloom_fold->total_events());
                            if (job.bloom_fold->spill_runs() > 0) {
                                admission->spilled.fetch_add(
                                    1, std::memory_order_relaxed);
                                const std::size_t runs =
                                    job.bloom_fold->spill_runs();
                                std::size_t seen =
                                    admission->max_spill_runs.load(
                                        std::memory_order_relaxed);
                                while (runs > seen &&
                                       !admission->max_spill_runs
                                            .compare_exchange_weak(
                                                seen, runs,
                                                std::memory_order_relaxed)) {
                                }
                                DFTRACER_UTILS_LOG_INFO(
                                    "IndexBatch: {} spilled {} runs",
                                    basename_of(pf.file_path),
                                    job.bloom_fold->spill_runs());
                            }
                        }
                        if (job.agg_fold) {
                            trace::index::schemas::dft::agg::AggFoldOutput ao;
                            ao.file_path = pf.file_path;
                            ao.min_time_bucket =
                                job.agg_fold->min_time_bucket();
                            ao.max_time_bucket =
                                job.agg_fold->max_time_bucket();
                            ao.events_processed =
                                job.agg_fold->events_processed();
                            job.agg_output = std::move(ao);
                        }
                        result.index_created = true;
                        result.was_appended = is_appending;
                        result.success = true;
                        job.result = result;
                        parse_ok = true;
                    }
                }
            } while (false);
            input_fd.reset();

            auto t1 = dstd::steady_now();
            auto file_ns = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0)
                    .count());
            parse_ns_ptr->fetch_add(file_ns, std::memory_order_relaxed);

            // Per-file detail stays at DEBUG. INFO gets a heartbeat every ~5%.
            const std::size_t done =
                done_ptr->fetch_add(1, std::memory_order_relaxed) + 1;
            const std::size_t total = prepared_ptr->size();
            DFTRACER_UTILS_LOG_DEBUG(
                "IndexBatch: parsed {}/{} {} ({:.1f}s, {} events)", done, total,
                basename_of(pf.file_path), static_cast<double>(file_ns) / 1e9,
                result.events_processed);
            const std::size_t step = total < 20 ? 1 : total / 20;
            if (done == total || done % step == 0) {
                DFTRACER_UTILS_LOG_INFO("IndexBatch: parsed {}/{} files", done,
                                        total);
            }
            // Bounds the per-file callback/GIL cost.
            if (progress_ptr) {
                const std::size_t pstep = total < 50 ? 1 : total / 50;
                if (done == total || done % pstep == 0) {
                    (*progress_ptr)(done, total);
                }
            }

            if (!parse_ok) {
                (*results_ptr)[idx] = std::move(result);
                continue;
            }

            const auto w0 = dstd::steady_now();
            {
                trace::index::build::ParsedIndexJob write_job;
                write_job.file_path = pf.file_path;
                if (is_appending) write_job.appended_to = writer->snapshot;
                static_cast<trace::index::build::FileFolds&>(write_job) =
                    std::move(job);
                write_job.success = true;
                write_job.tier_only = tier_only;

                ParsedBloomJob holder;
                holder.identity = pf;
                holder.agg_output = std::move(job.agg_output);
                holder.schema = write_job.schema;
                if (write_job.agg_fold)
                    holder.agg_params = write_job.agg_fold->params_hash();
                holder.result = result;
                (*parsed_jobs_ptr)[idx] = std::move(holder);
                (*results_ptr)[idx] = std::move(result);

#if DFTRACER_UTILS_TEST_PROBES
                if (auto* probe = g_before_write_probe.load()) probe();
#endif
                // The puts stage between bounded units. The member records
                // go first, then the aggregation, for which the bloom fold
                // still releases its chunks. A failed write drops the file.
                // Each task of the final write is made in the file's pool
                // and keeps it across its waits.
                memory::Pool* file_pool = state_pool.get();
                auto in_file = [file_pool](auto make) {
                    dstd::Optional<memory::detail::Scope> pool_scope;
                    if (file_pool) pool_scope.emplace(*file_pool);
                    return make();
                };
                {
                    auto held = co_await in_file(
                        [&] { return trace::index::claim(*build); });
                    trace::index::build::FoldRelief relief;
                    relief.charge = ticket.charge().get();
                    relief.build = &*build;
                    relief.bloom = write_job.bloom_fold.get();
                    relief.agg = write_job.agg_fold.get();
                    if (relief.charge) relief.charge->relieve_with(&relief);
                    // The first failed write ends the last writes of the file.
                    auto failed = [&](const dstd::Result<void>& put) {
                        if (!put)
                            write_job.error_message =
                                dstd::String(put.error().message());
                        return !put;
                    };
                    bool goes_on = true;
                    if (!tier_only) {
                        const auto members_put = co_await in_file([&] {
                            return trace::index::gzip::
                                persist_gzip_index_artifacts(
                                    *held, write_job.artifacts);
                        });
                        goes_on = !failed(members_put);
                        write_job.members_written = true;
                    }
                    if (goes_on && write_job.agg_fold) {
                        const auto agg_put = co_await in_file([&] {
                            return write_job.agg_fold->write_on_claim(*held);
                        });
                        goes_on = !failed(agg_put);
                    }
                    // The bloom fold cannot spill chunks while it writes them.
                    if (relief.charge) relief.charge->relieve_with(nullptr);
                    if (goes_on && write_job.bloom_fold)
                        co_await in_file([&] {
                            return write_job.bloom_fold->write_on_pool(
                                *build, held.get());
                        });
                    if (goes_on && write_job.catalog_fold) {
                        const auto catalog_put = co_await in_file([&] {
                            return write_job.catalog_fold->write_on_claim(
                                *held, ticket.charge().get());
                        });
                        failed(catalog_put);
                    }
                }
                const bool filled = in_file([&] {
                    return trace::index::build::fill_index_job(
                        *build, write_job, ticket.charge().get());
                });
                if (filled) {
                    write_job.error_message = co_await group.add(
                        std::move(*build), idx, pf.logical_path);
                    write_job.success = write_job.error_message.empty();
                }
                if (!write_job.success) {
                    (*results_ptr)[idx].success = false;
                    (*results_ptr)[idx].error_message = write_job.error_message;
                }
            }
            writer->metrics->write_ns.fetch_add(
                static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        dstd::steady_now() - w0)
                        .count()),
                std::memory_order_relaxed);
            ticket = {};
            if (group.full())
                co_await commit_group(writer, results_ptr, parsed_jobs_ptr,
                                      group);
        }
        co_await commit_group(writer, results_ptr, parsed_jobs_ptr, group);
    }
    co_return;
}

dstd::Vector<std::size_t> cut_blocks(std::size_t files,
                                     dstd::Span<const std::uint64_t> costs,
                                     std::size_t workers) {
    dstd::Vector<std::size_t> starts{0};
    if (files == 0) return starts;
    const std::size_t blocks =
        std::min(files, std::max<std::size_t>(1, workers));
    std::uint64_t total = 0;
    for (std::size_t i = 0; i < files; ++i)
        total += costs.empty() ? 1 : std::max<std::uint64_t>(costs[i], 1);
    std::uint64_t seen = 0;
    for (std::size_t i = 0; i < files; ++i) {
        const std::size_t open_for = i - starts.back();
        const bool share = seen * blocks >= total * starts.size();
        if (open_for > 0 && share) starts.push_back(i);
        seen += costs.empty() ? 1 : std::max<std::uint64_t>(costs[i], 1);
    }
    starts.push_back(files);
    return starts;
}

// A file's state is freed as soon as it is written, so memory grows with the
// workers, not the files.
static coro::CoroTask<void> run_streaming_pipeline(BatchWriteState* state) {
    std::size_t parse_workers = std::max<std::size_t>(1, state->parallelism);
    const auto block_starts = dstd::make_shared<dstd::Vector<std::size_t>>(
        cut_blocks(state->file_count, state->file_costs, parse_workers));
    DFTRACER_UTILS_LOG_INFO(
        "IndexBatch: streaming pipeline begin ({} files, workers={} blocks={})",
        state->file_count, parse_workers, block_starts->size() - 1);

    auto writer_metrics =
        dstd::make_shared<trace::index::build::BatchWriterMetrics>();

    // A lookup per file stalled a build on Lustre for minutes.
    if (auto loaded = trace::index::load_index_schemas(state->index_path);
        !loaded) {
        for (auto& result : *state->results) {
            result.success = false;
            result.error_message = dstd::String(loaded.error().message());
        }
        co_return;
    }
    auto writer_index = trace::index::Index::open(
        trace::index::normalize_index_root(state->index_path));
    if (!writer_index) {
        for (auto& result : *state->results) {
            result.success = false;
            result.error_message = dstd::String(writer_index.error().message());
        }
        co_return;
    }
    const auto refreshed = state->look != Look::First
                               ? writer_index->refresh()
                               : dstd::Expected<void, dstd::Error>{};
    auto taken = refreshed
                     ? writer_index->snapshot()
                     : dstd::Expected<trace::index::Snapshot, dstd::Error>(
                           dstd::Unexpected<dstd::Error>(refreshed.error()));
    if (!taken) {
        for (auto& result : *state->results) {
            result.success = false;
            result.error_message = dstd::String(taken.error().message());
        }
        co_return;
    }
    const trace::index::Snapshot writer_snapshot = std::move(*taken);

    constexpr std::uint64_t NO_BUDGET = memory::NO_SPILL_BUDGET;
    const std::uint64_t budget =
        state->memory_budget == NO_BUDGET
            ? NO_BUDGET
            : memory::resolve_spill_budget(state->memory_budget);
    const auto plan = FileAdmission::plan_sinks(
        budget, parse_workers,
        g_max_sink_bytes.load(std::memory_order_relaxed));
    parse_workers = plan.workers;
    // Every block of the build goes to one pool: a pool per file, and named
    // pools for what outlives a file. The scope ends before the first wait:
    // the tasks made under it keep the pool.
    memory::PoolHandle build_pool = memory::detail::current_pool().child(
        "index build", memory::PoolKind::Results);
    memory::PoolHandle store_pool =
        build_pool ? build_pool->child("index store", memory::PoolKind::Results)
                   : memory::PoolHandle{};
    dstd::Optional<memory::detail::Scope> build_scope;
    if (build_pool) build_scope.emplace(*build_pool);
    auto admission = dstd::make_shared<Admission>(
        budget, parse_workers, plan.sink_bytes,
        std::min(state->file_count, parse_workers), state->file_count);
    admission->spill = budget != NO_BUDGET;
    admission->schema = state->schema;
    admission->force_rebuild = state->force_rebuild;
    admission->look = state->look;
    admission->whole_members = state->whole_members;
    admission->walk_members = state->walk_members;
    admission->build_pool = build_pool.get();
    admission->store_pool = store_pool.get();
    // What outlives a file counts once, in the build. A lease counts the
    // parser it holds, and no build counts the idle ones. The store's pool is
    // not metered: its limits bound the writer's buffers and the stage line
    // bounds the batches.
    if (FileCharge* charge = admission->files.build_charge()) {
        charge->measure(build_pool.get());
        charge->measure(admission->buffers.pool());
        charge->trim_with(
            [](void* buffers) {
                return static_cast<FoldBufferPool*>(buffers)->idle_bytes() +
                       idle_parser_bytes();
            },
            [](void* buffers) {
                static_cast<FoldBufferPool*>(buffers)->trim();
                trim_idle_parsers();
            },
            &admission->buffers);
        // Each thread of the executor and the caller's may hold bytes it
        // has not flushed.
        const coro::Executor* executor = coro::Executor::current();
        charge->set_threads(
            (executor != nullptr ? executor->concurrency() : 0) + 1);
    }
    auto* admission_ptr = admission.get();
    auto next_block = dstd::make_shared<std::atomic<std::size_t>>(0);
    auto files_done = dstd::make_shared<std::atomic<std::size_t>>(0);
    auto parse_ns = dstd::make_shared<std::atomic<std::uint64_t>>(0);
    auto bloom_config_holder =
        dstd::make_shared<trace::index::build::ChunkIndexerConfig>(
            state->bloom_config);

    BlockWriter block_writer;
    block_writer.metrics = writer_metrics.get();
    block_writer.index = &*writer_index;
    block_writer.snapshot = &writer_snapshot;
    auto* writer_ptr = &block_writer;

    const auto* block_starts_ptr = block_starts.get();
    auto* next_block_ptr = next_block.get();
    auto* done_ptr = files_done.get();
    auto* parse_ns_ptr = parse_ns.get();
    auto* results_ptr = state->results.get();
    auto* parsed_jobs_ptr = state->parsed_jobs.get();
    auto* prepared_ptr = state->prepared.get();
    const auto* bloom_config_ptr = bloom_config_holder.get();
    const auto checkpoint_size = state->checkpoint_size;
    const bool build_bloom = state->build_bloom;
    const bool tier_only = state->tier_only;
    const IndexBuildBatchConfig::AggFoldFactory* agg_fold_factory_ptr =
        state->agg_fold_factory ? &state->agg_fold_factory : nullptr;
    const IndexBuildBatchConfig::ProgressFn* progress_ptr =
        state->progress ? &state->progress : nullptr;

    const auto* costs_ptr = &state->file_costs;
    auto pipeline_scope =
        [parse_workers, block_starts_ptr, next_block_ptr, done_ptr,
         parse_ns_ptr, results_ptr, parsed_jobs_ptr, prepared_ptr,
         checkpoint_size, bloom_config_ptr, agg_fold_factory_ptr, build_bloom,
         tier_only, costs_ptr, admission_ptr, writer_ptr,
         progress_ptr](coro::Scope& child) -> coro::CoroTask<void> {
        for (std::size_t w = 0; w < parse_workers; ++w) {
            child.spawn([block_starts_ptr, next_block_ptr, done_ptr,
                         parse_ns_ptr, results_ptr, parsed_jobs_ptr,
                         prepared_ptr, checkpoint_size, bloom_config_ptr,
                         agg_fold_factory_ptr, build_bloom, tier_only,
                         costs_ptr, progress_ptr, admission_ptr,
                         writer_ptr]() -> coro::CoroTask<void> {
                co_await parse_and_write_worker(
                    next_block_ptr, block_starts_ptr, done_ptr, results_ptr,
                    parsed_jobs_ptr, prepared_ptr, checkpoint_size,
                    *bloom_config_ptr, parse_ns_ptr, agg_fold_factory_ptr,
                    build_bloom, tier_only, costs_ptr, progress_ptr,
                    admission_ptr, writer_ptr);
            });
        }
        co_return;
    };
    auto pipeline = coro::with_scope(std::move(pipeline_scope));
    build_scope.reset();
    co_await std::move(pipeline);

    state->metrics.parse_ns = parse_ns->load(std::memory_order_relaxed);

    state->metrics.files_parsed = state->file_count;
    state->metrics.write_ns =
        writer_metrics->write_ns.load(std::memory_order_relaxed);
    state->metrics.schema_ns =
        writer_metrics->schema_ns.load(std::memory_order_relaxed);
    state->metrics.files_written =
        writer_metrics->files_written.load(std::memory_order_relaxed);
    state->metrics.max_files_in_flight = admission->files.max_in_flight();
    state->metrics.files_spilled =
        admission->spilled.load(std::memory_order_relaxed);
    state->metrics.max_spill_runs =
        admission->max_spill_runs.load(std::memory_order_relaxed);
    DFTRACER_UTILS_LOG_INFO(
        "IndexBatch: streaming pipeline complete (parsed={} written={})",
        state->file_count, state->metrics.files_written);
    co_return;
}

template <class To, class From>
static void copy_build_options(To& to, const From& from) {
    to.parallelism = from.parallelism;
    to.checkpoint_size = from.checkpoint_size;
    to.bloom_config = from.bloom_config;
    to.build_bloom = from.build_bloom;
    to.tier_only = from.tier_only;
    to.memory_budget = from.memory_budget;
    to.schema = from.schema;
    to.force_rebuild = from.force_rebuild;
    to.whole_members = from.whole_members;
    to.walk_members = from.walk_members;
}

static dstd::UniquePtr<BatchWriteState> init_batch_write_state(
    IndexBuildBatchConfig& config) {
    auto state = dstd::make_unique<BatchWriteState>();
    state->file_count = config.file_paths.size();
    state->file_costs = config.file_costs;
    copy_build_options(*state, config);
    state->progress = std::move(config.progress);
    state->bloom_dims = dstd::make_shared<dstd::Vector<dstd::String>>(
        config.bloom_dimensions.empty()
            ? dstd::Vector<dstd::String>(DEFAULT_BLOOM_DIMENSIONS.begin(),
                                         DEFAULT_BLOOM_DIMENSIONS.end())
            : std::move(config.bloom_dimensions));
    state->results =
        dstd::make_shared<dstd::Vector<IndexBuildResult>>(state->file_count);
    state->index_path =
        determine_index_path(config.file_paths.front(), config.index_dir);
    dstd::Vector<PreparedFile> prepared;
    prepared.reserve(config.file_paths.size());
    for (std::size_t i = 0; i < config.file_paths.size(); ++i) {
        auto pf = prepare_file(i, config.file_paths[i], state->index_path);
        if (!config.input_fds.empty())
            pf.input_fd = std::move(config.input_fds[i]);
        prepared.push_back(std::move(pf));
    }
    state->prepared =
        dstd::make_shared<dstd::Vector<PreparedFile>>(std::move(prepared));
    state->parsed_jobs =
        dstd::make_shared<dstd::Vector<dstd::Optional<ParsedBloomJob>>>(
            state->file_count);
    if (config.agg_fold_factory) {
        state->agg_fold_factory = std::move(config.agg_fold_factory);
    }
    return state;
}

static void finalize_batch_result(BatchWriteState* state,
                                  IndexBuildBatchResult* out) {
    out->results = std::move(*state->results);
    out->metrics = state->metrics;
    out->metrics.files_enqueued = state->file_count;

    for (std::size_t i = 0; i < state->file_count; ++i) {
        auto& job_opt = (*state->parsed_jobs)[i];
        const auto& built = out->results[i];
        const bool published = built.success && !built.was_skipped;
        if (published && job_opt && job_opt->agg_output) {
            out->agg_outputs.push_back(std::move(*job_opt->agg_output));
        }
    }

    for (const auto& r : out->results) {
        if (r.was_skipped) {
            out->skipped++;
        } else if (r.success) {
            out->indexed++;
            out->total_events += r.events_processed;
        } else {
            out->failed++;
        }
    }
}

// The files of `state` whose publish met a conflict, as a build of their own.
// Null when there are none.
static dstd::UniquePtr<BatchWriteState> conflicted_files(
    BatchWriteState& state, dstd::Vector<std::size_t>& at) {
    at.clear();
    for (std::size_t i = 0; i < state.file_count; ++i) {
        const auto& job = (*state.parsed_jobs)[i];
        if (job && job->has_conflict) at.push_back(i);
    }
    if (at.empty()) return nullptr;
    auto again = dstd::make_unique<BatchWriteState>();
    copy_build_options(*again, state);
    again->file_count = at.size();
    again->index_path = state.index_path;
    again->bloom_dims = state.bloom_dims;
    again->results =
        dstd::make_shared<dstd::Vector<IndexBuildResult>>(at.size());
    again->parsed_jobs =
        dstd::make_shared<dstd::Vector<dstd::Optional<ParsedBloomJob>>>(
            at.size());
    again->prepared = dstd::make_shared<dstd::Vector<PreparedFile>>();
    for (std::size_t k = 0; k < at.size(); ++k)
        again->prepared->push_back(prepare_file(
            k, (*state.prepared)[at[k]].file_path, state.index_path));
    if (state.agg_fold_factory)
        again->agg_fold_factory =
            [factory = &state.agg_fold_factory](
                dftracer::utils::dstd::StringIntern& build_intern) {
                return (*factory)(build_intern);
            };
    return again;
}

static void add_metrics(IndexBuildBatchMetrics& into,
                        const IndexBuildBatchMetrics& from) {
    into.parse_ns += from.parse_ns;
    into.write_ns += from.write_ns;
    into.schema_ns += from.schema_ns;
    into.files_enqueued += from.files_enqueued;
    into.files_parsed += from.files_parsed;
    into.files_written += from.files_written;
    into.max_files_in_flight =
        std::max(into.max_files_in_flight, from.max_files_in_flight);
    into.files_spilled += from.files_spilled;
    into.max_spill_runs = std::max(into.max_spill_runs, from.max_spill_runs);
}

// Whether `live` holds all that the build of `job` was asked for.
static dstd::Result<bool> covers_job(const BatchWriteState& state,
                                     const trace::index::Snapshot& live,
                                     const ParsedBloomJob& job) {
    const auto file = live.file(job.identity.logical_path);
    if (!file) return false;
    // A build of one tier keeps the members it finds.
    if (!state.tier_only && state.checkpoint_size != 0) {
        const auto meta = trace::index::file_metadata(live, *file);
        if (!meta) return meta.error();
        if (!*meta || (*meta)->checkpoint_size != state.checkpoint_size)
            return false;
    }
    ChunkTiers tiers;
    tiers.schema = job.schema;
    if (state.build_bloom) tiers.bloom_config = state.bloom_config;
    tiers.aggregation = job.agg_params;
    return can_append(live, *file, tiers);
}

// A conflict that is left is a success only when the live index holds what the
// build was asked for.
static dstd::Result<void> settle_conflicts(BatchWriteState& state) {
    dstd::Optional<trace::index::Snapshot> live;
    for (std::size_t i = 0; i < state.file_count; ++i) {
        const auto& job = (*state.parsed_jobs)[i];
        if (!job || !job->has_conflict) continue;
        if (!live) {
            auto index = trace::index::Index::open(
                trace::index::normalize_index_root(state.index_path));
            if (!index) return index.error();
            auto fresh = index->refresh();
            if (!fresh) return fresh.error();
            auto taken = index->snapshot();
            if (!taken) return taken.error();
            live = std::move(*taken);
        }
        const auto covered = covers_job(state, *live, *job);
        if (!covered.has_value()) return covered.error();
        if (!*covered) continue;
        auto& result = (*state.results)[i];
        result.success = true;
        result.was_skipped = true;
        result.error_message.clear();
    }
    return {};
}

// Builds the files that another build changed meanwhile again, each time from
// a new snapshot. The last look reads each file whole, so only a longer index
// of the file is a conflict then.
static coro::CoroTask<void> build_conflicted(BatchWriteState* state) {
    constexpr int MAX_LOOKS = 3;
    dstd::Vector<std::size_t> at;
    for (int look = 1; look <= MAX_LOOKS; ++look) {
        auto again = conflicted_files(*state, at);
        if (!again) co_return;
        DFTRACER_UTILS_LOG_INFO(
            "IndexBatch: another build changed {} of the files; building them "
            "again",
            at.size());
        again->look = look == MAX_LOOKS ? Look::Last : Look::Again;
        co_await run_streaming_pipeline(again.get());
        for (std::size_t k = 0; k < at.size(); ++k) {
            (*state->results)[at[k]] = std::move((*again->results)[k]);
            (*state->parsed_jobs)[at[k]] = std::move((*again->parsed_jobs)[k]);
        }
        add_metrics(state->metrics, again->metrics);
    }
    // Each result still holds its conflict, so a failed look changes none.
    if (auto settled = settle_conflicts(*state); !settled)
        DFTRACER_UTILS_LOG_WARN("IndexBatch: cannot read the live index: {}",
                                settled.error().message());
}

static coro::CoroTask<IndexBuildBatchResult> run_single_batch(
    IndexBuildBatchConfig chunk_config) {
    auto state = init_batch_write_state(chunk_config);
    co_await run_streaming_pipeline(state.get());
    co_await build_conflicted(state.get());
    IndexBuildBatchResult partial;
    finalize_batch_result(state.get(), &partial);
    co_return partial;
}

static IndexBuildBatchResult failed_root(dstd::Vector<dstd::Path> files,
                                         dstd::PathView root,
                                         const dstd::Error& error) {
    IndexBuildBatchResult out;
    out.failed = files.size();
    out.results.resize(files.size());
    for (std::size_t i = 0; i < files.size(); ++i) {
        auto& result = out.results[i];
        result.file_path = std::move(files[i]);
        result.index_path = dstd::Path(root);
        result.error_message = dstd::String(error.message());
        result.index_error = error;
    }
    return out;
}

static coro::CoroTask<IndexBuildBatchResult> run_batch_write_pipeline(
    dstd::SharedPtr<IndexBuildBatchConfig> config_ptr, dstd::PathView root,
    const schemas::dft::agg::AggregationConfig* aggregation) {
    IndexBuildBatchConfig config = std::move(*config_ptr);
    config_ptr.reset();
    dstd::Optional<AggRun> run;
    if (aggregation) {
        auto started = start_aggregation(root, *aggregation);
        if (!started)
            co_return failed_root(std::move(config.file_paths), root,
                                  started.error());
        run.emplace(std::move(*started));
        config.agg_fold_factory = std::move(run->factory);
    }
    auto result = co_await run_single_batch(std::move(config));
    if (run) {
        auto finished = finish_aggregation(*run, result);
        if (!finished) {
            dstd::Vector<dstd::Path> files;
            files.reserve(result.results.size());
            for (auto& built : result.results)
                files.push_back(std::move(built.file_path));
            co_return failed_root(std::move(files), root, finished.error());
        }
        result.agg_outputs.clear();
    }
    co_return result;
}

coro::CoroTask<IndexBuildBatchResult> BatchBuilder::process(
    dstd::SharedPtr<IndexBuildBatchConfig> config_ptr,
    const schemas::dft::agg::AggregationConfig* aggregation) {
    DFTRACER_UTILS_TRACE_SCOPE("build index batch");
    if (!config_ptr || config_ptr->file_paths.empty()) {
        co_return IndexBuildBatchResult{};
    }
    // The pipeline writes one index; files whose indexes live in different
    // roots build one root at a time, each into its own.
    const IndexBuildBatchConfig& config = *config_ptr;
    const auto groups = trace::internal::group_by_index_root(config.file_paths,
                                                             config.index_dir);
    if (groups.size() == 1)
        co_return co_await run_batch_write_pipeline(
            std::move(config_ptr), groups.begin()->first, aggregation);

    IndexBuildBatchResult out;
    out.results.resize(config.file_paths.size());
    for (const auto& [root, at] : groups) {
        auto part = dstd::make_shared<IndexBuildBatchConfig>();
        part->index_dir = config.index_dir;
        copy_build_options(*part, config);
        part->bloom_dimensions = config.bloom_dimensions;
        if (config.agg_fold_factory)
            part->agg_fold_factory =
                [factory = &config.agg_fold_factory](
                    dftracer::utils::dstd::StringIntern& build_intern) {
                    return (*factory)(build_intern);
                };
        if (config.progress)
            part->progress = [progress = &config.progress](std::size_t done,
                                                           std::size_t total) {
                (*progress)(done, total);
            };
        for (auto i : at) {
            part->file_paths.push_back(config.file_paths[i]);
            if (!config.input_fds.empty())
                part->input_fds.push_back(std::move(config_ptr->input_fds[i]));
            if (!config.file_costs.empty())
                part->file_costs.push_back(config.file_costs[i]);
        }
        auto got = co_await run_batch_write_pipeline(std::move(part), root,
                                                     aggregation);
        for (std::size_t k = 0; k < at.size() && k < got.results.size(); ++k)
            out.results[at[k]] = std::move(got.results[k]);
        out.indexed += got.indexed;
        out.skipped += got.skipped;
        out.failed += got.failed;
        out.total_events += got.total_events;
        add_metrics(out.metrics, got.metrics);
        for (auto& a : got.agg_outputs) out.agg_outputs.push_back(std::move(a));
    }
    co_return out;
}

}  // namespace dftracer::utils::trace::index::build
