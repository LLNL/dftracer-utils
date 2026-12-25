// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_BLOOM_FOLD_H
#define DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_BLOOM_FOLD_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/extensions/json_feeder.h>
#include <dftracer/utils/trace/index/extensions/zone_bounds.h>
#include <dftracer/utils/trace/index/schemas/dft/bloom_core.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/fold.h>

#include <atomic>
#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::index {
class Snapshot;
class FileRef;
class FileBuild;
class Claim;
}  // namespace dftracer::utils::trace::index

namespace dftracer::utils::trace::index::extensions {

#if DFTRACER_UTILS_TEST_PROBES
/// Called with the file path after write_run staged a run. For tests.
inline std::atomic<void (*)(dstd::StringView)> g_bloom_run_staged_probe{
    nullptr};
/// Called with the file path after finalize found the members it read still
/// current, before it writes. For tests.
inline std::atomic<void (*)(dstd::StringView)> g_bloom_checked_probe{nullptr};
/// Runs on the worker before each chunk encode of a tier write. For tests.
inline std::atomic<void (*)()> g_encode_probe{nullptr};
/// Runs when the task that commits a tier write's chunks ends, before the
/// encoders it started are joined. For tests.
inline std::atomic<void (*)()> g_window_end_probe{nullptr};
/// Fails each tier write before it puts anything. For tests.
inline std::atomic<bool> g_fail_tier_write{false};
/// The most bytes a tier write's encode window opened, and its limit then.
/// For tests.
inline std::atomic<std::uint64_t> g_window_peak{0};
inline std::atomic<std::uint64_t> g_window_limit{0};
/// The most jobs a tier write's encode window held at once. For tests.
inline std::atomic<std::uint64_t> g_window_jobs_peak{0};
/// Reads each metered file as past its mark. For tests.
inline std::atomic<bool> g_force_pressed{false};
/// Runs that ended before a chunk that found no room. For tests.
inline std::atomic<std::uint64_t> g_bloom_runs_ended{0};
/// The most spill runs one file's tier wrote, over the process. For tests.
inline std::atomic<std::uint64_t> g_spill_runs_peak{0};
#endif

/// Builds the per-checkpoint pruner index (bloom filters, chunk statistics,
/// dimension stats, columns) from the events a scan already delivers and writes
/// it to each file's index, as a byproduct of the pass the query runs anyway.
///
/// Chunks are held in a sparse map keyed by checkpoint, so fuse's round-robin
/// unit distribution (each worker sees a non-contiguous set) never balloons a
/// dense array; a whole-file read fills every checkpoint before finalize.
class BloomFold : public trace::views::detail::Fold {
   public:
    /// Indexes config.extra_dimensions besides the fixed dimensions: each is
    /// an args key or a dotted path below args.
    explicit BloomFold(
        dftracer::utils::dstd::StringIntern& intern,
        trace::index::schemas::dft::BloomCore::ChunkIndexerConfig config = {});
    BloomFold(const BloomFold&) = delete;
    BloomFold& operator=(const BloomFold&) = delete;

    /// A filtered or windowed read would build a pruner index that later reads
    /// cannot tell from a complete one.
    /// Every record, metadata included, so the chunk metadata is whole.
    static bool fits(const trace::views::detail::ScanShape& shape) {
        return !shape.filtered && !shape.windowed && shape.include_metadata;
    }
    bool accepts(const trace::views::detail::ScanShape& shape) const override {
        return fits(shape);
    }
    bool needs_args() const override { return true; }
    /// The nested extra dimensions, under their args.-prefixed path.
    dstd::Vector<dstd::String> extra_captures() const override;
    /// Enumerate every scalar leaf (nested included) so the harvested column
    /// set is schemaless: a nested-object arg surfaces as dotted leaf columns.
    bool wants_schema() const override { return true; }
    bool reads_never_indexed() const override { return false; }
    /// The schema the scan reads the records with, which @ref finalize checks
    /// against the index. @p is_own says whether it is the schema of the
    /// files themselves, so an index with no evidence yet may take it; asked by
    /// @ref finalize, only for such an index. Borrows @p schema.
    void read_with(const RecordSchema& schema, dstd::Function<bool()> is_own) {
        schema_ = &schema;
        is_own_schema_ = std::move(is_own);
    }

    dstd::UniquePtr<trace::views::detail::Fold> slice() const override {
        return dstd::make_unique<BloomFold>(*intern_, config_);
    }

    dstd::Result<void> step(
        const trace::views::detail::FoldBatch& batch) override;

    /// step() in two parts, so batches of different checkpoints can be
    /// observed at once. open() runs on one thread in checkpoint order and may
    /// spill the chunks SPILL_LAG or more checkpoints before the batch's,
    /// which must be observed by then. The observe() calls of one checkpoint
    /// run in order, each after its open().
    static constexpr std::uint64_t SPILL_LAG = 16;
    class Lane;
    /// open() spills the chunks `lag` or more checkpoints before the batch's.
    Lane open(const trace::views::detail::FoldBatch& batch, std::uint64_t lag);
    /// SPILL_LAG, or 0 while the file is past its mark, so the chunks
    /// before the batch's go to disk at once. Reads the meter once per
    /// checkpoint `cp`, since a batch inside a chunk moves no spill on.
    std::uint64_t spill_lag(std::uint64_t cp) {
        if (cp != lag_cp_) {
            lag_cp_ = cp;
            lag_ = pressed() ? 0 : SPILL_LAG;
        }
        return lag_;
    }
    void observe(const Lane& lane,
                 const trace::views::detail::FoldBatch& batch);
    bool spills() const { return spill_share_ != 0; }
    /// Whether a run waits for write_run, which puts it into the build and
    /// stages it.
    bool spill_pending() const { return spill_pending_; }
    void seal_unit(const trace::views::detail::ScanUnit& /*unit*/) override {}
    void drop_unit(const trace::views::detail::ScanUnit& unit) override;
    dstd::Result<void> merge(trace::views::detail::Fold& slice) override;
    coro::CoroTask<dstd::Result<bool>> finalize(
        const trace::views::detail::CoverageSet& covered) override;

    /// Writes the single harvested file's tier into `build`, which gets each
    /// tier extension finished. Assumes one file; no coverage gate. Consumes
    /// the chunks. After write_on_pool it writes nothing and returns that
    /// write's result.
    dstd::Result<void> write(trace::index::FileBuild& build);
    /// write() with each chunk's records encoded on the pool; the calling
    /// task puts them into `build` in checkpoint order. A stop ends it with
    /// the tier unwritten, after every encoder it started is done. With
    /// `held`, the claim on `build`, it stages the build after each chunk
    /// whose puts pass their charge.
    coro::CoroTask<void> write_on_pool(trace::index::FileBuild& build,
                                       trace::index::Claim* held = nullptr);

    /// Total data events harvested across this fold's files. Call before
    /// write, which consumes the chunks.
    std::uint64_t total_events() const {
        std::uint64_t total = 0;
        for (const auto& [file, fs] : files_) {
            total += fs.spill.events;
            for (const auto& [cp, chunk] : fs.chunks)
                total += chunk.statistics.total_events;
        }
        return total;
    }

    /// Past `share` bytes the finished chunks of a file are written as a run
    /// into `build`: write_run puts the run there and stages it, so its memory
    /// goes before the file ends and one commit publishes the whole tier. The
    /// final write() must be given the same `build`.
    void enable_spill(std::uint64_t share, trace::index::FileBuild& build);
    /// Reads `charge`, the file's meter, at the fold's pressure checks, and
    /// opens the room of each encode on it. Past the mark a spilling fold
    /// writes its finished chunks at once.
    void charge_to(dstd::SharedPtr<trace::index::FileCharge> charge) {
        charge_ = std::move(charge);
    }
    /// What the first encode of the run write_run() writes makes, the least
    /// room it needs.
    std::uint64_t next_run_bytes() const;
    /// Writes the run spill() queued into the build and stages it, waiting for
    /// the task that writes the build now. The run ends before a chunk that
    /// finds no room, and the rest stays pending. False when that is the first
    /// one: nothing is written and the claim is free again, so the caller
    /// releases what the file can for next_run_bytes() and calls this again.
    /// With @p needs_one a first chunk that finds no room fails the fold, so
    /// only a caller with nothing left to release sets it.
    coro::CoroTask<bool> write_run(bool needs_one = true);
    /// A step of the file's relief: queues every chunk below the newest one
    /// opened and writes the queue as a run, also under run_limit, once it
    /// passes a floor that doubles as runs pass or `want` more bytes do not
    /// fit. It writes what finds room and is no error. Call when no observe()
    /// runs. After the last event `held` is the caller's claim on the build,
    /// and the newest chunk goes too.
    coro::CoroTask<void> spill_now(std::uint64_t want,
                                   trace::index::Claim* held = nullptr);
    /// Copies the values the auto fields name by id into text, so the table
    /// that holds them can go. Call when no observe() runs.
    void keep_value_texts();
    /// Caps the auto keys. Unset, the size is read from the path at write.
    void set_file_bytes(std::uint64_t bytes) { file_bytes_ = bytes; }
    /// This fold adds chunks from `next_chunk` on to `file` in `snapshot`,
    /// which both stay alive until write(). File-wide records continue from
    /// the stored ones, and the auto dimensions stay as the file has them,
    /// because old chunks hold no records for a new one.
    void continue_file(const trace::index::Snapshot* snapshot,
                       const trace::index::FileRef* file,
                       std::uint64_t next_chunk);
    /// Bytes the open run holds before it is committed. It never falls under
    /// MIN_SPILL_RUN_BYTES and doubles every SPILL_RUNS_PER_DOUBLING runs, so a
    /// tiny budget writes few large runs.
    static std::uint64_t run_limit(std::uint64_t share,
                                   std::size_t runs) noexcept;
    /// Runs staged so far; 0 means the file is still wholly in memory.
    std::size_t spill_runs() const;
    /// What chunk `cp` of the file holds, as a run counts it. For tests.
    std::uint64_t chunk_resident_bytes(std::uint64_t cp) const;

    /// Empty if the file is unseen.
    trace::index::schemas::dft::BloomCore::Catalog file_catalog(
        dstd::StringView file);
    /// One per distinct (leaf, tag) pair a flush met, not one per event.
    std::uint64_t catalog_observations() const { return catalog_observations_; }

    /// Harvested per-checkpoint chunks for a file (nullptr if unseen), for
    /// tests. Moved-from once finalize or write has run.
    const dstd::Map<std::uint64_t,
                    trace::index::schemas::dft::BloomCore::ChunkState>*
    file_chunks(dstd::StringView file) const {
        auto it = files_.find(file);
        return it == files_.end() ? nullptr : &it->second.chunks;
    }

   private:
    using ChunkState = trace::index::schemas::dft::BloomCore::ChunkState;
    using Catalog = trace::index::schemas::dft::BloomCore::Catalog;

    using AutoField = JsonFeeder::AutoField;
    using AutoChunk = JsonFeeder::AutoChunk;

   public:
    class Lane {
        friend class BloomFold;
        ChunkState* chunk_ = nullptr;
        AutoChunk* auto_chunk_ = nullptr;
    };

   private:
    // A kept auto key; an absence-only one keeps only its absence entries.
    struct AutoKey {
        dstd::String name;
        std::uint32_t id = 0;
        bool absence_only = false;
    };
    using AutoKeys = dstd::Vector<AutoKey>;

    // One auto key's evidence over the file's finished chunks where it has a
    // value: what it costs and whether it can rule a chunk out.
    struct PathEvidence {
        // The bounds of the first chunk summarized.
        ZoneBounds bounds;
        std::uint64_t present_chunks = 0;
        std::uint64_t zone_chunks = 0;
        // String chunks of at most auto_max_distinct values, which a chunk
        // bloom can hold.
        std::uint64_t bloom_chunks = 0;
        // Zone bounds, and chunk bloom bits when the tier builds blooms.
        std::uint64_t payload_bytes = 0;
        // Values over the chunks with a bloom.
        std::uint64_t distinct = 0;
        // Every chunk has the same bounds, so no range or equality test
        // keeps one of them and skips another.
        bool same_bounds = true;
    };

    const trace::index::Snapshot* continue_snapshot_ = nullptr;
    const trace::index::FileRef* continue_file_ = nullptr;
    std::uint64_t continue_next_ = 0;

    struct SpillState {
        dstd::Optional<std::uint64_t> max_seen;
        /// Chunks below this are finished.
        std::uint64_t final_upto = 0;
        /// Chunks below this are in runs.
        std::uint64_t next = 0;
        /// The newest chunk open() saw.
        dstd::Optional<std::uint64_t> newest;
        /// Estimated bytes of finished chunks still in memory.
        std::uint64_t resident = 0;
        std::uint64_t events = 0;
        dstd::Optional<trace::index::schemas::dft::BloomCore::FileAccumulator>
            acc;
        /// The checkpoints [checkpoint, end): one chunk, or a gap of empty
        /// ones.
        struct SpilledChunk {
            std::uint64_t checkpoint = 0;
            std::uint64_t end = 0;
            std::uint64_t events = 0;
            dstd::Vector<std::uint32_t> keys;
        };
        /// Each spilled chunk's data events and own auto keys.
        dstd::Vector<SpilledChunk> keys;
        /// A chunk finished since the last run, with the dimensions it was
        /// assembled for, or a gap, which has no chunk: the encode of each of
        /// its checkpoints makes an empty one.
        struct PendingChunk {
            std::uint64_t checkpoint = 0;
            std::uint64_t end = 0;
            /// What the chunk held when it was queued, as resident_bytes.
            std::uint64_t bytes = 0;
            dstd::Vector<dstd::String> dims;
            dstd::Optional<trace::index::schemas::dft::BloomCore::ChunkState>
                chunk;
        };
        dstd::Vector<PendingChunk> pending;
        dstd::HashSet<std::uint32_t> key_union;
        std::size_t runs = 0;
        std::uint64_t run_bytes = 0;
    };

    using SchemaLeaf = dstd::Pair<std::uint32_t, std::uint8_t>;
    struct Shape {
        dstd::Vector<SchemaLeaf> leaves;
        std::uint64_t events = 0;
    };

    struct FileState {
        dstd::Path index_path;
        /// The members the scan units read, which finalize stamps.
        ScanMembers members;
        dstd::Vector<Shape> shapes;
        dstd::HashMap<std::uint64_t, std::uint32_t> shape_ids;
        std::uint32_t last_shape = 0;
        SpillState spill;
        dstd::Map<std::uint64_t, ChunkState> chunks;
        dstd::Map<std::uint64_t, AutoChunk> auto_chunks;
        /// The catalog: data-record leaves by interned exact path.
        dstd::HashMap<std::uint32_t, trace::index::store::PathStat> paths;
        /// Auto keys of the chunks summarized so far.
        dstd::HashMap<std::uint32_t, PathEvidence> evidence;
        /// The extra dimensions an append seeded from the stored file.
        dstd::Vector<dstd::String> seeded_dims;
    };

    dftracer::utils::dstd::StringIntern* intern_;
    trace::index::schemas::dft::BloomCore::ChunkIndexerConfig config_;
    JsonFeeder feeder_;
    dstd::Optional<std::uint64_t> file_bytes_;
    const RecordSchema* schema_ = nullptr;
    dstd::Function<bool()> is_own_schema_;

    // One chunk on its way into the build: taken from the file, encoded into
    // `records` on any thread, then put and folded in checkpoint order.
    struct ChunkJob {
        std::uint64_t checkpoint = 0;
        ChunkState chunk;
        // The auto fields to assemble the chunk with, when `keys` is set.
        AutoChunk fields;
        const AutoKeys* keys = nullptr;
        const dstd::Vector<dstd::String>* shared_dims = nullptr;
        dstd::Vector<dstd::String> own_dims;
        trace::index::PutLog records;
        // The room of what the encode makes past the chunk, and its bytes.
        trace::index::FileCharge::Allowance room;
        std::uint64_t bytes = 0;

        const dstd::Vector<dstd::String>& dims() const {
            return shared_dims != nullptr ? *shared_dims : own_dims;
        }
    };
    // What a file's tier write still has to put.
    struct TierPlan {
        AutoKeys keys;
        dstd::Vector<dstd::String> dims;
        std::size_t pending = 0;
        // Jobs next_job() gave.
        std::uint64_t taken = 0;
        std::uint64_t next = 0;
        std::uint64_t end = 0;
        bool erased = false;
        // The file's last write, which puts the queued chunks with only the
        // auto keys it keeps: they share the batch of the erase, which hides
        // only what was put before it.
        bool last = false;
        // A run of the parse ends before a chunk that finds no room, and after
        // its first one, or before it when `needs_one` is off.
        bool is_run = false;
        bool needs_one = false;
    };

    /// Writes the tier of `file` into `build`, one chunk at a time. Consumes
    /// `fs`.
    dstd::Result<void> write_file(trace::index::FileBuild& build,
                                  dstd::CStringView file, FileState& fs);
    /// write_file with the chunks encoded on the pool.
    coro::CoroTask<dstd::Result<void>> write_file_on_pool(
        trace::index::FileBuild& build, dstd::CStringView file, FileState& fs,
        trace::index::Claim* held);
    /// Encodes the chunks of `plan` on the pool and puts and folds each into
    /// `build` in checkpoint order. Opens the room of at most window_bytes of
    /// jobs, and of at least one, unless `plan` is a run that may end. With
    /// `held`, stages the build after each chunk once it is due; a failed stage
    /// ends the write.
    coro::CoroTask<dstd::Result<void>> write_jobs(
        trace::index::FileBuild& build, FileState& fs, TierPlan& plan,
        trace::index::Claim* held);
    std::uint64_t window_bytes() const;
    // What the next job of a plan makes: the chunk, when the job makes one,
    // and what its encode makes past the chunk.
    struct NextState {
        std::uint64_t made = 0;
        std::uint64_t output = 0;
    };
    /// Empty when no job is left.
    dstd::Optional<NextState> next_state(const FileState& fs,
                                         const TierPlan& plan,
                                         std::uint64_t empty_bytes) const;
    /// What an empty chunk of the tier holds.
    std::uint64_t empty_chunk_bytes() const;
    /// What the encode of a chunk makes past the chunk: its records' log
    /// slack, its hashes and a copy of its blooms. Either may be null.
    std::uint64_t encode_bytes(const ChunkState* chunk,
                               const AutoChunk* fields) const;
    /// Starts an appended file: seeds its records from the stored file and
    /// puts its first run past the stored chunks.
    void begin_file(FileState& fs);
    /// write_file in steps: the plan, the next chunk to encode (the queued
    /// ones first), its put and fold, and the file records.
    dstd::Result<TierPlan> begin_write(dstd::CStringView file, FileState& fs);
    bool next_job(FileState& fs, TierPlan& plan, ChunkJob& job);
    /// Drops from a queued chunk the auto keys `plan` does not keep.
    void drop_unkept(ChunkJob& job, const TierPlan& plan) const;
    void commit_job(trace::index::FileBuild& build, FileState& fs,
                    TierPlan& plan, ChunkJob& job);
    /// Encodes, puts and folds the remaining chunks one at a time.
    void write_chunks(trace::index::FileBuild& build, FileState& fs,
                      TierPlan& plan);
    void erase_unkept(trace::index::FileBuild& build, FileState& fs,
                      TierPlan& plan);
    /// erase_unkept that stages the build `held` claims once it is due.
    coro::CoroTask<dstd::Result<void>> erase_unkept(
        trace::index::FileBuild& build, FileState& fs, TierPlan& plan,
        trace::index::Claim* held);
    dstd::Result<void> end_write(trace::index::FileBuild& build, FileState& fs,
                                 TierPlan& plan);
    /// end_write that stages the build `held` claims once it is due, between
    /// bounded parts: each erase and absence record, and the file records in
    /// steps of one bloom or FINAL_WRITE_STEP_BYTES of keys, which open their
    /// room first. A failed stage ends the write.
    coro::CoroTask<dstd::Result<void>> end_write(trace::index::FileBuild& build,
                                                 FileState& fs, TierPlan& plan,
                                                 trace::index::Claim* held);
    /// The absence records a spilled chunk owes for the auto keys `plan`
    /// keeps that the chunk did not have.
    void write_absences(trace::index::FileBuild& build,
                        const SpillState::SpilledChunk& spilled,
                        const TierPlan& plan) const;
    /// Joins what the stored file knows of this build's paths into `fs`, once,
    /// when the build appends.
    dstd::Result<void> join_stored_catalog(FileState& fs) const;
    // False for an append to a file with no current catalog: the new members
    // alone would miss the paths only the old ones hold, so the stored one is
    // dropped instead.
    bool writes_catalog() const;
    void encode_job(ChunkJob& job) const;
    static coro::CoroTask<void> encode_task(const BloomFold* fold,
                                            ChunkJob* job);
    // Nested extra dimensions come from a capture under "args."; records whose
    // every leaf is already a key need none.
    bool captures_nested() const { return !config_.auto_prefix.empty(); }
    /// Whether the tier writes a bloom for the auto key of intern id `k`.
    bool key_blooms(std::uint32_t k) const {
        return config_.builds(intern_->resolve(k),
                              trace::index::store::IndexExtension::Bloom);
    }
    /// One copy of the blooms `chunk` writes.
    std::uint64_t written_bloom_bytes(const ChunkState& chunk) const;
    /// Whether the tier writes zone records for the auto key of intern id
    /// `k`.
    bool key_zones(std::uint32_t k) const {
        return config_.builds(intern_->resolve(k),
                              trace::index::store::IndexExtension::Zonemap);
    }
    /// `bloom` and `zoned`: the tier writes a bloom and zone records for the
    /// key.
    void summarize(PathEvidence& ev, const AutoField& f, bool bloom,
                   bool zoned) const;
    /// The auto keys with the most non-null records, ties by name, while
    /// their estimated evidence over the `data_chunks` chunks holding data
    /// records fits the cap of `file` and their count fits path_budget; keys
    /// whose evidence cannot rule out a chunk keep only absence entries, or
    /// nothing. The estimate counts only the summaries each path builds, so a
    /// build without blooms can keep keys that bloom bytes crowd out of a
    /// build with them; the paths both keep get the same records.
    AutoKeys select_auto_keys(
        dstd::CStringView file, const FileState& fs, std::uint64_t data_chunks,
        const dstd::Map<dstd::String, std::uint32_t>& keys) const;
    Catalog catalog(const FileState& fs) const;
    void observe_shape(FileState& fs, dstd::Span<const SchemaLeaf> leaves);
    void flush_shapes(FileState& fs);
    ChunkState assemble_chunk(FileState& fs, std::uint64_t cp,
                              dstd::Span<const dstd::String> dims,
                              const AutoKeys& keys);
    /// assemble_chunk in two steps: take chunk `cp` and its auto fields out
    /// of `fs`, then assemble them on any thread.
    ChunkJob take_chunk(FileState& fs, std::uint64_t cp) const;
    void assemble(ChunkState& out, AutoChunk* fields,
                  dstd::Span<const dstd::String> dims,
                  const AutoKeys& keys) const;
    AutoKeys auto_keys(dstd::CStringView file, FileState& fs);
    dstd::Vector<dstd::String> dims_of(const AutoKeys& keys) const;
    std::uint64_t resident_bytes(const FileState& fs, std::uint64_t cp) const;
    /// Counts the chunks below `upto` as finished.
    void finish_upto(FileState& fs, std::uint64_t upto) const;
    /// What a chunk and its auto fields hold, and what their records take in
    /// a run buffer. Either may be null.
    std::uint64_t chunk_bytes(const ChunkState* chunk,
                              const AutoChunk* fields) const;
    /// Whether the file is past its mark: an observe() saw it, or the meter
    /// reads it now.
    bool pressed() const {
#if DFTRACER_UTILS_TEST_PROBES
        if (charge_ && g_force_pressed.load(std::memory_order_relaxed))
            return true;
#endif
        return charge_ &&
               (due_.load(std::memory_order_relaxed) || charge_->due());
    }
    /// Writes the queued chunks as a run on `held`, or on a claim of its own
    /// when that is null. False when its first chunk found no room, which is an
    /// error only with `needs_one`.
    coro::CoroTask<bool> put_run(trace::index::Claim* held, bool needs_one);
    void chunk_started(FileState& fs, std::uint64_t cp);
    void spill(FileState& fs, std::uint64_t upto);

    dstd::StringViewMap<FileState> files_;
    dstd::String last_file_;
    FileState* last_state_ = nullptr;
    std::uint64_t catalog_observations_ = 0;
    std::uint64_t spill_share_ = 0;
    std::uint64_t lag_ = SPILL_LAG;
    std::uint64_t lag_cp_ = ~std::uint64_t{0};
    trace::index::FileBuild* build_ = nullptr;
    bool spill_pending_ = false;
    dstd::SharedPtr<trace::index::FileCharge> charge_;
    // Set by an observe() that found the file past its mark, cleared by the
    // spill it asks for.
    std::atomic<bool> due_{false};
    // The error the seed of an appended file met.
    dstd::Optional<dstd::Error> seed_error_;
    // The first error a run met, which the tier write returns.
    dstd::Optional<dstd::Error> run_error_;
    // Set once write_on_pool has written the tier, with the error it met.
    bool written_ = false;
    dstd::Optional<dstd::Error> write_error_;
};

}  // namespace dftracer::utils::trace::index::extensions

#endif  // DFTRACER_UTILS_TRACE_INDEX_EXTENSIONS_BLOOM_FOLD_H
