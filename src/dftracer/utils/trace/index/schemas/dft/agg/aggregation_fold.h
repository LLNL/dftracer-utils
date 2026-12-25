// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_AGG_AGGREGATION_FOLD_H
#define DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_AGG_AGGREGATION_FOLD_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/export.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial_update.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_core.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/chunk_columns.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <variant>

namespace dftracer::utils::trace::index {
class FileBuild;
class Claim;
class FileRef;
class Snapshot;
}  // namespace dftracer::utils::trace::index

namespace dftracer::utils::trace::index::schemas::dft::agg {

/// The closed rows a fold that writes through holds before its first run. For
/// tests.
inline std::atomic<std::uint64_t> g_agg_run_bytes{
    common::constants::file_admission::MIN_SPILL_RUN_BYTES};
#if DFTRACER_UTILS_TEST_PROBES
/// Runs staged so far by folds that write through. For tests.
inline std::atomic<std::uint64_t> g_agg_runs_staged{0};
/// When not 0, the process ends with exit code 0 as soon as that many runs are
/// staged, so no later write commits. For tests that kill a build.
inline std::atomic<std::uint64_t> g_agg_exit_after_runs{0};
/// When not 0, the open slots past which a fold writes them as a run. For
/// tests.
inline std::atomic<std::uint64_t> g_agg_slot_limit{0};
/// When n is not 0, the nth read of a run from its spill file and each one
/// after it fail. For tests.
inline std::atomic<std::uint64_t> g_agg_fail_run_read{0};
/// Reads of a run from its spill file. For tests.
inline std::atomic<std::uint64_t> g_agg_run_reads{0};
/// When n is not 0, the nth read of a run flips one bit of the last byte it
/// read. For tests.
inline std::atomic<std::uint64_t> g_agg_flip_run_read{0};
/// Runs of open slots written, and keys merged from more than one run. For
/// tests.
inline std::atomic<std::uint64_t> g_agg_slot_runs{0};
/// Units that found no room in a step, which waited for it. For tests.
inline std::atomic<std::uint64_t> g_agg_stops{0};
/// When n is not 0, every nth unit of a step finds no room. For tests.
inline std::atomic<std::uint64_t> g_agg_stop_every{0};
inline std::atomic<std::uint64_t> g_agg_step_units{0};
inline std::atomic<std::uint64_t> g_agg_merged_keys{0};
#endif

/// The aggregation core's Accessor over an owned FoldEvent. hhash and fhash
/// come from the POD's dedicated fields, not from `args`.
class PodAccessor {
   public:
    PodAccessor(const trace::views::detail::FoldEvent& ev,
                const dftracer::utils::dstd::StringIntern& intern,
                const MetricArgIds& metric_ids)
        : ev_(ev), intern_(intern), metric_ids_(metric_ids) {}

    bool has_phase() const { return ev_.phase != trace::RecordPhase::Unknown; }
    bool is_metadata() const {
        return ev_.phase == trace::RecordPhase::Metadata;
    }
    bool is_counter() const { return ev_.phase == trace::RecordPhase::Counter; }
    bool is_aggregated() const {
        return ev_.phase == trace::RecordPhase::Aggregated;
    }
    bool is_profile() const { return is_counter() && cat() != "sys"; }
    bool is_system() const { return is_counter() && cat() == "sys"; }
    dstd::StringView name() const { return resolve(ev_.name_id); }
    dstd::StringView cat() const { return resolve(ev_.cat_id); }
    std::uint64_t pid() const { return ev_.pid; }
    std::uint64_t tid() const { return ev_.tid; }
    std::uint64_t ts() const { return ev_.ts; }
    std::uint64_t dur() const { return ev_.dur; }
    bool has_dur() const { return ev_.has_dur; }

    dstd::StringView arg_string(dstd::StringView k) const {
        if (k == "hhash") return resolve(ev_.hhash_id);
        if (k == "fhash") return resolve(ev_.fhash_id);
        const auto* v = find(k);
        if (v)
            if (const auto* id = std::get_if<std::uint32_t>(v))
                return resolve(*id);
        return {};
    }

    /// Appends the value of arg `k` as a group key shows it: a text as it is
    /// and a number as its text. Nothing when the event has no such arg.
    void append_arg(dstd::StringView k, dstd::String& out) const {
        if (k == "hhash" || k == "fhash") {
            out.append(arg_string(k));
            return;
        }
        const auto* v = find(k);
        if (v == nullptr) return;
        if (const auto* id = std::get_if<std::uint32_t>(v)) {
            out.append(resolve(*id));
        } else if (const auto* d = std::get_if<double>(v)) {
            out.append(dstd::double_text(*d));
        } else if (const auto* i = std::get_if<std::int64_t>(v)) {
            out.append(dstd::to_string(*i));
        } else {
            out.append(dstd::to_string(std::get<std::uint64_t>(*v)));
        }
    }

    void metric_args(MetricArgs& m) const {
        for (const auto& [kid, val] : ev_.args) {
            for (std::size_t i = 0; i < METRIC_ARG_COUNT; ++i) {
                if (metric_ids_.ids[i] != kid) continue;
                add_number(m, static_cast<MetricArg>(i), val);
                break;
            }
        }
    }

   private:
    static constexpr std::uint32_t NO_ID =
        dftracer::utils::dstd::StringIntern::NO_ID;

    using ArgValue = trace::views::detail::FoldEvent::ArgValue;

    /// A text is no number, so it is not added.
    static void add_number(MetricArgs& m, MetricArg a, const ArgValue& v) {
        if (const auto* i = std::get_if<std::int64_t>(&v))
            m.add(a, *i);
        else if (const auto* u = std::get_if<std::uint64_t>(&v))
            m.add(a, *u);
        else if (const auto* d = std::get_if<double>(&v)) {
            if (*d < 0)
                m.add(a, static_cast<std::int64_t>(std::max(*d, -0x1p63)));
            else
                m.add(a, clamp_uint(*d));
        }
    }
    const ArgValue* find(dstd::StringView key) const {
        if (ev_.args.empty()) return nullptr;
        const std::uint32_t id = intern_.find(key);
        if (id == NO_ID) return nullptr;
        for (const auto& [kid, v] : ev_.args)
            if (kid == id) return &v;
        return nullptr;
    }
    dstd::StringView resolve(std::uint32_t id) const {
        return id == NO_ID ? dstd::StringView{} : intern_.resolve(id);
    }
    // Reproduce ArgsValueProxy::get<uint64_t> applied to a double.
    static std::uint64_t clamp_uint(double d) {
        if (d >= 0 &&
            d <= static_cast<double>(std::numeric_limits<std::uint64_t>::max()))
            return static_cast<std::uint64_t>(d);
        return 0;
    }

    const trace::views::detail::FoldEvent& ev_;
    const dftracer::utils::dstd::StringIntern& intern_;
    const MetricArgIds& metric_ids_;
};

/// Builds the chunk partials, column blocks and dictionary entries of a file as
/// a fold on the fused scan. `build_intern` resolves the ids of the events.
/// `texts` gives the ids that the partial keys embed. An id means something
/// only inside its file, so each file takes a table of its own. The time-bound
/// outputs are returned out-of-band.
class AggregationFold : public trace::views::detail::UnitlessFold {
   public:
    AggregationFold(dftracer::utils::dstd::StringIntern& build_intern,
                    trace::index::schemas::dft::agg::AggregationConfig config,
                    dstd::SharedPtr<dstd::StringIntern> texts = make_texts())
        : build_intern_(&build_intern),
          metric_ids_(build_intern),
          texts_(std::move(texts)),
          config_(std::move(config)) {}

    /// A table of ids in the calling thread's pool, which must outlive it.
    static dstd::SharedPtr<dstd::StringIntern> make_texts();

    bool accepts(const trace::views::detail::ScanShape&) const override {
        return true;
    }
    bool needs_args() const override { return true; }

    dstd::UniquePtr<trace::views::detail::Fold> slice() const override {
        auto made =
            dstd::make_unique<AggregationFold>(*build_intern_, config_, texts_);
        made->has_file_ = has_file_;
        made->charge_to(charge_);
        return made;
    }

    /// Steps the whole batch with no wait. A unit that finds no room runs all
    /// the same: only a caller of step_from() can release memory for it, so
    /// only that caller decides that a file does not fit.
    dstd::Result<void> step(
        const trace::views::detail::FoldBatch& batch) override {
        for (std::size_t at = 0; !step_from(batch, at);) run(stopped_);
        return {};
    }

    /// Steps the events of `batch` from `at` on and moves `at` past each. False
    /// when a unit before event `at` found no room: that event has changed
    /// nothing. The caller awaits run_stopped() and calls this again with the
    /// same `at`, so an event counts once.
    bool step_from(const trace::views::detail::FoldBatch& batch,
                   std::size_t& at) {
        // The last slot names a host by its id, which a later value table
        // may give another host.
        last_slot_ = NO_ID;
        check_spill();
        // A batch with no event that a partial holds ends the open chunk too,
        // or its rows would stay in slots that only a run of them all can
        // free. A chunk closes in small units, so it closes before a run that
        // is due.
        if (has_file_ && !error_ && batch.unit.checkpoint_idx != chunk_) {
            if (!close_chunk_now()) return false;
            if (!error_) chunk_ = batch.unit.checkpoint_idx;
        }
        for (; at < batch.events.size() && !error_; ++at) {
            const auto& ev = batch.events[at];
            PodAccessor acc(ev, *build_intern_, metric_ids_);
            if (!partial_holds(acc)) continue;
            if (spill_due_) {
                if (!spill_now()) return false;
                if (error_) break;
            }
            trace::index::schemas::dft::agg::aggregate_event(acc, state_,
                                                             config_);
            if (has_file_) {
                add_to_partial(ev, acc);
                if (acc.is_system()) add_to_columns(ev);
            }
        }
        return true;
    }
    /// The room the unit that stopped step_from() needs.
    std::uint64_t stopped_bytes() const noexcept { return stopped_.bytes; }
    /// Runs the unit that stopped step_from() once its room opens: now, else
    /// once the closed rows are staged, else as unit_room() finds it, else a
    /// smaller unit so. The caller holds no room, token or claim. The error is
    /// MemoryBudgetExceeded when not even the build has room for the smallest
    /// unit, and stays in the fold.
    coro::CoroTask<dstd::Result<void>> run_stopped();

    dstd::Result<void> merge(trace::views::detail::Fold& other) override;

    coro::CoroTask<dstd::Result<bool>> finalize(
        const trace::views::detail::CoverageSet&) override {
        co_return false;
    }

    /// Emits the partials, the column blocks and the referenced dictionary
    /// entries into `build`. A column block holds only the system counter rows
    /// (phase Counter, category sys) of its chunk, and a chunk with none has no
    /// block. Finishes the Agg extension. The commit replaces the file's copy
    /// of it. Ends the process on a fold with no file. Returns the error a
    /// run left.
    dstd::Result<void> write(trace::index::FileBuild& build);
    /// write() into the build `held` claims, staged between bounded runs of
    /// puts. A later write() writes nothing and returns this result.
    coro::CoroTask<dstd::Result<void>> write_on_claim(
        trace::index::Claim& held);
    /// Closes the open chunk and frees every slot, so the fold holds only
    /// its closed rows until it writes them.
    void close();

    /// The fold gets only the new members of `file`, whose rows join the ones
    /// that `snapshot` holds, so it takes over the ids of those. Call it
    /// before the first slice or step.
    dstd::Result<void> continue_file(const trace::index::Snapshot& snapshot,
                                     const trace::index::FileRef& file);
    /// Lets the fold put its closed rows into `build` once they pass a run's
    /// size, so a large file does not hold them all until write(), which must
    /// be given the same `build`. Marks the fold as one that writes a file's
    /// data.
    void write_through(trace::index::FileBuild& build);
    /// Reads `charge`, the file's meter, at the fold's pressure checks. Past
    /// the mark the fold frees its emptied slots, marks its closed rows for
    /// drain() and writes its open slots to disk.
    void charge_to(dstd::SharedPtr<trace::index::FileCharge> charge) {
        charge_ = std::move(charge);
    }
    /// Whether rows wait in the build for drain().
    bool drain_due() const { return drain_due_; }
    /// Puts the rows that wait and stages them, so their memory goes, waiting
    /// for the task that writes the build now. A chunk held as runs whose
    /// merge finds no room stays on disk. Rows left waiting go with write().
    /// A failure stays in the fold, and write() returns it.
    coro::CoroTask<void> drain();

    /// The hash that the written rows record.
    std::uint64_t params_hash() const { return config_.params_hash(); }
    /// Frees the emptied slots and the buffers the fold keeps. False when it
    /// kept none.
    bool trim();
    /// Whether the fold holds closed rows or runs that drain() puts.
    bool holds_rows() const noexcept;
    /// Writes the open slots to disk as a run, once its room opens as in
    /// run_stopped(). False when it wrote none, which is no error: a chunk that
    /// has closed some of its slots writes none. @p held is the claim the
    /// caller has on the build, or null.
    coro::CoroTask<bool> spill_open(trace::index::Claim* held = nullptr);

    /// Bytes the table of the partial keys' ids holds, with the id caches.
    std::uint64_t table_charged() const;
    /// Slots of the open chunk. For tests.
    std::size_t open_slots() const { return open_ + file_open_; }
    /// Slots the fold holds, emptied ones included. For tests.
    std::size_t kept_slots() const {
        return slots_.size() + file_slots_.size();
    }
    /// The size of one slot. For tests.
    static std::size_t slot_bytes() noexcept;
    std::uint64_t min_time_bucket() const { return state_.min_time_bucket; }
    std::uint64_t max_time_bucket() const { return state_.max_time_bucket; }
    std::size_t events_processed() const { return state_.events_processed; }

   private:
    static constexpr std::uint32_t NO_ID =
        dftracer::utils::dstd::StringIntern::NO_ID;

    struct SlotKey {
        std::uint32_t cat;
        std::uint32_t name;
        std::uint32_t host;
        std::uint32_t extra;
        PartialKind kind;

        bool operator==(const SlotKey&) const = default;
    };

    struct SlotKeyHash {
        using is_avalanching = void;
        std::size_t operator()(const SlotKey& k) const noexcept {
            using dftracer::utils::dstd::hash::splitmix64;
            return static_cast<std::size_t>(splitmix64(
                splitmix64(splitmix64((std::uint64_t{k.cat} << 32) | k.name) ^
                           ((std::uint64_t{k.host} << 32) | k.extra)) ^
                static_cast<std::uint64_t>(k.kind)));
        }
    };

    struct ThreadBin {
        std::uint64_t pid;
        std::uint64_t tid;
        std::uint32_t at;
    };

    struct ThreadKey {
        std::uint64_t pid;
        std::uint64_t tid;

        bool operator==(const ThreadKey&) const = default;
    };

    struct ThreadKeyHash {
        using is_avalanching = void;
        std::size_t operator()(const ThreadKey& k) const noexcept {
            using dftracer::utils::dstd::hash::splitmix64;
            return static_cast<std::size_t>(
                splitmix64(splitmix64(k.pid) ^ k.tid));
        }
    };

    /// The open chunk's partial of one key. When the chunk closes, its slots
    /// go, or stay emptied for the next chunk while they are few.
    struct Slot {
        AggPartial partial;
        dftracer::utils::dstd::Vector<ThreadBin> threads;
        /// Index into `threads`, filled only past a few threads, so a slot
        /// with many threads finds one without a scan of all of them.
        dftracer::utils::dstd::HashMap<ThreadKey, std::uint32_t, ThreadKeyHash>
            thread_of;
        SlotKey key;
        std::uint32_t last_thread = 0;
        std::uint32_t folds = 0;
        bool used = false;

        Slot(double accuracy, SlotKey k) : partial(accuracy), key(k) {}
    };

    /// Where one sorted run of a slot family sits in its spill file.
    struct Segment {
        std::uint64_t offset = 0;
        std::uint64_t bytes = 0;
        /// Its largest record, head included, and how many it holds.
        std::uint64_t largest = 0;
        std::uint64_t count = 0;
    };

    /// The runs of one chunk whose slots went to disk, merged when its rows
    /// are put. Each spill also writes the texts of the ids its rows name.
    struct RunSet {
        dstd::SharedPtr<common::SpillFile> file;
        std::uint64_t chunk = 0;
        dftracer::utils::dstd::Vector<Segment> key_runs;
        dftracer::utils::dstd::Vector<Segment> file_runs;
        dftracer::utils::dstd::Vector<Segment> texts;
        /// A merge before the last write found no room: it waits for it.
        bool waits = false;

        bool empty() const noexcept {
            return key_runs.empty() && file_runs.empty();
        }
    };

    struct RunWriter;
    class RunMerge;
    class RunPut;

    /// A step that ends the open chunk or writes its slots to disk, and what
    /// it needs at once. `stop` is the slot it ends before.
    struct Unit {
        enum class Kind : std::uint8_t { None, Columns, Rows, Run };
        Kind kind = Kind::None;
        std::uint64_t bytes = 0;
        std::size_t stop = 0;
        dstd::StringView name;
    };

    /// The stored value, layout header included, in a buffer of exactly its
    /// size.
    struct Closed {
        dftracer::utils::dstd::Vector<std::uint8_t> value;
        std::uint64_t chunk;
        SlotKey key;
    };

    struct ClosedColumns {
        dftracer::utils::dstd::Vector<std::uint8_t> value;
        std::uint64_t chunk;
    };

    void add_to_partial(const trace::views::detail::FoldEvent& ev,
                        const PodAccessor& acc);
    void add_to_file_partial(const trace::views::detail::FoldEvent& ev,
                             const PodAccessor& acc, const MetricArgs& args,
                             PartialKind kind);
    void fold_into_slot(Slot& slot, const PodAccessor& acc,
                        const MetricArgs& args);
    using SlotMap =
        dftracer::utils::dstd::HashMap<SlotKey, std::uint32_t, SlotKeyHash>;
    /// The index of a slot for `key` in `slots`, an emptied one when there is
    /// one. `open` counts the slots in use.
    std::uint32_t open_slot(dstd::Vector<Slot>& slots, std::size_t& open,
                            SlotKey key);
    /// Counts a new slot, thread or bin, and reads the meter each
    /// CHECK_CREATIONS of them.
    void created();
    /// Ends the chunk's slots: empties them for the next chunk while they are
    /// few and the file is under its mark, else frees them.
    void drop_slots();
    /// Frees every slot and the slot maps.
    void free_slots();
    /// Empties `slot` for another key.
    static void empty_slot(Slot& slot);
    void note_referenced();
    /// Writes the slot's row into `into` and empties the slot.
    void close_slot(Slot& slot, dstd::Vector<Closed>& into);
    void add_to_columns(const trace::views::detail::FoldEvent& ev);
    TimeBin& bin_of(Slot& slot, std::uint64_t pid, std::uint64_t tid,
                    std::uint64_t bin);
    /// Cached by `build_id`. With `owner`, the identity of the value table
    /// the cache holds ids of.
    std::uint32_t root_id(dstd::Vector<std::uint32_t>& cache,
                          std::uint32_t build_id, bool lower,
                          std::uint64_t* owner = nullptr);
    /// Grows `cache` to hold `build_id`, out of root_id's hot path.
    DFTRACER_UTILS_NOINLINE void grow_cache(dstd::Vector<std::uint32_t>& cache,
                                            std::uint32_t build_id);
    /// Closes the open chunk unit by unit, for the end of a fold that no
    /// driver steps. A unit that finds no room is the fold's error.
    void close_chunk();
    /// Closes the open chunk with no wait. False when a unit found no room,
    /// which stopped_ then is. The next call goes on there.
    bool close_chunk_now();
    /// close_chunk() that waits for the room of each unit. With `held`, the
    /// relief for it stages on that claim.
    coro::CoroTask<dstd::Result<void>> close_chunk_on(
        trace::index::Claim* held);
    /// The next unit of closing the open chunk, None once it is closed. A unit
    /// of rows ends once it holds @p most bytes, after one row at least.
    Unit next_unit(std::uint64_t most = ROWS_BYTES) const;
    static constexpr std::uint64_t ROWS_BYTES =
        common::constants::file_admission::AGG_RUN_IO_BYTES;
    static constexpr std::uint64_t ONE_ROW = 1;
    /// @p unit as it is now, None when nothing is left of it.
    Unit measured(const Unit& unit, std::uint64_t most) const;
    /// Runs @p unit, or what is left of it, once its room opens. Rows that find
    /// none go one at a time.
    coro::CoroTask<dstd::Result<void>> run_unit_on(Unit unit,
                                                   trace::index::Claim* held);
    /// The unit that writes every open slot as a run.
    Unit run_unit() const;
    /// Runs `unit`, whose room is open.
    void run(const Unit& unit);
    /// Runs `unit` when its room opens with no wait, else keeps it in
    /// stopped_ and returns false.
    bool run_now(const Unit& unit);
    /// Opens the room of a unit with no wait.
    dstd::Result<trace::index::FileCharge::Allowance> open_now(
        std::uint64_t bytes, dstd::StringView unit);
    /// Opens the room of a unit: now, else once the closed rows are staged,
    /// else past the file's cap with the build's token.
    coro::CoroTask<dstd::Result<trace::index::FileCharge::Allowance>> open_unit(
        std::uint64_t bytes, dstd::StringView unit, trace::index::Claim* held);
    /// What follows the last unit of a chunk.
    void end_chunk();
    /// Slot `at` of the open chunk, the per-file slots after the others.
    const Slot& slot_at(std::size_t at) const {
        return at < open_ ? slots_[at] : file_slots_[at - open_];
    }
    void close_columns();
    void close_rows(std::size_t stop);
    /// Doubles a full vector under a room of its new size, so its next item
    /// needs none. With no room the open slots go to disk before the next
    /// event.
    template <class T>
    void grow_ahead(dstd::Vector<T>& items, std::uint64_t more_each = 0);
    /// Puts the closed rows and the ids they name into `build` and frees
    /// them. With `held`, it stages each time the build is due.
    coro::CoroTask<dstd::Result<void>> put_closed(
        trace::index::FileBuild& build, trace::index::Claim* held);
    /// put_closed() with no stage.
    void put_rows(trace::index::FileBuild& build);
    void put_dictionary(trace::index::FileBuild& build);
    /// Finishes the Agg extension and frees the referenced ids.
    void finish_agg(trace::index::FileBuild& build);
    void release_closed();
    /// Moves the rows of `from` to `into` and frees `from`.
    template <class T>
    static void take_rows(dstd::Vector<T>& into, dstd::Vector<T>& from);
    /// The file is past its mark: the closed rows wait for drain().
    void pressed();
    /// Whether the file's meter reads past the mark.
    bool due() const noexcept { return charge_ && charge_->due(); }
    /// Whether the fold may write its open slots to disk: it writes through
    /// and has a meter.
    bool may_spill() const noexcept;
    /// The open slots past which they go to disk with no pressure: a share
    /// of the file's cap, doubled as runs pass.
    std::size_t slot_limit() const;
    /// Marks the open slots for a run at the next event edge when they pass
    /// slot_limit(), or, while the file is past its mark, a floor doubled
    /// as runs pass.
    void check_spill();
    /// The open slots a run past the mark needs, at most @p limit.
    std::size_t spill_floor(std::size_t limit) const;
    /// Writes the open slots as one run of the open chunk and frees them. Its
    /// room is open.
    void spill_slots();
    /// The run that is due, when its room opens with no wait. False when it
    /// did not, and stopped_ is the run.
    bool spill_now();
    /// Writes the used slots of `slots` sorted by key into the spill file.
    dstd::Result<Segment> write_run(dstd::Vector<Slot>& slots,
                                    std::size_t open);
    /// Writes the text of each id the used slots name into the spill file.
    dstd::Result<Segment> write_texts();
    /// The rows of the chunks held as runs, merged key by key, into `build`.
    /// Each unit opens its room first, and no room is open while it stages.
    /// Without `last`, a set that finds no room stays on disk for the last
    /// write.
    coro::CoroTask<dstd::Result<void>> put_run_sets(
        trace::index::FileBuild& build, trace::index::Claim* held, bool last);
    dstd::Result<void> put_run_sets_now(trace::index::FileBuild& build);
    /// Frees the run sets whose rows are put, and the spill file when no run
    /// needs it.
    void release_runs();
    /// Keeps the first error of the fold.
    void fail(const dstd::Error& error);

    dftracer::utils::dstd::StringIntern* build_intern_;
    trace::index::schemas::dft::agg::MetricArgIds metric_ids_;
    dstd::SharedPtr<dstd::StringIntern> texts_;
    trace::index::schemas::dft::agg::AggregationConfig config_;
    /// The fold writes a file's data, so it emits rows. A fold that is only
    /// merged into one does not.
    bool has_file_ = false;
    trace::index::schemas::dft::agg::AggState state_;

    std::uint64_t chunk_ = UINT64_MAX;
    /// The first open_ are in use, the rest wait emptied.
    dftracer::utils::dstd::Vector<Slot> slots_;
    SlotMap slot_of_;
    std::size_t open_ = 0;
    std::uint32_t last_slot_ = NO_ID;
    /// The per-file slots: key.cat is the file id, the rest of the key is
    /// unused.
    dftracer::utils::dstd::Vector<Slot> file_slots_;
    SlotMap file_slot_of_;
    std::size_t file_open_ = 0;
    std::uint32_t last_file_slot_ = NO_ID;
    std::uint32_t last_file_ = NO_ID;
    PartialKind last_file_kind_ = PartialKind::Event;
    std::uint32_t last_cat_ = NO_ID;
    std::uint32_t last_name_ = NO_ID;
    std::uint32_t last_host_ = NO_ID;
    PartialKind last_kind_ = PartialKind::Event;
    std::uint32_t empty_id_ = NO_ID;
    dstd::String extra_buf_;
    dftracer::utils::dstd::Vector<std::uint32_t> cat_ids_;
    dftracer::utils::dstd::Vector<std::uint32_t> name_ids_;
    dftracer::utils::dstd::Vector<std::uint32_t> host_ids_;
    dftracer::utils::dstd::Vector<std::uint32_t> fhash_ids_;
    std::uint64_t host_owner_ = 0;
    std::uint64_t fhash_owner_ = 0;
    dftracer::utils::dstd::Vector<std::uint32_t> path_ids_;
    /// The column block keeps the category case. The partials use `cat_ids_`.
    dftracer::utils::dstd::Vector<std::uint32_t> cat_text_ids_;
    dftracer::utils::dstd::Vector<std::uint8_t> scratch_;
    dftracer::utils::dstd::Vector<Closed> closed_;
    dftracer::utils::dstd::Vector<Closed> closed_files_;
    trace::index::schemas::dft::agg::ChunkColumnBuilder columns_;
    dftracer::utils::dstd::Vector<ClosedColumns> closed_columns_;
    /// Duplicates included, until it doubles past its size at the last dedup.
    /// Cleared once written.
    dftracer::utils::dstd::Vector<std::uint32_t> referenced_;
    std::size_t referenced_unique_ = 0;
    std::uint64_t closed_bytes_ = 0;
    /// The file's meter, or null for a fold with no bound.
    dstd::SharedPtr<trace::index::FileCharge> charge_;
    /// New slots, threads and bins since the last read of the meter.
    std::uint32_t creations_ = 0;
    /// The file the runs of this fold go to, while one is held.
    dstd::SharedPtr<common::SpillFile> spill_file_;
    /// The runs of the open chunk.
    RunSet open_runs_;
    /// Closed chunks held as runs, until their rows are put.
    dftracer::utils::dstd::Vector<RunSet> run_sets_;
    dftracer::utils::dstd::Vector<std::uint8_t> run_buf_;
    dftracer::utils::dstd::Vector<std::uint32_t> run_order_;
    bool spill_due_ = false;
    /// The unit that found no room and stopped step_from().
    Unit stopped_;
    /// The slots of the open chunk that closed already.
    std::size_t closed_slots_ = 0;
    std::size_t slot_runs_ = 0;
    /// Set once write_on_claim() has written the rows, with its error.
    bool written_ = false;
    dstd::Optional<dstd::Error> write_error_;
    trace::index::FileBuild* through_ = nullptr;
    bool drain_due_ = false;
    std::size_t through_runs_ = 0;
    /// The first failure: a run that did not write or read, or a unit with
    /// no room. The rows are not valid.
    dstd::Optional<dstd::Error> error_;
};

}  // namespace dftracer::utils::trace::index::schemas::dft::agg

#endif  // DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_AGG_AGGREGATION_FOLD_H
