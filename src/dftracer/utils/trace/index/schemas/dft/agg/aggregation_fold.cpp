// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/queue.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial_update.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::trace::index::schemas::dft::agg {

namespace {
constexpr std::uint32_t MAX_CACHED_BUILD_ID = 1u << 20;
// The duplicate ids a fold keeps before it sorts them out, at least.
constexpr std::size_t MIN_REFERENCED_DEDUP = std::size_t{1} << 16;
// A growth of at least this opens its room before it is made.
constexpr std::uint64_t BIG_BLOCK_BYTES = std::uint64_t{1} << 20;
// New slots, threads and bins, or merged rows, between two reads of the
// meter.
constexpr std::uint32_t CHECK_CREATIONS = 256;

dstd::StringView bytes_of(dstd::Span<const std::uint8_t> bytes) {
    return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}
}  // namespace

dstd::SharedPtr<dstd::StringIntern> AggregationFold::make_texts() {
    return dstd::make_shared<dstd::StringIntern>(
        &memory::detail::current_pool());
}

dstd::Result<void> AggregationFold::continue_file(
    const trace::index::Snapshot& snapshot, const trace::index::FileRef& file) {
    dstd::HashMap<std::uint32_t, dstd::String> held;
    auto read = trace::index::agg_file_texts(snapshot, file, held);
    if (!read) return read.error();
    for (const auto& [id, text] : held) {
        if (texts_->insert_at_id(id, text) ==
            dstd::StringIntern::InsertStatus::Ok)
            continue;
        return common::make_error<
            "aggregation dictionary: {} has the invalid id {}">(
            common::ErrorCode::Parse, file.path(), id);
    }
    return {};
}

std::uint64_t AggregationFold::table_charged() const {
    std::uint64_t n = texts_->allocated_bytes();
    for (const auto* cache : {&cat_ids_, &name_ids_, &host_ids_, &fhash_ids_,
                              &path_ids_, &cat_text_ids_})
        n += cache->capacity() * sizeof(std::uint32_t);
    return n;
}

void AggregationFold::fail(const dstd::Error& error) {
    if (!error_) error_.emplace(error);
}

void AggregationFold::pressed() {
    if (holds_rows()) drain_due_ = true;
}

void AggregationFold::created() {
    if (++creations_ < CHECK_CREATIONS) return;
    creations_ = 0;
    // The slot count spills by itself: only the mark needs the meter.
    if (due()) pressed();
    check_spill();
}

bool AggregationFold::holds_rows() const noexcept {
    if (through_ == nullptr) return false;
    return closed_bytes_ > 0 ||
           std::any_of(run_sets_.begin(), run_sets_.end(),
                       [](const RunSet& set) { return !set.waits; });
}

dstd::Result<trace::index::FileCharge::Allowance> AggregationFold::open_now(
    std::uint64_t bytes, dstd::StringView unit) {
    if (!charge_ || bytes == 0) return trace::index::FileCharge::Allowance{};
    return charge_->open_now(bytes, unit);
}

template <class T>
void AggregationFold::grow_ahead(dstd::Vector<T>& items,
                                 std::uint64_t more_each) {
    if (items.size() < items.capacity()) return;
    const std::size_t grown = 2 * items.capacity();
    const std::uint64_t bytes = grown * (sizeof(T) + more_each);
    if (bytes < BIG_BLOCK_BYTES || !charge_) return;
    auto room = open_now(bytes, "the open rows of a chunk");
    if (room) {
        items.reserve(grown);
        return;
    }
    // The next edge of a fold that may not spill settles the file.
    spill_due_ = may_spill();
}

std::uint32_t AggregationFold::open_slot(dstd::Vector<Slot>& slots,
                                         std::size_t& open, SlotKey key) {
    created();
    if (open < slots.size()) {
        slots[open].key = key;
        return static_cast<std::uint32_t>(open++);
    }
    if (slots.size() == slots.capacity())
        slots.reserve(std::max<std::size_t>(slots.capacity() * 2, 8));
    slots.emplace_back(config_.sketch_accuracy, key);
    // The map holds one key and index per slot, at most half full.
    grow_ahead(slots, 2 * sizeof(SlotMap::value_type));
    return static_cast<std::uint32_t>(open++);
}

void AggregationFold::free_slots() {
    dstd::Vector<Slot>().swap(slots_);
    dstd::Vector<Slot>().swap(file_slots_);
    slot_of_ = {};
    file_slot_of_ = {};
    open_ = 0;
    file_open_ = 0;
    last_slot_ = NO_ID;
    last_file_slot_ = NO_ID;
    columns_.release();
    dstd::Vector<std::uint8_t>().swap(scratch_);
}

bool AggregationFold::trim() {
    const bool kept = slots_.size() > open_ ||
                      file_slots_.size() > file_open_ ||
                      scratch_.capacity() != 0 || run_buf_.capacity() != 0 ||
                      run_order_.capacity() != 0;
    // Emptied slots past the open ones wait only for the next chunk.
    while (slots_.size() > open_) slots_.pop_back();
    while (file_slots_.size() > file_open_) file_slots_.pop_back();
    dstd::Vector<std::uint8_t>().swap(scratch_);
    dstd::Vector<std::uint8_t>().swap(run_buf_);
    dstd::Vector<std::uint32_t>().swap(run_order_);
    return kept;
}

void AggregationFold::drop_slots() {
    auto empty_open = [](dstd::Vector<Slot>& slots, std::size_t& open) {
        for (std::size_t i = 0; i < open; ++i) empty_slot(slots[i]);
        open = 0;
    };
    empty_open(slots_, open_);
    empty_open(file_slots_, file_open_);
    slot_of_.clear();
    file_slot_of_.clear();
    last_slot_ = NO_ID;
    last_file_slot_ = NO_ID;
    // Emptied slots keep their lists, so the next chunk reuses them without
    // building them again, while they are few and the file is under its mark.
    constexpr std::size_t REUSE_SLOTS =
        common::constants::file_admission::AGG_SLOT_REUSE_BYTES / sizeof(Slot);
    if (slots_.size() + file_slots_.size() > REUSE_SLOTS || due()) free_slots();
}

void AggregationFold::empty_slot(Slot& slot) {
    slot.partial.clear();
    slot.threads.clear();
    slot.thread_of.clear();
    slot.last_thread = 0;
    slot.used = false;
    slot.folds = 0;
}

std::size_t AggregationFold::slot_bytes() noexcept { return sizeof(Slot); }

void AggregationFold::note_referenced() {
    if (referenced_.size() <
        std::max(MIN_REFERENCED_DEDUP, 2 * referenced_unique_))
        return;
    std::sort(referenced_.begin(), referenced_.end());
    referenced_.erase(std::unique(referenced_.begin(), referenced_.end()),
                      referenced_.end());
    referenced_unique_ = referenced_.size();
}

void AggregationFold::grow_cache(dstd::Vector<std::uint32_t>& cache,
                                 std::uint32_t build_id) {
    if (build_id >= cache.capacity())
        cache.reserve(std::max<std::size_t>(2 * cache.capacity(),
                                            std::size_t{build_id} + 1));
    cache.resize(build_id + 1, NO_ID);
}

std::uint32_t AggregationFold::root_id(dstd::Vector<std::uint32_t>& cache,
                                       std::uint32_t build_id, bool lower,
                                       std::uint64_t* owner) {
    std::uint32_t at = build_id;
    // A value id indexes a value table, which turns between checkpoints, so
    // the cache holds the ids of one table and a new one empties it.
    if (owner != nullptr &&
        dftracer::utils::dstd::StringIntern::is_value_id(build_id)) {
        const auto* table = build_intern_->attached_values(
            dftracer::utils::dstd::StringIntern::value_slot(build_id));
        const std::uint64_t now = table != nullptr ? table->identity() : 0;
        if (now != *owner) {
            cache.clear();
            *owner = now;
        }
        at = build_id & dftracer::utils::dstd::StringIntern::VALUE_ID_MASK;
    }
    const bool cacheable = at < MAX_CACHED_BUILD_ID;
    if (cacheable) {
        if (at >= cache.size()) grow_cache(cache, at);
        if (cache[at] != NO_ID) return cache[at];
    }
    dstd::StringView text = build_id == NO_ID
                                ? dstd::StringView{}
                                : build_intern_->resolve(build_id);
    dstd::String storage;
    if (lower) text = trace::internal::to_lower_ascii(text, storage);
    const std::uint32_t id = texts_->get_or_insert(text);
    if (cacheable) cache[at] = id;
    return id;
}

void AggregationFold::add_to_partial(const trace::views::detail::FoldEvent& ev,
                                     const PodAccessor& acc) {
    std::uint32_t at;
    const PartialKind kind = partial_kind(acc);
    const bool has_extra = !config_.extra_group_keys.empty();
    if (!has_extra && last_slot_ != NO_ID && ev.cat_id == last_cat_ &&
        ev.name_id == last_name_ && ev.hhash_id == last_host_ &&
        kind == last_kind_) {
        at = last_slot_;
    } else {
        if (empty_id_ == NO_ID) empty_id_ = texts_->get_or_insert("");
        std::uint32_t extra = empty_id_;
        if (has_extra) {
            extra_values(acc, config_, extra_buf_);
            extra = texts_->get_or_insert(extra_buf_);
        }
        const SlotKey key{root_id(cat_ids_, ev.cat_id, true),
                          root_id(name_ids_, ev.name_id, false),
                          root_id(host_ids_, ev.hhash_id, false, &host_owner_),
                          extra, kind};
        auto it = slot_of_.find(key);
        if (it == slot_of_.end())
            it = slot_of_.emplace(key, open_slot(slots_, open_, key)).first;
        at = it->second;
        last_slot_ = at;
        last_cat_ = ev.cat_id;
        last_name_ = ev.name_id;
        last_host_ = ev.hhash_id;
        last_kind_ = kind;
    }
    if (!partial_holds(acc)) return;
    MetricArgs args;
    acc.metric_args(args);
    fold_into_slot(slots_[at], acc, args);
    add_to_file_partial(ev, acc, args, kind);
}

void AggregationFold::fold_into_slot(Slot& slot, const PodAccessor& acc,
                                     const MetricArgs& args) {
    TimeBin* bin = nullptr;
    if (config_.time_interval_us != 0) {
        std::uint64_t ts = acc.ts();
        if (config_.use_relative_time) ts -= config_.reference_timestamp;
        bin =
            &bin_of(slot, acc.pid(), acc.tid(), ts / config_.time_interval_us);
    }
    fold_into_partial(slot.partial, acc, args, config_, bin);
    slot.used = true;
    ++slot.folds;
}

void AggregationFold::add_to_file_partial(
    const trace::views::detail::FoldEvent& ev, const PodAccessor& acc,
    const MetricArgs& args, PartialKind kind) {
    std::uint32_t file = NO_ID;
    if (ev.fhash_id != NO_ID) {
        if (empty_id_ == NO_ID) empty_id_ = texts_->get_or_insert("");
        file = root_id(fhash_ids_, ev.fhash_id, false, &fhash_owner_);
        if (file == empty_id_) file = NO_ID;
    }
    std::uint32_t at;
    if (last_file_slot_ != NO_ID && file == last_file_ &&
        kind == last_file_kind_) {
        at = last_file_slot_;
    } else {
        const SlotKey key{file, NO_ID, NO_ID, NO_ID, kind};
        auto it = file_slot_of_.find(key);
        if (it == file_slot_of_.end())
            it = file_slot_of_
                     .emplace(key, open_slot(file_slots_, file_open_, key))
                     .first;
        at = it->second;
        last_file_slot_ = at;
        last_file_ = file;
        last_file_kind_ = kind;
    }
    fold_into_slot(file_slots_[at], acc, args);
}

TimeBin& AggregationFold::bin_of(Slot& slot, std::uint64_t pid,
                                 std::uint64_t tid, std::uint64_t bin) {
    // Events of a thread come mostly in time order, so each thread keeps its
    // newest bin. An older event looks back a few bins, else adds a second bin
    // of that key, which normalize_bins adds up.
    constexpr std::size_t LOOK_BACK = 8;
    auto& bins = slot.partial.bins;
    slot.partial.bin_interval = config_.time_interval_us;
    std::uint32_t t = slot.last_thread;
    if (t >= slot.threads.size() || slot.threads[t].pid != pid ||
        slot.threads[t].tid != tid) {
        // A scan per new thread is quadratic in the thread count.
        constexpr std::size_t SCAN_THREADS = 16;
        if (slot.threads.size() <= SCAN_THREADS) {
            t = 0;
            while (t < slot.threads.size() &&
                   (slot.threads[t].pid != pid || slot.threads[t].tid != tid))
                ++t;
        } else {
            if (slot.thread_of.empty()) {
                for (std::uint32_t i = 0; i < slot.threads.size(); ++i)
                    slot.thread_of.emplace(
                        ThreadKey{slot.threads[i].pid, slot.threads[i].tid}, i);
            }
            auto it = slot.thread_of.find(ThreadKey{pid, tid});
            t = it == slot.thread_of.end()
                    ? static_cast<std::uint32_t>(slot.threads.size())
                    : it->second;
        }
        if (t == slot.threads.size()) {
            created();
            if (!slot.thread_of.empty())
                slot.thread_of.emplace(ThreadKey{pid, tid}, t);
            slot.threads.push_back(
                {pid, tid, static_cast<std::uint32_t>(bins.size())});
            grow_ahead(slot.threads,
                       2 * sizeof(decltype(slot.thread_of)::value_type));
            bins.push_back(TimeBin{pid, tid, bin});
            grow_ahead(bins);
            slot.last_thread = t;
            return bins.back();
        }
        slot.last_thread = t;
    }
    ThreadBin& thread = slot.threads[t];
    TimeBin& newest = bins[thread.at];
    if (newest.bin == bin) return newest;
    // The growth below moves the bins, so the newest one is read first.
    const std::uint64_t newest_bin = newest.bin;
    if (bins.size() == bins.capacity()) created();
    if (bin > newest_bin) {
        thread.at = static_cast<std::uint32_t>(bins.size());
        bins.push_back(TimeBin{pid, tid, bin});
        grow_ahead(bins);
        return bins.back();
    }
    const std::size_t stop =
        bins.size() > LOOK_BACK ? bins.size() - LOOK_BACK : 0;
    for (std::size_t i = bins.size(); i-- > stop;)
        if (bins[i].bin == bin && bins[i].pid == pid && bins[i].tid == tid)
            return bins[i];
    bins.push_back(TimeBin{pid, tid, bin});
    grow_ahead(bins);
    return bins.back();
}

void AggregationFold::add_to_columns(
    const trace::views::detail::FoldEvent& ev) {
    // The column keeps the record's category case. Only the partials group by
    // lower case.
    columns_.add_row(ev.ts, ev.dur, ev.has_dur, ev.pid, ev.tid,
                     static_cast<std::uint8_t>(ev.phase),
                     root_id(cat_text_ids_, ev.cat_id, false),
                     root_id(name_ids_, ev.name_id, false),
                     root_id(host_ids_, ev.hhash_id, false, &host_owner_),
                     root_id(fhash_ids_, ev.fhash_id, false, &fhash_owner_));
    for (const auto& [key_id, value] : ev.args) {
        const std::uint32_t path = root_id(path_ids_, key_id, false);
        if (const auto* d = std::get_if<double>(&value)) {
            columns_.add_double(path, *d);
        } else if (const auto* i = std::get_if<std::int64_t>(&value)) {
            columns_.add_int64(path, *i);
        } else if (const auto* u = std::get_if<std::uint64_t>(&value)) {
            columns_.add_uint64(path, *u);
        }
    }
}

template <class T>
void AggregationFold::take_rows(dstd::Vector<T>& into, dstd::Vector<T>& from) {
    into.reserve(into.size() + from.size());
    for (T& row : from) into.push_back(std::move(row));
    dstd::Vector<T>().swap(from);
}

void AggregationFold::close_columns() {
    if (columns_.empty()) return;
    scratch_.clear();
    scratch_.reserve(static_cast<std::size_t>(columns_.encode_bound()));
    columns_.encode_into(scratch_);
    ClosedColumns closed;
    closed.chunk = chunk_;
    closed.value.assign(scratch_.begin(), scratch_.end());
    closed_bytes_ += closed.value.size();
    closed_columns_.push_back(std::move(closed));
    referenced_.insert(referenced_.end(), columns_.ids().begin(),
                       columns_.ids().end());
    note_referenced();
    columns_.clear();
}

void AggregationFold::close_slot(Slot& slot, dstd::Vector<Closed>& into) {
    slot.partial.normalize_bins();
    scratch_.clear();
    scratch_.reserve(slot.partial.serialized_bound());
    slot.partial.serialize_into(scratch_);
    Closed closed;
    closed.chunk = chunk_;
    closed.key = slot.key;
    closed.value.assign(scratch_.begin(), scratch_.end());
    closed_bytes_ += closed.value.size();
    into.push_back(std::move(closed));
}

void AggregationFold::close_rows(std::size_t stop) {
    for (; closed_slots_ < stop; ++closed_slots_) {
        const bool file = closed_slots_ >= open_;
        Slot& slot =
            file ? file_slots_[closed_slots_ - open_] : slots_[closed_slots_];
        if (!slot.used) continue;
        if (file) {
            if (slot.key.cat != NO_ID) referenced_.push_back(slot.key.cat);
        } else {
            referenced_.push_back(slot.key.cat);
            referenced_.push_back(slot.key.name);
            referenced_.push_back(slot.key.host);
            referenced_.push_back(slot.key.extra);
        }
        close_slot(slot, file ? closed_files_ : closed_);
    }
}

AggregationFold::Unit AggregationFold::next_unit(std::uint64_t most) const {
    // The encoded block and the copy of its exact size.
    if (!columns_.empty())
        return {Unit::Kind::Columns, 2 * columns_.encode_bound(), 0,
                "the counter columns of a chunk"};
    const std::size_t slots = open_slots();
    if (closed_slots_ >= slots) return {};
    // The rest of a chunk with runs on disk goes as its last run.
    if (!open_runs_.empty()) return run_unit();
    // Rows of about `most` bytes, the buffer the largest is encoded in, and
    // the list that holds them when it grows.
    Unit unit{Unit::Kind::Rows, 0, closed_slots_, "the closed rows of a chunk"};
    std::uint64_t largest = 0;
    while (unit.stop < slots && unit.bytes < most) {
        const Slot& slot = slot_at(unit.stop++);
        if (!slot.used) continue;
        const std::uint64_t bound = slot.partial.serialized_bound();
        unit.bytes += bound;
        largest = std::max(largest, bound);
    }
    unit.bytes += largest;
    const std::size_t more = unit.stop - closed_slots_;
    for (const auto* list : {&closed_, &closed_files_})
        if (list->size() + more > list->capacity())
            unit.bytes += 2 * (list->size() + more) * sizeof(Closed);
    return unit;
}

void AggregationFold::run(const Unit& unit) {
    switch (unit.kind) {
        case Unit::Kind::None:
            return;
        case Unit::Kind::Columns:
            return close_columns();
        case Unit::Kind::Rows:
            return close_rows(unit.stop);
        case Unit::Kind::Run:
            return spill_slots();
    }
}

void AggregationFold::close_chunk() {
    while (!error_) {
        Unit unit = next_unit();
        if (unit.kind == Unit::Kind::None) break;
        auto room = open_now(unit.bytes, unit.name);
        if (!room && unit.kind == Unit::Kind::Rows) {
            unit = next_unit(ONE_ROW);
            room = open_now(unit.bytes, unit.name);
        }
        if (!room) return fail(room.error());
        run(unit);
    }
    end_chunk();
}

coro::CoroTask<dstd::Result<void>> AggregationFold::close_chunk_on(
    trace::index::Claim* held) {
    while (!error_) {
        const Unit unit = next_unit();
        if (unit.kind == Unit::Kind::None) break;
        auto ran = co_await run_unit_on(unit, held);
        if (!ran) co_return ran;
    }
    if (error_) co_return *error_;
    end_chunk();
    co_return dstd::Result<void>{};
}

bool AggregationFold::run_now(const Unit& unit) {
#if DFTRACER_UTILS_TEST_PROBES
    const std::uint64_t every =
        g_agg_stop_every.load(std::memory_order_relaxed);
    if (every != 0 && unit.bytes != 0 &&
        g_agg_step_units.fetch_add(1, std::memory_order_relaxed) % every == 0) {
        stopped_ = unit;
        return false;
    }
#endif
    auto room = open_now(unit.bytes, unit.name);
    if (!room) {
        stopped_ = unit;
        return false;
    }
    run(unit);
    return true;
}

bool AggregationFold::close_chunk_now() {
    while (!error_) {
        const Unit unit = next_unit();
        if (unit.kind == Unit::Kind::None) {
            end_chunk();
            return true;
        }
        if (!run_now(unit)) return false;
    }
    return true;
}

coro::CoroTask<dstd::Result<void>> AggregationFold::run_stopped() {
#if DFTRACER_UTILS_TEST_PROBES
    g_agg_stops.fetch_add(1, std::memory_order_relaxed);
#endif
    if (error_) co_return *error_;
    co_return co_await run_unit_on(measured(stopped_, ROWS_BYTES), nullptr);
}

AggregationFold::Unit AggregationFold::measured(const Unit& unit,
                                                std::uint64_t most) const {
    // A run stops inside a chunk, so the units of its close are not next.
    if (unit.kind != Unit::Kind::Run) return next_unit(most);
    return open_slots() == 0 ? Unit{} : run_unit();
}

coro::CoroTask<dstd::Result<void>> AggregationFold::run_unit_on(
    Unit unit, trace::index::Claim* held) {
    std::uint64_t most = ROWS_BYTES;
    while (unit.kind != Unit::Kind::None) {
        auto room = co_await open_unit(unit.bytes, unit.name, held);
        const bool opened = room.has_value();
        // A smaller unit helps a lack of room and no other error.
        if (!opened &&
            !room.error().is_code(common::ErrorCode::MemoryBudgetExceeded))
            fail(room.error());
        if (error_) break;
        // What made the room may have put the closed rows or written the
        // slots, so the unit is measured again.
        Unit now = measured(unit, most);
        const bool same = now.kind == unit.kind && now.stop == unit.stop;
        if (opened && same && now.bytes <= unit.bytes) {
            run(now);
            break;
        }
        if (!opened && same && now.bytes == unit.bytes) {
            if (unit.kind != Unit::Kind::Rows || most == ONE_ROW) {
                fail(room.error());
                break;
            }
            most = ONE_ROW;
            now = measured(unit, most);
        }
        unit = now;
    }
    if (error_) co_return *error_;
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<trace::index::FileCharge::Allowance>>
AggregationFold::open_unit(std::uint64_t bytes, dstd::StringView unit,
                           trace::index::Claim* held) {
    if (!charge_ || bytes == 0) co_return trace::index::FileCharge::Allowance{};
    if (auto room = charge_->open(bytes)) co_return std::move(*room);
    if (closed_bytes_ > 0 && through_ != nullptr) {
        if (held != nullptr) {
            auto put = co_await put_closed(held->build(), held);
            if (!put) co_return dstd::Unexpected(put.error());
        } else {
            co_await drain();
            if (error_) co_return dstd::Unexpected(*error_);
        }
    }
    co_return co_await trace::index::unit_room(charge_.get(), bytes, unit,
                                               held);
}

void AggregationFold::end_chunk() {
    closed_slots_ = 0;
    spill_due_ = false;
    if (!open_runs_.empty()) {
        // The chunk waits as its runs, merged when its rows are put.
        run_sets_.push_back(std::move(open_runs_));
        open_runs_ = RunSet{};
        if (through_ != nullptr) drain_due_ = true;
    }
    note_referenced();
    drop_slots();
    if (through_ == nullptr) return;
    const std::size_t doublings =
        std::min(through_runs_ /
                     common::constants::file_admission::SPILL_RUNS_PER_DOUBLING,
                 common::constants::file_admission::MAX_SPILL_DOUBLINGS);
    if (closed_bytes_ >= g_agg_run_bytes.load(std::memory_order_relaxed)
                             << doublings ||
        (closed_bytes_ > 0 && due()))
        drain_due_ = true;
}

void AggregationFold::close() {
    close_chunk();
    free_slots();
}

coro::CoroTask<void> AggregationFold::drain() {
    drain_due_ = false;
    if (error_ || through_ == nullptr) co_return;
    auto held = co_await trace::index::claim(*through_);
    if (!held) co_return;
    auto put = co_await put_closed(held->build(), held.get());
    if (put) put = co_await put_run_sets(held->build(), held.get(), false);
    if (!put) {
        fail(put.error());
        co_return;
    }
    auto staged = co_await held->stage();
    if (!staged) {
        fail(staged.error());
        co_return;
    }
    ++through_runs_;
#if DFTRACER_UTILS_TEST_PROBES
    const std::uint64_t staged_runs =
        g_agg_runs_staged.fetch_add(1, std::memory_order_relaxed) + 1;
    const std::uint64_t exit_after =
        g_agg_exit_after_runs.load(std::memory_order_relaxed);
    if (exit_after != 0 && staged_runs >= exit_after) std::_Exit(0);
#endif
}

namespace agg_runs {

using common::constants::file_admission::AGG_RUN_IO_BYTES;

// A run record: the key, then the serialized partial. `heap` is what the
// partial held, `bins` its time bins and `check` the checksum of the record.
// Native endianness: a spill file never leaves the process.
struct RunHead {
    std::uint32_t cat;
    std::uint32_t name;
    std::uint32_t host;
    std::uint32_t extra;
    std::uint32_t kind;
    std::uint32_t bytes;
    std::uint32_t bins;
    std::uint32_t check;
    std::uint64_t heap;
};

// A record of a run's texts: the id and the text's size, then the text.
struct TextHead {
    std::uint32_t id;
    std::uint32_t bytes;
    std::uint32_t check;
};

// The checksum of a record: its head with no check in it, and its bytes.
template <class Head>
std::uint32_t checksum(Head head, dstd::Span<const std::uint8_t> bytes) {
    head.check = 0;
    return static_cast<std::uint32_t>(
        dstd::hash::xxh3_64(&head, sizeof(head)) +
        dstd::hash::xxh3_64(bytes.data(), bytes.size()));
}

static dstd::Unexpected<dstd::Error> bad_checksum() {
    return common::make_error<"agg run: a record does not match its checksum">(
        common::ErrorCode::Parse);
}

using RunTexts = dstd::HashMap<std::uint32_t, dstd::String>;

template <class Key>
bool key_less(const Key& a, const Key& b) {
    if (a.cat != b.cat) return a.cat < b.cat;
    if (a.name != b.name) return a.name < b.name;
    if (a.host != b.host) return a.host < b.host;
    if (a.extra != b.extra) return a.extra < b.extra;
    return static_cast<std::uint8_t>(a.kind) <
           static_cast<std::uint8_t>(b.kind);
}

// A merge of two partials of one key from two runs, which keeps the time
// bins AggPartial::merge drops.
static void merge_keeping_bins(AggPartial& into, AggPartial& other) {
    dstd::Vector<TimeBin> bins = std::move(into.bins);
    const std::uint64_t interval =
        into.bin_interval != 0 ? into.bin_interval : other.bin_interval;
    into.merge(other);
    bins.insert(bins.end(), other.bins.begin(), other.bins.end());
    into.bins = std::move(bins);
    into.bin_interval = interval;
    into.normalize_bins();
}

static dstd::Result<void> read_run(const common::SpillFile& file,
                                   std::uint64_t at, void* out, std::size_t n) {
#if DFTRACER_UTILS_TEST_PROBES
    g_agg_run_reads.fetch_add(1, std::memory_order_relaxed);
    if (g_agg_fail_run_read.load(std::memory_order_relaxed) != 0 &&
        g_agg_fail_run_read.fetch_sub(1, std::memory_order_relaxed) <= 1) {
        g_agg_fail_run_read.store(1, std::memory_order_relaxed);
        return common::make_error<"agg run: a read failed">(
            common::ErrorCode::Io);
    }
    auto read = file.read(at, out, n);
    if (read && n != 0 &&
        g_agg_flip_run_read.load(std::memory_order_relaxed) != 0 &&
        g_agg_flip_run_read.fetch_sub(1, std::memory_order_relaxed) == 1)
        static_cast<std::uint8_t*>(out)[n - 1] ^= 1;
    return read;
#else
    return file.read(at, out, n);
#endif
}

// Adds the texts of one segment of a run to `texts`.
static dstd::Result<void> read_texts(const common::SpillFile& file,
                                     std::uint64_t offset, std::uint64_t bytes,
                                     RunTexts& texts) {
    dstd::Vector<std::uint8_t> buf(static_cast<std::size_t>(bytes));
    auto read = read_run(file, offset, buf.data(), buf.size());
    if (!read) return read;
    std::size_t at = 0;
    while (at < buf.size()) {
        TextHead head{};
        if (buf.size() - at < sizeof(head))
            return common::make_error<"agg run: a text past the run end">(
                common::ErrorCode::Parse);
        std::memcpy(&head, buf.data() + at, sizeof(head));
        at += sizeof(head);
        if (buf.size() - at < head.bytes)
            return common::make_error<"agg run: a text past the run end">(
                common::ErrorCode::Parse);
        if (checksum(head, {buf.data() + at, head.bytes}) != head.check)
            return bad_checksum();
        texts.try_emplace(head.id,
                          reinterpret_cast<const char*>(buf.data() + at),
                          head.bytes);
        at += head.bytes;
    }
    return {};
}

}  // namespace agg_runs

using agg_runs::AGG_RUN_IO_BYTES;
using agg_runs::key_less;
using agg_runs::merge_keeping_bins;
using agg_runs::RunHead;
using agg_runs::TextHead;

bool AggregationFold::may_spill() const noexcept {
    return through_ != nullptr && charge_ != nullptr && !error_;
}

std::size_t AggregationFold::slot_limit() const {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t probe =
            g_agg_slot_limit.load(std::memory_order_relaxed))
        return static_cast<std::size_t>(probe);
#endif
    using common::constants::file_admission::AGG_SLOT_SHARE_DIVISOR;
    using common::constants::file_admission::MIN_SPILL_RUN_BYTES;
    const std::uint64_t base =
        std::max(charge_->cap() / AGG_SLOT_SHARE_DIVISOR, MIN_SPILL_RUN_BYTES) /
        sizeof(Slot);
    return static_cast<std::size_t>(
        trace::index::doubled_run_bytes(base, slot_runs_));
}

void AggregationFold::check_spill() {
    // A run writes every slot, so a chunk that has closed some closes on.
    if (spill_due_ || closed_slots_ != 0 || !may_spill()) return;
    const std::size_t open = open_ + file_open_;
    const std::size_t limit = slot_limit();
    if (open > limit) {
        spill_due_ = true;
        return;
    }
    if (open >= spill_floor(limit) && due()) spill_due_ = true;
}

std::size_t AggregationFold::spill_floor(std::size_t limit) const {
    // A file past its mark stays there for a while: its runs grow as they
    // pass, so it writes few large runs, not one per event.
    return std::min<std::size_t>(
        static_cast<std::size_t>(trace::index::doubled_run_bytes(
            common::constants::file_admission::MIN_AGG_SPILL_BYTES /
                sizeof(Slot),
            slot_runs_)),
        limit);
}

// Appends records to a spill file through a buffer of AGG_RUN_IO_BYTES. A
// larger record goes to the file at once.
struct AggregationFold::RunWriter {
    common::SpillFile& file;
    dstd::Vector<std::uint8_t>& buf;
    Segment seg;

    RunWriter(common::SpillFile& to, dstd::Vector<std::uint8_t>& with)
        : file(to), buf(with) {
        buf.clear();
        buf.reserve(AGG_RUN_IO_BYTES);
    }

    dstd::Result<void> append(const std::uint8_t* data, std::size_t n) {
        if (n == 0) return {};
        auto at = file.append(data, n);
        if (!at) return at.error();
        if (seg.bytes == 0) seg.offset = *at;
        seg.bytes += n;
        return {};
    }

    dstd::Result<void> flush() {
        auto wrote = append(buf.data(), buf.size());
        buf.clear();
        return wrote;
    }

    template <class Head>
    dstd::Result<void> add(const Head& head,
                           dstd::Span<const std::uint8_t> body) {
        const std::size_t bytes = sizeof(head) + body.size();
        ++seg.count;
        seg.largest = std::max<std::uint64_t>(seg.largest, bytes);
        if (buf.size() + bytes > AGG_RUN_IO_BYTES) {
            auto wrote = flush();
            if (!wrote) return wrote;
        }
        const auto* h = reinterpret_cast<const std::uint8_t*>(&head);
        buf.insert(buf.end(), h, h + sizeof(head));
        if (bytes <= AGG_RUN_IO_BYTES) {
            buf.insert(buf.end(), body.begin(), body.end());
            return {};
        }
        auto wrote = flush();
        if (!wrote) return wrote;
        return append(body.data(), body.size());
    }
};

dstd::Result<AggregationFold::Segment> AggregationFold::write_run(
    dstd::Vector<Slot>& slots, std::size_t open) {
    run_order_.clear();
    for (std::size_t i = 0; i < open; ++i)
        if (slots[i].used) run_order_.push_back(static_cast<std::uint32_t>(i));
    std::sort(run_order_.begin(), run_order_.end(),
              [&](std::uint32_t a, std::uint32_t b) {
                  return key_less(slots[a].key, slots[b].key);
              });
    RunWriter out(*spill_file_, run_buf_);
    for (const std::uint32_t i : run_order_) {
        Slot& slot = slots[i];
        slot.partial.normalize_bins();
        scratch_.clear();
        slot.partial.serialize_into(scratch_);
        RunHead head{slot.key.cat,
                     slot.key.name,
                     slot.key.host,
                     slot.key.extra,
                     static_cast<std::uint32_t>(slot.key.kind),
                     static_cast<std::uint32_t>(scratch_.size()),
                     static_cast<std::uint32_t>(slot.partial.bins.size()),
                     0,
                     slot.partial.heap_bytes()};
        head.check = agg_runs::checksum(head, scratch_);
        auto added = out.add(head, scratch_);
        if (!added) return added.error();
    }
    auto flushed = out.flush();
    if (!flushed) return flushed.error();
    return out.seg;
}

dstd::Result<AggregationFold::Segment> AggregationFold::write_texts() {
    run_order_.clear();
    for (std::size_t i = 0; i < open_; ++i) {
        const Slot& slot = slots_[i];
        if (!slot.used) continue;
        for (const std::uint32_t id :
             {slot.key.cat, slot.key.name, slot.key.host, slot.key.extra})
            if (id != NO_ID) run_order_.push_back(id);
    }
    for (std::size_t i = 0; i < file_open_; ++i)
        if (file_slots_[i].used && file_slots_[i].key.cat != NO_ID)
            run_order_.push_back(file_slots_[i].key.cat);
    std::sort(run_order_.begin(), run_order_.end());
    run_order_.erase(std::unique(run_order_.begin(), run_order_.end()),
                     run_order_.end());
    RunWriter out(*spill_file_, run_buf_);
    for (const std::uint32_t id : run_order_) {
        const dstd::StringView text = texts_->resolve(id);
        const dstd::Span<const std::uint8_t> bytes{
            reinterpret_cast<const std::uint8_t*>(text.data()), text.size()};
        TextHead head{id, static_cast<std::uint32_t>(text.size()), 0};
        head.check = agg_runs::checksum(head, bytes);
        auto added = out.add(head, bytes);
        if (!added) return added.error();
    }
    auto flushed = out.flush();
    if (!flushed) return flushed.error();
    return out.seg;
}

AggregationFold::Unit AggregationFold::run_unit() const {
    // The run buffer, the buffer the largest slot is encoded in and the
    // order of the slots, or of the ids they name.
    const std::size_t slots = open_slots();
    std::uint64_t largest = 0;
    for (std::size_t i = 0; i < slots; ++i)
        if (slot_at(i).used)
            largest = std::max<std::uint64_t>(
                largest, slot_at(i).partial.serialized_bound());
    return {Unit::Kind::Run,
            AGG_RUN_IO_BYTES + largest +
                (4 * open_ + file_open_) * sizeof(std::uint32_t),
            slots, "a run of a chunk's rows"};
}

coro::CoroTask<bool> AggregationFold::spill_open(trace::index::Claim* held) {
    if (!may_spill() || open_slots() == 0 || closed_slots_ != 0)
        co_return false;
    const std::size_t runs = slot_runs_;
    const Unit unit = run_unit();
    auto room = co_await open_unit(unit.bytes, unit.name, held);
    if (room) run(unit);
    co_return slot_runs_ != runs;
}

bool AggregationFold::spill_now() {
    if (!may_spill() || open_slots() == 0 || closed_slots_ != 0) {
        spill_due_ = false;
        return true;
    }
    return run_now(run_unit());
}

void AggregationFold::spill_slots() {
    spill_due_ = false;
    if (!may_spill() || open_slots() == 0) return;
    std::uint64_t largest = 0;
    for (std::size_t i = 0; i < open_slots(); ++i)
        if (slot_at(i).used)
            largest = std::max<std::uint64_t>(
                largest, slot_at(i).partial.serialized_bound());
    scratch_.reserve(static_cast<std::size_t>(largest));
    run_order_.reserve(4 * open_ + file_open_);
    if (!spill_file_) {
        auto made = common::SpillFile::create();
        if (!made) {
            fail(made.error());
            return;
        }
        spill_file_ = dstd::to_shared_ptr(std::move(*made));
    }
    auto keys = write_run(slots_, open_);
    if (!keys) {
        fail(keys.error());
        return;
    }
    auto files = write_run(file_slots_, file_open_);
    if (!files) {
        fail(files.error());
        return;
    }
    auto texts = write_texts();
    if (!texts) {
        fail(texts.error());
        return;
    }
    open_runs_.file = spill_file_;
    open_runs_.chunk = chunk_;
    if (keys->bytes != 0) open_runs_.key_runs.push_back(*keys);
    if (files->bytes != 0) open_runs_.file_runs.push_back(*files);
    if (texts->bytes != 0) open_runs_.texts.push_back(*texts);
    ++slot_runs_;
#if DFTRACER_UTILS_TEST_PROBES
    g_agg_slot_runs.fetch_add(1, std::memory_order_relaxed);
#endif
    // The slots are on disk: they go, and the next event opens new ones.
    dstd::Vector<Slot>().swap(slots_);
    dstd::Vector<Slot>().swap(file_slots_);
    slot_of_ = {};
    file_slot_of_ = {};
    open_ = 0;
    file_open_ = 0;
    last_slot_ = NO_ID;
    last_file_slot_ = NO_ID;
    dstd::Vector<std::uint8_t>().swap(run_buf_);
    dstd::Vector<std::uint32_t>().swap(run_order_);
    dstd::Vector<std::uint8_t>().swap(scratch_);
}

namespace agg_runs {

// Reads the records of one run in order, a window at a time, which holds the
// run's largest record.
class RunCursor {
   public:
    RunCursor(const common::SpillFile& file, std::uint64_t offset,
              std::uint64_t bytes, std::uint64_t largest)
        : file_(&file),
          at_(offset),
          end_(offset + bytes),
          window_(window_bytes(bytes, largest)) {}

    static std::uint64_t window_bytes(std::uint64_t bytes,
                                      std::uint64_t largest) {
        return std::min(bytes,
                        std::max<std::uint64_t>(largest, AGG_RUN_IO_BYTES));
    }

    // Loads the next record. False at the end of the run.
    dstd::Result<bool> next() {
        pos_ += taken_;
        taken_ = 0;
        if (at_ == end_ && pos_ == buf_.size()) return false;
        auto got = ensure(sizeof(RunHead));
        if (!got) return dstd::Unexpected(got.error());
        std::memcpy(&head_, buf_.data() + pos_, sizeof(head_));
        got = ensure(sizeof(RunHead) + head_.bytes);
        if (!got) return dstd::Unexpected(got.error());
        taken_ = sizeof(RunHead) + head_.bytes;
        if (checksum(head_, value()) != head_.check) return bad_checksum();
        return true;
    }

    const RunHead& head() const noexcept { return head_; }
    dstd::Span<const std::uint8_t> value() const noexcept {
        return {buf_.data() + pos_ + sizeof(RunHead), head_.bytes};
    }

   private:
    // Makes `n` bytes from pos_ readable, reading on from the file.
    dstd::Result<void> ensure(std::size_t n) {
        if (buf_.size() - pos_ >= n) return {};
        if (n > window_)
            return common::make_error<
                "agg run: a record past the largest of its run">(
                common::ErrorCode::Parse);
        buf_.reserve(static_cast<std::size_t>(window_));
        buf_.erase(buf_.begin(),
                   buf_.begin() + static_cast<std::ptrdiff_t>(pos_));
        pos_ = 0;
        const std::size_t old = buf_.size();
        const std::size_t more = static_cast<std::size_t>(
            std::min<std::uint64_t>(window_ - old, end_ - at_));
        if (old + more < n)
            return common::make_error<"agg run: a record past the run end">(
                common::ErrorCode::Parse);
        buf_.resize(old + more);
        auto read = read_run(*file_, at_, buf_.data() + old, more);
        if (!read) return dstd::Unexpected(read.error());
        at_ += more;
        return {};
    }

    const common::SpillFile* file_;
    std::uint64_t at_;
    std::uint64_t end_;
    std::uint64_t window_;
    dstd::Vector<std::uint8_t> buf_;
    std::size_t pos_ = 0;
    std::size_t taken_ = 0;
    RunHead head_{};
};

}  // namespace agg_runs

// The rows of one slot family of a chunk held as runs, in key order: a key
// in one run is its bytes, a key in more is the merge of its partials.
class AggregationFold::RunMerge {
   public:
    RunMerge(const RunSet& set, bool files, AggregationFold& fold)
        : fold_(&fold), live_(Later{&cursors_}) {
        const auto& runs = files ? set.file_runs : set.key_runs;
        cursors_.reserve(runs.size());
        for (const Segment& seg : runs)
            cursors_.emplace_back(*set.file, seg.offset, seg.bytes,
                                  seg.largest);
    }

    // The windows start() fills, one per run.
    static std::uint64_t start_bytes(const RunSet& set, bool files) {
        std::uint64_t n = 0;
        for (const Segment& seg : files ? set.file_runs : set.key_runs)
            n += sizeof(agg_runs::RunCursor) +
                 agg_runs::RunCursor::window_bytes(seg.bytes, seg.largest);
        return n;
    }

    dstd::Result<void> start() {
        for (std::size_t i = 0; i < cursors_.size(); ++i) {
            auto got = cursors_[i].next();
            if (!got.has_value()) return dstd::Unexpected(got.error());
            if (*got) live_.push(i);
        }
        return {};
    }

    // Moves to the next key. False when every run ends. live_ holds the runs
    // with a row left, the lowest head on top.
    dstd::Result<bool> next() {
        for (const std::size_t i : same_) {
            auto got = cursors_[i].next();
            if (!got.has_value()) return dstd::Unexpected(got.error());
            if (*got) live_.push(i);
        }
        same_.clear();
        if (live_.empty()) return false;
        const std::size_t low = live_.top();
        while (!live_.empty() &&
               !key_less(cursors_[low].head(), cursors_[live_.top()].head())) {
            same_.push_back(live_.top());
            live_.pop();
        }
        return true;
    }

    const RunHead& key() const { return cursors_[same_[0]].head(); }

    // What row() makes: nothing for a key of one run. Else the partial that
    // takes the others in, with room for the bins of all, the one read next
    // to it and the buffer they are encoded in.
    std::uint64_t row_bytes() const {
        if (same_.size() < 2) return 0;
        std::uint64_t held = 0;
        for (const std::size_t i : same_) held += cursors_[i].head().heap;
        constexpr std::uint64_t COPIES = 3;
        return COPIES * held + AGG_RUN_IO_BYTES;
    }

    // The row of the key, valid until the next call.
    dstd::Result<dstd::Span<const std::uint8_t>> row() {
        if (same_.size() == 1) return cursors_[same_[0]].value();
#if DFTRACER_UTILS_TEST_PROBES
        g_agg_merged_keys.fetch_add(1, std::memory_order_relaxed);
#endif
        const double accuracy = fold_->config_.sketch_accuracy;
        auto merged =
            AggPartial::deserialize(cursors_[same_[0]].value(), accuracy);
        if (!merged) return dstd::Unexpected(merged.error());
        std::size_t bins = 0;
        for (const std::size_t i : same_) bins += cursors_[i].head().bins;
        merged->bins.reserve(bins);
        for (std::size_t n = 1; n < same_.size(); ++n) {
            auto other =
                AggPartial::deserialize(cursors_[same_[n]].value(), accuracy);
            if (!other) return dstd::Unexpected(other.error());
            merge_keeping_bins(*merged, *other);
        }
        auto& scratch = fold_->scratch_;
        scratch.clear();
        scratch.reserve(merged->serialized_bound());
        merged->serialize_into(scratch);
        return dstd::Span<const std::uint8_t>(scratch.data(), scratch.size());
    }

   private:
    // Heap order: the run with the higher head sinks.
    struct Later {
        const dstd::Vector<agg_runs::RunCursor>* cursors;
        bool operator()(std::size_t a, std::size_t b) const {
            return key_less((*cursors)[b].head(), (*cursors)[a].head());
        }
    };

    AggregationFold* fold_;
    dstd::Vector<agg_runs::RunCursor> cursors_;
    dstd::PriorityQueue<std::size_t, Later> live_;
    dstd::Vector<std::size_t> same_;
};

namespace agg_runs {

// Puts the dictionary entry of each id a row names that the row before did
// not name, with the text its run keeps.
struct DictionaryPuts {
    trace::index::FileBuild& build;
    const RunTexts& texts;
    std::array<std::uint32_t, 4> last{
        {UINT32_MAX, UINT32_MAX, UINT32_MAX, UINT32_MAX}};

    dstd::Result<void> put(std::size_t at, std::uint32_t id) {
        if (id == UINT32_MAX || last[at] == id) return {};
        const auto text = texts.find(id);
        if (text == texts.end())
            return common::make_error<"agg run: an id with no text in its run">(
                common::ErrorCode::Parse);
        last[at] = id;
        trace::index::put_agg_dictionary_entry(build, id, text->second);
        return {};
    }
};

// Puts one row of a chunk held as runs and the dictionary entries it names.
static dstd::Result<void> put_run_row(trace::index::FileBuild& build,
                                      std::uint64_t chunk, bool files,
                                      const RunHead& key,
                                      dstd::Span<const std::uint8_t> value,
                                      DictionaryPuts& dictionary) {
    const dstd::StringView bytes(reinterpret_cast<const char*>(value.data()),
                                 value.size());
    if (files) {
        trace::index::put_agg_file_partial_value(
            build, chunk, key.cat, static_cast<std::uint8_t>(key.kind), bytes);
        return dictionary.put(0, key.cat);
    }
    trace::index::put_agg_partial_value(
        build, chunk, key.cat, key.name, key.host, key.extra,
        static_cast<std::uint8_t>(key.kind), bytes);
    const std::array<std::uint32_t, 4> ids{key.cat, key.name, key.host,
                                           key.extra};
    for (std::size_t at = 0; at < ids.size(); ++at) {
        auto put = dictionary.put(at, ids[at]);
        if (!put) return put;
    }
    return {};
}

}  // namespace agg_runs

// Puts the rows of one chunk held as runs, a unit at a time: its texts, one
// segment each, then per slot family the windows of its runs and one row
// each. The caller opens next_bytes() for a step and ends that room after it.
class AggregationFold::RunPut {
   public:
    RunPut(const RunSet& set, trace::index::FileBuild& build,
           AggregationFold& fold)
        : set_(&set),
          build_(&build),
          fold_(&fold),
          dictionary_{build, texts_} {}
    RunPut(const RunPut&) = delete;
    RunPut& operator=(const RunPut&) = delete;

    // What the next step makes and keeps, 0 when it makes nothing.
    std::uint64_t next_bytes() const {
        if (segment_ < set_->texts.size()) {
            // The bytes of the segment, its texts and the map as it doubles.
            constexpr std::uint64_t TEXT_ENTRY_BYTES = 128;
            const Segment& seg = set_->texts[segment_];
            return 2 * seg.bytes +
                   (texts_.size() + seg.count) * TEXT_ENTRY_BYTES;
        }
        if (!merge_) return RunMerge::start_bytes(*set_, files_);
        return merge_->row_bytes();
    }

    // False once every row is put.
    dstd::Result<bool> step() {
        if (segment_ < set_->texts.size()) {
            const Segment& seg = set_->texts[segment_++];
            auto read = agg_runs::read_texts(*set_->file, seg.offset, seg.bytes,
                                             texts_);
            if (!read) return dstd::Unexpected(read.error());
            return true;
        }
        if (!merge_) {
            merge_.emplace(*set_, files_, *fold_);
            auto started = merge_->start();
            if (!started) return dstd::Unexpected(started.error());
            return next_row();
        }
        auto row = merge_->row();
        if (!row) return dstd::Unexpected(row.error());
        auto put = agg_runs::put_run_row(*build_, set_->chunk, files_,
                                         merge_->key(), *row, dictionary_);
        if (!put) return dstd::Unexpected(put.error());
        return next_row();
    }

   private:
    dstd::Result<bool> next_row() {
        auto more = merge_->next();
        if (!more.has_value() || *more) return more;
        merge_.reset();
        if (files_) return false;
        files_ = true;
        return true;
    }

    const RunSet* set_;
    trace::index::FileBuild* build_;
    AggregationFold* fold_;
    agg_runs::RunTexts texts_;
    agg_runs::DictionaryPuts dictionary_;
    std::size_t segment_ = 0;
    bool files_ = false;
    dstd::Optional<RunMerge> merge_;
};

namespace {
constexpr dstd::StringView MERGE_UNIT = "an aggregation run merge";
}  // namespace

coro::CoroTask<dstd::Result<void>> AggregationFold::put_run_sets(
    trace::index::FileBuild& build, trace::index::Claim* held, bool last) {
    for (RunSet& set : run_sets_) {
        if (set.waits && !last) continue;
        set.waits = false;
        RunPut put(set, build, *this);
        for (;;) {
            bool more = false;
            {
                // Most rows need no room, or find it at once.
                const std::uint64_t bytes = put.next_bytes();
                auto room = open_now(bytes, MERGE_UNIT);
                if (!room && last)
                    room = co_await open_unit(bytes, MERGE_UNIT, held);
                // The rows put so far are put again by the last write.
                if (!room && !last) {
                    set.waits = true;
                    break;
                }
                if (!room) co_return room.error();
                auto stepped = put.step();
                if (!stepped.has_value()) co_return stepped.error();
                more = *stepped;
            }
            if (!more) {
                set.file.reset();
                break;
            }
            if (auto* due = trace::index::due_claim(held)) {
                auto staged = co_await due->stage();
                if (!staged) co_return staged;
            }
        }
    }
    release_runs();
    co_return dstd::Result<void>{};
}

dstd::Result<void> AggregationFold::put_run_sets_now(
    trace::index::FileBuild& build) {
    for (RunSet& set : run_sets_) {
        RunPut put(set, build, *this);
        for (bool more = true; more;) {
            auto room = open_now(put.next_bytes(), MERGE_UNIT);
            if (!room) return room.error();
            auto stepped = put.step();
            if (!stepped.has_value()) return stepped.error();
            more = *stepped;
        }
        set.file.reset();
    }
    release_runs();
    return {};
}

void AggregationFold::release_runs() {
    std::erase_if(run_sets_, [](const RunSet& set) { return !set.file; });
    if (run_sets_.empty()) dstd::Vector<RunSet>().swap(run_sets_);
    if (run_sets_.empty() && open_runs_.empty()) spill_file_.reset();
}

coro::CoroTask<dstd::Result<void>> AggregationFold::put_closed(
    trace::index::FileBuild& build, trace::index::Claim* held) {
    const std::size_t rows = closed_.size() + closed_files_.size();
    for (std::size_t i = 0; i < rows; ++i) {
        const bool file = i >= closed_.size();
        const Closed& closed =
            file ? closed_files_[i - closed_.size()] : closed_[i];
        const SlotKey& key = closed.key;
        const auto kind = static_cast<std::uint8_t>(key.kind);
        if (file)
            trace::index::put_agg_file_partial_value(
                build, closed.chunk, key.cat, kind, bytes_of(closed.value));
        else
            trace::index::put_agg_partial_value(build, closed.chunk, key.cat,
                                                key.name, key.host, key.extra,
                                                kind, bytes_of(closed.value));
        if (auto* due = trace::index::due_claim(held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
    }
    for (const ClosedColumns& closed : closed_columns_) {
        trace::index::put_agg_chunk_columns_value(build, closed.chunk,
                                                  bytes_of(closed.value));
        if (auto* due = trace::index::due_claim(held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
    }
    release_closed();
    // The ids the rows name go with them, so the fold does not hold every
    // id of the file until write.
    for (const std::uint32_t id : referenced_) {
        trace::index::put_agg_dictionary_entry(build, id, texts_->resolve(id));
        if (auto* due = trace::index::due_claim(held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
    }
    dstd::Vector<std::uint32_t>().swap(referenced_);
    referenced_unique_ = 0;
    co_return dstd::Result<void>{};
}

void AggregationFold::release_closed() {
    dstd::Vector<Closed>().swap(closed_);
    dstd::Vector<Closed>().swap(closed_files_);
    dstd::Vector<ClosedColumns>().swap(closed_columns_);
    closed_bytes_ = 0;
    std::sort(referenced_.begin(), referenced_.end());
    referenced_.erase(std::unique(referenced_.begin(), referenced_.end()),
                      referenced_.end());
    referenced_unique_ = referenced_.size();
}

dstd::Result<void> AggregationFold::merge(trace::views::detail::Fold& other) {
    auto& o = static_cast<AggregationFold&>(other);
    auto& os = o.state_;

    state_.min_time_bucket =
        std::min(state_.min_time_bucket, os.min_time_bucket);
    state_.max_time_bucket =
        std::max(state_.max_time_bucket, os.max_time_bucket);
    state_.events_processed += os.events_processed;
    if (o.error_) fail(*o.error_);

    close_chunk();
    o.close();
    take_rows(closed_, o.closed_);
    take_rows(closed_files_, o.closed_files_);
    take_rows(closed_columns_, o.closed_columns_);
    take_rows(run_sets_, o.run_sets_);
    referenced_.insert(referenced_.end(), o.referenced_.begin(),
                       o.referenced_.end());
    dstd::Vector<std::uint32_t>().swap(o.referenced_);
    o.referenced_unique_ = 0;
    closed_bytes_ += o.closed_bytes_;
    o.closed_bytes_ = 0;
    note_referenced();
    return {};
}

dstd::Result<void> AggregationFold::write(trace::index::FileBuild& build) {
    if (written_) {
        if (write_error_) return *write_error_;
        return {};
    }
    if (!has_file_) {
        dstd::fatal(
            "an aggregation fold writes the data of one file, and has none");
    }
    if (error_) return *error_;
    close();
    if (error_) return *error_;
    put_rows(build);
    auto runs = put_run_sets_now(build);
    if (!runs) return runs;
    put_dictionary(build);
    finish_agg(build);
    return {};
}

coro::CoroTask<dstd::Result<void>> AggregationFold::write_on_claim(
    trace::index::Claim& held) {
    if (written_) {
        if (write_error_) co_return *write_error_;
        co_return dstd::Result<void>{};
    }
    written_ = true;
    if (!has_file_) {
        dstd::fatal(
            "an aggregation fold writes the data of one file, and has none");
    }
    if (!error_) {
        auto closed = co_await close_chunk_on(&held);
        if (closed) free_slots();
    }
    if (error_) {
        write_error_ = *error_;
        co_return *error_;
    }
    auto put = co_await put_closed(held.build(), &held);
    if (put) put = co_await put_run_sets(held.build(), &held, true);
    if (!put) {
        write_error_ = put.error();
        co_return put;
    }
    finish_agg(held.build());
    co_return dstd::Result<void>{};
}

void AggregationFold::write_through(trace::index::FileBuild& build) {
    through_ = &build;
    has_file_ = true;
}

void AggregationFold::put_rows(trace::index::FileBuild& build) {
    for (const Closed& closed : closed_)
        trace::index::put_agg_partial_value(
            build, closed.chunk, closed.key.cat, closed.key.name,
            closed.key.host, closed.key.extra,
            static_cast<std::uint8_t>(closed.key.kind), bytes_of(closed.value));
    for (const Closed& closed : closed_files_)
        trace::index::put_agg_file_partial_value(
            build, closed.chunk, closed.key.cat,
            static_cast<std::uint8_t>(closed.key.kind), bytes_of(closed.value));
    for (const ClosedColumns& closed : closed_columns_)
        trace::index::put_agg_chunk_columns_value(build, closed.chunk,
                                                  bytes_of(closed.value));
    release_closed();
}

void AggregationFold::put_dictionary(trace::index::FileBuild& build) {
    for (const std::uint32_t id : referenced_)
        trace::index::put_agg_dictionary_entry(build, id, texts_->resolve(id));
}

void AggregationFold::finish_agg(trace::index::FileBuild& build) {
    build.finish(trace::index::store::IndexExtension::Agg,
                 config_.params_hash());
    dstd::Vector<std::uint32_t>().swap(referenced_);
    referenced_unique_ = 0;
}

}  // namespace dftracer::utils::trace::index::schemas::dft::agg
