// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/timer.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/varint.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/scheduler/task_executor.h>
#include <dftracer/utils/store/engine_util.h>
#include <dftracer/utils/store/extent_size.h>
#include <dftracer/utils/store/writer.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <random>
#include <utility>

namespace dftracer::utils::store::engine {
namespace {

std::atomic<std::uint64_t> g_writer_serials{0};

void count_owned(std::int64_t delta) {
#if DFTRACER_UTILS_TEST_PROBES
    g_owned_copies.fetch_add(delta, std::memory_order_relaxed);
#else
    (void)delta;
#endif
}

using dftracer::utils::dstd::ByteView;

constexpr std::size_t SEGMENT_HEADER_BYTES = 20;

dstd::Unexpected<dstd::Error> invalid_error(dstd::StringView message) {
    return dstd::Unexpected<dstd::Error>(
        dstd::Error(dstd::Condition::InvalidArgument, message));
}

dstd::Unexpected<dstd::Error> closed_error() {
    return dstd::Unexpected<dstd::Error>(
        dstd::Error(WriterErrc::Closed, "store: the writer is closed"));
}

/// The bytes one writer may hold in extents when the caller names no quota: the
/// commits of four executor threads, counted in extents of the default size at
/// least, so a shrunk test extent size does not shrink the bound.
std::uint64_t default_extent_quota(coro::Executor& executor,
                                   std::uint32_t extent_size) {
    const std::uint64_t threads =
        std::max<std::uint64_t>(executor.concurrency(), 1);
    const std::uint64_t unit = std::max<std::uint64_t>(
        extent_size, common::constants::store::STORE_DEFAULT_EXTENT_BYTES);
    return std::max<std::uint64_t>(16, 4 * threads) * unit;
}

std::size_t encoded_entry_size(std::size_t key_size, std::uint64_t value_size) {
    const bool big = value_size > BIG_VALUE_BYTES;
    const std::uint64_t stored = big ? 20U : value_size;
    const std::uint64_t value_code =
        (static_cast<std::uint64_t>(stored) << 1U) | (big ? 1U : 0U);
    return dstd::varint_size(key_size) + dstd::varint_size(value_code) +
           key_size + static_cast<std::size_t>(stored);
}

bool same_name(dstd::StringView name, dstd::StringView other) {
    return name.size() == other.size() &&
           (other.empty() ||
            std::memcmp(name.data(), other.data(), other.size()) == 0);
}

dstd::Vector<std::uint8_t> copy_bytes(ByteView bytes) {
    dstd::Vector<std::uint8_t> out;
    if (bytes.empty()) return out;
    const auto* begin = reinterpret_cast<const std::uint8_t*>(bytes.data());
    out.insert(out.end(), begin, begin + bytes.size());
    return out;
}

struct SegmentSizer {
    std::size_t index_bytes = SEGMENT_HEADER_BYTES;
    std::size_t body_bytes = 0;
    std::size_t group_bytes = 0;
    bool have_group = false;

    void add(std::size_t key_size, std::size_t entry_bytes) {
        if (have_group && group_bytes + entry_bytes > GRANULE_BYTES) {
            group_bytes = 0;
            have_group = false;
        }
        if (!have_group) {
            index_bytes += 8U + dstd::varint_size(key_size) + key_size;
            have_group = true;
        }
        group_bytes += entry_bytes;
        body_bytes += entry_bytes;
    }

    std::size_t size() const {
        return dstd::bits::align_up(index_bytes + body_bytes, SEGMENT_ALIGN);
    }
};

std::uint64_t random_bits() {
    static std::atomic<std::uint64_t> counter{0};
    const auto now = dstd::steady_now_ns();
    std::uint64_t seed = static_cast<std::uint64_t>(now) ^
                         (static_cast<std::uint64_t>(::getpid()) << 32U) ^
                         reinterpret_cast<std::uintptr_t>(&seed) ^
                         (counter.fetch_add(1, std::memory_order_relaxed) *
                          dstd::hash::GOLDEN_RATIO);
    std::mt19937_64 rng(seed);
    return rng() ^ (rng() << 32U);
}

/// Frees a batch whose extent no write carried and releases the bytes it
/// charged, so no wait outlives the failure. A discard means a failed write or
/// a writer going away, so the count latches too.
void discard_batch(void* context) {
    auto* pending = static_cast<PendingBatch*>(context);
    if (pending->extents != nullptr) {
        pending->extents->release(pending->charged_bytes);
        pending->extents->latch();
    }
    delete pending;
}

NamespaceItem namespace_item(const NamespaceSpec& spec, NamespaceId id) {
    NamespaceItem item;
    item.local_id = id.value;
    item.name = spec.name;
    item.format_version = spec.format_version;
    item.fold_kind = static_cast<std::uint8_t>(spec.fold);
    item.codec = static_cast<std::uint8_t>(spec.codec);
    item.durable = spec.durable ? 1 : 0;
    item.shared = spec.shared ? 1 : 0;
    return item;
}

ScopeItem scope_item(const ScopeKey& key, std::uint32_t id) {
    ScopeItem item;
    item.local_id = id;
    item.kind = key.kind;
    item.paths.reserve(key.paths.size());
    for (const dstd::String& path : key.paths) item.paths.push_back(path);
    return item;
}

CopyItem copy_item(std::uint32_t copy_id, std::uint32_t namespace_id,
                   std::uint32_t scope_id, std::uint64_t params_hash,
                   std::uint64_t generation, CopyState state,
                   dstd::Vector<SourceStat> sources) {
    CopyItem item;
    item.local_id = copy_id;
    item.namespace_id = namespace_id;
    item.scope_id = scope_id;
    item.params_hash = params_hash;
    item.generation = generation;
    item.state = state;
    item.sources = std::move(sources);
    return item;
}

bool same_sources(dstd::Span<const SourceStat> a,
                  dstd::Span<const SourceStat> b) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (a[i].mtime != b[i].mtime || a[i].size != b[i].size ||
            a[i].hash != b[i].hash) {
            return false;
        }
    }
    return true;
}

std::atomic<WriterTestHook::SpaceSealedFn>& space_sealed_hook() {
    static std::atomic<WriterTestHook::SpaceSealedFn> hook{nullptr};
    return hook;
}

}  // namespace

void Writer::latch(const dstd::Error& error) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!latched_error_) latched_error_ = error;
}

void Writer::stop_locked(const dstd::Error& error) {
    if (!latched_error_) latched_error_ = error;
    committer_.latch(error);
    // The extent writer never releases the bytes it still holds, so a wait for
    // them has to end here.
    extent_bytes_.latch();
}

dstd::Optional<dstd::Error> Writer::failure_locked() {
    if (extents_.failed() && !committer_.failed()) {
        stop_locked(extents_.error());
    }
    if (committer_.failed()) return committer_.error();
    return latched_error_;
}

dstd::Optional<dstd::Error> Writer::latched() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return latched_error_;
}

dstd::Expected<void, dstd::Error> Writer::status() const {
    if (committer_.failed()) {
        return dstd::Unexpected<dstd::Error>(committer_.error());
    }
    if (extents_.failed()) {
        return dstd::Unexpected<dstd::Error>(extents_.error());
    }
    if (auto error = latched()) return dstd::Unexpected<dstd::Error>(*error);
    return {};
}

dstd::Expected<void, dstd::Error> Writer::not_ended() const {
    if (!ended_.load(std::memory_order_acquire)) return {};
    if (committer_.failed()) {
        return dstd::Unexpected<dstd::Error>(committer_.error());
    }
    return closed_error();
}

dstd::Expected<void, dstd::Error> Writer::latch_failure(
    dstd::Expected<void, dstd::Error> written) {
    if (!written) {
        committer_.latch(written.error());
        extent_bytes_.latch();
    }
    return written;
}

std::uint64_t Writer::admit_locked() {
    admitted_numbers_.push_back(++admit_number_);
    return admit_number_;
}

bool Writer::landed_locked(const LandWait& wait) const {
    // The numbers are in order, so the oldest one decides.
    return admitted_numbers_.empty() ||
           admitted_numbers_.front() > wait.through;
}

void Writer::land(std::uint64_t number) {
    dstd::Vector<dstd::SharedPtr<coro::AsyncEvent>> wake;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto at = std::find(admitted_numbers_.begin(),
                                  admitted_numbers_.end(), number);
        if (at != admitted_numbers_.end()) admitted_numbers_.erase(at);
        std::size_t kept = 0;
        for (LandWait& wait : land_waits_) {
            if (landed_locked(wait)) {
                wake.push_back(std::move(wait.event));
            } else {
                land_waits_[kept++] = std::move(wait);
            }
        }
        land_waits_.resize(kept);
    }
    for (const auto& event : wake) event->set();
}

coro::CoroTask<void> Writer::wait_landed() {
    LandWait wait;
    wait.through = UINT64_MAX;
    auto waiting = wait_for(std::move(wait));
    co_await waiting;
}

coro::CoroTask<void> Writer::wait_admitted() {
    LandWait wait;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (admitted_numbers_.empty()) co_return;
        wait.through = admit_number_;
    }
    auto waiting = wait_for(std::move(wait));
    co_await waiting;
}

coro::CoroTask<void> Writer::wait_for(LandWait wait) {
    dstd::SharedPtr<coro::AsyncEvent> event;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!landed_locked(wait)) {
            event = dstd::make_shared<coro::AsyncEvent>();
            wait.event = event;
            land_waits_.push_back(std::move(wait));
        }
    }
    if (!event) co_return;
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_land_wait_probe.load(std::memory_order_acquire)) {
        probe();
    }
#endif
    // A named awaitable: GCC 12.1 destroys a co_await temporary that has a
    // non-trivial destructor twice.
    auto waiting = event->wait();
    co_await waiting;
}

void Writer::settle_floor_locked(std::uint32_t namespace_id,
                                 std::uint32_t scope_id, std::uint64_t floor) {
    CopyEntry* entry = find_copy(namespace_id, scope_id);
    if (entry != nullptr) settle_entry_locked(*entry, floor);
}

void Writer::settle_entry_locked(CopyEntry& entry, std::uint64_t floor) {
    if (!entry.live || !entry.floor_pending) return;
    entry.generation = std::max(entry.generation, floor + 1U);
    entry.highest_generation =
        std::max(entry.highest_generation, entry.generation);
    entry.floor_pending = false;
    decided_.insert_or_assign(entry.copy_id, entry.generation);
}

dstd::Expected<std::uint64_t, dstd::Error> Writer::decide_generation(
    void* context, const PendingBatch& batch,
    dstd::Span<const ResolvedFloor> floors, std::size_t& next) {
    auto* writer = static_cast<Writer*>(context);
    const std::uint32_t copy_id = batch.copy_item.local_id;
    std::lock_guard<std::mutex> lock(writer->mutex_);
    const auto decided = writer->decided_.find(copy_id);
    if (decided != writer->decided_.end()) return decided->second;
    CopyEntry* entry = writer->find_copy(batch.namespace_id, batch.scope_id);
    if (entry == nullptr || entry->copy_id != copy_id ||
        !entry->floor_pending) {
        return batch.copy_item.generation;
    }
    std::size_t at = next;
    if (at >= floors.size() || floors[at].copy_id != copy_id) {
        at = static_cast<std::size_t>(
            dstd::lower_bound(floors.begin(), floors.end(), copy_id,
                              [](const ResolvedFloor& item, std::uint32_t id) {
                                  return item.copy_id < id;
                              }) -
            floors.begin());
    }
    if (at == floors.size() || floors[at].copy_id != copy_id) {
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            dstd::Condition::Internal,
            "store: a record names a copy whose floor its fence did not "
            "read"));
    }
    next = at + 1;
    writer->settle_entry_locked(*entry, floors[at].floor);
    return entry->generation;
}

dstd::Expected<void, dstd::Error> Writer::read_floors(
    std::uint64_t cutoff, FloorRead read, dstd::Vector<ResolvedFloor>& out) {
    struct Visit {
        Writer* writer;
        FloorRead read;
        dstd::Vector<ResolvedFloor>* out;
        std::uint64_t serial;
        // Reused for every copy, so a read makes no new strings.
        NamespaceSpec spec;
        ScopeKey scope;
        dstd::Optional<dstd::Error> error;
    };
    Visit visit{this, read,
                &out, floor_visits_.fetch_add(1, std::memory_order_relaxed) + 1,
                {},   {},
                {}};
    const auto one = [](void* context, const PendingBatch& batch) {
        auto* self = static_cast<Visit*>(context);
        if (self->error) return;
        const std::uint32_t copy_id = batch.copy_item.local_id;
        Writer& writer = *self->writer;
        {
            std::lock_guard<std::mutex> lock(writer.mutex_);
            CopyEntry* entry =
                writer.find_copy(batch.namespace_id, batch.scope_id);
            if (entry == nullptr || entry->copy_id != copy_id ||
                !entry->floor_pending || entry->floor_visit == self->serial) {
                return;
            }
            if (writer.decided_.find(copy_id) != writer.decided_.end()) return;
            const NamespaceEntry* namespace_entry =
                writer.find_namespace(batch.namespace_id);
            if (namespace_entry == nullptr) return;
            // The batches of one copy share its namespace and scope, so the
            // first one names it for all.
            entry->floor_visit = self->serial;
            self->spec = namespace_entry->spec;
        }
        self->scope.kind = batch.scope_item.kind;
        self->scope.paths = batch.scope_item.paths;
        auto floor = self->read(self->spec, self->scope);
        if (!floor) {
            self->error = floor.error();
            return;
        }
        self->out->push_back(ResolvedFloor{copy_id, *floor});
    };
    committer_.visit_floor_pending(cutoff, +one, &visit);
    if (visit.error) return dstd::Unexpected<dstd::Error>(*visit.error);
    return {};
}

dstd::Expected<dstd::UniquePtr<Writer>, dstd::Error> Writer::create(
    dstd::PathView dir, TaskExecutor& executor, const WriterOptions& options,
    const dstd::File* held) {
    if (!executor.has_io_backend()) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::InvalidArgument,
                        "store writer needs an executor with an I/O backend"));
    }

    std::uint32_t extent_size = 0;
    if (options.extent_size) {
        auto chosen = choose_extent_size(0, options.extent_size);
        if (!chosen) return dstd::Unexpected<dstd::Error>(chosen.error());
        extent_size = *chosen;
    } else {
        auto chosen = extent_size_for(dir);
        if (!chosen) return dstd::Unexpected<dstd::Error>(chosen.error());
        extent_size = *chosen;
    }

    std::uint64_t extent_quota = 0;
    if (options.extent_quota_bytes) {
        extent_quota = *options.extent_quota_bytes;
        if (extent_quota == 0) {
            return dstd::Unexpected<dstd::Error>(dstd::Error(
                dstd::Condition::InvalidArgument, "extent quota is zero"));
        }
    } else {
        extent_quota = default_extent_quota(executor, extent_size);
    }

    // Charged to the current pool, so a caller that builds a writer inside its
    // own pool bounds the extent memory with that pool's limit.
    auto extent_pool = memory::detail::current_pool().child(
        "index store writer", memory::PoolKind::Scratch, memory::Limits{});
    if (!extent_pool) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::Internal,
                        "no pool for the writer's extent bytes"));
    }

    auto snapshot = Snapshot::open(dir);
    if (!snapshot) return dstd::Unexpected<dstd::Error>(snapshot.error());

    auto listed = snapshot->generations();
    if (!listed) return dstd::Unexpected<dstd::Error>(listed.error());
    dstd::Vector<ScopeGeneration> generations = std::move(*listed);
    std::sort(generations.begin(), generations.end(),
              [](const ScopeGeneration& a, const ScopeGeneration& b) {
                  const int by_name =
                      a.namespace_name.compare(b.namespace_name);
                  if (by_name != 0) return by_name < 0;
                  if (a.format_version != b.format_version) {
                      return a.format_version < b.format_version;
                  }
                  return compare_scopes(a.scope, b.scope) < 0;
              });

    dstd::String name =
        data_file_name(options.host, static_cast<std::uint32_t>(::getpid()),
                       random_bits(), options.label);
    dstd::Path path = dir / name;
    auto file = DataFileWriter::create(path, extent_size, options.host,
                                       options.label, held);
    if (!file) return dstd::Unexpected<dstd::Error>(file.error());

    auto writer = dstd::make_unique<Writer>(
        std::move(name), std::move(path), extent_size, std::move(generations),
        std::move(*file), std::move(extent_pool), extent_quota, executor,
        options);
    writer->committer_.start();
    return writer;
}

Writer::Writer(dstd::String name, dstd::Path path, std::uint32_t extent_size,
               dstd::Vector<ScopeGeneration> generations, DataFileWriter file,
               memory::PoolHandle extent_pool, std::uint64_t extent_quota,
               TaskExecutor& executor, const WriterOptions& options)
    : file_(std::move(file)),
      committer_(file_, executor, options.commit_bytes, options.commit_interval,
                 options.gate,
                 GenerationSource{&Writer::decide_generation, this}),
      extent_pool_(std::move(extent_pool)),
      extent_bytes_(extent_quota, *extent_pool_.get()),
      extents_(file_, executor.io_backend(), executor, extent_size,
               &Writer::wrote_extent, this, &discard_batch,
               &Writer::extents_idle),
      name_(std::move(name)),
      path_(std::move(path)),
      serial_(g_writer_serials.fetch_add(1, std::memory_order_relaxed) + 1),
      extent_size_(extent_size),
      generations_(std::move(generations)),
      deferred_floors_(options.deferred_floors) {}

Writer::~Writer() {
    std::int64_t owned = 0;
    for (const auto& held : builds_)
        owned += static_cast<std::int64_t>(held.second.size());
    count_owned(-owned);
    if (!closed_.load(std::memory_order_acquire)) {
        // A writer dropped without close has no caller to report to.
        extents_.seal_all().discard();
        extents_.wait_idle().discard();
    }
}

DataFileWriter& WriterTestHook::file(Writer& writer) { return writer.file_; }

void WriterTestHook::set_space_sealed(SpaceSealedFn fn) {
    space_sealed_hook().store(fn, std::memory_order_release);
}

WriterExtentsCounters WriterTestHook::extents(const Writer& writer) {
    return writer.extent_bytes_.counters();
}

bool WriterTestHook::locked(const Writer& writer) {
    std::unique_lock<std::mutex> lock(writer.mutex_, std::try_to_lock);
    return !lock.owns_lock();
}

std::size_t WriterTestHook::scopes(const Writer& writer) {
    std::lock_guard<std::mutex> lock(writer.mutex_);
    return writer.scopes_.size();
}

Writer::NamespaceEntry* Writer::find_namespace(std::uint32_t id) {
    for (NamespaceEntry& entry : namespaces_) {
        if (entry.id.value == id) return &entry;
    }
    return nullptr;
}

Writer::NamespaceEntry* Writer::find_namespace(dstd::StringView name) {
    for (NamespaceEntry& entry : namespaces_) {
        if (same_name(entry.spec.name, name)) return &entry;
    }
    return nullptr;
}

Writer::ScopeEntry* Writer::find_scope(const ScopeKey& scope) {
    const auto at = scopes_.find(scope);
    return at == scopes_.end() ? nullptr : at->second.get();
}

Writer::ScopeEntry* Writer::add_scope(const ScopeKey& scope) {
    auto entry = dstd::make_unique<ScopeEntry>();
    entry->id = next_scope_id_++;
    return scopes_.emplace(scope, std::move(entry)).first->second.get();
}

Writer::CopyEntry* Writer::find_copy(std::uint32_t namespace_id,
                                     std::uint32_t scope_id) {
    const auto at = copies_.find(copy_key(namespace_id, scope_id));
    return at == copies_.end() ? nullptr : at->second.get();
}

Writer::CopyEntry* Writer::add_copy(NamespaceId id, std::uint32_t scope_id,
                                    std::uint64_t generation, bool live) {
    auto entry = dstd::make_unique<CopyEntry>();
    entry->copy_id = next_copy_id_++;
    entry->generation = generation;
    entry->highest_generation = generation;
    entry->live = live;
    return copies_.emplace(copy_key(id.value, scope_id), std::move(entry))
        .first->second.get();
}

Writer::CopyEntry* Writer::find_or_add_copy(const NamespaceSpec& spec,
                                            NamespaceId id,
                                            const ScopeKey& scope,
                                            std::uint32_t scope_id) {
    CopyEntry* entry = find_copy(id.value, scope_id);
    if (entry != nullptr && entry->live) return entry;
    if (entry != nullptr) {
        const std::uint64_t generation = entry->highest_generation + 1U;
        entry->copy_id = next_copy_id_++;
        entry->generation = generation;
        entry->highest_generation = generation;
        entry->live = true;
        entry->params_hash = 0;
        entry->sources.clear();
        entry->announced = false;
        return entry;
    }
    return add_copy(id, scope_id, generation_of(spec, scope) + 1U, true);
}

Writer::CopyEntry* Writer::find_build_copy(std::uint64_t build,
                                           std::uint64_t key) {
    const auto at = builds_.find(build);
    if (at == builds_.end()) return nullptr;
    for (auto& [held, entry] : at->second) {
        if (held == key) return entry.get();
    }
    return nullptr;
}

Writer::CopyEntry* Writer::add_build_copy(const NamespaceEntry& namespace_entry,
                                          const ScopeEntry& scope_entry,
                                          const ScopeKey& scope,
                                          std::uint64_t build) {
    CopyEntry* main = find_copy(namespace_entry.id.value, scope_entry.id);
    if (main == nullptr) {
        main = add_copy(namespace_entry.id, scope_entry.id,
                        generation_of(namespace_entry.spec, scope), false);
    }
    auto entry = dstd::make_unique<CopyEntry>();
    entry->copy_id = next_copy_id_++;
    entry->generation = ++main->highest_generation;
    entry->highest_generation = entry->generation;
    ++main->staged;
    auto& owned = builds_[build];
    owned.emplace_back(copy_key(namespace_entry.id.value, scope_entry.id),
                       std::move(entry));
    count_owned(1);
    return owned.back().second.get();
}

void Writer::end_build_copy_locked(std::uint64_t build, std::uint64_t key) {
    const auto at = builds_.find(build);
    if (at == builds_.end()) return;
    auto& owned = at->second;
    const auto held =
        std::find_if(owned.begin(), owned.end(),
                     [key](const auto& entry) { return entry.first == key; });
    if (held == owned.end()) return;
    owned.erase(held);
    --copies_.find(key)->second->staged;
    count_owned(-1);
    if (owned.empty()) builds_.erase(at);
}

void Writer::abandon(std::uint64_t build) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto at = builds_.find(build);
    if (at == builds_.end()) return;
    for (const auto& held : at->second)
        --copies_.find(held.first)->second->staged;
    count_owned(-static_cast<std::int64_t>(at->second.size()));
    builds_.erase(at);
}

std::uint64_t Writer::generation_of(const NamespaceSpec& spec,
                                    const ScopeKey& scope) const {
    const auto at = std::lower_bound(
        generations_.begin(), generations_.end(), spec,
        [&scope](const ScopeGeneration& entry, const NamespaceSpec& wanted) {
            const int by_name = entry.namespace_name.compare(wanted.name);
            if (by_name != 0) return by_name < 0;
            if (entry.format_version != wanted.format_version) {
                return entry.format_version < wanted.format_version;
            }
            return compare_scopes(entry.scope, scope) < 0;
        });
    if (at == generations_.end() || at->namespace_name != spec.name ||
        at->format_version != spec.format_version ||
        compare_scopes(at->scope, scope) != 0) {
        return 0;
    }
    return at->generation;
}

dstd::Expected<NamespaceId, dstd::Error> Writer::add_namespace(
    const NamespaceSpec& spec) {
    if (closed_.load(std::memory_order_acquire)) return closed_error();
    if (spec.name.empty())
        return invalid_error("store: a namespace needs a name");

    std::lock_guard<std::mutex> lock(mutex_);
    if (auto failed = failure_locked()) {
        return dstd::Unexpected<dstd::Error>(*failed);
    }
    const dstd::StringView name(spec.name.data(), spec.name.size());
    NamespaceEntry* existing = find_namespace(name);
    if (existing != nullptr) {
        if (existing->spec == spec) return existing->id;
        return invalid_error(
            "store: the namespace is registered again with another spec");
    }
    NamespaceEntry entry;
    entry.id.value = next_namespace_id_++;
    entry.spec = spec;
    namespaces_.push_back(std::move(entry));
    return namespaces_.back().id;
}

Batch Writer::batch(NamespaceId namespace_id, const ScopeKey& scope,
                    std::uint64_t params_hash,
                    const dstd::Vector<SourceStat>* sources) {
    Batch batch;
    batch.writer_serial_ = serial_;
    batch.namespace_id_ = namespace_id.value;
    batch.scope_ = scope;
    batch.params_hash_ = params_hash;
    if (sources != nullptr) {
        batch.sources_ = *sources;
        if (batch.sources_.size() != scope.paths.size()) {
            batch.record_error(dstd::Condition::InvalidArgument);
        }
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const NamespaceEntry* entry = find_namespace(namespace_id.value);
    if (entry == nullptr) {
        batch.record_error(dstd::Condition::InvalidArgument);
        return batch;
    }
    batch.fold_ = entry->spec.fold;
    return batch;
}

Batch Writer::building_batch(NamespaceId namespace_id, const ScopeKey& scope,
                             std::uint64_t build) {
    Batch batch = this->batch(namespace_id, scope, build, nullptr);
    batch.building_ = true;
    if (build == 0) batch.record_error(dstd::Condition::InvalidArgument);
    return batch;
}

namespace {

dstd::Expected<void, dstd::Error> shape_error(
    dstd::Span<const CopyChange> changes) {
    for (const CopyChange& change : changes) {
        if (change.scope == nullptr ||
            (change.kind == ChangeKind::Ready && change.sources != nullptr &&
             change.sources->size() != change.scope->paths.size())) {
            return invalid_error(
                "store: a copy change has no scope or its sources do not match "
                "the scope");
        }
    }
    return {};
}

}  // namespace

dstd::Expected<void, dstd::Error> Writer::check_locked(
    dstd::Span<const CopyChange> changes,
    dstd::Vector<NamespaceEntry*>* namespaces,
    dstd::Vector<ScopeEntry*>* scopes, dstd::Vector<CopyEntry*>* copies) {
    dstd::HashSet<std::uint64_t> seen;
    for (const CopyChange& change : changes) {
        NamespaceEntry* namespace_entry =
            find_namespace(change.namespace_id.value);
        if (namespace_entry == nullptr)
            return invalid_error(
                "store: a copy change names a namespace that is not "
                "registered");
        ScopeEntry* scope_entry = find_scope(*change.scope);
        CopyEntry* copy_entry = nullptr;
        if (change.kind == ChangeKind::Ready) {
            if (scope_entry != nullptr) {
                copy_entry = find_build_copy(
                    change.build,
                    copy_key(change.namespace_id.value, scope_entry->id));
            }
            if (copy_entry == nullptr) {
                return invalid_error(
                    "store: a copy change publishes a copy that is not "
                    "being built");
            }
        } else if (scope_entry == nullptr) {
            scope_entry = add_scope(*change.scope);
        }
        if (!seen.insert(copy_key(change.namespace_id.value, scope_entry->id))
                 .second) {
            return invalid_error("store: two copy changes name the same copy");
        }
        if (namespaces != nullptr) {
            namespaces->push_back(namespace_entry);
            scopes->push_back(scope_entry);
            copies->push_back(copy_entry);
        }
    }
    return {};
}

dstd::Expected<void, dstd::Error> Writer::check(
    dstd::Span<const CopyChange> changes) {
    auto shaped = shape_error(changes);
    if (!shaped) return shaped;
    std::lock_guard<std::mutex> lock(mutex_);
    return check_locked(changes, nullptr, nullptr, nullptr);
}

void Writer::raise_locked(const NamespaceEntry& namespace_entry,
                          const ScopeEntry& scope_entry, const ScopeKey& scope,
                          std::uint64_t floor) {
    CopyEntry* entry = find_copy(namespace_entry.id.value, scope_entry.id);
    if (entry == nullptr) {
        add_copy(namespace_entry.id, scope_entry.id,
                 std::max(generation_of(namespace_entry.spec, scope), floor),
                 false);
        return;
    }
    entry->highest_generation = std::max(entry->highest_generation, floor);
    settle_floor_locked(namespace_entry.id.value, scope_entry.id, floor);
}

void Writer::raise_generation(NamespaceId namespace_id, const ScopeKey& scope,
                              std::uint64_t floor) {
    std::lock_guard<std::mutex> lock(mutex_);
    NamespaceEntry* namespace_entry = find_namespace(namespace_id.value);
    if (namespace_entry == nullptr) return;
    ScopeEntry* scope_entry = find_scope(scope);
    if (scope_entry == nullptr) scope_entry = add_scope(scope);
    raise_locked(*namespace_entry, *scope_entry, scope, floor);
}

bool Writer::has_published(NamespaceId namespace_id, const ScopeKey& scope) {
    std::lock_guard<std::mutex> lock(mutex_);
    const NamespaceEntry* namespace_entry = find_namespace(namespace_id.value);
    if (namespace_entry == nullptr) return false;
    const ScopeEntry* scope_entry = find_scope(scope);
    const CopyEntry* entry =
        scope_entry == nullptr ? nullptr
                               : find_copy(namespace_id.value, scope_entry->id);
    // A building copy raises only the highest generation of the entry.
    return (entry != nullptr
                ? entry->generation
                : generation_of(namespace_entry->spec, scope)) != 0;
}

Writer::CopyEntry* Writer::live_entry_locked(std::uint32_t namespace_id,
                                             const ScopeKey& scope) {
    ScopeEntry* scope_entry = find_scope(scope);
    if (scope_entry == nullptr) return nullptr;
    CopyEntry* entry = find_copy(namespace_id, scope_entry->id);
    return entry != nullptr && entry->live ? entry : nullptr;
}

dstd::Optional<std::uint32_t> Writer::live_copy(NamespaceId namespace_id,
                                                const ScopeKey& scope,
                                                bool* unannounced) {
    std::lock_guard<std::mutex> lock(mutex_);
    const CopyEntry* entry = live_entry_locked(namespace_id.value, scope);
    if (entry == nullptr) return dstd::nullopt;
    if (unannounced != nullptr) *unannounced = entry->floor_pending;
    return entry->copy_id;
}

bool Writer::stages(NamespaceId namespace_id, const ScopeKey& scope,
                    std::uint64_t build) {
    std::lock_guard<std::mutex> lock(mutex_);
    ScopeEntry* scope_entry = find_scope(scope);
    return scope_entry != nullptr &&
           find_build_copy(
               build, copy_key(namespace_id.value, scope_entry->id)) != nullptr;
}

dstd::Expected<void, dstd::Error> Writer::apply(
    dstd::Span<const CopyChange> changes, std::uint64_t tag) {
    if (closed_.load(std::memory_order_acquire)) return closed_error();
    auto shaped = shape_error(changes);
    if (!shaped) return shaped;
    dstd::Vector<QueuedChange> queued;
    queued.reserve(changes.size());
    std::uint64_t admission = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (auto failed = failure_locked()) {
            return dstd::Unexpected<dstd::Error>(*failed);
        }
        if (closed_.load(std::memory_order_acquire)) return closed_error();
        dstd::Vector<NamespaceEntry*> namespaces;
        dstd::Vector<ScopeEntry*> scopes;
        dstd::Vector<CopyEntry*> copies;
        namespaces.reserve(changes.size());
        scopes.reserve(changes.size());
        copies.reserve(changes.size());
        auto checked = check_locked(changes, &namespaces, &scopes, &copies);
        if (!checked) return checked;
        for (std::size_t i = 0; i < changes.size(); ++i) {
            // The floor came from the fence, so it also decides a deferred
            // copy of the scope before the change moves past it.
            settle_floor_locked(namespaces[i]->id.value, scopes[i]->id,
                                changes[i].generation_floor);
            if (changes[i].generation_floor == 0) continue;
            raise_locked(*namespaces[i], *scopes[i], *changes[i].scope,
                         changes[i].generation_floor);
        }
        for (std::size_t i = 0; i < changes.size(); ++i) {
            const CopyChange& change = changes[i];
            PendingBatch* batch = nullptr;
            switch (change.kind) {
                case ChangeKind::Ready:
                    batch = publish_locked(*namespaces[i], *scopes[i],
                                           *copies[i], *change.scope, change);
                    break;
                case ChangeKind::Failed:
                    batch = fail_locked(*namespaces[i], *scopes[i],
                                        *change.scope, change.params_hash);
                    break;
                case ChangeKind::Dropped:
                    batch =
                        drop_locked(*namespaces[i], *scopes[i], *change.scope);
                    break;
            }
            queued.push_back(
                QueuedChange{batch, change.kind == ChangeKind::Dropped});
            if (change.replaces_older) {
#if DFTRACER_UTILS_TEST_PROBES
                g_hiding_publishes.fetch_add(1, std::memory_order_relaxed);
#endif
                auto* hides =
                    new_pending(*namespaces[i], *scopes[i], *change.scope);
                hides->copy_item.local_id = 0;
                hides->copy_item.generation = batch->copy_item.generation;
                queued.push_back(QueuedChange{hides, true});
            }
        }
        for (std::size_t i = 0; i < changes.size(); ++i) {
            end_build_copy_locked(
                changes[i].build,
                copy_key(changes[i].namespace_id.value, scopes[i]->id));
        }
        admission = admit_locked();
    }
    for (const QueuedChange& change : queued) change.batch->tag = tag;
    committer_.on_changes(
        dstd::Span<const QueuedChange>(queued.data(), queued.size()));
    land(admission);
    return {};
}

void Writer::name_pending(PendingBatch& pending,
                          const NamespaceEntry& namespace_entry,
                          const ScopeEntry& scope_entry) {
    pending.namespace_id = namespace_entry.id.value;
    pending.namespace_item =
        namespace_item(namespace_entry.spec, namespace_entry.id);
    pending.scope_id = scope_entry.id;
    pending.durable = namespace_entry.spec.durable;
}

PendingBatch* Writer::new_pending(const NamespaceEntry& namespace_entry,
                                  const ScopeEntry& scope_entry,
                                  const ScopeKey& scope) {
    auto* pending = new PendingBatch;
    name_pending(*pending, namespace_entry, scope_entry);
    pending->scope_item = scope_item(scope, scope_entry.id);
    return pending;
}

std::uint64_t Writer::retire_copy_locked(const NamespaceEntry& namespace_entry,
                                         const ScopeEntry& scope_entry,
                                         const ScopeKey& scope) {
    CopyEntry* existing = find_copy(namespace_entry.id.value, scope_entry.id);
    const std::uint64_t highest =
        existing != nullptr ? existing->highest_generation
                            : generation_of(namespace_entry.spec, scope);
    const std::uint64_t generation = highest + 1U;
    if (existing == nullptr) {
        add_copy(namespace_entry.id, scope_entry.id, generation, false);
    } else {
        existing->live = false;
        existing->generation = generation;
        existing->highest_generation = generation;
    }
    return generation;
}

PendingBatch* Writer::publish_locked(const NamespaceEntry& namespace_entry,
                                     const ScopeEntry& scope_entry,
                                     const CopyEntry& built,
                                     const ScopeKey& scope,
                                     const CopyChange& change) {
    // add_build_copy made the scope's entry, which keeps the generations.
    CopyEntry& current = *find_copy(namespace_entry.id.value, scope_entry.id);
    current.copy_id = built.copy_id;
    current.generation = ++current.highest_generation;
    current.params_hash = change.params_hash;
    current.sources.clear();
    if (change.sources != nullptr) current.sources = *change.sources;
    current.live = true;
    current.announced = true;

    auto* batch = new_pending(namespace_entry, scope_entry, scope);
    batch->copy_item =
        copy_item(current.copy_id, namespace_entry.id.value, scope_entry.id,
                  current.params_hash, current.generation, CopyState::Ready,
                  current.sources);
    batch->publish = true;
    return batch;
}

PendingBatch* Writer::fail_locked(const NamespaceEntry& namespace_entry,
                                  const ScopeEntry& scope_entry,
                                  const ScopeKey& scope,
                                  std::uint64_t params_hash) {
    const std::uint64_t generation =
        retire_copy_locked(namespace_entry, scope_entry, scope);
    auto* pending = new_pending(namespace_entry, scope_entry, scope);
    // A failed copy is a new copy id, so it is announced on its own.
    pending->copy_item =
        copy_item(next_copy_id_++, namespace_entry.id.value, scope_entry.id,
                  params_hash, generation, CopyState::Failed, {});
    return pending;
}

PendingBatch* Writer::drop_locked(const NamespaceEntry& namespace_entry,
                                  const ScopeEntry& scope_entry,
                                  const ScopeKey& scope) {
    const std::uint64_t generation =
        retire_copy_locked(namespace_entry, scope_entry, scope);
    auto* pending = new_pending(namespace_entry, scope_entry, scope);
    // A drop announces no copy: its generation is all the committer needs.
    pending->copy_item.local_id = 0;
    pending->copy_item.generation = generation;
    return pending;
}

BigRef Writer::place_big(void* context, ByteView value) {
    auto* placement = static_cast<BigPlacement*>(context);
    auto placed = placement->writer->file_.append_big(value);
    if (!placed) {
        placement->writer->latch(placed.error());
        return BigRef{};
    }
    placement->runs->push_back(*placed);
    return BigRef{placed->offset, placed->length, placed->crc};
}

void Writer::extents_idle(void* context) {
    static_cast<Writer*>(context)->extent_bytes_.nudge();
}

void Writer::wrote_extent(void* context, WrittenExtent&& extent) {
    auto* writer = static_cast<Writer*>(context);
    std::uint64_t bytes = 0;
    for (const ExtentSegment& segment : extent.segments)
        bytes += segment.length;
    writer->extent_bytes_.release(bytes);
    writer->committer_.on_extent(std::move(extent));
}

void Writer::size_segment(const Batch& batch, GroupMember& member) {
    if (batch.entries_.empty()) return;
    const auto key_of = [&batch](std::size_t index) {
        return batch.entries_[index].key;
    };

    dstd::Vector<std::size_t>& order = member.order;
    order.resize(batch.entries_.size());
    for (std::size_t i = 0; i < order.size(); ++i) order[i] = i;
    const auto before = [&key_of](std::size_t a, std::size_t b) {
        const int cmp = compare_bytes(key_of(a), key_of(b));
        if (cmp != 0) return cmp < 0;
        return a < b;
    };
    if (!std::is_sorted(order.begin(), order.end(), before)) {
        std::sort(order.begin(), order.end(), before);
    }

    SegmentSizer sizer;
    for (std::size_t i = 0; i < order.size();) {
        std::size_t end = i + 1U;
        while (end < order.size() &&
               compare_bytes(key_of(order[end]), key_of(order[i])) == 0) {
            ++end;
        }
        const std::size_t key_size = key_of(order[i]).size();
        std::uint64_t value_size = 8;
        if (batch.fold_ == FoldKind::Concat) {
            value_size = 0;
            for (std::size_t at = i; at < end; ++at) {
                value_size += batch.entries_[order[at]].value.size();
            }
        } else if (batch.fold_ == FoldKind::None ||
                   batch.fold_ == FoldKind::Last) {
            value_size = batch.entries_[order[end - 1U]].value.size();
        }
        sizer.add(key_size, encoded_entry_size(key_size, value_size));
        member.has_big = member.has_big || value_size > BIG_VALUE_BYTES;
        i = end;
    }
    member.length = sizer.size();
}

dstd::Expected<void, dstd::Error> Writer::plan_segment(const Batch& batch,
                                                       GroupMember& member) {
    if (member.length == 0) return {};
    SegmentBuilder& builder = member.builder;
    for (const std::size_t index : member.order) {
        const Batch::Entry& entry = batch.entries_[index];
        builder.add_ref(entry.key, entry.value);
    }
    member.order = dstd::Vector<std::size_t>();
    BigPlacement placement{this, &member.big_runs};
    auto planned =
        builder.plan(fold_fn(batch.fold_), &Writer::place_big, &placement);
    if (!planned) return dstd::Unexpected<dstd::Error>(planned.error());
    if (*planned != member.length) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::Internal,
                        "store segment size differs from its plan"));
    }
    member.first_key = copy_bytes(builder.first_key());
    member.last_key = copy_bytes(builder.last_key());
    return {};
}

dstd::Expected<void, dstd::Error> Writer::group_error(
    dstd::Span<const Batch> group) {
    if (extents_.failed() || committer_.failed()) {
        std::lock_guard<std::mutex> lock(mutex_);
        return dstd::Unexpected<dstd::Error>(*failure_locked());
    }
    for (const Batch& batch : group) {
        if (batch.writer_serial_ != serial_)
            return invalid_error("store: the batch was made by another writer");
        if (batch.error_) return dstd::Unexpected<dstd::Error>(*batch.error_);
        if (batch.building_ != group[0].building_) {
            return invalid_error(
                "store: a group holds both building and plain batches");
        }
    }
    return {};
}

dstd::Expected<void, dstd::Error> Writer::build_group(
    dstd::Span<const Batch> group, PreparedGroup& out) {
    if (closed_.load(std::memory_order_acquire)) return closed_error();
    if (auto refused = group_error(group); !refused) return refused;
    if (group.empty()) return {};
    if (!group[0].building_) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (auto failed = failure_locked()) {
            return dstd::Unexpected<dstd::Error>(*failed);
        }
        for (const Batch& batch : group) {
            if (find_namespace(batch.namespace_id_) == nullptr) {
                return invalid_error(
                    "store: a batch names a namespace that is not registered");
            }
        }
    }

    out.owner_ = this;
    out.members_.resize(group.size());
    const dstd::Span<GroupMember> members = out.members_.span();
    std::uint64_t charged = 0;
    bool has_big = false;
    for (std::size_t i = 0; i < group.size(); ++i) {
        size_segment(group[i], members[i]);
        const auto length = static_cast<std::uint64_t>(members[i].length);
        if (length > EXTENT_MAX_RAW_BYTES - charged) {
            return invalid_error("store: a commit holds more than 1 GiB");
        }
        charged += length;
        has_big = has_big || members[i].has_big;
    }
    if (charged == 0) return {};

    // Charged before the seal places big values and before any id is
    // assigned, so a Busy or OverCap commit changes no writer state.
    const WriterExtents::Take took = extent_bytes_.take(charged);
    if (took == WriterExtents::Take::Busy) return busy_error();
    if (took == WriterExtents::Take::OverCap) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::OutOfMemory,
                        "store: the hard memory cap refused a segment"));
    }
    out.charged_ = charged;

    // Big values go to the data file now, so they count as an admitted
    // batch: a flush or a close waits for them, and none starts after
    // the close flag.
    if (has_big) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_.load(std::memory_order_acquire)) return closed_error();
            out.admission_ = admit_locked();
        }
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe = g_big_write_probe.load(std::memory_order_acquire)) {
            probe();
        }
#endif
    }
    dstd::Expected<void, dstd::Error> planned;
    for (std::size_t i = 0; planned && i < group.size(); ++i) {
        planned = plan_segment(group[i], members[i]);
    }
    if (auto error = latched()) return dstd::Unexpected<dstd::Error>(*error);
    return planned;
}

dstd::Expected<void, dstd::Error> Writer::check_group_locked(
    dstd::Span<const Batch> group, dstd::Span<GroupMember> members) {
    // The batch of this group that starts each copy, by copy_key. Made for the
    // first one only, because an empty map holds a heap block.
    dstd::Optional<dstd::HashMap<std::uint64_t, const Batch*>> starts;
    // The same for a scope with no id yet, by namespace and scope.
    dstd::Optional<
        dstd::HashMap<const Batch*, const Batch*, NewCopyHash, NewCopyEqual>>
        new_starts;
    for (std::size_t i = 0; i < group.size(); ++i) {
        const Batch& batch = group[i];
        GroupMember& member = members[i];
        member.namespace_entry = find_namespace(batch.namespace_id_);
        if (member.namespace_entry == nullptr) {
            return invalid_error(
                "store: a batch names a namespace that is not registered");
        }
        ScopeEntry* scope_entry = find_scope(batch.scope_);
        member.scope_entry = scope_entry;
        if (batch.building_) continue;
        CopyEntry* current =
            scope_entry == nullptr
                ? nullptr
                : find_copy(batch.namespace_id_, scope_entry->id);
        if (current != nullptr && current->staged != 0) {
            return invalid_error(
                "store: a plain batch was written to a copy that is being "
                "built");
        }
        // An empty plain batch starts no copy, so it takes no generation.
        if (batch.entries_.empty() && batch.erases_.empty()) continue;
        member.copy_entry = current;

        bool same = true;
        if (current != nullptr && current->live && current->announced) {
            same = current->params_hash == batch.params_hash_ &&
                   same_sources(current->sources, batch.sources_);
        } else if (group.size() > 1) {
            const Batch* first = nullptr;
            if (scope_entry == nullptr) {
                if (!new_starts) new_starts.emplace();
                first = new_starts->emplace(&batch, &batch).first->second;
            } else {
                if (!starts) starts.emplace();
                first = starts
                            ->emplace(
                                copy_key(batch.namespace_id_, scope_entry->id),
                                &batch)
                            .first->second;
            }
            same = first == &batch ||
                   (first->params_hash_ == batch.params_hash_ &&
                    same_sources(first->sources_, batch.sources_));
        }
        if (!same) {
            return invalid_error(
                "store: a batch has other parameters or sources than the "
                "copy it joins");
        }
    }
    return {};
}

void Writer::prepare_locked(const Batch& batch, GroupMember& member,
                            PlainCopy mode, std::uint64_t floor) {
    const NamespaceEntry& namespace_entry = *member.namespace_entry;
    if (member.scope_entry == nullptr) {
        // A batch before this one of the group may have added it.
        member.scope_entry = find_scope(batch.scope_);
        if (member.scope_entry == nullptr) {
            member.scope_entry = add_scope(batch.scope_);
        }
    }
    const ScopeEntry& scope_entry = *member.scope_entry;
    PendingBatch& pending = *member.pending;
    name_pending(pending, namespace_entry, scope_entry);
    CopyEntry* copy_entry = nullptr;
    if (batch.building_) {
        copy_entry = find_build_copy(
            owner(batch), copy_key(batch.namespace_id_, scope_entry.id));
        if (copy_entry == nullptr) {
            copy_entry = add_build_copy(namespace_entry, scope_entry,
                                        batch.scope_, owner(batch));
        }
    } else {
        if (floor != 0) {
            raise_locked(namespace_entry, scope_entry, batch.scope_, floor);
        } else if (mode == PlainCopy::Fenced) {
            // The fence read no floor above 0, which still decides a live
            // copy that waits for one.
            settle_floor_locked(namespace_entry.id.value, scope_entry.id, 0);
        }
        copy_entry = member.copy_entry;
        if (copy_entry == nullptr) {
            // A batch before this one of the group may have added it.
            copy_entry = find_copy(batch.namespace_id_, scope_entry.id);
        }
        if (copy_entry == nullptr || !copy_entry->live) {
            copy_entry =
                find_or_add_copy(namespace_entry.spec, namespace_entry.id,
                                 batch.scope_, scope_entry.id);
            copy_entry->floor_pending =
                mode == PlainCopy::Deferred && deferred_floors_;
        }
        pending.floor_pending = copy_entry->floor_pending;
        if (!copy_entry->announced) {
            copy_entry->params_hash = batch.params_hash_;
            copy_entry->sources = batch.sources_;
            copy_entry->announced = true;
        }
    }
    pending.copy_item =
        copy_item(copy_entry->copy_id, namespace_entry.id.value, scope_entry.id,
                  copy_entry->params_hash, copy_entry->generation,
                  batch.building_ ? CopyState::Building : CopyState::Ready,
                  copy_entry->sources);
}

dstd::Vector<EraseItem> Writer::erase_items(const Batch& batch,
                                            std::uint32_t copy_id,
                                            std::uint64_t ordinal) {
    dstd::Vector<EraseItem> items;
    items.reserve(batch.erases_.size());
    for (const Batch::EraseEntry& erase : batch.erases_) {
        EraseItem item;
        item.copy_id = copy_id;
        item.ordinal = ordinal;
        item.begin_key = copy_bytes(erase.begin);
        item.end_key = copy_bytes(erase.end);
        items.push_back(std::move(item));
    }
    return items;
}

dstd::Optional<NamespaceSpec> Writer::spec_when_no_copy(
    NamespaceId namespace_id, const ScopeKey& scope) {
    std::lock_guard<std::mutex> lock(mutex_);
    NamespaceEntry* namespace_entry = find_namespace(namespace_id.value);
    if (namespace_entry == nullptr) return dstd::nullopt;
    ScopeEntry* scope_entry = find_scope(scope);
    CopyEntry* copy_entry =
        scope_entry == nullptr ? nullptr
                               : find_copy(namespace_id.value, scope_entry->id);
    if (copy_entry != nullptr && copy_entry->live) return dstd::nullopt;
    return namespace_entry->spec;
}

dstd::Expected<void, dstd::Error> Writer::commit_group(
    dstd::Span<Batch> group, PlainCopy mode,
    dstd::Span<const std::uint64_t> floors) {
    // The admission of the big values lasts until the rest of the group is
    // in an extent, so a close that comes between waits for all of it.
    PreparedGroup built;
    const dstd::Span<const Batch> batches(group.data(), group.size());
    auto done = build_group(batches, built);
    if (!done || group.empty()) return done;
#if DFTRACER_UTILS_TEST_PROBES
    if (built.admission_ != 0) {
        if (auto* probe = g_big_placed_probe.load(std::memory_order_acquire)) {
            probe();
        }
    }
#endif
    return commit_built(batches, built, mode, floors, 0);
}

dstd::Expected<Writer::PreparedGroup, dstd::Error> Writer::prepare_group(
    dstd::Span<const Batch> group) {
    PreparedGroup built;
    auto done = build_group(group, built);
    if (!done) return dstd::Unexpected<dstd::Error>(done.error());
    // The caller settles the writer before it commits the group, and that
    // waits for every admission.
    built.land();
    return built;
}

Writer::PreparedGroup::PreparedGroup() = default;

Writer::PreparedGroup::PreparedGroup(PreparedGroup&& other) noexcept
    : owner_(other.owner_),
      charged_(other.charged_),
      admission_(other.admission_),
      members_(std::move(other.members_)) {
    other.charged_ = 0;
    other.admission_ = 0;
}

Writer::PreparedGroup::~PreparedGroup() {
    if (charged_ != 0) owner_->extent_bytes_.release(charged_);
    land();
}

void Writer::PreparedGroup::land() {
    if (admission_ == 0) return;
    owner_->land(admission_);
    admission_ = 0;
}

dstd::Expected<void, dstd::Error> Writer::commit_prepared(
    dstd::Span<Batch> group, PreparedGroup&& prepared, PlainCopy mode,
    dstd::Span<const std::uint64_t> floors, std::uint64_t tag) {
    // Its charge and its admission end on every return below.
    PreparedGroup built(std::move(prepared));
    const dstd::Span<const Batch> batches(group.data(), group.size());
    if (auto refused = group_error(batches); !refused) return refused;
    if (group.empty()) return {};
    return commit_built(batches, built, mode, floors, tag);
}

dstd::Expected<void, dstd::Error> Writer::commit_built(
    dstd::Span<const Batch> group, PreparedGroup& built, PlainCopy mode,
    dstd::Span<const std::uint64_t> floors, std::uint64_t tag) {
    if (built.owner_ != this || built.members_.size() != group.size() ||
        (!floors.empty() && floors.size() != group.size())) {
        return invalid_error(
            "store: the segments or the floors are not those of the group");
    }
    const dstd::Span<GroupMember> members = built.members_.span();
    // Made before the lock, which every other commit waits for.
    for (std::size_t i = 0; i < group.size(); ++i) {
        const Batch& batch = group[i];
        if (batch.building_ || !batch.entries_.empty() ||
            !batch.erases_.empty()) {
            members[i].pending = dstd::make_unique<PendingBatch>();
        }
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (auto failed = failure_locked()) {
            return dstd::Unexpected<dstd::Error>(*failed);
        }
        // Under the lock that close sets the flag under, so a group admitted
        // here lands before close seals. An admission for big values came
        // before the flag, and the close waits for it.
        if (built.admission_ == 0 && closed_.load(std::memory_order_acquire)) {
            return closed_error();
        }
        // Every batch is checked before the first copy changes, so a refused
        // group leaves the copies as they were.
        if (auto checked = check_group_locked(group, members); !checked) {
            return checked;
        }
        bool any = false;
        for (std::size_t i = 0; i < group.size(); ++i) {
            GroupMember& member = members[i];
            if (!member.pending) continue;
            prepare_locked(group[i], member, mode,
                           floors.empty() ? 0 : floors[i]);
            member.pending->tag = tag;
            any = true;
        }
        if (!any) return {};
        if (built.admission_ == 0) built.admission_ = admit_locked();
    }
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_admitted_probe.load(std::memory_order_acquire)) {
        probe();
    }
#endif

    OneOrMany<AppendSegment> segments(group.size());
    std::size_t used = 0;
    const PendingBatch* named = nullptr;
    // One range for the whole group, so no other commit orders between two of
    // its batches. A number that no batch takes is a gap that nothing reads.
    std::uint64_t ordinal =
        next_ordinal_.fetch_add(group.size(), std::memory_order_relaxed);
    for (std::size_t i = 0; i < group.size(); ++i) {
        GroupMember& member = members[i];
        if (!member.pending) continue;
        PendingBatch& pending = *member.pending;
        if (member.length == 0 && group[i].erases_.empty()) {
            member.pending.reset();
            continue;
        }
        pending.scope_item = scope_item(group[i].scope_, pending.scope_id);
        AppendSegment& segment = segments.span()[used++];
        segment.length = member.length;
        segment.context = &pending;
        segment.info.copy_id = pending.copy_item.local_id;
#if DFTRACER_UTILS_TEST_PROBES
        if (used > 1) {
            if (auto* probe =
                    g_member_ordinal_probe.load(std::memory_order_acquire)) {
                probe();
            }
        }
#endif
        segment.info.ordinal = ordinal++;
        // On the batch of the segment, so the record that lists the extent
        // lists them too. A reader or a crash never sees the erases without
        // the puts.
        pending.erases =
            erase_items(group[i], segment.info.copy_id, segment.info.ordinal);
        if (member.length != 0) {
            if (named == nullptr) named = &pending;
            pending.extents = &extent_bytes_;
            pending.charged_bytes = static_cast<std::uint64_t>(member.length);
            pending.big_runs = std::move(member.big_runs);
            segment.info.entry_count = member.builder.entry_count();
            segment.info.first_key = std::move(member.first_key);
            segment.info.last_key = std::move(member.last_key);
            segment.write = [](void* builder, std::uint8_t* out) {
                static_cast<const SegmentBuilder*>(builder)->write_to(out);
            };
            segment.write_context = &member.builder;
        }
    }
    if (used == 0) return {};

    if (named == nullptr) {
        dstd::Vector<PendingBatch*> erased;
        erased.reserve(members.size());
        for (GroupMember& member : members) {
            if (member.pending) erased.push_back(member.pending.release());
        }
        committer_.on_erases(
            dstd::Span<PendingBatch* const>(erased.data(), erased.size()));
        return {};
    }

    // One extent holds the whole group, so one record shows it. A tagged group
    // is written alone, so its record takes no other batch.
    auto appended = extents_.append_group(
        lane(named->namespace_id, group[0].building_),
        segments.span().subspan(0, used),
        static_cast<PageCodec>(named->namespace_item.codec), tag != 0);
    if (!appended) {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_locked(appended.error());
        return appended;
    }
    // The extent owns the batches and their charge now.
    for (GroupMember& member : members) (void)member.pending.release();
    built.charged_ = 0;
    // A waiter needs a release. A write in flight brings one. With none in
    // flight, this append's extent must be sealed or the waiter waits forever.
    // Sealing only then keeps extents full under steady back pressure.
    if (extent_bytes_.waiting() && !extents_.writing()) {
        latch_failure(extents_.seal_all()).discard();
    }
    return {};
}

dstd::Unexpected<dstd::Error> Writer::busy_error() {
    // With no write in flight, the held bytes sit in open extents nobody
    // writes: seal them, so threads that all hold a partial batch cannot
    // deadlock. With a write in flight its completion frees bytes, and a seal
    // would only write a partial extent.
    if (!extents_.writing()) {
        auto sealed = latch_failure(extents_.seal_all());
        if (!sealed) return dstd::Unexpected<dstd::Error>(sealed.error());
    }
    return dstd::Unexpected<dstd::Error>(dstd::Error(WriterErrc::Busy));
}

coro::CoroTask<void> Writer::space() {
    dstd::Optional<dstd::Error> latched_error = latched();
    if (latched_error) {
        extent_bytes_.latch();
        co_return;
    }
    if (closed_.load(std::memory_order_acquire) || committer_.failed() ||
        extent_bytes_.latched()) {
        co_return;
    }
    // Announced before the check, so the release this waits for comes either
    // from a write in flight or from the seal here.
    WriterExtents::WaitAnnounce announce(extent_bytes_);
    if (!extents_.writing()) {
        if (!latch_failure(extents_.seal_all())) co_return;
    }
    if (auto* hook = space_sealed_hook().load(std::memory_order_acquire)) {
        hook(*this);
    }
    auto wait = extent_bytes_.wait_release(announce.epoch());
    co_await wait;
    co_return;
}

dstd::Expected<void, dstd::Error> Writer::fail(NamespaceId namespace_id,
                                               const ScopeKey& scope,
                                               std::uint64_t params_hash,
                                               std::uint64_t build) {
    const CopyChange change{namespace_id,       &scope, params_hash, nullptr,
                            ChangeKind::Failed, false,  build};
    return apply(dstd::Span<const CopyChange>(&change, 1));
}

dstd::Expected<void, dstd::Error> Writer::drop(NamespaceId namespace_id,
                                               const ScopeKey& scope,
                                               std::uint64_t build) {
    return drop(namespace_id, scope, ByteView{}, ByteView{}, build);
}

dstd::Expected<void, dstd::Error> Writer::drop(NamespaceId namespace_id,
                                               const ScopeKey& scope,
                                               ByteView begin, ByteView end,
                                               std::uint64_t build) {
    if (closed_.load(std::memory_order_acquire)) return closed_error();
    PendingBatch* pending = nullptr;
    std::uint64_t admission = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (auto failed = failure_locked()) {
            return dstd::Unexpected<dstd::Error>(*failed);
        }
        if (closed_.load(std::memory_order_acquire)) return closed_error();
        NamespaceEntry* namespace_entry = find_namespace(namespace_id.value);
        if (namespace_entry == nullptr)
            return invalid_error(
                "store: a drop names a namespace that is not registered");
        ScopeEntry* scope_entry = find_scope(scope);
        if (scope_entry == nullptr) scope_entry = add_scope(scope);
        pending = drop_locked(*namespace_entry, *scope_entry, scope);
        end_build_copy_locked(build,
                              copy_key(namespace_id.value, scope_entry->id));
        admission = admit_locked();
    }
    committer_.on_drop(pending, copy_bytes(begin), copy_bytes(end));
    land(admission);
    return {};
}

dstd::Expected<bool, dstd::Error> Writer::erase_staged(NamespaceId namespace_id,
                                                       const ScopeKey& scope,
                                                       ByteView begin,
                                                       ByteView end,
                                                       std::uint64_t build) {
    if (build == 0) return false;
    return erase(namespace_id, scope, begin, end, build, false, true);
}

dstd::Expected<bool, dstd::Error> Writer::erase_fenced(
    NamespaceId namespace_id, const ScopeKey& scope, ByteView begin,
    ByteView end, std::uint64_t floor, std::uint64_t tag) {
    return erase(namespace_id, scope, begin, end, 0, false, false, floor, tag);
}

dstd::Expected<bool, dstd::Error> Writer::erase(NamespaceId namespace_id,
                                                const ScopeKey& scope,
                                                ByteView begin, ByteView end,
                                                std::uint64_t build,
                                                bool live_when_unstaged) {
    return erase(namespace_id, scope, begin, end, build, live_when_unstaged,
                 false);
}

dstd::Expected<bool, dstd::Error> Writer::erase(
    NamespaceId namespace_id, const ScopeKey& scope, ByteView begin,
    ByteView end, std::uint64_t build, bool live_when_unstaged,
    bool staged_only, std::uint64_t floor, std::uint64_t tag) {
    if (closed_.load(std::memory_order_acquire)) return closed_error();
    auto* pending = new PendingBatch;
    EraseItem item;
    {
        // The copy is picked and its erase queued under one lock, so a
        // publish that ends a building copy queues its record after the
        // erase, or the erase finds no building copy.
        std::lock_guard<std::mutex> lock(mutex_);
        if (auto failed = failure_locked()) {
            delete pending;
            return dstd::Unexpected<dstd::Error>(*failed);
        }
        if (closed_.load(std::memory_order_acquire)) {
            delete pending;
            return closed_error();
        }
        NamespaceEntry* namespace_entry = find_namespace(namespace_id.value);
        if (namespace_entry == nullptr) {
            delete pending;
            return invalid_error(
                "store: an erase names a namespace that is not registered");
        }
        ScopeEntry* scope_entry = find_scope(scope);
        CopyEntry* copy_entry = nullptr;
        if (scope_entry != nullptr && build != 0) {
            copy_entry = find_build_copy(
                build, copy_key(namespace_id.value, scope_entry->id));
        }
        const bool staged = copy_entry != nullptr;
        if (staged_only && !staged) {
            delete pending;
            return false;
        }
#if DFTRACER_UTILS_TEST_PROBES
        if (staged_only) {
            if (auto* probe = g_staged_erase_probe.load()) probe();
        }
#endif
        // A build that staged nothing of the scope has nothing to hide.
        if (build != 0 && !staged && !live_when_unstaged) {
            delete pending;
            return true;
        }
        if (!staged && scope_entry != nullptr)
            copy_entry = find_copy(namespace_id.value, scope_entry->id);
        if (copy_entry == nullptr || (!staged && !copy_entry->live)) {
            delete pending;
            return false;
        }
        if (tag != 0 && !staged) settle_entry_locked(*copy_entry, floor);
        pending->tag = tag;
        item.copy_id = copy_entry->copy_id;
        item.ordinal = next_ordinal_.fetch_add(1, std::memory_order_relaxed);
        item.begin_key = copy_bytes(begin);
        item.end_key = copy_bytes(end);

        pending->namespace_id = namespace_entry->id.value;
        pending->namespace_item =
            namespace_item(namespace_entry->spec, namespace_entry->id);
        pending->scope_id = scope_entry->id;
        pending->scope_item = scope_item(scope, scope_entry->id);
        pending->copy_item = copy_item(
            copy_entry->copy_id, namespace_entry->id.value, scope_entry->id,
            copy_entry->params_hash, copy_entry->generation,
            staged ? CopyState::Building : CopyState::Ready,
            copy_entry->sources);
        pending->durable = namespace_entry->spec.durable;
        // A live copy whose generation is still to be decided takes it at
        // the record, from the fenced floor, as its first batch does.
        pending->floor_pending = !staged && copy_entry->floor_pending;
        pending->erases.push_back(std::move(item));
        committer_.on_erases(dstd::Span<PendingBatch* const>(&pending, 1));
    }
    return true;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::write_extents() {
    auto open = not_ended();
    if (!open) co_return open;
    // A batch admitted before this call appends before the seal, so the
    // seal covers every batch whose commit returned before it.
    auto admitted = wait_admitted();
    co_await admitted;
    auto sealed = latch_failure(extents_.seal_all());
    if (!sealed) co_return sealed;
    auto idle = co_await extents_.wait_idle_async();
    co_return latch_failure(std::move(idle));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::flush() {
    auto written = co_await write_extents();
    if (!written) co_return written;
    coro::BlockingRegion blocking;
    co_return committer_.record(RecordSet{});
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::write_fenced(
    bool building) {
    auto open = not_ended();
    if (!open) co_return open;
    if (building) {
        auto admitted = wait_admitted();
        co_await admitted;
        auto sealed = latch_failure(extents_.seal_lanes(BUILDING_LANE));
        if (!sealed) co_return sealed;
    }
    auto idle = co_await extents_.wait_idle_async();
    co_return latch_failure(std::move(idle));
}

dstd::Expected<void, dstd::Error> Writer::record_fenced(
    RecordSet set, dstd::Span<const ResolvedFloor> floors) {
    auto open = not_ended();
    if (!open) return open;
    coro::BlockingRegion blocking;
    return committer_.record(set, floors, RecordSync::Ticket);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::settle() {
    auto written = co_await write_extents();
    if (!written) co_return written;
    coro::BlockingRegion blocking;
    co_return committer_.record(RecordSet{0, 0, true});
}

dstd::Expected<void, dstd::Error> Writer::record_shown() {
    auto open = not_ended();
    if (!open) return open;
    coro::BlockingRegion blocking;
    return committer_.record(RecordSet{});
}

dstd::Expected<void, dstd::Error> Writer::sync_queued(std::uint64_t cutoff) {
    if (ended_.load(std::memory_order_acquire)) return status();
    coro::BlockingRegion blocking;
    return committer_.sync_queued(cutoff);
}

dstd::Expected<void, dstd::Error> Writer::sync_recorded() {
    coro::BlockingRegion blocking;
    return committer_.sync_recorded();
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::close() {
    auto recording = close_records();
    auto recorded = co_await recording;
    dstd::Expected<void, dstd::Error> file_closed;
    {
        coro::BlockingRegion blocking;
        // A close after a failed record would write the items of that record.
        file_closed = recorded ? close_file() : abandon_file();
    }
    if (!recorded) {
        // The record error comes first and is the one the caller sees.
        file_closed.discard();
        co_return recorded;
    }
    co_return file_closed;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::close_prepare() {
    bool was_closed = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        was_closed = closed_.exchange(true, std::memory_order_acq_rel);
    }
    if (was_closed) co_return status();
    // A batch admitted before the flag appends before the seal below.
    auto landing = wait_landed();
    co_await landing;
    auto sealed = latch_failure(extents_.seal_all());
    if (!sealed) co_return sealed;
    auto waited = co_await extents_.wait_idle_async();
    auto idle = latch_failure(std::move(waited));
    if (!idle) co_return idle;
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_close_sync_probe.load(std::memory_order_acquire)) {
        probe();
    }
#endif
    coro::BlockingRegion blocking;
    auto synced = committer_.sync_queued(committer_.cutoff());
    if (!synced) co_return synced;
    std::lock_guard<std::mutex> lock(mutex_);
    close_prepared_ = true;
    co_return dstd::Expected<void, dstd::Error>{};
}

void Writer::reopen() {
    std::lock_guard<std::mutex> lock(mutex_);
    close_prepared_ = false;
    closed_.store(false, std::memory_order_release);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::close_records(
    dstd::Span<const ResolvedFloor> floors) {
    bool prepared = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        prepared = close_prepared_;
    }
    dstd::Optional<dstd::Error> first;
    if (prepared) {
        bool was_ended = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            was_ended = ended_.exchange(true, std::memory_order_acq_rel);
        }
        if (was_ended) co_return status();
    } else {
        bool was_closed = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            was_closed = closed_.exchange(true, std::memory_order_acq_rel);
        }
        if (was_closed) {
            if (committer_.failed()) {
                co_return dstd::Unexpected<dstd::Error>(committer_.error());
            }
            co_return dstd::Expected<void, dstd::Error>{};
        }
        ended_.store(true, std::memory_order_release);
        // A batch admitted before the flag appends before the seal below.
        auto landing = wait_landed();
        co_await landing;
        auto sealed = latch_failure(extents_.seal_all());
        if (!sealed) first = sealed.error();
        auto waited = co_await extents_.wait_idle_async();
        auto idle = latch_failure(std::move(waited));
        if (!idle && !first) first = idle.error();
    }
    dstd::Expected<void, dstd::Error> committed;
    {
        coro::BlockingRegion blocking;
        // close_prepare() synced the data, and the close syncs the record.
        committed = committer_.record(
            RecordSet{}, floors,
            prepared ? RecordSync::Ticket : RecordSync::Around);
    }
    if (!committed && !first) first = committed.error();

    auto stopped = co_await committer_.stop();
    if (!stopped && !first) first = stopped.error();
    if (first) co_return dstd::Unexpected<dstd::Error>(*first);
    co_return dstd::Expected<void, dstd::Error>{};
}

dstd::Expected<void, dstd::Error> Writer::close_file() {
    if (!closed_.load(std::memory_order_acquire)) {
        return invalid_error("store: close_file before close_records");
    }
    return committer_.close_file();
}

dstd::Expected<void, dstd::Error> Writer::close_blocks() {
    if (!closed_.load(std::memory_order_acquire)) {
        return invalid_error("store: close_blocks before close_records");
    }
    return committer_.close_blocks();
}

dstd::Expected<void, dstd::Error> Writer::close_footer() {
    return file_.close_footer();
}

void Writer::close_release() { committer_.release_file(); }

dstd::Expected<void, dstd::Error> Writer::abandon_file() {
    return committer_.abandon_file();
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Writer::discard() {
    bool was_ended = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_.store(true, std::memory_order_release);
        was_ended = ended_.exchange(true, std::memory_order_acq_rel);
    }
    if (was_ended) co_return dstd::Expected<void, dstd::Error>{};
    auto landing = wait_landed();
    co_await landing;
    // The writes in flight end here, so no completion outlives the writer.
    // Nothing is recorded: the records still queued are freed with the
    // committer.
    extents_.seal_all().discard();
    auto idle = co_await extents_.wait_idle_async();
    idle.discard();
    auto stopped = co_await committer_.stop();
    stopped.discard();
    {
        coro::BlockingRegion blocking;
        committer_.abandon_file().discard();
    }
    co_return dstd::Expected<void, dstd::Error>{};
}

}  // namespace dftracer::utils::store::engine
