// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/list.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/trace/index/cache/cache_store.h>
#include <dftracer/utils/trace/index/event_cost.h>
#include <dftracer/utils/trace/index/index_internal.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/store/store_layout.h>
#include <dftracer/utils/trace/index/tables.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <iterator>
#include <mutex>
#include <new>
#include <shared_mutex>
#include <utility>

namespace dftracer::utils::trace::index {

using Ext = store::IndexExtension;

namespace {

/// A copy with no record would not publish, so it holds this one.
constexpr dstd::StringView EMPTY_COPY_KEY = "\xFF";

bool copy_exists(dftracer::utils::store::ScopeState state) {
    return state == dftracer::utils::store::ScopeState::Ready ||
           state == dftracer::utils::store::ScopeState::Failed;
}

bool same_stat(const SourceStat& a, const SourceStat& b) {
    return a.mtime == b.mtime && a.size == b.size;
}

dftracer::utils::store::Namespace read_ns(Ext ext) {
    dftracer::utils::store::Namespace ns;
    ns.spec = ext_spec(ext);
    return ns;
}

bool builtin(Ext ext) { return ext != Ext::Plugin; }

bool has_name(dstd::Span<const dftracer::utils::store::Namespace> list,
              const dftracer::utils::store::Namespace& ns) {
    for (const dftracer::utils::store::Namespace& known : list)
        if (known.spec.name == ns.spec.name) return true;
    return false;
}

dstd::Unexpected<dstd::Error> invalid(dstd::StringView message) {
    return dstd::Unexpected<dstd::Error>(
        dstd::Error(dstd::Condition::InvalidArgument, message));
}

dstd::Expected<void, dstd::Error> pick_file_drops(
    void* context, dftracer::utils::store::Store& store,
    const dftracer::utils::store::Snapshot& fenced, FencedDrops& drops) {
    const dftracer::utils::store::ScopeKey& scope =
        *static_cast<const dftracer::utils::store::ScopeKey*>(context);
    auto held = held_copies(store, fenced, scope);
    if (!held) return dstd::Unexpected<dstd::Error>(held.error());
    for (const dftracer::utils::store::Namespace& ns : *held)
        drops.add(ns, scope);
    return {};
}

}  // namespace

dstd::Expected<dstd::Vector<dftracer::utils::store::Namespace>, dstd::Error>
held_copies(dftracer::utils::store::Store& store,
            const dftracer::utils::store::Snapshot& taken,
            const dftracer::utils::store::ScopeKey& scope) {
    auto declared = taken.namespaces();
    if (!declared) return dstd::Unexpected<dstd::Error>(declared.error());
    const dstd::StringView prefix(store::store_layout::NAMESPACE_PREFIX);
    const dstd::StringView meta(store::store_layout::AGG_META_NAMESPACE_PREFIX);
    dstd::Map<dstd::String, dftracer::utils::store::NamespaceSpec> latest;
    for (const dftracer::utils::store::NamespaceDecl& decl : *declared) {
        const dstd::StringView name(decl.name.data(), decl.name.size());
        if (!name.starts_with(prefix) || name.starts_with(meta)) continue;
        dftracer::utils::store::NamespaceSpec& known =
            latest[dstd::String(name)];
        if (known.name.empty() || decl.format_version > known.format_version) {
            known.name = decl.name;
            known.format_version = decl.format_version;
            known.shared = decl.shared;
        }
    }
    dstd::Vector<dftracer::utils::store::Namespace> held;
    held.reserve(latest.size());
    for (const auto& [name, spec] : latest) {
        dftracer::utils::store::Namespace ns;
        ns.spec = spec;
        if (taken.copy_info(ns, scope).state ==
            dftracer::utils::store::ScopeState::Absent)
            continue;
        auto registered = store.ns(spec);
        if (!registered)
            return dstd::Unexpected<dstd::Error>(registered.error());
        held.push_back(*registered);
    }
    return held;
}

void FencedDrops::add(const dftracer::utils::store::Namespace& ns,
                      dftracer::utils::store::ScopeKey scope) {
    namespaces.push_back(ns);
    scopes.push_back(std::move(scope));
}

dstd::Expected<void, dstd::Error> resolve_picked(
    void* context, const dftracer::utils::store::Snapshot& fenced,
    dstd::Vector<dftracer::utils::store::OwnedPublish>& more) {
    DropRun& run = *static_cast<DropRun*>(context);
    run.drops.namespaces.clear();
    run.drops.scopes.clear();
    auto picked = run.pick(run.context, *run.store, fenced, run.drops);
    if (!picked) return dstd::Unexpected<dstd::Error>(picked.error());
    // After the last add, so the targets keep pointing into `drops`.
    more.reserve(more.size() + run.drops.scopes.size());
    for (std::size_t i = 0; i < run.drops.scopes.size(); ++i) {
        more.push_back(
            {dftracer::utils::store::Publish{
                 &run.drops.namespaces[i], &run.drops.scopes[i], 0, nullptr,
                 dftracer::utils::store::Publish::Change::Dropped},
             0});
    }
    return {};
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> drop_in_fence(
    dftracer::utils::store::Store store, PickDrops pick, void* context) {
    DropRun run;
    run.store = &store;
    run.pick = pick;
    run.context = context;
    dftracer::utils::store::internal::PublishGroup group;
    group.resolve = &resolve_picked;
    group.context = &run;
    auto published = co_await dftracer::utils::store::internal::publish_groups(
        store, dstd::Span<const dftracer::utils::store::internal::PublishGroup>(
                   &group, 1));
    if (!published[0])
        co_return dstd::Unexpected<dstd::Error>(published[0].error());
    co_return dstd::Expected<void, dstd::Error>{};
}

dstd::StringView FileRef::path() const {
    return dstd::StringView(data_->path.data(), data_->path.size());
}

const SourceStat& FileRef::stat() const { return data_->stat; }

dstd::Expected<dftracer::utils::store::Store, dstd::Error>
Index::Impl::open_store() {
    std::lock_guard<std::mutex> lock(mutex);
    if (store) return *store;
    auto opened = dftracer::utils::store::Store::open(store_dir);
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    store = std::move(*opened);
    return *store;
}

dstd::Expected<dstd::Optional<dftracer::utils::store::Store>, dstd::Error>
Index::Impl::find_store() {
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (store) return store;
    }
    const auto present = dstd::fs::exists(store_dir);
    if (!present.has_value() || !*present)
        return dstd::Optional<dftracer::utils::store::Store>{};
    auto opened = open_store();
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    return dstd::Optional<dftracer::utils::store::Store>(std::move(*opened));
}

bool Index::Impl::is_current() {
    dstd::Optional<dftracer::utils::store::Store> held;
    {
        std::lock_guard<std::mutex> lock(mutex);
        held = store;
    }
    return !held || held->is_current();
}

FileRef IndexAccess::make_file(dstd::String path,
                               dftracer::utils::store::ScopeKey scope,
                               const SourceStat& stat) {
    auto data = dstd::make_shared<FileRef::Data>();
    data->path = std::move(path);
    data->scope = std::move(scope);
    data->stat = stat;
    return FileRef(std::move(data));
}

Snapshot IndexAccess::make_snapshot(
    dstd::Optional<dftracer::utils::store::Snapshot> snap) {
    auto state = dstd::make_shared<Snapshot::Impl>();
    state->snap = std::move(snap);
    return Snapshot(std::move(state));
}

FileBuild IndexAccess::make_build(dstd::Path root,
                                  dftracer::utils::store::Store store,
                                  dftracer::utils::store::ScopeKey scope,
                                  const SourceStat& stat) {
    return FileBuild(dstd::make_shared<FileBuild::Impl>(
        std::move(root), std::move(store), std::move(scope), stat));
}

dstd::PathView IndexAccess::root(const Index& index) {
    return index.impl_->root;
}

bool IndexAccess::is_current(const Index& index) {
    return index.impl_->is_current();
}

bool IndexAccess::is_idle(const Index& index) noexcept {
    if (!index.impl_->mutex.try_lock()) return false;
    index.impl_->mutex.unlock();
    return true;
}

bool IndexAccess::same(const Index& a, const Index& b) {
    return a.impl_ == b.impl_;
}

dstd::Expected<dftracer::utils::store::Store, dstd::Error>
IndexAccess::open_store(const Index& index) {
    return index.impl_->open_store();
}

dstd::Expected<dstd::Optional<dftracer::utils::store::Store>, dstd::Error>
IndexAccess::find_store(const Index& index) {
    return index.impl_->find_store();
}

const dftracer::utils::store::Snapshot* IndexAccess::store_snapshot(
    const Snapshot& snapshot) {
    const auto& held = snapshot.impl_->snap;
    return held ? &*held : nullptr;
}

const dftracer::utils::store::ScopeKey& IndexAccess::scope(
    const FileRef& file) {
    return file.data_->scope;
}

void IndexAccess::record_error(FileBuild& build, dstd::Error error) {
    FileBuild::Impl& impl = *build.impl_;
    if (!impl.error) impl.error = std::move(error);
}

void IndexAccess::drop_unwritten(
    FileBuild& build,
    dstd::Span<const dftracer::utils::store::NamespaceSpec> kept) {
    FileBuild::Impl& impl = *build.impl_;
    impl.drop_unwritten = true;
    for (const dftracer::utils::store::NamespaceSpec& spec : kept)
        impl.kept.push_back(spec.name);
}

void FileBuild::Impl::put_to(Copy* copy, dstd::ByteView key,
                             dstd::ByteView value) {
    if (copy == nullptr) return;
    dstd::Optional<memory::detail::Scope> in_pool;
    if (pool) in_pool.emplace(*pool);
    if (!copy->batch) {
        copy->batch.emplace(store.building_batch(copy->ns, scope, build_id));
        copy->entry_capacity = 0;
        copy->arena_block = 0;
        copy->arena_used = 0;
    }
    // The put as the store lays it out: key and value in the arena (a 4 KiB
    // first block, then 64 KiB or one large record), one entry of two views
    // in a doubling vector, and at stage per entry a sort index, a key group,
    // a segment record in a doubling vector and a planned entry.
    constexpr std::uint64_t FIRST_ARENA_BLOCK = 4096;
    constexpr std::uint64_t ARENA_BLOCK = std::uint64_t{64} << 10;
    constexpr std::uint64_t ARENA_HEAD = 64;
    constexpr std::uint64_t BATCH_ENTRY_BYTES = 32;
    constexpr std::uint64_t COMMIT_ENTRY_BYTES = 8 + 32 + 2 * 40 + 80;
    std::uint64_t bytes = COMMIT_ENTRY_BYTES;
    for (const std::size_t len : {key.size(), value.size()}) {
        if (len == 0) continue;
        if (copy->arena_block == 0) {
            copy->arena_block = FIRST_ARENA_BLOCK;
            bytes += FIRST_ARENA_BLOCK + ARENA_HEAD;
        }
        if (copy->arena_used + len > copy->arena_block) {
            copy->arena_block = std::max<std::uint64_t>(ARENA_BLOCK, len);
            copy->arena_used = 0;
            bytes += copy->arena_block + ARENA_HEAD;
        }
        copy->arena_used += len;
    }
    if (copy->puts == copy->entry_capacity) {
        const std::size_t grown =
            std::max<std::size_t>(1, 2 * copy->entry_capacity);
        bytes += (grown - copy->entry_capacity) * BATCH_ENTRY_BYTES;
        copy->entry_capacity = grown;
    }
    pending_bytes += bytes;
    ++pending_puts;
    if (charge && !stage_due) note_put(bytes);
#if DFTRACER_UTILS_TEST_PROBES
    if (stage_due) {
        due_bytes += bytes;
        event_cost::note_max(event_cost::g_due_put_peak, due_bytes);
    }
#endif
    copy->batch->put(key, value);
    ++copy->puts;
}

void FileBuild::Impl::note_put(std::uint64_t bytes) {
    using common::constants::file_admission::MIN_SPILL_RUN_BYTES;
    constexpr std::uint32_t CHECK_PUTS = 256;
    constexpr std::uint64_t CHECK_BYTES = std::uint64_t{4} << 20;
    constexpr std::uint64_t BIG_PUT_BYTES = std::uint64_t{1} << 20;
    // A big value asks before its arena block is made, the rest now and then.
    if (bytes >= BIG_PUT_BYTES) {
        if (!charge->fits(bytes)) stage_due = true;
        return;
    }
    std::uint64_t line = MIN_SPILL_RUN_BYTES;
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t probe =
            g_stage_line_bytes.load(std::memory_order_relaxed)) {
        line = probe;
        checked_bytes = pending_bytes - CHECK_BYTES;
    }
#endif
    if (pending_puts % CHECK_PUTS != 0 &&
        pending_bytes - checked_bytes < CHECK_BYTES)
        return;
    checked_bytes = pending_bytes;
    // The batches wait in the store's pool, which no meter reads: their own
    // bytes bound them, a share of the file's cap, or the line once the file
    // is past its mark.
    const std::uint64_t most = std::max(
        line,
        charge->cap() / common::constants::file_admission::PIECE_ROOM_DIVISOR);
    if (pending_bytes >= most || (pending_bytes >= line && charge->due()))
        stage_due = true;
}

void IndexAccess::charge_to(FileBuild& build,
                            dstd::SharedPtr<trace::index::FileCharge> charge) {
    build.impl_->charge = std::move(charge);
}

bool IndexAccess::stage_due(const FileBuild& build) {
    return build.impl_->stage_due;
}

void IndexAccess::put(FileBuild& build,
                      const dftracer::utils::store::NamespaceSpec& spec,
                      dstd::ByteView key, dstd::ByteView value) {
    FileBuild::Impl& impl = *build.impl_;
    if (impl.error) return;
    impl.put_to(impl.copy_of(spec), key, value);
}

void IndexAccess::put(FileBuild& build, store::IndexExtension ext,
                      dstd::ByteView key, dstd::ByteView value) {
    FileBuild::Impl& impl = *build.impl_;
    if (impl.error) return;
    impl.put_to(impl.copy_of(ext), key, value);
}

void IndexAccess::erase(FileBuild& build,
                        const dftracer::utils::store::NamespaceSpec& spec,
                        dstd::ByteView begin, dstd::ByteView end) {
    FileBuild::Impl& impl = *build.impl_;
    if (impl.error || impl.committed) return;
    for (FileBuild::Impl::Copy& copy : impl.copies) {
        if (copy.ns.spec.name != spec.name) continue;
        dstd::Optional<memory::detail::Scope> in_pool;
        if (impl.pool) in_pool.emplace(*impl.pool);
        auto erased =
            impl.store.erase(copy.ns, impl.scope, begin, end, impl.build_id);
        if (!erased) impl.error = erased.error();
        // The store queues each erase as a batch of its own, so erasures
        // count toward the stage line as puts do.
        constexpr std::uint64_t ERASE_ENTRY_BYTES = 512;
        const std::uint64_t bytes =
            ERASE_ENTRY_BYTES + 2 * (begin.size() + end.size());
        impl.pending_bytes += bytes;
        ++impl.pending_puts;
        ++impl.pending_erases;
        if (impl.charge && !impl.stage_due) impl.note_put(bytes);
#if DFTRACER_UTILS_TEST_PROBES
        if (impl.stage_due) {
            impl.due_bytes += bytes;
            event_cost::note_max(event_cost::g_due_put_peak, impl.due_bytes);
        }
#endif
        return;
    }
}

void IndexAccess::settle(FileBuild& build,
                         const dftracer::utils::store::NamespaceSpec& spec,
                         std::uint64_t params_hash, bool failed) {
    FileBuild::Impl& impl = *build.impl_;
    if (impl.error) return;
    FileBuild::Impl::Copy* copy = impl.copy_of(spec);
    if (copy == nullptr) return;
    copy->params_hash = params_hash;
    copy->failed = failed;
    copy->finished = !failed;
}

void IndexAccess::finish(FileBuild& build,
                         const dftracer::utils::store::NamespaceSpec& spec,
                         std::uint64_t params_hash) {
    settle(build, spec, params_hash, false);
}

void IndexAccess::fail(FileBuild& build,
                       const dftracer::utils::store::NamespaceSpec& spec,
                       std::uint64_t params_hash) {
    settle(build, spec, params_hash, true);
}

void IndexAccess::clear(FileBuild& build,
                        const dftracer::utils::store::NamespaceSpec& spec) {
    FileBuild::Impl& impl = *build.impl_;
    if (impl.error) return;
    for (const FileBuild::Impl::Copy& known : impl.copies) {
        if (known.ns.spec.name == spec.name) {
            impl.error = dstd::Error(dstd::Condition::InvalidArgument,
                                     "index: an extension is written and "
                                     "cleared");
            return;
        }
    }
    for (const dftracer::utils::store::Namespace& known : impl.cleared) {
        if (known.spec.name == spec.name) return;
    }
    auto registered = impl.store.ns(spec);
    if (!registered) {
        impl.error = registered.error();
        return;
    }
    impl.cleared.push_back(*registered);
}

FileBuild::Impl::Impl(dstd::Path index_root, dftracer::utils::store::Store s,
                      dftracer::utils::store::ScopeKey key,
                      const SourceStat& stat)
    : root(std::move(index_root)),
      store(std::move(s)),
      scope(std::move(key)),
      build_id(dftracer::utils::store::Store::new_build()) {
    ext_copy.fill(-1);
    sources.push_back(stat);
}

FileBuild::Impl::~Impl() { store.abandon(build_id); }

FileBuild::Impl::Copy* FileBuild::Impl::copy_of(store::IndexExtension ext) {
    std::int16_t& known = ext_copy[static_cast<std::size_t>(ext)];
    if (known >= 0) return &copies[static_cast<std::size_t>(known)];
    Copy* found = copy_of(ext_spec(ext));
    if (found != nullptr)
        known = static_cast<std::int16_t>(found - copies.data());
    return found;
}

FileBuild::Impl::Copy* FileBuild::Impl::copy_of(
    const dftracer::utils::store::NamespaceSpec& spec) {
    for (const dftracer::utils::store::Namespace& known : cleared) {
        if (known.spec.name != spec.name) continue;
        error = dstd::Error(dstd::Condition::InvalidArgument,
                            "index: an extension is written and cleared");
        return nullptr;
    }
    for (Copy& known : copies) {
        if (known.ns.spec.name != spec.name) continue;
        if (known.ns.spec != spec) {
            error = dstd::Error(dstd::Condition::InvalidArgument,
                                "index: one namespace at two versions");
            return nullptr;
        }
        return &known;
    }
    auto registered = store.ns(spec);
    if (!registered) {
        error = registered.error();
        return nullptr;
    }
    copies.push_back(Copy{*registered, dstd::nullopt, 0, 0, 0, false, false});
    return &copies.back();
}

coro::AsyncMutex& IndexAccess::write_mutex(FileBuild& build) {
    return build.impl_->write_mutex;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> IndexAccess::stage(
    FileBuild& build) {
    FileBuild::Impl& impl = *build.impl_;
    if (impl.error) co_return dstd::Unexpected<dstd::Error>(*impl.error);
    if (impl.committed) co_return invalid("index: the build is committed");
#if DFTRACER_UTILS_TEST_PROBES
    if (g_fail_stage.load(std::memory_order_relaxed))
        co_return common::make_error<"index: the stage of a build failed">(
            common::ErrorCode::Io);
#endif
    for (FileBuild::Impl::Copy& copy : impl.copies) {
        if (copy.puts == 0 || copy.failed) continue;
        auto written = co_await impl.store.commit(std::move(*copy.batch));
        copy.batch.reset();
        if (!written) {
            impl.error = written.error();
            co_return dstd::Unexpected<dstd::Error>(written.error());
        }
        copy.staged_puts += copy.puts;
        copy.puts = 0;
    }
    // A queued erase holds its keys until a commit after it, or this.
    if (impl.pending_erases != 0) {
        auto erased = co_await impl.store.flush();
        if (!erased) {
            impl.error = erased.error();
            co_return dstd::Unexpected<dstd::Error>(erased.error());
        }
        impl.pending_erases = 0;
    }
    impl.clear_pending();
#if DFTRACER_UTILS_TEST_PROBES
    impl.due_bytes = 0;
#endif
    co_return dstd::Expected<void, dstd::Error>{};
}

void charge_to(FileBuild& build, dstd::SharedPtr<FileCharge> charge) {
    IndexAccess::charge_to(build, std::move(charge));
}

void IndexAccess::stage_in(FileBuild& build, memory::Pool* pool) {
    build.impl_->pool = pool;
}

memory::Pool* IndexAccess::pool_of(const FileBuild& build) {
    return build.impl_->pool;
}

void stage_in(FileBuild& build, memory::Pool* pool) {
    IndexAccess::stage_in(build, pool);
}

bool stage_due(const FileBuild& build) { return IndexAccess::stage_due(build); }

Claim* due_claim(Claim* held) {
    return held != nullptr && IndexAccess::stage_due(held->build()) ? held
                                                                    : nullptr;
}

coro::CoroTask<dstd::Result<dstd::Optional<FileCharge::Allowance>>> spare_room(
    FileCharge* charge, std::uint64_t bytes, Claim* held) {
    using Room = dstd::Optional<FileCharge::Allowance>;
    if (charge == nullptr) co_return Room(FileCharge::Allowance{});
    Room room = charge->open(bytes);
    if (!room) {
        charge->trim_idle();
        room = charge->open(bytes);
    }
    if (!room && held != nullptr) {
        auto staged = co_await held->stage();
        if (!staged) co_return dstd::Unexpected(staged.error());
        room = charge->open(bytes);
    }
    co_return std::move(room);
}

coro::CoroTask<dstd::Result<FileCharge::Allowance>> unit_room(
    FileCharge* charge, std::uint64_t bytes, dstd::StringView unit,
    Claim* held) {
    auto spare = co_await spare_room(charge, bytes, held);
    if (!spare) co_return dstd::Unexpected(spare.error());
    if (*spare) co_return std::move(**spare);
    if (Relief* relief = charge->relief()) {
        auto released = co_await relief->release_for(bytes, held);
        if (!released) co_return dstd::Unexpected(released.error());
        if (auto room = charge->open(bytes)) co_return std::move(*room);
    }
    co_await charge->token().acquire(1);
    auto room = charge->open_oversized(bytes, unit);
    if (!room) charge->token().release(1);
    co_return room;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Claim::stage() {
    // The store's buffers stage in the build's store pool, not in the file.
    auto staging = [this] {
        dstd::Optional<memory::detail::Scope> store;
        if (memory::Pool* pool = IndexAccess::pool_of(*build_))
            store.emplace(*pool);
        return IndexAccess::stage(*build_);
    }();
    auto staged = co_await std::move(staging);
    // The build keeps the error: later puts stop and its commit fails.
    if (!staged) IndexAccess::record_error(*build_, staged.error());
    co_return staged;
}

coro::CoroTask<dstd::UniquePtr<Claim>> claim(FileBuild& build) {
    coro::AsyncMutex& mutex = IndexAccess::write_mutex(build);
    co_await mutex.lock();
    auto held = dstd::make_unique<Claim>(build, coro::AsyncMutexGuard(mutex));
    // A failed stage leaves its error in the build, so its puts stop and its
    // commit fails.
    if (IndexAccess::stage_due(build)) {
        auto staged = co_await held->stage();
        if (!staged) co_return held;
    }
    co_return held;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> FileBuild::Impl::prepare(
    Impl& build, dstd::Vector<dftracer::utils::store::OwnedPublish>& targets) {
    if (build.error) co_return dstd::Unexpected<dstd::Error>(*build.error);
    if (build.committed) co_return invalid("index: the build is committed");
    build.committed = true;
    for (const Copy& copy : build.copies) {
        if (!copy.finished && !copy.failed)
            co_return invalid("index: an extension is not finished");
    }
    targets.reserve(targets.size() + build.copies.size());
    for (Copy& copy : build.copies) {
        if (copy.failed) {
            targets.push_back(
                {dftracer::utils::store::Publish{
                     &copy.ns, &build.scope, copy.params_hash, nullptr,
                     dftracer::utils::store::Publish::Change::Failed},
                 build.build_id});
            continue;
        }
        const bool empty = copy.puts == 0 && copy.staged_puts == 0;
        if (empty) {
            copy.batch.emplace(build.store.building_batch(copy.ns, build.scope,
                                                          build.build_id));
            copy.batch->put(dstd::ByteView(EMPTY_COPY_KEY), dstd::ByteView());
        }
        if (empty || copy.puts != 0) {
            auto written = co_await build.store.commit(std::move(*copy.batch));
            copy.batch.reset();
            if (!written)
                co_return dstd::Unexpected<dstd::Error>(written.error());
        }
        targets.push_back(
            {dftracer::utils::store::Publish{
                 &copy.ns, &build.scope, copy.params_hash, &build.sources,
                 dftracer::utils::store::Publish::Change::Ready,
                 build.replaces_older},
             build.build_id});
    }
    build.clear_pending();
    co_return dstd::Expected<void, dstd::Error>{};
}

bool is_older_part(dstd::PathView path, const SourceStat& own,
                   const SourceStat& live) {
    if (live.size <= own.size) return false;
    const auto file = dstd::File::open(path, {});
    if (!file) return false;
    // A file that was cut or replaced is no longer what the copy describes.
    const auto size = file->size();
    return size.has_value() && *size >= live.size &&
           fileio::calculate_file_hash(*file, own.size) == own.hash &&
           fileio::calculate_file_hash(*file, live.size) == live.hash;
}

bool FileBuild::Impl::is_shorter_than_live(
    const dftracer::utils::store::Snapshot& fenced) const {
    if (!seen_stat) return false;
    const auto live = fenced.copy_info(read_ns(Ext::Members), scope);
    if (!copy_exists(live.state) || live.sources.empty()) return false;
    return !same_stat(live.sources[0], *seen_stat) &&
           is_older_part(scope.paths[0], sources[0], live.sources[0]);
}

dstd::Expected<void, dstd::Error> FileBuild::Impl::resolve_drops(
    void* context, const dftracer::utils::store::Snapshot& fenced,
    dstd::Vector<dftracer::utils::store::OwnedPublish>& more) {
    Impl& build = *static_cast<Impl*>(context);
    if (build.is_shorter_than_live(fenced))
        return dstd::Unexpected<dstd::Error>(
            dftracer::utils::store::internal::conflict_error());
    if (build.drop_unwritten) {
        auto held = held_copies(build.store, fenced, build.scope);
        if (!held) return dstd::Unexpected<dstd::Error>(held.error());
        dstd::Vector<dftracer::utils::store::Namespace> written;
        for (const Copy& copy : build.copies) written.push_back(copy.ns);
        for (const dftracer::utils::store::Namespace& ns : *held) {
            const bool kept = std::find(build.kept.begin(), build.kept.end(),
                                        ns.spec.name) != build.kept.end();
            if (!kept && !has_name(written, ns) && !has_name(build.cleared, ns))
                build.cleared.push_back(ns);
        }
    }
    // After the last push, so the targets keep pointing into `cleared`.
    for (const dftracer::utils::store::Namespace& ns : build.cleared) {
        if (fenced.copy_info(ns, build.scope).state ==
            dftracer::utils::store::ScopeState::Absent)
            continue;
        more.push_back({dftracer::utils::store::Publish{
                            &ns, &build.scope, 0, nullptr,
                            dftracer::utils::store::Publish::Change::Dropped},
                        build.build_id});
    }
    return {};
}

dstd::Expected<dstd::Vector<dftracer::utils::store::internal::ScopeExpect>,
               dstd::Error>
FileBuild::Impl::expected_copies() const {
    dstd::Vector<dftracer::utils::store::internal::ScopeExpect> expects;
    if (!base) return expects;
    dstd::Vector<const dftracer::utils::store::Namespace*> held;
    held.reserve(copies.size() + 1);
    for (const Copy& copy : copies) held.push_back(&copy.ns);
    if (watched) held.push_back(&*watched);
    expects.reserve(held.size());
    for (const dftracer::utils::store::Namespace* ns : held) {
        auto seen = dftracer::utils::store::internal::mark(*base, *ns, scope);
        if (!seen) return dstd::Unexpected<dstd::Error>(seen.error());
        expects.push_back({ns, &scope, std::move(*seen)});
    }
    return expects;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> FileBuild::Impl::commit_task(
    dstd::SharedPtr<Impl> self) {
    dstd::Vector<dstd::SharedPtr<Impl>> group;
    group.push_back(std::move(self));
    auto errors = co_await commit_group_task(std::move(group));
    if (errors[0]) co_return dstd::Unexpected<dstd::Error>(*errors[0]);
    co_return dstd::Expected<void, dstd::Error>{};
}

coro::CoroTask<dstd::Vector<dstd::Optional<dstd::Error>>>
FileBuild::Impl::commit_group_task(dstd::Vector<dstd::SharedPtr<Impl>> group) {
    const std::size_t n = group.size();
    auto settled = dstd::defer([&group] {
        for (const auto& build : group) build->store.abandon(build->build_id);
    });
    dstd::Vector<dstd::Optional<dstd::Error>> errors(n);
    dstd::Vector<dftracer::utils::store::OwnedPublish> targets;
    dstd::Vector<dstd::Vector<dftracer::utils::store::internal::ScopeExpect>>
        expects(n);
    dstd::Vector<std::size_t> begin(n + 1, 0);
    for (std::size_t i = 0; i < n; ++i) {
        begin[i] = targets.size();
        auto prepared = co_await prepare(*group[i], targets);
        if (prepared) {
            auto expected = group[i]->expected_copies();
            if (expected)
                expects[i] = std::move(*expected);
            else
                prepared = dstd::Unexpected<dstd::Error>(expected.error());
        }
        if (!prepared) {
            errors[i] = prepared.error();
            targets.resize(begin[i], dftracer::utils::store::OwnedPublish{});
        }
    }
    begin[n] = targets.size();
    const dstd::String members = ext_spec(Ext::Members).name;
    // One group per file: a file whose change is refused never fails another.
    dstd::Vector<dftracer::utils::store::internal::PublishGroup> parts;
    dstd::Vector<std::size_t> owner;
    for (std::size_t i = 0; i < n; ++i) {
        if (errors[i]) continue;
        const bool drops =
            group[i]->drop_unwritten || !group[i]->cleared.empty();
        // A build of one tier drops nothing, but may be the shorter one too.
        const bool resolves = drops || group[i]->seen_stat.has_value();
        if (begin[i] == begin[i + 1] && !drops) continue;
        dftracer::utils::store::internal::PublishGroup part;
        part.targets = dstd::Span<const dftracer::utils::store::OwnedPublish>(
            targets.data() + begin[i], begin[i + 1] - begin[i]);
        part.expects =
            dstd::Span<const dftracer::utils::store::internal::ScopeExpect>(
                expects[i].data(), expects[i].size());
        if (resolves) {
            part.resolve = &FileBuild::Impl::resolve_drops;
            part.context = group[i].get();
            // A file with no members was never indexed, so it has no copies.
            for (const Copy& copy : group[i]->copies) {
                if (copy.ns.spec.name != members) continue;
                part.known_ns = &copy.ns;
                part.known_scope = &group[i]->scope;
            }
        }
        parts.push_back(part);
        owner.push_back(i);
    }
    if (parts.empty()) co_return errors;
    dftracer::utils::store::Store store = group[0]->store;
    auto published = co_await dftracer::utils::store::internal::publish_groups(
        store, dstd::Span<const dftracer::utils::store::internal::PublishGroup>(
                   parts.data(), parts.size()));
    for (std::size_t p = 0; p < parts.size(); ++p) {
        if (!published[p]) errors[owner[p]] = published[p].error();
    }
    co_return errors;
}

coro::CoroTask<dstd::Vector<dstd::Optional<dstd::Error>>>
IndexAccess::commit_group(dstd::Span<FileBuild* const> builds) {
    dstd::Vector<dstd::SharedPtr<FileBuild::Impl>> group;
    group.reserve(builds.size());
    for (FileBuild* build : builds) group.push_back(build->impl_);
    return FileBuild::Impl::commit_group_task(std::move(group));
}

coro::CoroTask<dstd::Vector<dstd::Optional<dstd::Error>>> commit_group(
    dstd::Span<FileBuild* const> builds) {
    return IndexAccess::commit_group(builds);
}

bool is_conflict(const dstd::Error& error) {
    return dftracer::utils::store::internal::is_conflict(error);
}

void FileBuild::keep_older_copies() { impl_->replaces_older = false; }

void FileBuild::keep_older_copies(const Snapshot& base) {
    keep_older_copies();
    if (const auto* held = IndexAccess::store_snapshot(base))
        impl_->base = *held;
}

void FileBuild::refuse_changed(const Snapshot& base) {
    const auto* held = IndexAccess::store_snapshot(base);
    if (held == nullptr) return;
    impl_->base = *held;
    impl_->watched = read_ns(Ext::Profile);
}

void FileBuild::refuse_shorter(const SourceStat& seen) {
    impl_->seen_stat = seen;
}

void FileBuild::clear(store::IndexExtension ext) {
    if (!builtin(ext)) {
        IndexAccess::record_error(
            *this, dstd::Error(dstd::Condition::InvalidArgument,
                               "index: not a built-in extension"));
        return;
    }
    IndexAccess::clear(*this, ext_spec(ext));
}

void FileBuild::finish(store::IndexExtension ext, std::uint64_t params_hash) {
    if (!builtin(ext)) {
        IndexAccess::record_error(
            *this, dstd::Error(dstd::Condition::InvalidArgument,
                               "index: not a built-in extension"));
        return;
    }
    IndexAccess::finish(*this, ext_spec(ext), params_hash);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> FileBuild::commit() {
    return Impl::commit_task(impl_);
}

dstd::Optional<FileRef> Snapshot::file(dstd::StringView path) const {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(*this);
    if (snap == nullptr) return dstd::nullopt;
    dftracer::utils::store::ScopeKey scope =
        dftracer::utils::store::ScopeKey::file(path);
    const dftracer::utils::store::CopyInfo info =
        snap->copy_info(read_ns(Ext::Members), scope);
    if (!copy_exists(info.state)) return dstd::nullopt;
    return IndexAccess::make_file(
        dstd::String(path.data(), path.size()), std::move(scope),
        info.sources.empty() ? SourceStat{} : info.sources[0]);
}

dstd::Expected<dstd::Vector<FileRef>, dstd::Error> Snapshot::files() const {
    dstd::Vector<FileRef> out;
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(*this);
    if (snap == nullptr) return out;
    auto listed = snap->scopes(read_ns(Ext::Members));
    if (!listed) return dstd::Unexpected<dstd::Error>(listed.error());
    for (dftracer::utils::store::ScopeEntry& entry : *listed) {
        if (entry.scope.kind != dftracer::utils::store::ScopeKind::File ||
            entry.scope.paths.empty() || !copy_exists(entry.copy.state))
            continue;
        dstd::String path = entry.scope.paths[0];
        out.push_back(IndexAccess::make_file(
            std::move(path), std::move(entry.scope),
            entry.copy.sources.empty() ? SourceStat{} : entry.copy.sources[0]));
    }
    return out;
}

bool is_append_of(dstd::PathView path, std::uint64_t size,
                  const SourceStat& stored) {
    if (size <= stored.size) return false;
    auto file = dstd::File::open(path, {});
    if (!file) return false;
    return fileio::calculate_file_hash(*file, stored.size) == stored.hash;
}

Freshness Snapshot::freshness(dstd::StringView path,
                              const SourceStat& now) const {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(*this);
    if (snap == nullptr) return Freshness::Missing;
    const dftracer::utils::store::CopyInfo info = snap->copy_info(
        read_ns(Ext::Members), dftracer::utils::store::ScopeKey::file(path));
    if (!copy_exists(info.state)) return Freshness::Missing;
    if (!info.sources.empty()) {
        if (!same_stat(info.sources[0], now)) return Freshness::Stale;
    } else if (info.state == dftracer::utils::store::ScopeState::Ready) {
        return Freshness::Stale;
    }
    return info.state == dftracer::utils::store::ScopeState::Failed
               ? Freshness::Failed
               : Freshness::Current;
}

Freshness Snapshot::extension(const FileRef& file, store::IndexExtension ext,
                              std::uint64_t params_hash) const {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(*this);
    if (snap == nullptr || !builtin(ext)) return Freshness::Missing;
    const dftracer::utils::store::CopyInfo info =
        snap->copy_info(read_ns(ext), IndexAccess::scope(file));
    switch (info.state) {
        case dftracer::utils::store::ScopeState::Absent:
            return Freshness::Missing;
        case dftracer::utils::store::ScopeState::Failed:
        case dftracer::utils::store::ScopeState::Bad:
            return Freshness::Failed;
        case dftracer::utils::store::ScopeState::Ready:
            break;
    }
    if (!IndexAccess::copy_current(info, file, ext == Ext::Catalog))
        return Freshness::Stale;
    return info.params_hash == params_hash ? Freshness::Current
                                           : Freshness::Stale;
}

bool Snapshot::holds_members(dstd::StringView path,
                             const SourceStat& recorded) const {
    const dftracer::utils::store::Snapshot* snap =
        IndexAccess::store_snapshot(*this);
    if (snap == nullptr) return false;
    const dftracer::utils::store::CopyInfo info = snap->copy_info(
        read_ns(Ext::Members), dftracer::utils::store::ScopeKey::file(path));
    return info.state == dftracer::utils::store::ScopeState::Ready &&
           !info.sources.empty() && same_source(info.sources[0], recorded);
}

bool same_source(const SourceStat& a, const SourceStat& b) {
    return a.mtime == b.mtime && a.size == b.size && a.hash == b.hash;
}

bool IndexAccess::copy_current(const dftracer::utils::store::CopyInfo& info,
                               const FileRef& file, bool needs_source) {
    if (info.state != dftracer::utils::store::ScopeState::Ready) return false;
    // A copy that names no source predates source stamps: trusted, unless the
    // kind always records one.
    if (info.sources.empty()) return !needs_source;
    return same_source(info.sources[0], file.stat());
}

namespace {

/// Roots kept open after their last user, so the steps of one query and a
/// reader that opens the index per file reuse one open store and its page
/// cache instead of reading the data file footers again.
constexpr std::size_t INDEX_ROOTS_RETAINED = 64;

class RetainedRoots {
   public:
    template <class Make>
    Index find_or_add(dstd::PathView root, Make make) {
        memory::detail::Scope general(memory::detail::Manager::get().general());
        // Both are destroyed after the lock is gone: dropping the last handle
        // of a store closes it.
        dstd::Optional<Index> candidate;
        Held dropped;
        // A hit takes the shared lock only, and stamps its entry, so openers
        // of the same or of other roots do not queue behind each other.
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            const auto known = find(root);
            if (known != roots_.end()) {
                known->used.store(next_tick(), std::memory_order_relaxed);
                candidate = known->index;
            }
        }
        // The stat of the check runs outside the lock.
        if (candidate && IndexAccess::is_current(*candidate)) return *candidate;
        dstd::Path real = real_root(root);
        const ChangeLock lock(*this);
        const auto known = find(root);
        if (known != roots_.end()) {
            if (!candidate || !IndexAccess::same(known->index, *candidate)) {
                known->used.store(next_tick(), std::memory_order_relaxed);
                return known->index;
            }
            // The directory was deleted or replaced, so the kept handle holds
            // files that are gone.
            dropped.splice(dropped.begin(), roots_, known);
        }
        Index made = make();
        roots_.emplace_front(root, std::move(real), made, next_tick());
        if (roots_.size() > INDEX_ROOTS_RETAINED) {
            auto oldest = std::next(roots_.begin());
            for (auto it = oldest; it != roots_.end(); ++it)
                if (it->used.load(std::memory_order_relaxed) <
                    oldest->used.load(std::memory_order_relaxed))
                    oldest = it;
            dropped.splice(dropped.begin(), roots_, oldest);
        }
        return made;
    }

    void clear() {
        Held dropped;
        const ChangeLock lock(*this);
        dropped.swap(roots_);
    }

    /// Drops the handles of the folder, under any name it was opened by.
    void forget(dstd::PathView root) {
        const dstd::Path real = real_root(root);
        Held dropped;
        const ChangeLock lock(*this);
        for (auto it = roots_.begin(); it != roots_.end();) {
            const auto next = std::next(it);
            if (it->root.str() == root.str() || it->real == real)
                dropped.splice(dropped.begin(), roots_, it);
            it = next;
        }
    }

    /// In the child of a fork, where a thread that is gone may hold a lock. The
    /// roots stay, so the next open of one closes the files that the child got
    /// from the parent.
    void renew_in_child() noexcept {
        Held kept;
        if (!is_changing_.load(std::memory_order_acquire)) kept.swap(roots_);
        const std::uint64_t tick = tick_.load(std::memory_order_relaxed);
        new (this) RetainedRoots();
        tick_.store(tick, std::memory_order_relaxed);
        for (auto it = kept.begin(); it != kept.end();) {
            const auto next = std::next(it);
            if (IndexAccess::is_idle(it->index))
                roots_.splice(roots_.end(), kept, it);
            it = next;
        }
        // An index that a thread was changing is left as it is, not destroyed.
        new (&kept) Held();
    }

   private:
    /// The lock of a thread that changes the list. The child of a fork reads
    /// the flag, as it cannot try a shared_mutex that a thread is locking.
    class ChangeLock {
       public:
        explicit ChangeLock(RetainedRoots& table)
            : lock_(table.mutex_), is_changing_(table.is_changing_) {
            is_changing_.exchange(true, std::memory_order_acquire);
        }
        ~ChangeLock() { is_changing_.store(false, std::memory_order_release); }

       private:
        std::lock_guard<std::shared_mutex> lock_;
        std::atomic<bool>& is_changing_;
    };

    struct Entry {
        Entry(dstd::PathView key, dstd::Path folder, Index handle,
              std::uint64_t tick)
            : root(key.str()),
              real(std::move(folder)),
              index(std::move(handle)),
              used(tick) {}

        dstd::Path root;
        /// `root` without links, taken when it was opened.
        dstd::Path real;
        Index index;
        /// The tick of the last open, so the entry that went unused longest
        /// is the one dropped past the limit.
        std::atomic<std::uint64_t> used;
    };
    using Held = dstd::List<Entry>;

    static dstd::Path real_root(dstd::PathView root) {
        auto real = dstd::fs::weakly_canonical(root);
        return real ? std::move(*real) : dstd::Path(root);
    }

    std::uint64_t next_tick() {
        return tick_.fetch_add(1, std::memory_order_relaxed) + 1;
    }

    Held::iterator find(dstd::PathView root) {
        return std::find_if(
            roots_.begin(), roots_.end(),
            [&](const auto& held) { return held.root.str() == root.str(); });
    }

    std::shared_mutex mutex_;
    std::atomic<bool> is_changing_{false};
    std::atomic<std::uint64_t> tick_{0};
    Held roots_;
};

RetainedRoots& retained_roots() {
    dftracer::utils::store::Store::register_shutdown_close();
    return dstd::singleton_closed_at_shutdown<RetainedRoots>();
}

[[maybe_unused]] const bool FORK_HOOKED =
    dstd::renew_singleton_in_child<RetainedRoots>();

}  // namespace

void release_root(dstd::PathView root) { retained_roots().forget(root); }

coro::CoroTask<dstd::Expected<void, dstd::Error>> close_root(dstd::Path root) {
    auto index = Index::open(root);
    if (!index) co_return dstd::Unexpected<dstd::Error>(index.error());
    auto found = IndexAccess::find_store(*index);
    if (!found) co_return dstd::Unexpected<dstd::Error>(found.error());
    dstd::Expected<void, dstd::Error> closed;
    if (*found) closed = co_await (*found)->close();
    // A failed close keeps its writer, and the next call closes it again.
    if (closed) release_root(root);
    co_return closed;
}

dstd::Expected<bool, dstd::Error> install_store_dir(dstd::PathView src,
                                                    dstd::PathView dst,
                                                    bool in_shard_run) {
    if (in_shard_run) {
        auto made = dstd::fs::create_directory(dst.parent());
        if (!made.has_value())
            return dstd::Unexpected<dstd::Error>(made.error());
    }
    return dftracer::utils::store::internal::install_dir(src, dst);
}

dstd::Expected<bool, dstd::Error> remove_store_dir(dstd::PathView store) {
    return dftracer::utils::store::internal::remove_root(store);
}

dstd::Expected<void, dstd::Error> remove_store_tree(
    dstd::PathView tree, dstd::Span<const dstd::PathView> roots) {
    return dftracer::utils::store::internal::remove_tree(tree, roots);
}

void release_all_roots() {
    cache::clear_cache_roots();
    retained_roots().clear();
    if (auto closed = dftracer::utils::store::Store::close_all(); !closed) {
        DFTRACER_UTILS_LOG_ERROR("index: close at exit: {}",
                                 closed.error().format());
    }
}

dstd::Expected<Index, dstd::Error> Index::open(dstd::PathView root) {
    if (root.empty()) return invalid("index: the root is empty");
    return retained_roots().find_or_add(root, [root] {
        auto impl = dstd::make_shared<Impl>();
        impl->root = dstd::Path(root);
        impl->store_dir = trace::index::store_dir(impl->root);
        return Index(std::move(impl));
    });
}

dstd::Expected<void, dstd::Error> Index::refresh() const {
    auto found = impl_->find_store();
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    return *found ? (*found)->refresh() : dstd::Expected<void, dstd::Error>{};
}

dstd::Expected<Snapshot, dstd::Error> Index::snapshot() const {
    auto found = impl_->find_store();
    if (!found) return dstd::Unexpected<dstd::Error>(found.error());
    if (!*found) return IndexAccess::make_snapshot(dstd::nullopt);
    auto taken = (*found)->snapshot();
    if (!taken) return dstd::Unexpected<dstd::Error>(taken.error());
    return IndexAccess::make_snapshot(std::move(*taken));
}

dstd::Expected<FileBuild, dstd::Error> Index::build(
    dstd::StringView path, const SourceStat& stat) const {
    if (path.empty()) return invalid("index: the path is empty");
    auto opened = impl_->open_store();
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    return IndexAccess::make_build(impl_->root, std::move(*opened),
                                   dftracer::utils::store::ScopeKey::file(path),
                                   stat);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Index::remove(
    dstd::StringView path) const {
    return IndexAccess::remove_task(impl_,
                                    dstd::String(path.data(), path.size()));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> IndexAccess::remove_task(
    dstd::SharedPtr<Index::Impl> impl, dstd::String path) {
    auto found = impl->find_store();
    if (!found) co_return dstd::Unexpected<dstd::Error>(found.error());
    if (!*found) co_return dstd::Expected<void, dstd::Error>{};
    dftracer::utils::store::ScopeKey scope =
        dftracer::utils::store::ScopeKey::file(
            dstd::StringView(path.data(), path.size()));
    auto dropping = drop_in_fence(**found, &pick_file_drops, &scope);
    co_return co_await dropping;
}

}  // namespace dftracer::utils::trace::index
