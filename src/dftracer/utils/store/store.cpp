// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/common/timer.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/tuple.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/runtime/spawn_detached.h>
#include <dftracer/utils/store/directory_key.h>
#include <dftracer/utils/store/engine_util.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/open_count.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/store/store_id.h>
#include <dftracer/utils/store/transaction.h>
#include <dftracer/utils/store/writer.h>
#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>

namespace dftracer::utils::store {

namespace {

using dstd::ByteView;
using engine::invalid_error;

/// Store::pack commits a rewritten copy in batches of about this size, which
/// bounds what it holds in memory.
constexpr std::size_t PACK_BATCH_BYTES = std::size_t{16} * 1024 * 1024;

/// Most batches hold few entries, and an arena grows by full blocks after this.
constexpr std::size_t FIRST_ARENA_BLOCK = 4096;

const std::array<std::uint8_t, 8> COUNT_VALUE = {1, 0, 0, 0, 0, 0, 0, 0};

/// Counts the forks this process came through. Each store call reads it, and
/// getpid would be one more system call for every snapshot.
std::atomic<std::uint64_t> g_forks{0};

dstd::Error forked_handle_error() {
    return dstd::Error(dstd::Condition::ForkedHandle,
                       "store: this handle belongs to the parent of a fork, "
                       "call Store::open in the child");
}

dstd::Error foreign_copy_error() {
    return dstd::Error(dstd::Condition::Unsupported,
                       "erase needs the copy this writer wrote, and another "
                       "data file holds the current copy of the scope");
}

/// Conflict: a group whose expectation did not hold. LockBusy: the lock
/// table stayed full. ViewIncomplete: the fenced view could not open a data
/// file. The last two are worth a retry.
enum class PublishErrc : std::int32_t {
    Conflict,
    LockBusy,
    ViewIncomplete,
    /// The physical root of the store was removed by the retire path.
    RootRetired,
    /// The root path names another directory, and the one this store opened
    /// was not retired, so it may come back.
    StaleRoot,
    /// An adopt found a source data file that is not closed.
    SourceOpen,
    /// A root that a lifecycle change locked left its path before the
    /// change took effect.
    SourceChanged,
    /// An adopt of a source on another file system.
    CrossDevice,
    /// A lifecycle change overlaps a removal or a root it cannot lock.
    TreeBusy,
    /// An adopt found a scope that reads differently in each store.
    ScopeClash
};

inline constexpr dstd::ErrorDomain PUBLISH_DOMAIN =
    dstd::make_error_domain("dftracer.utils.store.publish");

/// One row per PublishErrc, in enum order.
constexpr auto PUBLISH_ERROR_INFOS = [] {
    using enum PublishErrc;
    using enum dstd::Condition;
    struct Row {
        PublishErrc code;
        dstd::Condition condition;
        dstd::StringView name;
    };
    constexpr Row ROWS[] = {
        {Conflict, Cancelled, "CONFLICT"},
        {LockBusy, Timeout, "LOCK_BUSY"},
        {ViewIncomplete, Timeout, "VIEW_INCOMPLETE"},
        {RootRetired, NotFound, "ROOT_RETIRED"},
        {StaleRoot, Io, "STALE_ROOT"},
        {SourceOpen, InvalidArgument, "SOURCE_OPEN"},
        {SourceChanged, Cancelled, "SOURCE_CHANGED"},
        {CrossDevice, Unsupported, "CROSS_DEVICE"},
        {TreeBusy, Cancelled, "TREE_BUSY"},
        {ScopeClash, InvalidArgument, "SCOPE_CLASH"},
    };
    std::array<dstd::ErrorCodeInfo, std::size(ROWS)> infos{};
    for (std::size_t i = 0; i < infos.size(); ++i) {
        infos[i] = {&PUBLISH_DOMAIN, static_cast<std::int32_t>(ROWS[i].code),
                    ROWS[i].condition, ROWS[i].name};
    }
    return infos;
}();

constexpr const dstd::ErrorCodeInfo& error_info(PublishErrc code) noexcept {
    return PUBLISH_ERROR_INFOS[static_cast<std::size_t>(code)];
}

dstd::Error retired_error() {
    return dstd::Error(PublishErrc::RootRetired,
                       "store: the directory was deleted or replaced after "
                       "this store opened it, so the index was replaced");
}

dstd::Error stale_root_error(dstd::PathView dir) {
    return dstd::Error(
        PublishErrc::StaleRoot,
        dstd::fmt<"store: {} names another directory than the one this "
                  "store opened, which was not removed; reopen the store">(
            dir.str()));
}

std::atomic<std::uint64_t> g_fence_holds{0};
std::atomic<std::uint64_t> g_fence_ns{0};
std::atomic<std::uint64_t> g_fence_max_ns{0};
std::atomic<std::uint64_t> g_fence_views{0};

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<void (*)(internal::FencePoint)> g_fence_probe{nullptr};
std::atomic<int> g_lock_errno{0};
std::atomic<std::uint32_t> g_lock_errno_left{0};
std::atomic<bool> g_hold_record_tasks{false};
#endif

/// The tries of a lock while the lock table is full, and the wait before the
/// second, doubled after each.
constexpr int LOCK_TRIES = 8;
constexpr std::chrono::milliseconds LOCK_FIRST_WAIT{1};

void fence_probe([[maybe_unused]] internal::FencePoint point) {
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_fence_probe.load()) probe(point);
#endif
}

bool single_writer() {
    return common::Env::get<int>(
               common::constants::store::STORE_SINGLE_WRITER_ENV)
               .value_or(0) != 0;
}

/// One lock attempt that does not wait: true when held, false when another
/// open file holds the lock.
dstd::Expected<bool, dstd::Error> try_flock(const dstd::File& file) {
#if DFTRACER_UTILS_TEST_PROBES
    if (const int simulated = g_lock_errno.load(); simulated != 0) {
        if (g_lock_errno_left.load() != 0 &&
            g_lock_errno_left.fetch_sub(1) == 1) {
            g_lock_errno.store(0);
        }
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(simulated == ENOLCK ? dstd::Condition::Timeout
                                            : dstd::Condition::Unsupported,
                        "flock: simulated"));
    }
#endif
    return file.try_lock();
}

/// Takes the flock of `file`, waiting while another open file holds it. A
/// full lock table (Condition::Timeout) is tried again a few times, then is
/// a LockBusy error.
dstd::Expected<void, dstd::Error> flock_of(const dstd::File& file,
                                           dstd::PathView path) {
    std::chrono::milliseconds wait = LOCK_FIRST_WAIT;
    for (int attempt = 1;; ++attempt) {
        auto tried = try_flock(file);
        dstd::Optional<dstd::Error> failed;
        if (tried.has_value() && *tried) return {};
        if (tried.has_value()) {
            fence_probe(internal::FencePoint::Contended);
            auto locked = file.lock();
            if (locked) return {};
            failed = locked.error();
        } else {
            failed = tried.error();
        }
        if (!failed->is(dstd::Condition::Timeout)) {
            return dstd::Unexpected<dstd::Error>(std::move(*failed));
        }
        if (attempt == LOCK_TRIES) {
            return dstd::Unexpected<dstd::Error>(dstd::Error(
                PublishErrc::LockBusy,
                dstd::fmt<"store: the lock table stayed full for {} after {} "
                          "tries ({}); retry later">(path.str(), LOCK_TRIES,
                                                     failed->message())));
        }
        std::this_thread::sleep_for(wait);
        wait *= 2;
    }
}

void log_fence_hold(dstd::PathView dir, dstd::StringView kind,
                    std::uint64_t held_ns) {
    DFTRACER_UTILS_LOG_DEBUG("store: publish fence of {} held {} us for {}",
                             dir.str(), held_ns / 1000, kind);
}

/// The error of a change of a store on a file system with no advisory locks,
/// where only one process may write.
dstd::Error no_flock_error(dstd::PathView dir, const dstd::Error& cause) {
    return dstd::Error::from_format<
        "store: the file system of {} has no advisory locks ({}), so the "
        "changes of several processes cannot be ordered; set {}=1 when only "
        "one process writes this store">(
        dstd::Condition::Unsupported, dir.str(), cause.message(),
        common::constants::store::STORE_SINGLE_WRITER_ENV);
}

/// The error of a change that needs advisory locks on a file system that has
/// none: adopt and replace order two roots, which one process alone cannot.
dstd::Error needs_flock_error(dstd::PathView path, const dstd::Error& cause) {
    return dstd::Error::from_format<
        "store: {} has no advisory locks ({}), and adopt and replace need "
        "them also with {}=1">(
        dstd::Condition::Unsupported, path.str(), cause.message(),
        common::constants::store::STORE_SINGLE_WRITER_ENV);
}

bool same_file(const dstd::fs::FileStat& a, const dstd::fs::FileStat& b) {
    return a.dev == b.dev && a.ino == b.ino;
}

/// An open lock file by its (dev, ino), and whether the operation that
/// opened it holds that file already.
struct LockIdentity {
    dstd::fs::FileStat id{};
    bool held = false;
};

/// The (dev, ino) of the open lock files that their owner holds. A flock of
/// a second open of a held file waits for the owner itself, so each flock
/// checks its file here first.
class LockIds {
   public:
    /// The identity of the open lock file `file`, checked against every lock
    /// listed here.
    dstd::Expected<LockIdentity, dstd::Error> identify(
        const dstd::File& file) const {
        auto id = file.stat();
        if (!id) return dstd::Unexpected<dstd::Error>(id.error());
        return LockIdentity{*id, holds(*id)};
    }
    bool holds(const dstd::fs::FileStat& id) const {
        for (const dstd::fs::FileStat& one : ids_) {
            if (same_file(one, id)) return true;
        }
        return false;
    }
    void add(const dstd::fs::FileStat& id) { ids_.push_back(id); }
    void add(const LockIds& other) {
        for (const dstd::fs::FileStat& one : other.ids_) ids_.push_back(one);
    }
    void clear() { ids_.clear(); }

   private:
    dstd::Vector<dstd::fs::FileStat> ids_;
};

/// How a lock is taken: Block waits while another holds it, Try never
/// waits and reports a held lock as TreeBusy.
enum class LockWait { Block, Try };

/// The error of a lock that a Try take found held.
dstd::Error held_lock_error(dstd::PathView path) {
    return dstd::Error(
        PublishErrc::TreeBusy,
        dstd::fmt<"store: another operation holds the lock {}">(path.str()));
}

/// The flock of `file` as `wait` says.
dstd::Expected<void, dstd::Error> flock_as(const dstd::File& file,
                                           dstd::PathView path, LockWait wait) {
    if (wait == LockWait::Block) return flock_of(file, path);
    auto tried = try_flock(file);
    if (!tried.has_value()) {
        return dstd::Unexpected<dstd::Error>(tried.error());
    }
    if (!*tried) return dstd::Unexpected<dstd::Error>(held_lock_error(path));
    return {};
}

/// The error of a lock file that two roots of one operation share.
dstd::Error shared_lock_error(dstd::PathView dir, dstd::StringView kind) {
    return dstd::Error::from_format<
        "store: {} shares its {} lock file with another root; nothing "
        "changed">(dstd::Condition::InvalidArgument, dir.str(), kind);
}

/// A held publish lock and the identity of its file.
struct PublishLock {
    dstd::File file;
    dstd::fs::FileStat id{};
};

/// The flock of the publish lock file of `dir`, held while the file stays
/// open. Without flock support and with STORE_SINGLE_WRITER_ENV set, the file
/// is open and holds no lock, unless `allow_unlocked` is false. With
/// `pinned`, the open directory of the root, the lock is the file that
/// directory names whatever its path names. With `held`, the locks this
/// operation holds: a file among them is refused before each flock, which
/// would wait for this process itself.
dstd::Expected<PublishLock, dstd::Error> take_publish_lock(
    dstd::PathView dir, bool allow_unlocked = true,
    const dstd::Dir* pinned = nullptr, const LockIds* held = nullptr,
    LockWait wait = LockWait::Block) {
    const dstd::StringView name =
        common::constants::store::STORE_PUBLISH_LOCK_NAME;
    const dstd::Path path = dir / name;
    const auto open_lock = [&]() -> dstd::Expected<dstd::File, dstd::Error> {
        if (pinned == nullptr) {
            return dstd::File::open(path,
                                    {.access = dstd::Access::ReadWrite,
                                     .creation = dstd::Creation::IfNeeded});
        }
        auto fd = pinned->open_file(name, O_RDWR | O_CREAT);
        if (!fd) return dstd::Unexpected<dstd::Error>(fd.error());
        return dstd::File::from_native_handle(fd->release());
    };
    const LockIds none;
    for (;;) {
        auto opened = open_lock();
        if (!opened) {
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<
                    "store: cannot open the publish lock {}: {}">(
                    detail::path_is_gone(opened.error())
                        ? dstd::Condition::NotFound
                        : dstd::Condition::Io,
                    path.str(), opened.error().message()));
        }
        const auto mine = (held != nullptr ? *held : none).identify(*opened);
        if (!mine) return dstd::Unexpected<dstd::Error>(mine.error());
        if (mine->held) {
            return dstd::Unexpected<dstd::Error>(
                shared_lock_error(dir, "publish"));
        }
        auto locked = flock_as(*opened, path, wait);
        if (!locked) {
            if (!locked.error().is(dstd::Condition::Unsupported)) {
                return dstd::Unexpected<dstd::Error>(locked.error());
            }
            if (!allow_unlocked) {
                return dstd::Unexpected<dstd::Error>(
                    needs_flock_error(dir, locked.error()));
            }
            if (single_writer()) {
                return PublishLock{std::move(*opened), mine->id};
            }
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<
                    "store: the file system of {} has no advisory locks ({}), "
                    "so the changes of several processes cannot be ordered; "
                    "set {}=1 when only one process writes this store">(
                    dstd::Condition::Unsupported, dir.str(),
                    locked.error().message(),
                    common::constants::store::STORE_SINGLE_WRITER_ENV));
        }
        // A replaced directory leaves this lock on a file that the path no
        // longer names, which no later process locks.
        const auto named =
            pinned != nullptr ? pinned->stat(name) : dstd::fs::stat(path);
        if (named && same_file(*named, mine->id)) {
            return PublishLock{std::move(*opened), mine->id};
        }
        if (!named && !detail::path_is_gone(named.error())) {
            return dstd::Unexpected<dstd::Error>(named.error());
        }
        opened->close().discard();
    }
}

/// The count of fenced changes in the publish lock file. A file shorter than
/// the count reads as 0.
dstd::Expected<std::uint64_t, dstd::Error> read_change_count(
    const dstd::File& lock) {
    std::uint64_t count = 0;
    auto read = lock.read_at(
        0, dstd::Span<std::uint8_t>(reinterpret_cast<std::uint8_t*>(&count),
                                    sizeof(count)));
    if (!read) return dstd::Unexpected<dstd::Error>(read.error());
    if (*read != sizeof(count)) return std::uint64_t{0};
    return count;
}

dstd::Expected<void, dstd::Error> write_change_count(const dstd::File& lock,
                                                     std::uint64_t count) {
    auto written = lock.write_at(
        0, dstd::ByteView(reinterpret_cast<const std::byte*>(&count),
                          sizeof(count)));
    if (!written) return dstd::Unexpected<dstd::Error>(written.error());
    if (*written != sizeof(count)) {
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            dstd::Condition::Io, "store: a short write to the publish lock"));
    }
    return {};
}

/// Counts one more change in a held publish lock.
dstd::Expected<void, dstd::Error> count_change(const dstd::File& lock) {
    auto count = read_change_count(lock);
    if (!count) return dstd::Unexpected<dstd::Error>(count.error());
    return write_change_count(lock, *count + 1);
}

/// The process side of the fence of one physical root: every state of this
/// process that names the root, under any alias, waits on the same one.
struct LocalFence {
    coro::AsyncMutex mutex;
    /// True while a fence holds the mutex, also in the child of a fork.
    std::atomic<bool> held{false};
};

using RootIdentity = dstd::Pair<std::uint64_t, std::uint64_t>;

/// The objects of a process table by key, shared by every holder of a key.
/// An entry lives while a holder keeps its object, so the table is empty
/// again once each holder has called drop().
template <typename Key, typename T>
class SharedTable {
   public:
    dstd::SharedPtr<T> get(const Key& key) {
        memory::detail::Scope general(memory::detail::Manager::get().general());
        std::lock_guard<std::mutex> lock(mutex_);
        auto found = entries_.find(key);
        if (found != entries_.end()) {
            if (auto live = found->second.lock()) return live;
        }
        auto made = dstd::make_shared<T>();
        entries_.insert_or_assign(key, made);
        return made;
    }

    /// Erases the entry of `key` when no holder keeps its object. A holder
    /// calls it after it lets its object go.
    void drop(const Key& key) {
        memory::detail::Scope general(memory::detail::Manager::get().general());
        std::lock_guard<std::mutex> lock(mutex_);
        auto found = entries_.find(key);
        if (found != entries_.end() && found->second.expired())
            entries_.erase(found);
    }

    DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void lock_for_fork() {
        mutex_.lock();
    }
    DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void unlock_in_parent() {
        mutex_.unlock();
    }
    /// Forgets the objects of the parent: a thread that is gone may hold one.
    /// The old map is left as it is, as a fork handler frees nothing.
    DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void renew_in_child() {
        std::construct_at(&entries_);
        mutex_.unlock();
    }

   private:
    std::mutex mutex_;
    dstd::Map<Key, dstd::WeakPtr<T>> entries_;
};

SharedTable<RootIdentity, LocalFence>& local_fences() {
    static dstd::NoDestructor<SharedTable<RootIdentity, LocalFence>> table;
    return *table;
}

coro::CoroTask<void> lock_local(LocalFence& local) {
    co_await local.mutex.lock();
    local.held.store(true, std::memory_order_release);
}

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<bool> g_fail_retire_rename{false};
std::mutex g_fail_retire_mutex;
/// The root whose next retire rename fails, if any, by path and by the
/// identity it had, so a root that moved with its tree still matches.
dstd::Optional<dstd::Path> g_fail_retire_root;
dstd::Optional<RootIdentity> g_fail_retire_identity;
#endif

/// The error of a retire of `root` that a test asked to fail, by its path or
/// by the identity it had, so a root that moved with its tree still matches.
dstd::Expected<void, dstd::Error> retire_fault(
    [[maybe_unused]] dstd::PathView root,
    [[maybe_unused]] RootIdentity identity) {
#if DFTRACER_UTILS_TEST_PROBES
    bool fail = g_fail_retire_rename.exchange(false);
    {
        std::lock_guard<std::mutex> lock(g_fail_retire_mutex);
        const bool match =
            (g_fail_retire_root && g_fail_retire_root->str() == root.str()) ||
            (g_fail_retire_identity && *g_fail_retire_identity == identity);
        if (match) {
            g_fail_retire_root.reset();
            g_fail_retire_identity.reset();
            fail = true;
        }
    }
    if (fail) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::Io, "rename: simulated"));
    }
#endif
    return {};
}

/// The process side of the fence of one physical root, taken by a caller
/// that is no coroutine, after the root's lifecycle lock and before any
/// flock, in the order every fence takes them.
class LocalHold {
   public:
    explicit LocalHold(RootIdentity identity)
        : key_(identity), fence_(local_fences().get(identity)) {
        if (fence_->held.load(std::memory_order_acquire)) {
            fence_probe(internal::FencePoint::LocalWait);
        }
        auto runtime = default_runtime_shared();
        const bool reentrant = coro::Executor::current() == runtime->executor();
        coro::BlockingRegion block(reentrant ? runtime->executor() : nullptr);
        // The wait runs on a loop this thread drives, never as a task of
        // the pool: the caller holds a lifecycle lock that every worker may
        // wait for.
        coro::RunLoop loop;
        coro::CurrentScope bound(loop);
        lock_local(*fence_).get().discard();
    }
    LocalHold(const LocalHold&) = delete;
    LocalHold& operator=(const LocalHold&) = delete;
    ~LocalHold() { release(); }

    RootIdentity key() const { return key_; }

    void release() {
        if (!fence_) return;
        fence_->held.store(false, std::memory_order_release);
        fence_->mutex.unlock();
        fence_.reset();
        local_fences().drop(key_);
    }

   private:
    RootIdentity key_;
    dstd::SharedPtr<LocalFence> fence_;
};

/// The root lifecycle lock file of the root `dir`: `.<name>.root.lock` in
/// the parent of the root after symlinks, never inside the root, so no swap
/// or delete of the root removes it.
dstd::Path root_lock_path(dstd::PathView dir) {
    auto resolved = dstd::fs::weakly_canonical(dir);
    const dstd::Path root =
        resolved ? dstd::normalize(*resolved) : directory_key(dir);
    const dstd::String name =
        dstd::fmt<".{}.root.lock">(root.view().filename());
    const dstd::PathView parent = root.view().parent();
    return parent.empty() ? dstd::Path(name) : parent / name;
}

/// The one path of the root `dir`: the whole path after symlinks when it
/// exists, else its parent after symlinks, made when missing, and its name.
/// The lifecycle lock, the stats and the renames of a root then all name one
/// directory, also for a final component that is a symlink.
dstd::Expected<dstd::Path, dstd::Error> resolve_root(dstd::PathView dir) {
    const dstd::Path absolute = directory_key(dir);
    if (auto whole = dstd::fs::canonical(absolute.view())) {
        return dstd::normalize(*whole);
    }
    if (dstd::fs::lstat(absolute.view())) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: the root {} is a link "
                                     "to a directory that is not "
                                     "there">(dstd::Condition::InvalidArgument,
                                              absolute.str()));
    }
    const dstd::PathView parent = absolute.view().parent();
    if (parent.empty()) return absolute;
    dstd::fs::create_directories(parent).discard();
    auto real_parent = dstd::fs::canonical(parent);
    if (!real_parent) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<
                "store: cannot resolve the parent of {}: {}">(
                dstd::Condition::Io, absolute.str(),
                real_parent.error().message()));
    }
    return dstd::normalize(*real_parent) / absolute.view().filename();
}

/// The mutex that orders the threads of this process on one lifecycle lock.
SharedTable<dstd::String, std::mutex>& lifecycle_mutexes() {
    static dstd::NoDestructor<SharedTable<dstd::String, std::mutex>> table;
    return *table;
}

/// The process side of a lifecycle lock, taken here and released by
/// unlock_lifecycle() when the root locks go.
DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void lock_lifecycle(
    std::mutex& local) {
    if (local.try_lock()) return;
    fence_probe(internal::FencePoint::LifecycleWait);
    local.lock();
}

/// lock_lifecycle() only when no thread of this process holds it.
DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS bool try_lock_lifecycle(
    std::mutex& local) {
    return local.try_lock();
}

DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void unlock_lifecycle(
    std::mutex& local) {
    local.unlock();
}

/// The lifecycle locks of a set of roots, held until release. They order
/// root create, install, replace, adopt and removal; a root's fence is
/// always taken after them. A lock file named by an open directory is the
/// same file at a later take of the same target whatever an ancestor
/// rename does. Released on the thread that took them.
class RootLocks {
   public:
    /// The lock file `name` in the open directory `parent`, shown as
    /// `shown`; with no `parent`, the file at the path `shown`, whose
    /// missing parent is made only with `make_parent`.
    struct Target {
        dstd::SharedPtr<const dstd::Dir> parent;
        dstd::String name;
        dstd::Path shown;
        bool make_parent = true;
    };

    RootLocks() = default;
    RootLocks(const RootLocks&) = delete;
    RootLocks& operator=(const RootLocks&) = delete;
    RootLocks(RootLocks&& other) noexcept
        : held_(std::move(other.held_)), ids_(std::move(other.ids_)) {
        other.held_.clear();
    }
    RootLocks& operator=(RootLocks&&) = delete;
    ~RootLocks() { release(); }

    /// The locks of the roots `dirs` by path; the parent of a lock file is
    /// made when missing, unless `make_parent` is false: a missing parent is
    /// then NotFound. With `pinned`, each target holds the open parent of
    /// its lock file. Without flock support the locks hold only the process
    /// side when `allow_unlocked` and STORE_SINGLE_WRITER_ENV is set, else
    /// Unsupported.
    static dstd::Expected<RootLocks, dstd::Error> take(
        dstd::Span<const dstd::PathView> dirs, bool allow_unlocked,
        bool pinned = false, bool make_parent = true) {
        dstd::Vector<dstd::Path> paths;
        paths.reserve(dirs.size());
        for (const dstd::PathView dir : dirs)
            paths.push_back(root_lock_path(dir));
        dstd::sort(paths.begin(), paths.end());
        dstd::Vector<Target> targets;
        targets.reserve(paths.size());
        for (std::size_t at = 0; at < paths.size(); ++at) {
            const dstd::Path& path = paths[at];
            if (at > 0 && paths[at - 1] == path) continue;
            if (!pinned) {
                targets.push_back(Target{nullptr,
                                         dstd::String(path.view().filename()),
                                         path, make_parent});
                continue;
            }
            const dstd::PathView parent = path.view().parent();
            if (make_parent && !parent.empty()) {
                dstd::fs::create_directories(parent).discard();
            }
            auto dir =
                dstd::Dir::open(parent.empty() ? dstd::PathView(".") : parent);
            if (!dir)
                return dstd::Unexpected<dstd::Error>(
                    open_error(path, dir.error()));
            targets.push_back(
                Target{dstd::make_shared<const dstd::Dir>(std::move(*dir)),
                       dstd::String(path.view().filename()), path});
        }
        return take_at(std::move(targets), allow_unlocked);
    }

    /// The locks of `targets`, each opened by its directory or path and taken
    /// in the order of the (dev, ino) of the files, none of them a lock of
    /// `outer`, which the caller holds. One file under two names is
    /// refused, as its second flock would wait for the first. With
    /// `skip_gone`, a target whose directory was removed is left out: its
    /// root went with it. With LockWait::Try a lock that another holds is
    /// TreeBusy, and the locks taken before it go.
    static dstd::Expected<RootLocks, dstd::Error> take_at(
        dstd::Vector<Target> targets, bool allow_unlocked,
        const LockIds* outer = nullptr, bool skip_gone = false,
        LockWait wait = LockWait::Block) {
        const LockIds none;
        for (;;) {
            struct Opened {
                std::size_t target = 0;
                dstd::File file;
                dstd::fs::FileStat id{};
                bool again = false;
            };
            dstd::Vector<Opened> opened;
            opened.reserve(targets.size());
            for (std::size_t at = 0; at < targets.size(); ++at) {
                const Target& one = targets[at];
                auto file = open_target(one);
                if (!file) {
                    if (skip_gone && detail::path_is_gone(file.error())) {
                        continue;
                    }
                    return dstd::Unexpected<dstd::Error>(
                        open_error(one.shown, file.error()));
                }
                Opened item;
                item.target = at;
                item.file = std::move(*file);
                auto mine =
                    (outer != nullptr ? *outer : none).identify(item.file);
                if (!mine) return dstd::Unexpected<dstd::Error>(mine.error());
                if (mine->held) {
                    return dstd::Unexpected<dstd::Error>(
                        shared_lock_error(one.shown.view().parent(), "root"));
                }
                item.id = mine->id;
                opened.push_back(std::move(item));
            }
            const auto key = [&](const Opened& item) {
                return dstd::make_tuple(
                    item.id.dev, item.id.ino,
                    dstd::StringView(targets[item.target].name));
            };
            dstd::sort(opened.begin(), opened.end(),
                       [&](const Opened& a, const Opened& b) {
                           return key(a) < key(b);
                       });
            for (std::size_t at = 1; at < opened.size(); ++at) {
                Opened& item = opened[at];
                const Opened& before = opened[at - 1];
                if (!same_file(item.id, before.id)) continue;
                // One name of one directory given twice is one lock.
                const Target& mine = targets[item.target];
                const Target& theirs = targets[before.target];
                if (mine.name == theirs.name) {
                    const auto up = parent_of(mine);
                    const auto other_up = parent_of(theirs);
                    if (!up) return dstd::Unexpected<dstd::Error>(up.error());
                    if (!other_up) {
                        return dstd::Unexpected<dstd::Error>(other_up.error());
                    }
                    if (same_file(*up, *other_up)) {
                        item.again = true;
                        continue;
                    }
                }
                return dstd::Unexpected<dstd::Error>(shared_lock_error(
                    targets[item.target].shown.view().parent(), "root"));
            }
            RootLocks locks;
            bool stale = false;
            for (Opened& item : opened) {
                if (item.again) continue;
                const Target& one = targets[item.target];
                Held held;
                held.key = dstd::fmt<"{}:{}">(item.id.dev, item.id.ino);
                held.local = lifecycle_mutexes().get(held.key);
                if (wait == LockWait::Try && !try_lock_lifecycle(*held.local)) {
                    forget(held);
                    return dstd::Unexpected<dstd::Error>(
                        held_lock_error(one.shown.view()));
                }
                if (wait == LockWait::Block) lock_lifecycle(*held.local);
                auto locked = flock_as(item.file, one.shown.view(), wait);
                if (!locked) {
                    const bool unlocked_ok =
                        locked.error().is(dstd::Condition::Unsupported) &&
                        allow_unlocked && single_writer();
                    if (!unlocked_ok) {
                        unlock_lifecycle(*held.local);
                        forget(held);
                        if (locked.error().is(dstd::Condition::Unsupported)) {
                            const dstd::PathView parent =
                                one.shown.view().parent();
                            return dstd::Unexpected<dstd::Error>(
                                allow_unlocked
                                    ? no_flock_error(parent, locked.error())
                                    : needs_flock_error(one.shown.view(),
                                                        locked.error()));
                        }
                        return dstd::Unexpected<dstd::Error>(locked.error());
                    }
                }
                held.file = std::move(item.file);
                held.target = one;
                locks.held_.push_back(std::move(held));
                locks.ids_.add(item.id);
                // A removal of the parent tree may have unlinked the file
                // this flock holds, so only the file the name still names
                // counts.
                const auto named = one.parent != nullptr
                                       ? one.parent->stat(one.name)
                                       : dstd::fs::stat(one.shown.view());
                if (!named || !same_file(*named, item.id)) {
                    stale = true;
                    break;
                }
            }
            if (!stale) return locks;
            locks.release();
        }
    }

    /// The lock files held, for the flocks the same operation takes next.
    const LockIds& ids() const { return ids_; }

    /// What a later take names to take the same locks again.
    dstd::Vector<Target> targets() const {
        dstd::Vector<Target> all;
        all.reserve(held_.size());
        for (const Held& one : held_) all.push_back(one.target);
        return all;
    }

    void release() {
        while (!held_.empty()) {
            Held& last = held_.back();
            last.file.unlock().discard();
            last.file.close().discard();
            unlock_lifecycle(*last.local);
            forget(last);
            held_.pop_back();
        }
        ids_.clear();
    }

   private:
    struct Held {
        dstd::String key;
        dstd::SharedPtr<std::mutex> local;
        dstd::File file;
        Target target;
    };

    /// The lock file of `one`, made when missing. A path target with
    /// `make_parent` makes its parent too, also at a retry after a removal
    /// took the old one.
    static dstd::Expected<dstd::File, dstd::Error> open_target(
        const Target& one) {
        if (one.parent == nullptr) {
            const dstd::PathView up = one.shown.view().parent();
            if (one.make_parent && !up.empty()) {
                dstd::fs::create_directories(up).discard();
            }
            return dstd::File::open(one.shown,
                                    {.access = dstd::Access::ReadWrite,
                                     .creation = dstd::Creation::IfNeeded});
        }
        auto fd = one.parent->open_file(one.name, O_RDWR | O_CREAT);
        if (!fd) return dstd::Unexpected<dstd::Error>(fd.error());
        return dstd::File::from_native_handle(fd->release());
    }
    /// The identity of the directory that holds the lock file of `one`.
    static dstd::Expected<dstd::fs::FileStat, dstd::Error> parent_of(
        const Target& one) {
        if (one.parent != nullptr) return one.parent->stat(".");
        const dstd::PathView up = one.shown.view().parent();
        return dstd::fs::stat(up.empty() ? dstd::PathView(".") : up);
    }
    static dstd::Error open_error(const dstd::Path& path,
                                  const dstd::Error& cause) {
        return dstd::Error::from_format<
            "store: cannot open the root lock {}: {}">(
            detail::path_is_gone(cause) ? dstd::Condition::NotFound
                                        : dstd::Condition::Io,
            path.str(), cause.message());
    }
    static void forget(Held& held) {
        held.local.reset();
        lifecycle_mutexes().drop(held.key);
    }
    dstd::Vector<Held> held_;
    LockIds ids_;
};

/// Every lock one operation holds, each listed with its open handle: root
/// locks, publish locks and the process fences taken before them, and the
/// identity of each root whose publish lock it holds. The owner alone
/// closes them, in the reverse order of their takes, at release() or when
/// it ends.
class HeldLocks {
   public:
    HeldLocks() = default;
    HeldLocks(const HeldLocks&) = delete;
    HeldLocks& operator=(const HeldLocks&) = delete;
    ~HeldLocks() { release(); }

    /// The lock files held, for the flocks the operation takes next.
    const LockIds& ids() const { return ids_; }
    bool holds(const dstd::fs::FileStat& id) const { return ids_.holds(id); }

    void add(RootLocks locks) {
        ids_.add(locks.ids());
        Entry entry;
        entry.roots.emplace(std::move(locks));
        entries_.push_back(std::move(entry));
    }
    void add(dstd::UniquePtr<LocalHold> local) {
        Entry entry;
        entry.local = std::move(local);
        entries_.push_back(std::move(entry));
    }
    /// The publish lock `fence` of the root `root`, held from here; the
    /// file stays valid until release().
    const dstd::File& add(PublishLock fence, RootIdentity root) {
        ids_.add(fence.id);
        roots_.push_back(root);
        Entry entry;
        entry.fence = std::move(fence.file);
        entries_.push_back(std::move(entry));
        return entries_.back().fence;
    }

    /// True when this operation holds the publish lock of the root `root`.
    bool holds_root(RootIdentity root) const {
        for (const RootIdentity& one : roots_) {
            if (one == root) return true;
        }
        return false;
    }
    /// True when this operation holds the process side of the fence of
    /// `root`, also after forget_root(): it stays held until release().
    bool holds_local(RootIdentity root) const {
        for (const Entry& one : entries_) {
            if (one.local && one.local->key() == root) return true;
        }
        return false;
    }
    /// Drops the root `root`, which this operation removed, so a later
    /// directory with its identity is not taken for it.
    void forget_root(RootIdentity root) {
        for (std::size_t at = 0; at < roots_.size();) {
            if (roots_[at] == root) {
                roots_[at] = roots_.back();
                roots_.pop_back();
            } else {
                ++at;
            }
        }
    }

    void release() {
        while (!entries_.empty()) {
            Entry& last = entries_.back();
            last.fence.close().discard();
            last.local.reset();
            if (last.roots) last.roots->release();
            entries_.pop_back();
        }
        ids_.clear();
        roots_.clear();
    }

   private:
    /// One take: a root lock set, a process fence or a publish lock.
    struct Entry {
        dstd::Optional<RootLocks> roots;
        dstd::UniquePtr<LocalHold> local;
        dstd::File fence;
    };
    LockIds ids_;
    dstd::Vector<RootIdentity> roots_;
    dstd::Deque<Entry> entries_;
};

/// Makes the missing root `dir` and its store id, under its lifecycle lock.
/// True when this call made it.
dstd::Expected<bool, dstd::Error> create_root_locked(dstd::PathView dir) {
    const auto existed = dstd::fs::exists(dir);
    if (existed.has_value() && *existed) return false;
    const auto made = dstd::fs::create_directories(dir);
    if (!made.has_value()) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<
                "store: cannot create the directory {}: {}">(
                dstd::Condition::Io, dir.str(), made.error().message()));
    }
    // The id goes into the directory made here, by its descriptor.
    auto held = dstd::File::open(dir, dstd::OpenOptions{});
    if (!held) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot open the directory {}: {}">(
                dstd::Condition::Io, dir.str(), held.error().message()));
    }
    detail::IdFile seen = detail::IdFile::Missing;
    detail::ensure_store_id(*held, &seen);
    // The publish lock too, so the first fence finds it. On a failure the
    // fence makes it under the lifecycle lock.
    auto lock = dstd::File::open_at(
        *held, common::constants::store::STORE_PUBLISH_LOCK_NAME,
        {.access = dstd::Access::ReadWrite,
         .creation = dstd::Creation::IfNeeded});
    if (lock) lock->close().discard();
    return true;
}

/// The file of a removal container whose flock marks its removal live.
constexpr dstd::StringView REMOVAL_CLAIM = ".claim";
/// The entry of a removal container that holds the moved tree.
constexpr dstd::StringView REMOVAL_TREE = "tree";
/// The tag of a removal container's name, before its random suffix.
constexpr dstd::StringView REMOVAL_TAG = ".removed.";
/// The tag of the name that it has before its claim is held.
constexpr dstd::StringView STAGE_TAG = ".stage.";
/// The length of the random suffix of a container's name.
constexpr std::size_t CONTAINER_SUFFIX_CHARS = 6;

/// A removal container next to a tree, with its claim held.
struct RemovalBox {
    dstd::String name;
    dstd::Dir dir;
    dstd::File claim;
};

bool names_root_file(dstd::StringView name) {
    return name == detail::STORE_ID_FILE ||
           name == dstd::StringView(
                       common::constants::store::STORE_PUBLISH_LOCK_NAME);
}

dstd::Error moved_error(dstd::PathView root) {
    return dstd::Error(
        PublishErrc::SourceChanged,
        dstd::fmt<"store: {} left its path while it was locked; nothing "
                  "changed, retry">(root.str()));
}

/// A root held by descriptors, its parent and itself, so each later step
/// names the directory that was locked, whatever an ancestor rename does.
struct PinnedRoot {
    dstd::Path path;
    dstd::Dir parent;
    dstd::Dir dir;
    dstd::fs::FileStat parent_id{};
    dstd::fs::FileStat id{};

    dstd::StringView name() const { return path.view().filename(); }
    RootIdentity identity() const { return RootIdentity(id.dev, id.ino); }

    /// True when the path still names this directory in this parent.
    bool at_path() const {
        const auto named = parent.lstat(name());
        if (!named || !same_file(*named, id)) return false;
        const auto now = dstd::fs::stat(path.view());
        if (!now || !same_file(*now, id)) return false;
        const dstd::PathView up = path.view().parent();
        const auto up_now =
            dstd::fs::stat(up.empty() ? dstd::PathView(".") : up);
        return up_now && same_file(*up_now, parent_id);
    }
};

/// Pins the directory at the resolved path `path`. The error of a missing
/// directory is NotFound.
dstd::Expected<PinnedRoot, dstd::Error> pin_root(dstd::PathView path) {
    PinnedRoot pin;
    pin.path = dstd::Path(path);
    const dstd::PathView up = path.parent();
    auto parent = dstd::Dir::open(up.empty() ? dstd::PathView(".") : up);
    if (!parent) return dstd::Unexpected<dstd::Error>(parent.error());
    auto dir = parent->open_dir(path.filename());
    if (!dir) return dstd::Unexpected<dstd::Error>(dir.error());
    auto parent_id = parent->stat(".");
    if (!parent_id) return dstd::Unexpected<dstd::Error>(parent_id.error());
    auto id = dir->stat(".");
    if (!id) return dstd::Unexpected<dstd::Error>(id.error());
    pin.parent = std::move(*parent);
    pin.dir = std::move(*dir);
    pin.parent_id = *parent_id;
    pin.id = *id;
    if (!pin.at_path()) {
        return dstd::Unexpected<dstd::Error>(moved_error(path));
    }
    return pin;
}

/// The descriptor `fd` as a File that owns it.
dstd::File file_of(dstd::ScopedFd fd) {
    return dstd::File::from_native_handle(fd.release());
}

}  // namespace

dstd::Path directory_key(dstd::PathView dir) {
    const auto absolute = dstd::fs::absolute(dir);
    if (!absolute) return dstd::Path(dir);
    return dstd::normalize(*absolute);
}

bool operator==(const NamespaceSpec& a, const NamespaceSpec& b) {
    return a.name == b.name && a.format_version == b.format_version &&
           a.fold == b.fold && a.durable == b.durable && a.shared == b.shared;
}

bool operator!=(const NamespaceSpec& a, const NamespaceSpec& b) {
    return !(a == b);
}

ScopeKey ScopeKey::root() { return ScopeKey{}; }

ScopeKey ScopeKey::file(dstd::StringView path) {
    ScopeKey key;
    key.kind = ScopeKind::File;
    key.paths.push_back(dstd::String(path.data(), path.size()));
    return key;
}

ScopeKey ScopeKey::files(dstd::Span<const dstd::StringView> paths) {
    ScopeKey key;
    key.kind = ScopeKind::Files;
    key.paths.reserve(paths.size());
    for (const dstd::StringView path : paths)
        key.paths.push_back(dstd::String(path.data(), path.size()));
    std::sort(key.paths.begin(), key.paths.end());
    key.paths.erase(std::unique(key.paths.begin(), key.paths.end()),
                    key.paths.end());
    return key;
}

int compare_scopes(const ScopeKey& a, const ScopeKey& b) {
    if (a.kind != b.kind) {
        return static_cast<std::uint8_t>(a.kind) <
                       static_cast<std::uint8_t>(b.kind)
                   ? -1
                   : 1;
    }
    const std::size_t common =
        a.paths.size() < b.paths.size() ? a.paths.size() : b.paths.size();
    for (std::size_t i = 0; i < common; ++i) {
        const int cmp = a.paths[i].compare(b.paths[i]);
        if (cmp != 0) return cmp < 0 ? -1 : 1;
    }
    if (a.paths.size() < b.paths.size()) return -1;
    if (a.paths.size() > b.paths.size()) return 1;
    return 0;
}

bool operator==(const ScopeKey& a, const ScopeKey& b) {
    return compare_scopes(a, b) == 0;
}

bool operator!=(const ScopeKey& a, const ScopeKey& b) { return !(a == b); }

bool operator<(const ScopeKey& a, const ScopeKey& b) {
    return compare_scopes(a, b) < 0;
}

ByteView Batch::keep(ByteView bytes) {
    if (bytes.empty()) return {};
    if (!arena_)
        arena_ = dstd::make_unique<dstd::StringArena>(FIRST_ARENA_BLOCK);
    const dstd::StringView kept = arena_->push(
        {reinterpret_cast<const char*>(bytes.data()), bytes.size()});
    return {reinterpret_cast<const std::byte*>(kept.data()), kept.size()};
}

void Batch::record_error(dstd::Condition condition) {
    if (!error_) error_ = dstd::Error(condition);
}

void Batch::add(ByteView key, ByteView value) {
    const ByteView kept_key = keep(key);
    entries_.push_back(Entry{kept_key, keep(value)});
}

void Batch::erase(ByteView key) {
    if (error_) return;
    dstd::Vector<std::byte> end(key.size() + 1, std::byte{0});
    std::copy_n(key.data(), key.size(), end.begin());
    const ByteView kept_begin = keep(key);
    erases_.push_back(EraseEntry{kept_begin, keep({end.data(), end.size()})});
}

void Batch::erase_range(ByteView begin, ByteView end) {
    if (error_) return;
    const ByteView kept_begin = keep(begin);
    erases_.push_back(EraseEntry{kept_begin, keep(end)});
}

void Batch::put(ByteView key, ByteView value) {
    if (error_) return;
    if (fold_ != FoldKind::None) {
        record_error(dstd::Condition::InvalidArgument);
        return;
    }
    add(key, value);
}

void Batch::put_ref(ByteView key, ByteView value) {
    if (error_) return;
    if (fold_ != FoldKind::None) {
        record_error(dstd::Condition::InvalidArgument);
        return;
    }
    entries_.push_back(Entry{key, value});
}

void Batch::fold(ByteView key, ByteView value) {
    if (error_) return;
    if (fold_ == FoldKind::None) {
        record_error(dstd::Condition::InvalidArgument);
        return;
    }
    if (fold_ == FoldKind::Count) {
        add(key, ByteView{COUNT_VALUE.data(), COUNT_VALUE.size()});
        return;
    }
    auto checked = engine::check_fold_value(fold_, value);
    if (!checked) {
        error_ = checked.error();
        return;
    }
    add(key, value);
}

Cursor::Cursor(Cursor&&) noexcept = default;

Cursor& Cursor::operator=(Cursor&& other) noexcept {
    impl_ = std::move(other.impl_);
    owner_ = std::move(other.owner_);
    return *this;
}

Cursor::~Cursor() = default;

bool Cursor::at_end() const { return impl_->at_end(); }

dstd::ByteView Cursor::key() const { return impl_->key(); }

const ScopeKey& Cursor::scope() const { return impl_->scope(); }

dstd::Expected<dstd::ByteView, dstd::Error> Cursor::value() {
    return impl_->value();
}

void Cursor::next() { impl_->next(); }

const dstd::Optional<dstd::Error>& Cursor::error() const {
    return impl_->error();
}

CopyInfo Snapshot::copy_info(const Namespace& ns, const ScopeKey& scope) const {
    return impl_->copy_info(ns.spec, scope);
}

dstd::Expected<dstd::Optional<Value>, dstd::Error> Snapshot::get(
    const Namespace& ns, const ScopeKey& scope, dstd::ByteView key) const {
    return impl_->get(ns.spec, scope, key);
}

dstd::Expected<dstd::Vector<dstd::Optional<Value>>, dstd::Error>
Snapshot::multi_get(const Namespace& ns, const ScopeKey& scope,
                    dstd::Span<const dstd::ByteView> keys) const {
    dstd::Vector<dstd::Optional<Value>> values;
    values.reserve(keys.size());
    for (const dstd::ByteView key : keys) {
        auto found = impl_->get(ns.spec, scope, key);
        if (!found) return dstd::Unexpected<dstd::Error>(found.error());
        values.push_back(std::move(*found));
    }
    return values;
}

Cursor Snapshot::scan(const Namespace& ns, const ScopeKey& scope,
                      dstd::ByteView prefix) const {
    return wrap(impl_->scan(ns.spec, scope, prefix));
}

Cursor Snapshot::scan(const Namespace& ns, const ScopeKey& scope,
                      dstd::ByteView begin, dstd::ByteView end) const {
    return wrap(impl_->scan(ns.spec, scope, begin, end));
}

Cursor Snapshot::scan(const Namespace& ns, dstd::Span<const ScopeKey> scopes,
                      dstd::ByteView begin, dstd::ByteView end) const {
    return wrap(impl_->scan(ns.spec, scopes, begin, end));
}

Cursor Snapshot::scan_all(const Namespace& ns, dstd::ByteView begin,
                          dstd::ByteView end) const {
    return wrap(impl_->scan_all(ns.spec, begin, end));
}

dstd::Expected<dstd::Vector<ScopeEntry>, dstd::Error> Snapshot::scopes(
    const Namespace& ns) const {
    return impl_->scopes(ns.spec);
}

dstd::Expected<dstd::Vector<NamespaceDecl>, dstd::Error> Snapshot::namespaces()
    const {
    return impl_->namespaces();
}

Cursor Snapshot::wrap(engine::ScanCursor&& scan) const {
    Cursor cursor;
    cursor.owner_ = impl_;
    cursor.impl_ = dstd::make_unique<engine::ScanCursor>(std::move(scan));
    return cursor;
}

struct internal::StoreAccess {
    static Snapshot wrap(dstd::SharedPtr<const engine::Snapshot> impl) {
        Snapshot view;
        view.impl_ = std::move(impl);
        return view;
    }

    static const engine::Snapshot& impl(const Snapshot& view) {
        return *view.impl_;
    }

    static coro::CoroTask<dstd::Vector<dstd::Expected<void, dstd::Error>>>
    publish_groups(Store& store, dstd::Span<const PublishGroup> groups);

    static coro::CoroTask<dstd::Expected<void, dstd::Error>> copy_scopes(
        Store& store, const Snapshot& from, const Snapshot& seen,
        dstd::Span<const ScopeCopy> scopes, PublishGroup::Resolve resolve,
        void* context);

    static void close_all_at_exit();
    static std::size_t live_stores();

    /// Forgets the states of the parent in the child of a fork. The caller
    /// holds the registry mutex.
    static void renew_registry_in_child();

    /// Store::adopt(), and with `retire_source` the retire of the source
    /// root under the same locks.
    static dstd::Expected<std::size_t, dstd::Error> adopt(
        dstd::PathView from_dir, dstd::PathView to_dir, bool retire_source,
        dstd::Span<const ScopeCopy> settled);
    /// Marks every open state of the physical root `identity` retired. The
    /// caller holds the root's lifecycle lock and fence, and keeps the
    /// states in `keep` until it let them go, so no last owner closes one
    /// under them.
    static void mark_retired(dstd::Pair<std::uint64_t, std::uint64_t> identity,
                             dstd::Vector<dstd::SharedPtr<void>>& keep);
};

namespace {

std::atomic<std::uint64_t> open_count{0};
std::atomic<std::uint64_t> next_generation{1};

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<void (*)()> g_open_probe{nullptr};
#endif

std::mutex& registry_mutex() {
    static dstd::NoDestructor<std::mutex> value;
    return *value;
}

// The registry comes first, as State::get_or_open() takes the fence table
// under it.
DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void lock_tables_for_fork() {
    registry_mutex().lock();
    local_fences().lock_for_fork();
    lifecycle_mutexes().lock_for_fork();
}

DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void unlock_tables_in_parent() {
    lifecycle_mutexes().unlock_in_parent();
    local_fences().unlock_in_parent();
    registry_mutex().unlock();
}

DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void renew_tables_in_child() {
    g_forks.fetch_add(1, std::memory_order_relaxed);
    lifecycle_mutexes().renew_in_child();
    local_fences().renew_in_child();
    internal::StoreAccess::renew_registry_in_child();
    registry_mutex().unlock();
}

// A holder of a table allocates and adds a shutdown hook, so a fork takes the
// tables before those locks: they register first, and prepare handlers run last
// registered first. At load, so no fork meets a half-made registration.
[[maybe_unused]] const bool FORK_HANDLER_REGISTERED = [] {
    dstd::install_shutdown_fork_hooks();
    if (::pthread_atfork(lock_tables_for_fork, unlock_tables_in_parent,
                         renew_tables_in_child) != 0) {
        dstd::fatal("store: cannot register the fork handler");
    }
    return true;
}();

void close_all_at_shutdown() noexcept {
    internal::StoreAccess::close_all_at_exit();
}

/// The lifecycle lock file of the root `name`, in the directory that holds
/// the root.
dstd::String root_lock_name(dstd::StringView name) {
    return dstd::fmt<".{}.root.lock">(name);
}

/// The reads of one directory that a delete makes while entries keep
/// arriving in it.
constexpr int DELETE_ROUNDS = 16;

/// The directory at the relative path `rel` below the open directory `top`,
/// each step opened by descriptor with no symlink followed.
dstd::Expected<dstd::Dir, dstd::Error> open_below(const dstd::Dir& top,
                                                  dstd::StringView rel) {
    auto at = dstd::Dir::open_fd(top.fd());
    if (!at) return at;
    while (!rel.empty()) {
        const std::size_t cut = rel.find('/');
        auto next = at->open_dir_nofollow(rel.substr(0, cut));
        if (!next) return next;
        *at = std::move(*next);
        rel = cut == dstd::StringView::npos ? dstd::StringView()
                                            : rel.substr(cut + 1);
    }
    return at;
}

/// The delete of trees by descriptor for one operation, which holds the
/// locks in `held`. Each directory is read, then checked: a root has its
/// lock, its process fence and its publish lock taken and is retired before
/// anything of it goes. Only the entries read are removed, and the
/// directory goes by an rmdir, which fails when an entry arrived after the
/// read: the directory is then read and checked again. The delete never
/// waits for a lock: one that another operation holds ends it with
/// TreeBusy. Each lock it takes joins `held`, which closes it after the
/// delete.
class TreeDelete {
   public:
    TreeDelete(HeldLocks& held, dstd::Vector<dstd::SharedPtr<void>>& keep)
        : held_(held), keep_(keep) {}
    TreeDelete(const TreeDelete&) = delete;
    TreeDelete& operator=(const TreeDelete&) = delete;

    /// Removes the entry `name` of the open directory `parent`, shown as
    /// `shown`, with all below it. A missing entry is success.
    dstd::Expected<void, dstd::Error> remove(const dstd::Dir& parent,
                                             dstd::StringView name,
                                             dstd::PathView shown) {
        // The root this delete holds, from any round. Once its directory is
        // gone another directory may take its identity.
        dstd::Optional<RootIdentity> held_id;
        const auto finish = [&](dstd::Expected<void, dstd::Error> result) {
            if (result && held_id) held_.forget_root(*held_id);
            return result;
        };
        for (int round = 0; round < DELETE_ROUNDS; ++round) {
            const auto found = parent.lstat(name);
            if (!found) return finish(gone_is_done(found.error()));
            if (found->kind != dstd::fs::FileKind::Directory) {
                auto unlinked = parent.unlink(name);
                if (!unlinked) return finish(gone_is_done(unlinked.error()));
                return finish({});
            }
            auto dir = parent.open_dir_nofollow(name);
            if (!dir) return finish(gone_is_done(dir.error()));
            fence_probe(internal::FencePoint::DeleteOpened);
            auto listing = read(*dir, shown);
            if (!listing) return dstd::Unexpected<dstd::Error>(listing.error());
            fence_probe(internal::FencePoint::DeleteListed);
            // The check comes after the read, so each entry read was there
            // at the check; a root made later fails the rmdir below.
            auto taken = take_if_root(parent, name, *dir, shown);
            if (!taken) return dstd::Unexpected<dstd::Error>(taken.error());
            if (*taken) held_id = *taken;
            auto cleared = clear(*dir, *listing, shown);
            if (!cleared) return cleared;
            fence_probe(internal::FencePoint::DeleteCleared);
            auto removed = parent.remove_dir(name);
            if (!removed.has_value()) {
                return finish(gone_is_done(removed.error()));
            }
            if (*removed) return finish({});
        }
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<
                "store: {} kept getting new entries while it was removed">(
                dstd::Condition::Io, shown.str()));
    }

   private:
    static dstd::Expected<void, dstd::Error> gone_is_done(
        const dstd::Error& error) {
        if (detail::path_is_gone(error)) return {};
        return dstd::Unexpected<dstd::Error>(error);
    }

    /// The entries of one directory read, by kind.
    struct Listing {
        dstd::Vector<dstd::String> dirs;
        dstd::Vector<dstd::String> files;
    };

    /// The entries of `dir`, shown as `shown`.
    static dstd::Expected<Listing, dstd::Error> read(const dstd::Dir& dir,
                                                     dstd::PathView shown) {
        auto listing = dir.entries();
        if (!listing) return dstd::Unexpected<dstd::Error>(listing.error());
        Listing read;
        for (const dstd::DirEntry& entry : *listing) {
            dstd::fs::FileKind kind = entry.kind;
            if (kind == dstd::fs::FileKind::Unknown) {
                const auto found = dir.lstat(entry.name);
                if (!found) {
                    if (detail::path_is_gone(found.error())) continue;
                    return dstd::Unexpected<dstd::Error>(found.error());
                }
                kind = found->kind;
            }
            if (kind == dstd::fs::FileKind::Directory) {
                read.dirs.emplace_back(entry.name);
            } else {
                read.files.emplace_back(entry.name);
            }
        }
        if (listing->error() != 0) {
            return dstd::Unexpected<dstd::Error>(
                dstd::Error(dstd::Condition::Io,
                            dstd::fmt<"store: cannot list {}: errno {}">(
                                shown.str(), listing->error())));
        }
        return read;
    }

    /// Removes the entries `read` of `dir`, shown as `shown`: the
    /// directories first, then the rest, so a root lock file goes after its
    /// root.
    dstd::Expected<void, dstd::Error> clear(const dstd::Dir& dir, Listing& read,
                                            dstd::PathView shown) {
        fence_probe(internal::FencePoint::DeleteRead);
        dstd::sort(read.dirs.begin(), read.dirs.end());
        for (const dstd::String& name : read.dirs) {
            auto removed = remove(dir, name, shown / name);
            if (!removed) return removed;
        }
        for (const dstd::String& name : read.files) {
            auto unlinked = dir.unlink(name);
            if (!unlinked) {
                auto done = gone_is_done(unlinked.error());
                if (!done) return done;
            }
        }
        return {};
    }

    /// Locks, fences and retires the directory `sub`, the entry `name` of
    /// `parent`, when it is a root: its lock file is beside it, or it holds
    /// a root file. A lock this operation holds is not taken again. A root
    /// whose fence it holds gets no second fence: only a publish lock made
    /// since by another is tried. A lock another holds is TreeBusy. The
    /// identity of the root, which this operation then holds, or nothing
    /// for a plain directory.
    dstd::Expected<dstd::Optional<RootIdentity>, dstd::Error> take_if_root(
        const dstd::Dir& parent, dstd::StringView name, const dstd::Dir& sub,
        dstd::PathView shown) {
        const dstd::String lock_name = root_lock_name(name);
        const dstd::StringView fence_name =
            common::constants::store::STORE_PUBLISH_LOCK_NAME;
        const auto lock_now = parent.lstat(lock_name);
        const auto fence_now = sub.lstat(fence_name);
        const bool root = lock_now.has_value() || fence_now.has_value() ||
                          sub.lstat(detail::STORE_ID_FILE).has_value();
        if (!root) return dstd::nullopt;
        const auto id = sub.stat(".");
        if (!id) {
            if (detail::path_is_gone(id.error())) return dstd::nullopt;
            return dstd::Unexpected<dstd::Error>(id.error());
        }
        const RootIdentity identity(id->dev, id->ino);
        const bool lock_held = lock_now && held_.holds(*lock_now);
        const bool fence_held = fence_now && held_.holds(*fence_now);
        const bool root_held = held_.holds_root(identity);
        const bool need_fence =
            !fence_held && (!root_held || fence_now.has_value());
        if (lock_held && !need_fence) return identity;
        if (!lock_held) {
            auto up = dstd::Dir::open_fd(parent.fd());
            if (!up) return dstd::Unexpected<dstd::Error>(up.error());
            dstd::Vector<RootLocks::Target> targets;
            targets.push_back(RootLocks::Target{
                dstd::make_shared<const dstd::Dir>(std::move(*up)), lock_name,
                shown.parent() / lock_name});
            auto locked = RootLocks::take_at(
                std::move(targets), true, &held_.ids(), false, LockWait::Try);
            if (!locked) return dstd::Unexpected<dstd::Error>(locked.error());
            held_.add(std::move(*locked));
        }
        if (need_fence) {
            // With flock, the publish lock alone keeps every fence out and a
            // take that finds it held waits for nothing. Without flock one
            // process writes and its process side is the lock: taken after
            // the root lock above, so no holder of it waits for this delete.
            if (single_writer() && !held_.holds_local(identity)) {
                held_.add(dstd::make_unique<LocalHold>(identity));
            }
            auto fence = take_publish_lock(shown, true, &sub, &held_.ids(),
                                           LockWait::Try);
            if (!fence) return dstd::Unexpected<dstd::Error>(fence.error());
            count_change(held_.add(std::move(*fence), identity)).discard();
        }
        if (!root_held) internal::StoreAccess::mark_retired(identity, keep_);
        return identity;
    }

    HeldLocks& held_;
    dstd::Vector<dstd::SharedPtr<void>>& keep_;
};

/// TreeDelete::remove() of the entry `name` of `parent` for an operation
/// whose locks are `held`, which logs a failure: the entry then stays for a
/// later sweep or a manual delete.
void delete_or_log(const dstd::Dir& parent, dstd::StringView name,
                   dstd::PathView shown, HeldLocks& held,
                   dstd::Vector<dstd::SharedPtr<void>>& keep) {
    TreeDelete removal(held, keep);
    if (auto removed = removal.remove(parent, name, shown); !removed) {
        DFTRACER_UTILS_LOG_WARN("store: cannot remove {}: {}", shown.str(),
                                removed.error().message());
    }
}

}  // namespace

void Store::register_shutdown_close() {
    static std::atomic<bool> registered{false};
    if (registered.load(std::memory_order_acquire)) return;
    // The exit check registers here, so it runs after the hook that this adds
    // has stopped what holds memory.
    if (auto configured = common::configure_memory_from_env(); !configured) {
        DFTRACER_UTILS_LOG_ERROR("store: memory settings: {}",
                                 configured.error().format());
    }
    dstd::add_shutdown_hook(dstd::ShutdownStage::CloseStores,
                            &close_all_at_shutdown);
    // Last, so the child of a fork that came before the hook adds its own.
    registered.store(true, std::memory_order_release);
}

struct Store::State {
    /// Holds what the store keeps across queries, never the pool of the query
    /// that made the call. First, so it closes after every other member is
    /// gone.
    memory::PoolHandle pool;
    const std::uint64_t owner_fork = g_forks.load(std::memory_order_relaxed);
    dstd::Path dir;
    const std::uint64_t generation =
        next_generation.fetch_add(1, std::memory_order_relaxed);
    /// The build of building_batch() and publish() calls that name none.
    const std::uint64_t own_build = Store::new_build();
    /// Set once the retire path removed the physical root of this state.
    std::atomic<bool> retired{false};
    /// The id of the store in `dir`, and the path of its marker file. A
    /// directory deleted and created again keeps its name, so the marker,
    /// which has a new name, says that the files are still these, after the
    /// physical root matched. 0 until a process with write access made the
    /// marker. The path is written before the id and never again.
    std::atomic<std::uint64_t> marker_id{0};
    dstd::Path marker_path;
    std::mutex marker_mutex;
    /// Set when a reader found a store.id that no creator is writing. It stays
    /// set, so the readers of this state do not read the file again; a writer
    /// replaces the file.
    std::atomic<bool> marker_invalid{false};
    /// The physical root this state opened, verified under its lifecycle
    /// lock before the state was registered.
    dstd::fs::FileStat dir_identity;
    /// The directory, held open so its inode number stays taken after the
    /// directory is deleted and `dir_identity` cannot match a new one.
    dstd::File dir_hold;
    /// The publish lock file of the pinned root, opened in `dir_hold` by the
    /// first fence and kept, with its device and inode. Only a holder of
    /// `local_fence` touches them.
    dstd::File lock_file;
    RootIdentity lock_identity{0, 0};
    mutable std::mutex mutex;
    dstd::SharedPtr<Runtime> runtime;
    dstd::SharedPtr<engine::Writer> writer;
    /// The id of a namespace is its index plus one, the same for every writer
    /// this store opens.
    dstd::Vector<Namespace> namespaces;
    dstd::SharedPtr<const engine::Snapshot> held;
    dstd::Vector<dstd::Pair<dstd::String, std::uint64_t>> foreign_seen;
    std::chrono::steady_clock::time_point foreign_checked{};
    /// Changed under the mutex, read without it by snapshot()'s shortcut.
    std::atomic<std::uint64_t> version{0};
    std::uint64_t held_version = 0;
    std::uint64_t held_records = 0;
    bool held_taken = false;
    dstd::SharedPtr<engine::detail::VerifiedCommits> verified =
        dstd::make_shared<engine::detail::VerifiedCommits>();
    /// snapshot() hands it out under a shared lock, so readers never wait on
    /// the state mutex. Written under the mutex, then this lock.
    mutable std::shared_mutex published_mutex;
    dstd::SharedPtr<const engine::Snapshot> published;
    std::uint64_t published_version = 0;
    /// Nanoseconds on the steady clock before which no look at other processes
    /// is due. 0 makes every snapshot() look.
    std::atomic<std::uint64_t> next_look{0};
    /// Orders the fence holds of this process before the flock orders them
    /// across processes, so its coroutines wait without a thread. Shared by
    /// every state of the same physical root, so it alone orders them where
    /// the file system has no flock.
    dstd::SharedPtr<LocalFence> local_fence;
    /// The physical root that `local_fence` is shared by, when known.
    dstd::Optional<dstd::Pair<std::uint64_t, std::uint64_t>> fence_key;
    /// The last fenced snapshot with the change count and the local epoch it
    /// was opened at, under published_mutex. Its generations stay a floor
    /// while both are the same: the count moves with each counted change of
    /// any process, and the epoch with each local change that the writer
    /// does not carry.
    dstd::SharedPtr<const engine::Snapshot> fenced_snap;
    std::uint64_t fenced_count = 0;
    std::uint64_t fenced_epoch = 0;
    /// Moves with each close, new writer, fail and drop, under
    /// published_mutex.
    std::uint64_t local_epoch = 0;
    /// This state, for the record gate of its writers.
    dstd::WeakPtr<State> self;
    /// Set from a request of the record gate until its task starts.
    std::atomic<bool> record_asked{false};

    /// The record of the close of one writer, made with the writer. The
    /// closes and flushes that wait for that close read its result here.
    struct CloseRun {
        coro::AsyncEvent done;
        /// Set under the mutex when a close takes this writer as its own.
        bool claimed = false;
        /// The error of the close, none when it held. Set before the run
        /// leaves `closing` and before `done`.
        dstd::Optional<dstd::Error> error;
        /// The number of the writer it closes.
        std::uint64_t generation = 0;
        /// The writer it closes, from the start of the run.
        dstd::SharedPtr<engine::Writer> writer;
    };
    /// The close that runs now, under the mutex. Set by the first close
    /// before it touches the writer; every other close waits for it.
    dstd::SharedPtr<CloseRun> closing;
    /// The record of the writer on the state, under the mutex. A flush
    /// takes it with the writer, so it finds the close of that writer also
    /// once that close left the state.
    dstd::SharedPtr<CloseRun> writer_record;
    /// A record of its own for the writer on the state, under the mutex.
    void renew_writer_record() {
        writer_record = dstd::make_shared<CloseRun>();
        writer_record->generation = writer_number;
        writer_record->writer = writer;
    }
    /// Under the mutex: the writers made so far, and the number of the one
    /// on the state. A close covers the writers made before it started.
    std::uint64_t writers_made = 0;
    std::uint64_t writer_number = 0;
    /// What a close covers, taken when it starts: the writers made so far
    /// and the close that runs then, whose outcome is its own.
    struct CloseScope {
        std::uint64_t seen = 0;
        dstd::SharedPtr<CloseRun> run;
    };
    CloseScope close_scope() {
        std::lock_guard<std::mutex> lock(mutex);
        return CloseScope{writers_made, closing};
    }

    using Registry = dstd::Map<dstd::String, dstd::WeakPtr<State>>;

    /// True in the child of a fork. The mutexes may be held by a thread that
    /// does not exist here, so this comes before any lock.
    bool forked() const {
        return g_forks.load(std::memory_order_relaxed) != owner_fork;
    }

    static Registry& registry() {
        static dstd::NoDestructor<Registry> value;
        return *value;
    }

    struct DropState;

    explicit State(dstd::Path directory);
    /// True while the root path names the physical root this state opened
    /// and, once it has one, its marker says the files are still these.
    bool is_current() const;
    /// True while the root path names the physical root this state opened.
    bool is_pinned() const;
    /// Takes the id and marker of the store, once. With `may_create` it makes
    /// the id when the directory has none, as a writer does, and the caller
    /// holds the lifecycle lock and checked is_pinned() under it. The marker
    /// is made in the pinned root. Without `may_create` a store that has no
    /// id stays on the physical root alone.
    void adopt_marker(bool may_create);
    /// The marker file of `id` in the pinned root, made when missing.
    void ensure_marker(std::uint64_t id) const;
    /// Opens the publish lock file in the pinned root once.
    dstd::Expected<void, dstd::Error> open_lock_file();
    State(const State&) = delete;
    State& operator=(const State&) = delete;
    ~State();

    static dstd::Expected<dstd::SharedPtr<State>, dstd::Error> get_or_open(
        dstd::PathView dir);

    dstd::Expected<void, dstd::Error> ensure_dir_locked();
    dstd::Expected<dstd::SharedPtr<engine::Writer>, dstd::Error>
    writer_for_use();
    dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
    open_snapshot_locked();
    dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
    snapshot_locked();
    dstd::Vector<dstd::Pair<dstd::String, std::uint64_t>> foreign_files_locked()
        const;
    void refresh_if_changed_locked();
    dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
    snapshot();
    void bump_version();
    /// Frees the cached snapshot and its page cache, so a close does not hold
    /// them while it writes its final record.
    void drop_published();
    /// The fenced close of the writer. With `discard_on_failure`, a teardown,
    /// a writer that cannot close inside the fence is discarded.
    dstd::Expected<void, dstd::Error> close_blocking(bool discard_on_failure);
    /// close_blocking() with discard of every live state, at exit.
    static void close_all_at_exit();

    /// The publish fence of this store, held while it lives.
    class Fence {
       public:
        Fence() = default;
        explicit Fence(State* state) : state_(state) {}
        Fence(const Fence&) = delete;
        Fence& operator=(const Fence&) = delete;
        Fence(Fence&& other) noexcept
            : state_(other.state_),
              lock_(other.lock_),
              kind_(other.kind_),
              entered_ns_(other.entered_ns_),
              count_(other.count_),
              counted_(other.counted_) {
            other.state_ = nullptr;
            other.lock_ = nullptr;
        }
        Fence& operator=(Fence&&) = delete;
        ~Fence() { release(); }

        dstd::Expected<void, dstd::Error> hold(dstd::File* lock);
        /// The change count as this fence sees it: the count when it was
        /// entered, and one more once it counted its own change.
        std::uint64_t count() const { return counted_ ? count_ + 1 : count_; }
        /// Counts a change before it is made, so a failed count stops it and
        /// other processes never keep a snapshot from before it. With
        /// `moves_epoch` the cached fenced snapshot stops giving floors.
        dstd::Expected<void, dstd::Error> will_change(bool moves_epoch);
        /// Names the change in the hold log.
        void label(dstd::StringView kind) { kind_ = kind; }
        void release();

       private:
        State* state_ = nullptr;
        dstd::File* lock_ = nullptr;
        dstd::StringView kind_ = "fence";
        std::uint64_t entered_ns_ = 0;
        std::uint64_t count_ = 0;
        bool counted_ = false;
    };

    /// A group of publish_groups_task, with its own copies of the caller's
    /// spans.
    struct GroupWork {
        dstd::Vector<OwnedPublish> targets;
        dstd::Vector<internal::ScopeExpect> expects;
        internal::PublishGroup::Resolve resolve = nullptr;
        void* context = nullptr;
        const Namespace* known_ns = nullptr;
        const ScopeKey* known_scope = nullptr;
        /// Each target takes a generation above this one too.
        std::uint64_t generation_floor = 0;
    };
    using GroupResults = dstd::Vector<dstd::Expected<void, dstd::Error>>;

    /// Which snapshot a fenced change reads: none, one whose generations are
    /// a floor, or one that shows every copy as it is now.
    enum class ViewNeed : std::uint8_t { None, Floors, Fresh };
    /// What a resolved change does: nothing, a change no other process can
    /// see, or one that it can see, which is counted first. Reread asks for a
    /// second resolve() on a Fresh view.
    enum class Step : std::uint8_t { Skip, Apply, Count, Reread };

    /// One change that other processes can see. fenced() runs it inside the
    /// fence: resolve() picks its targets and checks its preconditions on
    /// the fenced view, the change is counted, and apply() makes it and puts
    /// it on disk.
    class Change {
       public:
        Change() = default;
        Change(const Change&) = delete;
        Change& operator=(const Change&) = delete;
        virtual ~Change() = default;
        virtual ViewNeed view_need() const = 0;
        /// The name of the change in the fence hold log.
        virtual dstd::StringView kind() const = 0;
        /// `view` is null for ViewNeed::None.
        virtual dstd::Expected<Step, dstd::Error> resolve(
            const dstd::SharedPtr<const engine::Snapshot>& view) = 0;
        virtual coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() = 0;
        /// True when a cached fenced snapshot gives no floor after the
        /// change, as after a fail or a drop. Read after resolve().
        virtual bool moves_epoch() const { return false; }
        /// The writer whose record apply() writes. Null when the change
        /// records nothing.
        virtual engine::Writer* records_on() { return nullptr; }

        /// The record of the change takes the items queued up to `through`
        /// and the ones it tags itself. Later items stay for the next one.
        std::uint64_t through = 0;
        /// The floors of the copies of those items whose record decides
        /// their generation, read by fenced() on the fenced view before the
        /// count and before the change touches the writer.
        dstd::Vector<engine::ResolvedFloor> floors;
    };
    struct GroupChange;
    struct PlainChange;
    struct LiveErase;
    struct RecordOnlyChange;
    struct RecordChange;
    struct CloseChange;
    struct CloseMark;
    struct PackDelete;

    /// The one way a change of this store becomes visible to other
    /// processes. The caller keeps `state` and `change` alive.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> fenced(
        State& state, Change& change);
    /// Reads on the fenced view the floor of each copy queued up to
    /// `change.through` on `on` whose record decides its generation, into
    /// `change.floors`, sorted by copy id. `view` is the view the change
    /// resolved on, or null.
    /// A floor that cannot be read drops the cached view, so a retry reads
    /// the disk.
    static dstd::Expected<void, dstd::Error> read_floors(
        State& state, const Fence& fence, engine::Writer& on, Change& change,
        const dstd::SharedPtr<const engine::Snapshot>& view);
    static coro::CoroTask<dstd::Expected<Fence, dstd::Error>> enter_fence(
        State& state);
    /// After a fence found another lock file at the root path: under the
    /// lifecycle lock, success when the root is still this one, RootRetired
    /// when the retire path removed it, else StaleRoot.
    dstd::Expected<void, dstd::Error> recheck_root(bool lock_unlinked);
    /// True when the directory this store opened was deleted.
    bool deleted() const;
    /// A snapshot that reads the directory now, not the cached one. A data
    /// file it could not open is a ViewIncomplete error, since a floor or a
    /// check that misses it would be wrong.
    dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
    open_fenced();
    /// The fenced snapshot when no change was counted and the local epoch
    /// did not move since it opened, else open_fenced(). Only `fresh` shows
    /// every copy as it is.
    dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
    fenced_view(const Fence& fence, bool fresh);
    void forget_fenced();
    void move_epoch();
    /// Runs a fenced task from a caller that is no coroutine.
    template <typename T>
    static coro::TaskResult<T> run_blocking(coro::CoroTask<T> task);

    /// Commits `one` when it is set, which spares it a heap block, or else
    /// `group`.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> commit_task(
        dstd::SharedPtr<State> self, dstd::Optional<Batch> one,
        dstd::Vector<Batch> group = {});
    /// commit_task() of a plain group that enters the fence, since one of its
    /// batches erases keys in a live copy. Flushed before it returns.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> plain_fenced_task(
        dstd::SharedPtr<State> self, dstd::SharedPtr<engine::Writer> writer,
        dstd::Vector<Batch> group);
    static coro::CoroTask<GroupResults> publish_groups_task(
        dstd::SharedPtr<State> self, dstd::Vector<GroupWork> groups);
    /// publish_groups_task() of one group, with its one result.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> publish_one_task(
        dstd::SharedPtr<State> self, dstd::Vector<GroupWork> groups);
    /// fail() and drop() of the public API: one fenced change.
    static dstd::Expected<void, dstd::Error> change_now(
        Store& store, const Namespace& ns, const ScopeKey& scope,
        Publish::Change change, std::uint64_t params_hash, std::uint64_t build);
    /// Store::erase() in the building copy of `build`, or with none in the
    /// current copy when `live_when_unstaged`.
    static dstd::Expected<void, dstd::Error> erase_in(
        Store& store, const Namespace& ns, const ScopeKey& scope,
        dstd::ByteView begin, dstd::ByteView end, std::uint64_t build,
        bool live_when_unstaged);
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> failed_task(
        dstd::Error error);
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> flush_task(
        dstd::SharedPtr<State> self);
    /// Closes the writers made up to `seen`, from close_scope() when the
    /// close started; a later writer stays open.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> close_task(
        dstd::SharedPtr<State> self, CloseScope scope);
    /// close_task() for a caller that keeps `state` alive. Without the fence
    /// nothing is recorded, and the writer stays for a later close. A close
    /// takes the outcome of the close that ran when it started and of each
    /// later close of a writer of its scope, and returns the first error.
    /// With `discard_failed`, the writer of each of those closes that failed
    /// shows nothing more, if the state still holds it.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> close_fenced(
        State& state, CloseScope scope, bool discard_failed = false);
    /// The settle, record and syncs of a flush of `writer`.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> flush_writer(
        State& state, dstd::SharedPtr<engine::Writer> writer);
    /// close_fenced() of the close that owns the state's close of `writer`.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> close_owned(
        State& state, dstd::SharedPtr<engine::Writer> writer);
    /// Stops `writer` and records nothing more, for a close that cannot
    /// record, when the state still holds it. Any other writer stays.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> discard_task(
        State& state, dstd::SharedPtr<engine::Writer> writer);
    /// The RecordGate request of the writers of this state.
    static void ask_record(void* context, coro::Executor& executor);
    /// Records what the writer holds that shows data, inside the fence.
    static coro::CoroTask<void> record_task(dstd::SharedPtr<State> self);
    /// Stages the rows that `view` shows of `scope`, in batches, into the
    /// building copy of `build`. The stamp of the current copy goes along with
    /// `with_stamp`, and is left out without it.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> stage_rows(
        dstd::SharedPtr<State> self, const engine::Snapshot& view,
        const NamespaceSpec& spec, const Namespace& into, const ScopeKey& scope,
        std::uint64_t build, bool with_stamp);
    /// internal::copy_scopes(); `group` holds its resolve and context.
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> copy_scopes_task(
        dstd::SharedPtr<State> self, Snapshot from, Snapshot seen,
        dstd::Span<const internal::ScopeCopy> scopes, GroupWork group);
    static coro::CoroTask<dstd::Expected<void, dstd::Error>> pack_rewrite(
        dstd::SharedPtr<State> self, const engine::Snapshot& view,
        const engine::PackPlan& plan, PackReport& report);
    static coro::CoroTask<dstd::Expected<PackReport, dstd::Error>> pack_task(
        dstd::SharedPtr<State> self, PackOptions options);
};

Store::State::State(dstd::Path directory)
    : pool(memory::detail::Manager::get().root().child(
          "store", memory::PoolKind::Results)),
      dir(std::move(directory)) {}

dstd::Expected<void, dstd::Error> Store::State::Fence::hold(dstd::File* lock) {
    lock_ = lock;
    entered_ns_ = dstd::steady_now_ns();
    auto count = read_change_count(*lock_);
    if (!count) return dstd::Unexpected<dstd::Error>(count.error());
    count_ = *count;
    return {};
}

dstd::Expected<void, dstd::Error> Store::State::Fence::will_change(
    bool moves_epoch) {
    if (counted_) {
        if (moves_epoch) state_->move_epoch();
        return {};
    }
    auto written = write_change_count(*lock_, count_ + 1);
    if (!written) return written;
    counted_ = true;
    std::unique_lock<std::shared_mutex> lock(state_->published_mutex);
    if (moves_epoch) ++state_->local_epoch;
    if (state_->fenced_count == count_) {
        state_->fenced_count = count_ + 1;
    } else {
        state_->fenced_snap.reset();
    }
    return {};
}

void Store::State::Fence::release() {
    if (state_ == nullptr) return;
    if (lock_ != nullptr) {
        const std::uint64_t held_ns = dstd::steady_now_ns() - entered_ns_;
        lock_->unlock().discard();
        lock_ = nullptr;
        g_fence_holds.fetch_add(1, std::memory_order_relaxed);
        g_fence_ns.fetch_add(held_ns, std::memory_order_relaxed);
        std::uint64_t most = g_fence_max_ns.load(std::memory_order_relaxed);
        while (held_ns > most &&
               !g_fence_max_ns.compare_exchange_weak(
                   most, held_ns, std::memory_order_relaxed)) {
        }
        log_fence_hold(state_->dir.view(), kind_, held_ns);
    }
    State* state = state_;
    state_ = nullptr;
    state->local_fence->held.store(false, std::memory_order_release);
    state->local_fence->mutex.unlock();
}

dstd::Expected<void, dstd::Error> Store::State::open_lock_file() {
    if (lock_file.is_open()) return {};
    auto opened = dstd::File::open_at(
        dir_hold, common::constants::store::STORE_PUBLISH_LOCK_NAME,
        {.access = dstd::Access::ReadWrite,
         .creation = dstd::Creation::OpenExisting});
    if (!opened) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<
                "store: cannot open the publish lock of {}: {}">(
                detail::path_is_gone(opened.error()) ? dstd::Condition::NotFound
                                                     : dstd::Condition::Io,
                dir.str(), opened.error().message()));
    }
    auto opened_stat = opened->stat();
    if (!opened_stat) return dstd::Unexpected<dstd::Error>(opened_stat.error());
    lock_identity = RootIdentity(opened_stat->dev, opened_stat->ino);
    lock_file = std::move(*opened);
    return {};
}

coro::CoroTask<dstd::Expected<Store::State::Fence, dstd::Error>>
Store::State::enter_fence(State& state) {
    LocalFence& local = *state.local_fence;
    const dstd::Path lock_path =
        state.dir / common::constants::store::STORE_PUBLISH_LOCK_NAME;
    bool reopen = false;
    for (;;) {
        if (local.held.load(std::memory_order_acquire)) {
            fence_probe(internal::FencePoint::LocalWait);
        }
        co_await local.mutex.lock();
        local.held.store(true, std::memory_order_release);
        Fence fence(&state);
        if (state.retired.load(std::memory_order_acquire)) {
            co_return dstd::Unexpected<dstd::Error>(retired_error());
        }
        bool same = false;
        bool unlinked = false;
        {
            coro::BlockingRegion blocking;
            if (reopen) state.lock_file.close().discard();
            reopen = false;
            auto opened = state.open_lock_file();
            // No name can be made in a directory that was removed, so a
            // missing lock file there means the pinned root is gone.
            if (!opened && !detail::path_is_gone(opened.error())) {
                co_return dstd::Unexpected<dstd::Error>(opened.error());
            }
            unlinked = !opened;
            if (opened) {
                auto locked = flock_of(state.lock_file, lock_path);
                if (!locked) {
                    if (!locked.error().is(dstd::Condition::Unsupported)) {
                        co_return dstd::Unexpected<dstd::Error>(locked.error());
                    }
                    if (!single_writer()) {
                        co_return dstd::Unexpected<dstd::Error>(
                            no_flock_error(state.dir.view(), locked.error()));
                    }
                }
                // The stats decide which root the fence holds: the lock file
                // of a replaced or removed root is not the one the path
                // names. The root is its directory: a lock file hard-linked
                // into another tree at the path names the same inode.
                const auto named = dstd::fs::stat(lock_path);
                same = named && named->dev == state.lock_identity.first &&
                       named->ino == state.lock_identity.second;
                if (same) {
                    const auto root = dstd::fs::stat(state.dir.view());
                    same = root && root->dev == state.dir_identity.dev &&
                           root->ino == state.dir_identity.ino;
                }
                if (same) {
                    auto held = fence.hold(&state.lock_file);
                    if (!held)
                        co_return dstd::Unexpected<dstd::Error>(held.error());
                } else {
                    const auto links = state.lock_file.link_count();
                    unlinked = links.has_value() && *links == 0;
                    state.lock_file.unlock().discard();
                }
            }
        }
        if (same) {
            fence_probe(internal::FencePoint::Held);
            co_return std::move(fence);
        }
        fence.release();
        // The lifecycle lock comes after the fence is let go, and a replace
        // or a removal under it has ended: either the root is back at its
        // path, or the retire path removed it.
        auto checked = state.recheck_root(unlinked);
        if (!checked) co_return dstd::Unexpected<dstd::Error>(checked.error());
        reopen = true;
    }
}

dstd::Expected<void, dstd::Error> Store::State::recheck_root(
    bool lock_unlinked) {
    coro::BlockingRegion blocking;
    // A root whose parent left the path moved with its tree, as in a tree
    // removal; its lock is not made again in a new folder at the old path.
    // Until the removal deletes it, the tree may still go back, so the root
    // is retired only once it lost its last link or its lock file.
    if (const dstd::PathView parent = dir.view().parent(); !parent.empty()) {
        const auto up = dstd::fs::stat(parent);
        if (!up && detail::path_is_gone(up.error())) {
            if (deleted()) {
                retired.store(true, std::memory_order_release);
                return dstd::Unexpected<dstd::Error>(retired_error());
            }
            return dstd::Unexpected<dstd::Error>(stale_root_error(dir.view()));
        }
    }
    // An open store makes no folder: a parent that is gone is NotFound.
    const dstd::PathView roots[] = {dir.view()};
    auto locks = RootLocks::take(roots, true, false, false);
    if (!locks) return dstd::Unexpected<dstd::Error>(locks.error());
    // A pinned directory with no links left was removed.
    const auto links = dir_hold.link_count();
    if (links.has_value() && *links == 0) {
        retired.store(true, std::memory_order_release);
        return dstd::Unexpected<dstd::Error>(retired_error());
    }
    const auto now = dstd::fs::stat(dir.view());
    // The root is this one, and only its lock file was replaced: the next
    // fence opens the new one.
    if (now && now->dev == dir_identity.dev && now->ino == dir_identity.ino) {
        // A missing lock file is made here, under the lifecycle lock, so
        // no retire moves the root meanwhile.
        auto made = dstd::File::open_at(
            dir_hold, common::constants::store::STORE_PUBLISH_LOCK_NAME,
            {.access = dstd::Access::ReadWrite,
             .creation = dstd::Creation::IfNeeded});
        if (!made) {
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<
                    "store: cannot make the publish lock of {}: {}">(
                    dstd::Condition::Io, dir.str(), made.error().message()));
        }
        made->close().discard();
        return {};
    }
    if (now.has_value() || detail::path_is_gone(now.error())) {
        // APFS keeps the link count of a removed directory, but the lock
        // file is gone from it.
        const auto lock_left =
            dir_hold.stat_at(common::constants::store::STORE_PUBLISH_LOCK_NAME);
        const bool emptied =
            !lock_left && detail::path_is_gone(lock_left.error());
        if (retired.load(std::memory_order_acquire) || lock_unlinked ||
            emptied) {
            retired.store(true, std::memory_order_release);
            return dstd::Unexpected<dstd::Error>(retired_error());
        }
        return dstd::Unexpected<dstd::Error>(stale_root_error(dir.view()));
    }
    return dstd::Unexpected<dstd::Error>(now.error());
}

dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
Store::State::open_fenced() {
    memory::detail::Scope in_pool(*pool);
    coro::BlockingRegion blocking;
    // The view reads the root this store holds by descriptor, so a fence
    // never reads another store made at the path.
    auto base = dstd::Dir::open_fd(dir_hold.native_handle());
    if (!base) return dstd::Unexpected<dstd::Error>(base.error());
    auto opened = engine::Snapshot::open(
        dir.str(), verified,
        dstd::make_shared<const dstd::Dir>(std::move(*base)));
    fence_probe(internal::FencePoint::FencedViewRead);
    // A root that left its path, as with a tree removal, is named here with
    // its own error, also when its view opened by descriptor.
    if (!is_pinned()) {
        if (retired.load(std::memory_order_acquire) || deleted()) {
            retired.store(true, std::memory_order_release);
            return dstd::Unexpected<dstd::Error>(retired_error());
        }
        if (opened) {
            return dstd::Unexpected<dstd::Error>(stale_root_error(dir.view()));
        }
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            PublishErrc::StaleRoot,
            dstd::fmt<"{} ({})">(stale_root_error(dir.view()).message(),
                                 opened.error().message())));
    }
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    g_fence_views.fetch_add(1, std::memory_order_relaxed);
    if (!opened->skipped().empty()) {
        const engine::SkippedFile& first = opened->skipped().front();
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            PublishErrc::ViewIncomplete,
            dstd::fmt<"store: the fenced view of {} could not open {} ({}), "
                      "so no change is decided on it; retry">(
                dir.str(), first.name, first.error.message())));
    }
    return dstd::make_shared<const engine::Snapshot>(std::move(*opened));
}

dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
Store::State::fenced_view(const Fence& fence, bool fresh) {
    std::uint64_t epoch = 0;
    {
        std::shared_lock<std::shared_mutex> lock(published_mutex);
        if (!fresh && fenced_snap && fenced_count == fence.count() &&
            fenced_epoch == local_epoch) {
            return fenced_snap;
        }
        epoch = local_epoch;
    }
    auto opened = open_fenced();
    if (!opened) return opened;
    std::unique_lock<std::shared_mutex> lock(published_mutex);
    fenced_snap = *opened;
    fenced_count = fence.count();
    // The epoch from before the open: a local change during it moves the
    // epoch past this one.
    fenced_epoch = epoch;
    return opened;
}

void Store::State::move_epoch() {
    std::unique_lock<std::shared_mutex> lock(published_mutex);
    ++local_epoch;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::fenced(
    State& state, Change& change) {
    auto entered = co_await enter_fence(state);
    if (!entered) co_return dstd::Unexpected<dstd::Error>(entered.error());
    Fence fence = std::move(*entered);
    fence.label(change.kind());
    dstd::SharedPtr<const engine::Snapshot> view;
    if (change.view_need() != ViewNeed::None) {
        auto opened =
            state.fenced_view(fence, change.view_need() == ViewNeed::Fresh);
        if (!opened) co_return dstd::Unexpected<dstd::Error>(opened.error());
        view = std::move(*opened);
    }
    auto step = change.resolve(view);
    if (step && *step == Step::Reread) {
        auto opened = state.fenced_view(fence, true);
        if (!opened) co_return dstd::Unexpected<dstd::Error>(opened.error());
        view = std::move(*opened);
        step = change.resolve(view);
    }
    if (!step) co_return dstd::Unexpected<dstd::Error>(step.error());
    if (*step == Step::Skip) co_return dstd::Expected<void, dstd::Error>{};
    // Every floor the record needs is read here, on the view of this fence,
    // before the count and before the change touches the writer. Items
    // queued later stay for a later record, so none needs a floor after.
    if (engine::Writer* on = change.records_on()) {
        auto read = read_floors(state, fence, *on, change, view);
        if (!read) co_return read;
    }
    fence_probe(internal::FencePoint::FloorsChecked);
    if (*step == Step::Count) {
        auto counted = fence.will_change(change.moves_epoch());
        if (!counted) co_return counted;
    }
    auto applying = change.apply();
    auto applied = co_await applying;
    fence.release();
    fence_probe(internal::FencePoint::FenceLeft);
    state.bump_version();
    co_return applied;
}

dstd::Expected<void, dstd::Error> Store::State::read_floors(
    State& state, const Fence& fence, engine::Writer& on, Change& change,
    const dstd::SharedPtr<const engine::Snapshot>& view) {
    // The view opens at the first copy that needs a floor.
    dstd::SharedPtr<const engine::Snapshot> floors = view;
    bool view_failed = false;
    const auto read = [&](const NamespaceSpec& spec, const ScopeKey& scope)
        -> dstd::Expected<std::uint64_t, dstd::Error> {
        if (!floors) {
            auto opened = state.fenced_view(fence, false);
            if (!opened) {
                view_failed = true;
                return dstd::Unexpected<dstd::Error>(opened.error());
            }
            floors = std::move(*opened);
        }
        return floors->highest_generation(spec, scope);
    };
    if (auto done = on.read_floors(change.through, read, change.floors);
        !done) {
        // A retry reads the disk again.
        if (!view_failed) state.forget_fenced();
        return done;
    }
    // The record looks each floor up by copy id. New copies come in id
    // order, so the sort is most often skipped.
    const auto by_copy = [](const engine::ResolvedFloor& a,
                            const engine::ResolvedFloor& b) {
        return a.copy_id < b.copy_id;
    };
    if (!dstd::is_sorted(change.floors.begin(), change.floors.end(), by_copy)) {
        dstd::sort(change.floors.begin(), change.floors.end(), by_copy);
    }
    return {};
}

void Store::State::forget_fenced() {
    dstd::SharedPtr<const engine::Snapshot> dropped;
    std::unique_lock<std::shared_mutex> lock(published_mutex);
    dropped = std::move(fenced_snap);
}

template <typename T>
coro::TaskResult<T> Store::State::run_blocking(coro::CoroTask<T> task) {
    auto runtime = default_runtime_shared();
    const bool reentrant = coro::Executor::current() == runtime->executor();
    coro::BlockingRegion block(reentrant ? runtime->executor() : nullptr);
    return runtime->submit(std::move(task)).get();
}

bool Store::State::deleted() const {
    const auto links = dir_hold.link_count();
    if (links.has_value() && *links == 0) return true;
    // APFS keeps the link count of a removed directory, but the lock file
    // is gone from it.
    const auto lock_left =
        dir_hold.stat_at(common::constants::store::STORE_PUBLISH_LOCK_NAME);
    return !lock_left && detail::path_is_gone(lock_left.error());
}

bool Store::State::is_pinned() const {
    // The mutexes may be held by a thread that does not exist here.
    if (forked()) return false;
    if (retired.load(std::memory_order_acquire)) return false;
    // dir_hold keeps the inode taken, so a directory made again at the path
    // never matches.
    const auto now = dstd::fs::stat(dir.view());
    if (!now) return !detail::path_is_gone(now.error());
    return now->dev == dir_identity.dev && now->ino == dir_identity.ino;
}

void Store::State::ensure_marker(std::uint64_t id) const {
    // Only in a root that is still linked and at its path: a file made in
    // a retired root would stop the removal of its container.
    const auto links = dir_hold.link_count();
    if (!links.has_value() || *links == 0 || !is_pinned()) return;
    const dstd::String name = detail::marker_file_name(id);
    auto made = dstd::File::open_at(
        dir_hold, name,
        {.access = dstd::Access::Write, .creation = dstd::Creation::IfNeeded});
    // A reader without write access makes no marker.
    if (!made) return;
    made->close().discard();
    // A retire that moved the root after the check takes the file back out.
    if (!is_pinned()) dir_hold.remove_at(name).discard();
}

void Store::State::adopt_marker(bool may_create) {
    // The id work does file I/O and can wait for another creator, so it runs
    // under a mutex of its own, never under the registry's or the state's.
    std::lock_guard<std::mutex> lock(marker_mutex);
    if (marker_id.load(std::memory_order_relaxed) != 0) return;
    if (!may_create && marker_invalid.load(std::memory_order_relaxed)) return;
    std::uint64_t id = 0;
    detail::IdFile seen = detail::IdFile::Missing;
    if (may_create) {
        id = detail::ensure_store_id(dir_hold, &seen);
    } else {
        const detail::StoreIdRead read = detail::read_store_id(dir_hold);
        seen = read.state;
        if (read.state == detail::IdFile::Found) id = read.id;
    }
    if (id == 0) {
        if (!may_create && seen == detail::IdFile::Invalid) {
            marker_invalid.store(true, std::memory_order_relaxed);
        }
        return;
    }
    ensure_marker(id);
    marker_path = dir / detail::marker_file_name(id);
    marker_id.store(id, std::memory_order_release);
}

bool Store::State::is_current() const {
    // A copy of the root carries its id and marker, so the physical root
    // decides first.
    if (!is_pinned()) return false;
    const std::uint64_t id = marker_id.load(std::memory_order_acquire);
    if (id == 0) return true;
    const auto mark = dstd::fs::stat(marker_path);
    if (mark) return true;
    // A failure that does not say the path is gone, such as ESTALE or a
    // timeout, is no evidence that the store was replaced.
    if (!detail::path_is_gone(mark.error())) return true;
    // Only the marker is gone. The store is still this one while its id is,
    // and the marker is made again.
    const detail::StoreIdRead now = detail::read_store_id(dir_hold);
    switch (now.state) {
        case detail::IdFile::Found:
            if (now.id != id) return false;
            ensure_marker(id);
            return true;
        case detail::IdFile::Missing:
            return false;
        case detail::IdFile::Unreadable:
        case detail::IdFile::Invalid:
            return true;
    }
    return true;
}

Store::State::~State() {
    if (!pool) return;
    {
        memory::detail::Scope in_pool(*pool);
        drop_published();
        close_blocking(true).discard();
    }
    if (fence_key) {
        local_fence.reset();
        local_fences().drop(*fence_key);
    }
    std::lock_guard<std::mutex> lock(registry_mutex());
    auto& states = registry();
    auto found = states.find(dir.str());
    if (found != states.end() && found->second.expired()) states.erase(found);
}

/// Ends a state, except in the child of a fork: a thread that is gone may have
/// been changing any part of it, and the writer's file is the parent's to
/// close. The child closes only its copies of two descriptors: the directory,
/// which never changes, and the lock file when no thread held the fence.
struct Store::State::DropState {
    void operator()(State* state) const noexcept {
        if (!state->forked()) {
            dstd::Delete<State>{}(state);
            return;
        }
        state->dir_hold.close().discard();
        if (!state->local_fence->held.load(std::memory_order_acquire)) {
            state->lock_file.close().discard();
        }
    }
};

dstd::Expected<dstd::SharedPtr<Store::State>, dstd::Error>
Store::State::get_or_open(dstd::PathView dir) {
    Store::register_shutdown_close();
    auto resolved = resolve_root(dir);
    if (!resolved) return dstd::Unexpected<dstd::Error>(resolved.error());
    const dstd::Path key = std::move(*resolved);
    // Declared before the locks, so the last owner of a stale state goes
    // after the unlock: ~State takes the registry mutex.
    dstd::SharedPtr<State> known;
    dstd::SharedPtr<State> other;
    dstd::SharedPtr<State> created;
    {
        std::lock_guard<std::mutex> lock(registry_mutex());
        auto found = registry().find(key.str());
        if (found != registry().end()) known = found->second.lock();
    }
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_open_probe.load()) probe();
#endif
    // The stat of the check runs outside the registry lock.
    if (known && !known->forked() && known->is_current()) return known;
    // The root is made, and its identity read and registered, under its
    // lifecycle lock, so a later replace or removal finds the state to retire.
    // The holder of that lock may wait for a task of the pool, so the wait
    // gives its run slot to a stand-in worker.
    const dstd::PathView roots[] = {key.view()};
    auto locks = [&roots] {
        coro::BlockingRegion blocking;
        return RootLocks::take(roots, true);
    }();
    bool made_now = false;
    if (!locks) {
        // A reader of a root in a directory it cannot write takes no lock;
        // it never writes, so no change of its is cut by a replace.
        const auto there = dstd::fs::is_directory(key.view());
        if (!there.has_value() || !*there) {
            return dstd::Unexpected<dstd::Error>(locks.error());
        }
    } else {
        auto made = create_root_locked(key.view());
        if (!made.has_value())
            return dstd::Unexpected<dstd::Error>(made.error());
        made_now = *made;
    }
    auto held = dstd::File::open(key.view(), dstd::OpenOptions{});
    if (!held) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot open the directory {}: {}">(
                dstd::Condition::Io, key.str(), held.error().message()));
    }
    auto identity = held->stat();
    if (!identity) return dstd::Unexpected<dstd::Error>(identity.error());
    const auto named = dstd::fs::stat(key.view());
    if (!named || named->dev != identity->dev || named->ino != identity->ino) {
        return dstd::Unexpected<dstd::Error>(stale_root_error(key.view()));
    }
    {
        std::lock_guard<std::mutex> lock(registry_mutex());
        auto& states = registry();
        auto found = states.find(key.str());
        if (found != states.end()) {
            // Another thread may have opened the same root meanwhile. The
            // state found above failed its check, so it is never taken.
            other = found->second.lock();
            if (other && other != known && !other->forked() &&
                other->dir_identity.dev == identity->dev &&
                other->dir_identity.ino == identity->ino &&
                !other->retired.load(std::memory_order_acquire)) {
                return other;
            }
        }
        // A state outlives the call that opened it, so it is not charged to
        // that call's pool.
        memory::detail::Scope general(memory::detail::Manager::get().general());
        created =
            dstd::SharedPtr<State>(dstd::make_unique<State>(key).release(),
                                   DropState{}, memory::Allocator<std::byte>{});
        if (!created->pool) {
            return dstd::Unexpected<dstd::Error>(dstd::Error(
                dstd::Condition::Internal, "store: the pool table is full"));
        }
        created->self = created;
        created->dir_identity = *identity;
        created->dir_hold = std::move(*held);
        created->fence_key = RootIdentity(identity->dev, identity->ino);
        created->local_fence = local_fences().get(*created->fence_key);
        states.insert_or_assign(dstd::String(key.str()), created);
        open_count.fetch_add(1, std::memory_order_relaxed);
    }
    // A directory that exists without an id is an older store, which gets
    // its id from the first writer, so a process that only reads writes
    // nothing. Under the lifecycle lock and out of the registry lock.
    created->adopt_marker(made_now);
    return created;
}

dstd::Expected<void, dstd::Error> Store::State::ensure_dir_locked() {
    // Only Store::open makes a root, under its lifecycle lock.
    if (!is_current()) {
        return dstd::Unexpected<dstd::Error>(dstd::Error(
            dstd::Condition::NotFound,
            "store: the directory was deleted or replaced after this store "
            "opened it, so the index was replaced"));
    }
    return {};
}

dstd::Expected<dstd::SharedPtr<engine::Writer>, dstd::Error>
Store::State::writer_for_use() {
    if (forked()) return dstd::Unexpected<dstd::Error>(forked_handle_error());
    memory::detail::Scope in_pool(*pool);
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (writer) return writer;
    }
    // A new writer makes its files under the lifecycle lock, in the pinned
    // root by its descriptor, so no replace or removal moves the root
    // between the check and the create. The state mutex comes after it.
    coro::BlockingRegion blocking;
    // An open store makes no folder: a parent that is gone is NotFound.
    const dstd::PathView roots[] = {dir.view()};
    auto locks = RootLocks::take(roots, true, false, false);
    if (!locks) return dstd::Unexpected<dstd::Error>(locks.error());
    if (marker_id.load(std::memory_order_relaxed) == 0 && is_pinned()) {
        adopt_marker(true);
    }
    std::lock_guard<std::mutex> lock(mutex);
    if (writer) return writer;
    auto made = ensure_dir_locked();
    if (!made) return dstd::Unexpected<dstd::Error>(made.error());
    fence_probe(internal::FencePoint::WriterChecked);
    auto shared = default_runtime_shared();
    engine::WriterOptions options;
    options.gate = engine::RecordGate{&State::ask_record, this};
    options.deferred_floors = true;
    auto created = engine::Writer::create(dir.str(), *shared->executor(),
                                          options, &dir_hold);
    if (!created) return dstd::Unexpected<dstd::Error>(created.error());
    dstd::SharedPtr<engine::Writer> opened =
        dstd::to_shared_ptr(std::move(*created));
    for (const Namespace& known : namespaces) {
        auto added = opened->add_namespace(known.spec);
        if (!added) return dstd::Unexpected<dstd::Error>(added.error());
        if (added->value != known.id) {
            return dstd::Unexpected<dstd::Error>(dstd::Error(
                dstd::Condition::Internal, "store: namespace ids diverged"));
        }
    }
    runtime = std::move(shared);
    writer = std::move(opened);
    writer_number = ++writers_made;
    renew_writer_record();
    // A snapshot taken before this writer holds none of its copies, and a
    // fenced one may miss what the last writer did after its disk read.
    held_taken = false;
    move_epoch();
    return writer;
}

dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
Store::State::open_snapshot_locked() {
    auto made = ensure_dir_locked();
    if (!made) return dstd::Unexpected<dstd::Error>(made.error());
    auto opened = engine::Snapshot::open(dir.str(), verified);
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    return dstd::make_shared<const engine::Snapshot>(std::move(*opened));
}

dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
Store::State::snapshot_locked() {
    const std::uint64_t records = writer ? writer->committed_records() : 0;
    const std::uint64_t current = version.load(std::memory_order_relaxed);
    if (held_taken && held_version == current && held_records == records) {
        return held;
    }
    auto opened = open_snapshot_locked();
    if (!opened) return opened;
    held = std::move(*opened);
    held_version = current;
    held_records = records;
    held_taken = true;
    return held;
}

dstd::Vector<dstd::Pair<dstd::String, std::uint64_t>>
Store::State::foreign_files_locked() const {
    dstd::Vector<dstd::Pair<dstd::String, std::uint64_t>> files;
    const auto opened = dstd::Dir::open(dir.view());
    if (!opened) return files;
    auto listing = opened->entries();
    if (!listing) return files;
    const dstd::StringView own =
        writer ? writer->path().filename() : dstd::StringView();
    for (const dstd::DirEntry& entry : *listing) {
        if (dstd::PathView(entry.name).extension() !=
            engine::DATA_FILE_SUFFIX) {
            continue;
        }
        if (entry.name == own) continue;
        const auto found = opened->stat(entry.name);
        files.emplace_back(dstd::String(entry.name), found ? found->size : 0);
    }
    std::sort(files.begin(), files.end());
    return files;
}

void Store::State::refresh_if_changed_locked() {
    static const std::uint64_t interval_ms =
        common::Env::get<std::uint64_t>(
            common::constants::indexer::INDEX_STORE_REFRESH_MS_ENV)
            .value_or(common::constants::indexer::INDEX_STORE_REFRESH_MS);
    const auto now = dstd::steady_now();
    if (interval_ms > 0 && foreign_checked.time_since_epoch().count() != 0 &&
        now - foreign_checked < std::chrono::milliseconds(interval_ms)) {
        return;
    }
    foreign_checked = now;
    if (interval_ms > 0) {
        next_look.store(dstd::steady_now_ns() + interval_ms * 1000000ULL,
                        std::memory_order_release);
    }
    auto files = foreign_files_locked();
    if (files == foreign_seen) return;
    foreign_seen = std::move(files);
    ++version;
}

dstd::Expected<dstd::SharedPtr<const engine::Snapshot>, dstd::Error>
Store::State::snapshot() {
    if (dstd::steady_now_ns() < next_look.load(std::memory_order_acquire)) {
        std::shared_lock<std::shared_mutex> shared(published_mutex);
        if (published != nullptr &&
            published_version == version.load(std::memory_order_acquire)) {
            return published;
        }
    }
    memory::detail::Scope in_pool(*pool);
    // Reading store.id needs no write access, so a reader of an older store
    // takes the id once a writer made it. It runs outside the state's mutex.
    if (marker_id.load(std::memory_order_relaxed) == 0 &&
        !marker_invalid.load(std::memory_order_relaxed) && is_pinned()) {
        adopt_marker(false);
    }
    std::lock_guard<std::mutex> lock(mutex);
    refresh_if_changed_locked();
    auto opened = snapshot_locked();
    if (!opened) return opened;
    std::unique_lock<std::shared_mutex> publish(published_mutex);
    published = *opened;
    published_version = held_version;
    return opened;
}

void Store::State::drop_published() {
    dstd::SharedPtr<const engine::Snapshot> dropped;
    {
        std::unique_lock<std::shared_mutex> lock(published_mutex);
        dropped = std::move(published);
        published_version = 0;
    }
    forget_fenced();
}

void Store::State::bump_version() {
    std::lock_guard<std::mutex> lock(mutex);
    ++version;
}

dstd::Expected<void, dstd::Error> Store::State::close_blocking(
    bool discard_on_failure) {
    dstd::SharedPtr<Runtime> on;
    CloseScope scope;
    {
        std::lock_guard<std::mutex> lock(mutex);
        // A close in flight owns the result, so this one waits for it.
        if (!writer && !closing) return {};
        on = runtime;
        scope = CloseScope{writers_made, closing};
    }
    const bool reentrant = coro::Executor::current() == on->executor();
    coro::BlockingRegion block(reentrant ? on->executor() : nullptr);
    // Teardown: each writer whose close failed shows nothing more.
    return on->submit(close_fenced(*this, std::move(scope), discard_on_failure))
        .get();
}

/// A plain group that has to enter the fence. Each batch joins the live copy
/// of this writer, or starts one above the generations of the scope on disk.
/// With erases its live copy must be the current copy of the scope. The
/// segments are built before the fence, so the fence holds only the copy pick,
/// the floors, the append, its write and the record.
struct Store::State::PlainChange final : Store::State::Change {
    PlainChange(dstd::SharedPtr<engine::Writer> on,
                dstd::Vector<NamespaceSpec>&& of, dstd::Vector<Batch>&& made,
                engine::Writer::PreparedGroup&& built, std::uint64_t upto)
        : writer(std::move(on)),
          specs(std::move(of)),
          group(std::move(made)),
          segments(std::move(built)),
          group_floors(group.size(), 0) {
        through = upto;
    }

    dstd::StringView kind() const override { return "plain"; }

    ViewNeed view_need() const override {
        // Only a fresh view shows the copy this writer announced last.
        for (const Batch& batch : group) {
            if (!batch.erases_.empty()) return ViewNeed::Fresh;
        }
        return ViewNeed::Floors;
    }

    dstd::Expected<Step, dstd::Error> resolve(
        const dstd::SharedPtr<const engine::Snapshot>& view) override {
        bool any = false;
        for (std::size_t i = 0; i < group.size(); ++i) {
            auto changes = resolve_batch(*view, i);
            if (!changes.has_value())
                return dstd::Unexpected<dstd::Error>(changes.error());
            any = any || *changes;
        }
        return any ? Step::Count : Step::Skip;
    }

    engine::Writer* records_on() override { return writer.get(); }

    coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() override {
        // The group's extent holds it alone, so the record takes no batch
        // that came after the floors were read.
        const std::uint64_t tag = writer->next_tag();
        auto result = writer->commit_prepared(
            dstd::Span<Batch>(group.data(), group.size()), std::move(segments),
            engine::PlainCopy::Fenced,
            dstd::Span<const std::uint64_t>(group_floors.data(),
                                            group_floors.size()),
            tag);
        if (!result) co_return result;
        auto written = co_await writer->write_fenced(false);
        if (!written) co_return written;
        // No sync inside the fence: an extent no sync covered is recorded
        // as unsynced, and the caller syncs the record after the fence.
        co_return writer->record_fenced(engine::RecordSet{through, tag, false},
                                        dstd::Span<const engine::ResolvedFloor>(
                                            floors.data(), floors.size()));
    }

    /// Checks batch `i` against its copy and reads its floor. False when it
    /// changes nothing.
    dstd::Expected<bool, dstd::Error> resolve_batch(
        const engine::Snapshot& view, std::size_t i) {
        Batch& batch = group[i];
        const NamespaceSpec& spec = specs[i];
        const engine::NamespaceId id{batch.namespace_id_};
        bool unannounced = false;
        const dstd::Optional<std::uint32_t> live =
            writer->live_copy(id, batch.scope_, &unannounced);
        // A copy no record showed yet takes its generation above this view
        // at this record, so it is the current copy. So does the copy that an
        // earlier batch of the group starts.
        const bool current =
            live ? unannounced : !batch.erases_.empty() && started_before(i);
        if (!batch.erases_.empty() && !current) {
            if (live) {
                auto shown = view.is_current_copy(
                    spec, batch.scope_, writer->path().filename(), *live);
                if (!shown.has_value())
                    return dstd::Unexpected<dstd::Error>(shown.error());
                if (!*shown)
                    return dstd::Unexpected<dstd::Error>(foreign_copy_error());
            } else {
                // A copy it starts holds none of the erased keys. In a
                // namespace that is not shared, a current copy elsewhere
                // keeps them.
                if (!spec.shared && view.copy_info(spec, batch.scope_).state ==
                                        ScopeState::Ready) {
                    return dstd::Unexpected<dstd::Error>(foreign_copy_error());
                }
                batch.erases_.clear();
            }
        }
        if (batch.entries_.empty() && batch.erases_.empty()) return false;
        // A copy it starts, or joins before any record decided it, takes a
        // generation above this view.
        if (!live || unannounced) {
            auto top = view.highest_generation(spec, batch.scope_);
            if (!top) return dstd::Unexpected<dstd::Error>(top.error());
            group_floors[i] = *top;
        }
        return true;
    }

    /// True when a batch before `i` puts keys in the scope of batch `i`.
    bool started_before(std::size_t i) const {
        for (std::size_t at = 0; at < i; ++at) {
            if (group[at].namespace_id_ == group[i].namespace_id_ &&
                !group[at].entries_.empty() &&
                group[at].scope_ == group[i].scope_) {
                return true;
            }
        }
        return false;
    }

    dstd::SharedPtr<engine::Writer> writer;
    dstd::Vector<NamespaceSpec> specs;
    dstd::Vector<Batch> group;
    engine::Writer::PreparedGroup segments;
    dstd::Vector<std::uint64_t> group_floors;
};

/// A change that writes the items of a writer up to `upto` as a record and
/// needs no view of the scopes.
struct Store::State::RecordOnlyChange : Store::State::Change {
    RecordOnlyChange(State& of, dstd::SharedPtr<engine::Writer> on,
                     std::uint64_t upto)
        : state(of), writer(std::move(on)) {
        through = upto;
    }

    engine::Writer* records_on() override { return writer.get(); }

    ViewNeed view_need() const override { return ViewNeed::None; }

    State& state;
    dstd::SharedPtr<engine::Writer> writer;
};

/// The records of a writer that show the batches of its live copies to other
/// processes.
struct Store::State::RecordChange final : Store::State::RecordOnlyChange {
    using RecordOnlyChange::RecordOnlyChange;

    dstd::StringView kind() const override { return "record"; }

    dstd::Expected<Step, dstd::Error> resolve(
        const dstd::SharedPtr<const engine::Snapshot>&) override {
        // A request that comes from now on starts another task.
        state.record_asked.store(false, std::memory_order_release);
        if (!writer->shown_pending(through)) {
            // A record that failed meanwhile is the result, never a skip.
            auto status = writer->status();
            if (!status) return dstd::Unexpected<dstd::Error>(status.error());
            return Step::Skip;
        }
        return Step::Count;
    }

    /// The items up to `through`, which sync_queued() synced before the
    /// fence. The sync after the record runs after the fence too.
    coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() override {
        co_return writer->record_fenced(engine::RecordSet{through, 0, false},
                                        dstd::Span<const engine::ResolvedFloor>(
                                            floors.data(), floors.size()));
    }
};

/// The close of the writer of a state. It takes the writer off the state,
/// so a later batch starts another, and writes its last record. It counts
/// one change also when it shows nothing, so every close is counted.
struct Store::State::CloseChange final : Store::State::RecordOnlyChange {
    // The close took no batch since close_prepare(), so every queued item is
    // the close's own.
    CloseChange(State& of, dstd::SharedPtr<engine::Writer> settled)
        : RecordOnlyChange(of, std::move(settled), UINT64_MAX) {}

    dstd::StringView kind() const override { return "close"; }

    dstd::Expected<Step, dstd::Error> resolve(
        const dstd::SharedPtr<const engine::Snapshot>&) override {
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            // Another close took it meanwhile.
            if (state.writer != writer) return Step::Skip;
        }
        // fenced() reads the floors of the last record next. A view that
        // cannot open fails there, while the writer is still on the state
        // and its committer runs, so a retry finds every batch.
        return Step::Count;
    }

    coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() override {
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            if (state.writer == writer) state.writer.reset();
        }
        taken = true;
        state.move_epoch();
        auto recording =
            writer->close_records(dstd::Span<const engine::ResolvedFloor>(
                floors.data(), floors.size()));
        co_return co_await recording;
    }

    bool taken = false;
};

/// The footer of a closed writer's data file: the record that makes the file
/// read as closed, which pack reads to choose its files.
struct Store::State::CloseMark final : Store::State::Change {
    explicit CloseMark(dstd::SharedPtr<engine::Writer> closed)
        : writer(std::move(closed)) {}

    dstd::StringView kind() const override { return "footer"; }

    ViewNeed view_need() const override { return ViewNeed::None; }

    dstd::Expected<Step, dstd::Error> resolve(
        const dstd::SharedPtr<const engine::Snapshot>&) override {
        return Step::Count;
    }

    coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() override {
        coro::BlockingRegion blocking;
        co_return writer->close_footer();
    }

    dstd::SharedPtr<engine::Writer> writer;
};

/// An erase in the live copy of this writer, which must be the current copy
/// of the scope.
struct Store::State::LiveErase final : Store::State::Change {
    LiveErase(dstd::SharedPtr<engine::Writer> on, const NamespaceSpec& of,
              engine::NamespaceId named, const ScopeKey& in,
              dstd::ByteView from, dstd::ByteView to, std::uint64_t upto)
        : writer(std::move(on)),
          spec(of),
          id(named),
          scope(in),
          begin(from),
          end(to) {
        through = upto;
    }

    dstd::StringView kind() const override { return "erase"; }

    ViewNeed view_need() const override { return ViewNeed::Fresh; }

    dstd::Expected<Step, dstd::Error> resolve(
        const dstd::SharedPtr<const engine::Snapshot>& view) override {
        bool unannounced = false;
        const dstd::Optional<std::uint32_t> live =
            writer->live_copy(id, scope, &unannounced);
        if (!live) {
            if (!spec.shared &&
                view->copy_info(spec, scope).state == ScopeState::Ready) {
                return dstd::Unexpected<dstd::Error>(foreign_copy_error());
            }
            return Step::Skip;
        }
        // A copy no record showed yet takes its generation above this view
        // at this record, so it is the current copy.
        if (unannounced) {
            auto top = view->highest_generation(spec, scope);
            if (!top) return dstd::Unexpected<dstd::Error>(top.error());
            floor = *top;
            return Step::Count;
        }
        auto current = view->is_current_copy(spec, scope,
                                             writer->path().filename(), *live);
        if (!current.has_value())
            return dstd::Unexpected<dstd::Error>(current.error());
        if (!*current)
            return dstd::Unexpected<dstd::Error>(foreign_copy_error());
        return Step::Count;
    }

    engine::Writer* records_on() override { return writer.get(); }

    coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() override {
        const std::uint64_t tag = writer->next_tag();
        auto erased = writer->erase_fenced(id, scope, begin, end, floor, tag);
        if (!erased.has_value())
            co_return dstd::Unexpected<dstd::Error>(erased.error());
        co_return writer->record_fenced(engine::RecordSet{through, tag, false},
                                        dstd::Span<const engine::ResolvedFloor>(
                                            floors.data(), floors.size()));
    }

    dstd::SharedPtr<engine::Writer> writer;
    const NamespaceSpec& spec;
    engine::NamespaceId id;
    const ScopeKey& scope;
    dstd::ByteView begin;
    dstd::ByteView end;
    std::uint64_t floor = 0;
};

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::commit_task(
    dstd::SharedPtr<State> self, dstd::Optional<Batch> one,
    dstd::Vector<Batch> group) {
    const dstd::Span<Batch> batches =
        one ? dstd::Span<Batch>(&*one, 1)
            : dstd::Span<Batch>(group.data(), group.size());
    if (batches.empty()) co_return {};
    auto opened = self->writer_for_use();
    if (!opened) co_return dstd::Unexpected<dstd::Error>(opened.error());
    const dstd::SharedPtr<engine::Writer> writer = *opened;
    bool erases = false;
    bool plain = true;
    for (const Batch& batch : batches) {
        erases = erases || !batch.erases_.empty();
        // The writer reports the error of a bad batch.
        plain = plain && !batch.building_ && !batch.error_;
    }
    if (erases && plain) {
        if (one) group.push_back(std::move(*one));
        co_return co_await plain_fenced_task(self, writer, std::move(group));
    }
    fence_probe(internal::FencePoint::BatchChecked);
    // No fence: a copy this group starts takes its generation at the fenced
    // record that first shows it, as readers see a batch only from then.
    auto result = writer->commit_group(batches, engine::PlainCopy::Deferred);
    while (!result && result.error().is_code(engine::WriterErrc::Busy)) {
        co_await writer->space();
        result = writer->commit_group(batches, engine::PlainCopy::Deferred);
    }
    self->bump_version();
    co_return result;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>>
Store::State::plain_fenced_task(dstd::SharedPtr<State> self,
                                dstd::SharedPtr<engine::Writer> writer,
                                dstd::Vector<Batch> group) {
    dstd::Vector<NamespaceSpec> specs;
    specs.reserve(group.size());
    {
        std::lock_guard<std::mutex> lock(self->mutex);
        for (const Batch& batch : group) {
            for (const Namespace& known : self->namespaces) {
                if (known.id != batch.namespace_id_) continue;
                specs.push_back(known.spec);
                break;
            }
        }
    }
    if (specs.size() != group.size()) co_return invalid_error();
    // The sort, the big values and the byte charge come before the fence.
    const dstd::Span<const Batch> batches(group.data(), group.size());
    auto built = writer->prepare_group(batches);
    while (!built && built.error().is_code(engine::WriterErrc::Busy)) {
        co_await writer->space();
        built = writer->prepare_group(batches);
    }
    if (!built) co_return dstd::Unexpected<dstd::Error>(built.error());
    // The data queued so far is written and synced outside the fence, so
    // the fence records it with this group and syncs none of it.
    auto settling = writer->settle();
    auto settled = co_await settling;
    self->bump_version();
    if (!settled) co_return settled;
    const std::uint64_t cutoff = writer->cutoff();
    if (auto synced = writer->sync_queued(cutoff); !synced) co_return synced;
    PlainChange change(writer, std::move(specs), std::move(group),
                       std::move(*built), cutoff);
    auto running = fenced(*self, change);
    auto done = co_await running;
    self->bump_version();
    // The sync after the record runs once the fence is gone.
    if (done) done = writer->sync_recorded();
    co_return done;
}

namespace {

dstd::Expected<engine::CopyChange, dstd::Error> change_of(
    const OwnedPublish& owned) {
    const Publish& target = owned.target;
    if (target.ns == nullptr || target.scope == nullptr) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::InvalidArgument,
                        "store: a publish target has no namespace or scope"));
    }
    engine::ChangeKind kind = engine::ChangeKind::Ready;
    switch (target.change) {
        case Publish::Change::Ready:
            break;
        case Publish::Change::Failed:
            kind = engine::ChangeKind::Failed;
            break;
        case Publish::Change::Dropped:
            kind = engine::ChangeKind::Dropped;
            break;
    }
    return engine::CopyChange{engine::NamespaceId{target.ns->id},
                              target.scope,
                              target.params_hash,
                              target.sources,
                              kind,
                              target.replaces_older && target.ns->spec.shared &&
                                  kind != engine::ChangeKind::Dropped,
                              owned.build};
}

}  // namespace

/// The groups of one publish: per group, its expectations, its resolved
/// targets and their floors are decided on the fenced view, and every group
/// that holds is applied in one record.
struct Store::State::GroupChange final : Store::State::Change {
    GroupChange(dstd::SharedPtr<engine::Writer> on,
                dstd::Vector<GroupWork>& work, GroupResults& out, bool read,
                std::uint64_t upto)
        : writer(std::move(on)),
          groups(work),
          results(out),
          reads(read),
          ranges(work.size()),
          included(work.size(), 0) {
        through = upto;
    }

    dstd::StringView kind() const override { return "group"; }

    ViewNeed view_need() const override {
        return reads ? ViewNeed::Fresh : ViewNeed::Floors;
    }

    bool moves_epoch() const override { return retires; }

    dstd::Expected<Step, dstd::Error> resolve(
        const dstd::SharedPtr<const engine::Snapshot>& view) override {
        const engine::Snapshot& now = *view;
        const Snapshot wrapped = internal::StoreAccess::wrap(view);
        for (GroupWork& group : groups) {
            if (group.known_scope == nullptr) continue;
            auto known =
                was_published(now, *group.known_ns, *group.known_scope);
            if (!known.has_value())
                return dstd::Unexpected<dstd::Error>(known.error());
            if (*known && !reads) {
                reads = true;
                return Step::Reread;
            }
            if (!*known) group.resolve = nullptr;
        }
        // From here an error is one of a group, not of the whole publish.
        resolved = true;
        for (std::size_t i = 0; i < groups.size(); ++i) {
            GroupWork& group = groups[i];
            dstd::Optional<dstd::Error> refused;
            for (const internal::ScopeExpect& expect : group.expects) {
                if (expect.ns == nullptr || expect.scope == nullptr) {
                    refused = dstd::Error(dstd::Condition::InvalidArgument,
                                          "store: an expectation has no scope");
                    break;
                }
                auto seen = now.scope_mark(expect.ns->spec, *expect.scope);
                if (!seen) {
                    refused = seen.error();
                    break;
                }
                if (*seen != expect.seen.words) {
                    refused = internal::conflict_error();
                    break;
                }
            }
            if (!refused && group.resolve != nullptr) {
                auto added =
                    group.resolve(group.context, wrapped, group.targets);
                if (!added) refused = added.error();
            }
            const std::size_t first = changes.size();
            for (std::size_t t = 0; !refused && t < group.targets.size(); ++t) {
                auto change = change_of(group.targets[t]);
                if (!change) {
                    refused = change.error();
                    break;
                }
                auto floor = now.highest_generation(
                    group.targets[t].target.ns->spec, *change->scope);
                if (!floor) {
                    refused = floor.error();
                    break;
                }
                change->generation_floor =
                    std::max(*floor, group.generation_floor);
                if (change->replaces_older) {
                    // The first copy of a scope has none to hide.
                    auto known = was_published(now, *group.targets[t].target.ns,
                                               *change->scope);
                    if (!known.has_value()) {
                        refused = known.error();
                        break;
                    }
                    change->replaces_older = *known;
                }
                changes.push_back(*change);
            }
            if (!refused) {
                auto checked =
                    writer->check(dstd::Span<const engine::CopyChange>(
                        changes.data() + first, changes.size() - first));
                if (!checked) refused = checked.error();
            }
            if (refused) {
                changes.resize(first);
                results[i] = dstd::Unexpected<dstd::Error>(std::move(*refused));
                continue;
            }
            ranges[i] = {first, changes.size()};
            included[i] = 1;
        }
        for (const engine::CopyChange& change : changes) {
            retires = retires || change.kind != engine::ChangeKind::Ready;
        }
        return changes.empty() ? Step::Skip : Step::Count;
    }

    coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() override {
        const std::uint64_t tag = writer->next_tag();
        auto applied = writer->apply(dstd::Span<const engine::CopyChange>(
                                         changes.data(), changes.size()),
                                     tag);
        if (!applied && applied.error().is(dstd::Condition::InvalidArgument)) {
            // Two groups name one copy: the first group keeps it.
            dstd::Vector<engine::CopyChange> kept;
            for (std::size_t i = 0; i < groups.size(); ++i) {
                if (included[i] == 0) continue;
                const std::size_t before_group = kept.size();
                kept.insert(kept.end(), changes.begin() + ranges[i].first,
                            changes.begin() + ranges[i].second);
                auto checked =
                    writer->check(dstd::Span<const engine::CopyChange>(
                        kept.data(), kept.size()));
                if (checked) continue;
                kept.resize(before_group);
                included[i] = 0;
                results[i] = dstd::Unexpected<dstd::Error>(checked.error());
            }
            applied = kept.empty()
                          ? dstd::Expected<void, dstd::Error>{}
                          : writer->apply(dstd::Span<const engine::CopyChange>(
                                              kept.data(), kept.size()),
                                          tag);
        }
        if (!applied) co_return applied;
        // A building batch admitted before this point lands in an extent of
        // building copies, which the record takes as it shows nothing alone,
        // so the record that shows a copy names all of its extents. Batches
        // of live copies stay open for a later record.
        auto written = co_await writer->write_fenced(true);
        if (!written) co_return written;
        co_return writer->record_fenced(engine::RecordSet{through, tag, true},
                                        dstd::Span<const engine::ResolvedFloor>(
                                            floors.data(), floors.size()));
    }

    engine::Writer* records_on() override { return writer.get(); }

    /// Whether a copy of `scope` was ever published. `now` and the writer
    /// cover every process. A copy that still builds may have a generation on
    /// disk, so `now` is asked for more than that.
    dstd::Expected<bool, dstd::Error> was_published(const engine::Snapshot& now,
                                                    const Namespace& ns,
                                                    const ScopeKey& scope) {
        auto unpublished = now.is_unpublished(ns.spec, scope);
        if (!unpublished.has_value())
            return dstd::Unexpected<dstd::Error>(unpublished.error());
        return !*unpublished ||
               writer->has_published(engine::NamespaceId{ns.id}, scope);
    }

    /// Sets the error of each group that was to be applied.
    void fail_included(const dstd::Error& error) {
        for (std::size_t i = 0; i < groups.size(); ++i) {
            if (!resolved || included[i] != 0)
                results[i] = dstd::Unexpected<dstd::Error>(error);
        }
    }

    dstd::SharedPtr<engine::Writer> writer;
    dstd::Vector<GroupWork>& groups;
    GroupResults& results;
    /// The view shows every copy as it is now.
    bool reads;
    dstd::Vector<engine::CopyChange> changes;
    dstd::Vector<dstd::Pair<std::size_t, std::size_t>> ranges;
    dstd::Vector<std::uint8_t> included;
    bool resolved = false;
    bool retires = false;
};

coro::CoroTask<Store::State::GroupResults> Store::State::publish_groups_task(
    dstd::SharedPtr<State> self, dstd::Vector<GroupWork> groups) {
    GroupResults results(groups.size());
    const auto fail_all = [&results](const dstd::Error& error) {
        for (auto& result : results)
            result = dstd::Unexpected<dstd::Error>(error);
    };
    auto opened = self->writer_for_use();
    if (!opened) {
        fail_all(opened.error());
        co_return results;
    }
    const dstd::SharedPtr<engine::Writer> writer = *opened;
    // The staged data goes to disk outside the fence, so the fence holds
    // only the check, the record and its flush.
    auto settling = writer->settle();
    auto before = co_await settling;
    self->bump_version();
    if (!before) {
        fail_all(before.error());
        co_return results;
    }
    bool any = false;
    bool reads = false;
    for (const GroupWork& group : groups) {
        const bool resolves = group.resolve != nullptr;
        reads = reads || !group.expects.empty() ||
                (resolves && group.known_scope == nullptr);
        any = any || reads || resolves || !group.targets.empty();
    }
    if (!any) co_return results;
    // The durable data queued so far goes to disk before the fence too.
    const std::uint64_t cutoff = writer->cutoff();
    if (auto synced = writer->sync_queued(cutoff); !synced) {
        fail_all(synced.error());
        co_return results;
    }
    GroupChange change(writer, groups, results, reads, cutoff);
    auto running = fenced(*self, change);
    auto done = co_await running;
    // The sync after the record runs once the fence is gone.
    if (done) done = writer->sync_recorded();
    if (!done) change.fail_included(done.error());
    co_return results;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>>
Store::State::publish_one_task(dstd::SharedPtr<State> self,
                               dstd::Vector<GroupWork> groups) {
    auto results =
        co_await publish_groups_task(std::move(self), std::move(groups));
    co_return std::move(results[0]);
}

dstd::Expected<void, dstd::Error> Store::State::change_now(
    Store& store, const Namespace& ns, const ScopeKey& scope,
    Publish::Change change, std::uint64_t params_hash, std::uint64_t build) {
    if (store.state_->forked()) {
        return dstd::Unexpected<dstd::Error>(forked_handle_error());
    }
    dstd::Vector<GroupWork> work(1);
    work[0].targets.push_back(OwnedPublish{
        Publish{&ns, &scope, params_hash, nullptr, change}, build});
    return run_blocking(publish_one_task(store.state_, std::move(work)));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::failed_task(
    dstd::Error error) {
    co_return dstd::Unexpected<dstd::Error>(std::move(error));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::flush_task(
    dstd::SharedPtr<State> self) {
    if (self->forked()) {
        co_return dstd::Unexpected<dstd::Error>(forked_handle_error());
    }
    dstd::SharedPtr<engine::Writer> writer;
    dstd::SharedPtr<CloseRun> record;
    for (;;) {
        dstd::SharedPtr<CloseRun> run;
        {
            // The writer, its record and the close are read together, so a
            // close cannot start between the reads.
            std::lock_guard<std::mutex> lock(self->mutex);
            writer = self->writer;
            record = self->writer_record;
            if (!writer || (record && record->writer != writer)) record.reset();
            run = self->closing;
        }
        fence_probe(internal::FencePoint::FlushTook);
        if (!run) break;
        // A close that runs owns the last records of its writer and their
        // sync, whichever writer the state holds now: the batches of this
        // flush are durable once it ends.
        fence_probe(internal::FencePoint::FlushJoined);
        auto waiting = run->done.wait();
        co_await waiting;
        if (run->error) co_return dstd::Unexpected<dstd::Error>(*run->error);
        // A batch committed after the close took the writer went to the
        // next writer, which this flush covers too.
    }
    if (!writer) co_return dstd::Expected<void, dstd::Error>{};
    auto flushing = flush_writer(*self, writer);
    auto flushed = co_await flushing;
    // On every exit the flush ends after a close that took its writer
    // meanwhile: that close owns the last records and their sync, and its
    // error is the flush's.
    bool claimed = false;
    if (record) {
        std::lock_guard<std::mutex> lock(self->mutex);
        claimed = record->claimed;
    }
    if (!claimed) co_return flushed;
    fence_probe(internal::FencePoint::FlushJoined);
    auto joining = record->done.wait();
    co_await joining;
    if (record->error) co_return dstd::Unexpected<dstd::Error>(*record->error);
    if (!flushed && flushed.error().is_code(engine::WriterErrc::Closed)) {
        co_return dstd::Expected<void, dstd::Error>{};
    }
    co_return flushed;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::flush_writer(
    State& state, dstd::SharedPtr<engine::Writer> writer) {
    // What shows nothing goes to disk outside the fence, and the rest of the
    // batches committed before this call inside it.
    auto settling = writer->settle();
    auto settled = co_await settling;
    state.bump_version();
    if (!settled) co_return settled;
    fence_probe(internal::FencePoint::FlushSettled);
    // One cutoff names the items this flush covers: the record and both
    // syncs take those, and later items stay queued.
    const std::uint64_t cutoff = writer->cutoff();
    if (!writer->shown_pending(cutoff)) {
        // A record of another task may still wait for its sync.
        auto synced = writer->sync_recorded();
        if (!synced) co_return synced;
        co_return writer->status();
    }
    // The durable data goes to disk before the fence and the record after
    // it, so the fence holds only the record.
    dstd::Expected<void, dstd::Error> synced = writer->sync_queued(cutoff);
    if (!synced) co_return synced;
    RecordChange change(state, writer, cutoff);
    auto running = fenced(state, change);
    auto recorded = co_await running;
    if (!recorded) co_return recorded;
    fence_probe(internal::FencePoint::FlushRecorded);
    co_return writer->sync_recorded();
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::close_task(
    dstd::SharedPtr<State> self, CloseScope scope) {
    if (self->forked()) {
        co_return dstd::Unexpected<dstd::Error>(forked_handle_error());
    }
    auto closing = close_fenced(*self, std::move(scope));
    co_return co_await closing;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::close_fenced(
    State& state, CloseScope scope, bool discard_failed) {
    fence_probe(internal::FencePoint::CloseStart);
    const std::uint64_t seen = scope.seen;
    dstd::Expected<void, dstd::Error> first;
    // The first error is the result, and a later writer of the scope still
    // closes after it. Each writer whose close failed is discarded by its
    // own record when asked.
    const auto take = [&first](const CloseRun& run) {
        if (!run.error || !first) return;
        first = dstd::Unexpected<dstd::Error>(*run.error);
    };
    // The close that ran when this one started closes a writer of its
    // scope, so its outcome is this close's, also once it left the state.
    if (scope.run) {
        fence_probe(internal::FencePoint::CloseWait);
        auto waiting = scope.run->done.wait();
        co_await waiting;
        take(*scope.run);
        if (discard_failed && scope.run->error) {
            fence_probe(internal::FencePoint::CloseDiscard);
            auto discarding = discard_task(state, scope.run->writer);
            (co_await discarding).discard();
        }
        if (scope.run->generation >= seen) co_return first;
    }
    for (;;) {
        dstd::SharedPtr<CloseRun> run;
        dstd::SharedPtr<engine::Writer> writer;
        bool owner = false;
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            if (state.closing) {
                // The close of a writer made after this close started is not
                // its own, and closes run one at a time, so every writer of
                // this scope was closed before it.
                if (state.closing->generation > seen) co_return first;
                run = state.closing;
            } else {
                // A writer made after this close started is not its own.
                if (!state.writer || state.writer_number > seen) {
                    co_return first;
                }
                if (!state.writer_record ||
                    state.writer_record->writer != state.writer ||
                    state.writer_record->claimed) {
                    state.renew_writer_record();
                }
                run = state.writer_record;
                run->claimed = true;
                state.closing = run;
                writer = state.writer;
                owner = true;
            }
        }
        if (owner) {
            auto closing = close_owned(state, std::move(writer));
            auto result = co_await closing;
            // The outcome is set before the run leaves the state, so a close
            // that took the run as its own reads it.
            if (!result) run->error = result.error();
            {
                std::lock_guard<std::mutex> lock(state.mutex);
                state.closing.reset();
                // A writer that the failed close left on the state gets a
                // record of its own for its next close. Else the record
                // stays until the next writer, so the closed writer is freed
                // then or with the state, not in this close.
                if (state.writer_record == run && state.writer == run->writer) {
                    state.renew_writer_record();
                }
            }
            run->done.set();
            fence_probe(internal::FencePoint::CloseRunDone);
        } else {
            fence_probe(internal::FencePoint::CloseWait);
            auto waiting = run->done.wait();
            co_await waiting;
        }
        take(*run);
        if (discard_failed && run->error) {
            fence_probe(internal::FencePoint::CloseDiscard);
            auto discarding = discard_task(state, run->writer);
            (co_await discarding).discard();
        }
        if (owner) co_return first;
        // Only a writer of this close that came after the one it closed is
        // left to close.
        if (run->generation >= seen) co_return first;
    }
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::close_owned(
    State& state, dstd::SharedPtr<engine::Writer> writer) {
    // What shows nothing goes to disk outside the fence. An error here
    // latches, and the close reports it.
    auto settling = writer->settle();
    auto settled = co_await settling;
    settled.discard();
    fence_probe(internal::FencePoint::CloseSettled);
    // New commits stop, admitted ones land and the data is sealed and synced
    // outside the fence, so the fence holds only the last record.
    auto preparing = writer->close_prepare();
    auto prepared = co_await preparing;
    if (!prepared) {
        // The data is not on disk, so no record may name it: the committer
        // stops before the data file closes with no footer.
        auto discarding = discard_task(state, writer);
        (co_await discarding).discard();
        co_return prepared;
    }
    CloseChange change(state, writer);
    auto running = fenced(state, change);
    auto recorded = co_await running;
    state.bump_version();
    if (!change.taken) {
        // Another close took the writer.
        if (recorded) co_return recorded;
        // Without the fence the writer and its queued records stay on the
        // state for a later close, and it takes commits again; nothing of
        // theirs shows. Only the retire path, which removed the root under
        // its lifecycle lock, lets the writer go.
        if (!recorded.error().is_code(PublishErrc::RootRetired)) {
            writer->reopen();
            co_return recorded;
        }
        // Debug, not a warning: the files went with the root, so nothing a
        // reader could see is lost, and a removed temp root is common at exit.
        DFTRACER_UTILS_LOG_DEBUG(
            "store: {} is gone, so its writer closes with nothing more shown: "
            "{}",
            state.dir.str(), recorded.error().format());
        auto discarding = discard_task(state, writer);
        co_return co_await discarding;
    }
    if (!recorded) {
        // After a failed record the footer is not written at all.
        coro::BlockingRegion blocking;
        writer->abandon_file().discard();
        co_return recorded;
    }
    fence_probe(internal::FencePoint::CloseLastRecord);
    // The footer blocks name the items of the last record, so they come
    // after it; they and the sync stay outside the fence. Only the footer
    // record, which makes the file read as closed, is fenced and counted.
    dstd::Expected<void, dstd::Error> blocks;
    {
        coro::BlockingRegion blocking;
        blocks = writer->close_blocks();
        if (!blocks) writer->abandon_file().discard();
    }
    if (!blocks) co_return blocks;
    fence_probe(internal::FencePoint::CloseRecorded);
    CloseMark mark(writer);
    auto marking = fenced(state, mark);
    auto marked = co_await marking;
    state.bump_version();
    coro::BlockingRegion blocking;
    if (!marked) {
        writer->abandon_file().discard();
        co_return marked;
    }
    fence_probe(internal::FencePoint::FooterMarked);
    writer->close_release();
    co_return marked;
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::discard_task(
    State& state, dstd::SharedPtr<engine::Writer> writer) {
    {
        // Only that writer, and only while the state still holds it.
        std::lock_guard<std::mutex> lock(state.mutex);
        if (!writer || state.writer != writer) {
            co_return dstd::Expected<void, dstd::Error>{};
        }
        state.writer.reset();
    }
    state.move_epoch();
    auto discarding = writer->discard();
    co_return co_await discarding;
}

void Store::State::ask_record(void* context, coro::Executor& executor) {
    auto* state = static_cast<State*>(context);
#if DFTRACER_UTILS_TEST_PROBES
    // The next interval asks again once the hold ends.
    if (g_hold_record_tasks.load()) return;
#endif
    if (state->record_asked.exchange(true, std::memory_order_acq_rel)) return;
    dstd::SharedPtr<State> self = state->self.lock();
    bool spawned = false;
    if (self) {
        memory::detail::Scope in_pool(*state->pool);
        spawned = spawn_detached(&executor, record_task(std::move(self)));
    }
    if (!spawned) state->record_asked.store(false, std::memory_order_release);
}

coro::CoroTask<void> Store::State::record_task(dstd::SharedPtr<State> self) {
    dstd::SharedPtr<engine::Writer> writer;
    {
        std::lock_guard<std::mutex> lock(self->mutex);
        writer = self->writer;
    }
    if (!writer) {
        self->record_asked.store(false, std::memory_order_release);
        co_return;
    }
    // As in flush_task: the syncs run outside the fence.
    const std::uint64_t cutoff = writer->cutoff();
    auto done = writer->sync_queued(cutoff);
    if (done) {
        RecordChange change(*self, writer, cutoff);
        auto running = fenced(*self, change);
        done = co_await running;
    }
    if (done) done = writer->sync_recorded();
    self->record_asked.store(false, std::memory_order_release);
    // The records stay queued, and the next interval asks again.
    if (!done) {
        DFTRACER_UTILS_LOG_DEBUG("store: the records of {} wait: {}",
                                 self->dir.str(), done.error().format());
    }
    co_return;
}

std::uint64_t internal::opens() noexcept {
    return open_count.load(std::memory_order_relaxed);
}

#if DFTRACER_UTILS_TEST_PROBES
void internal::set_open_probe(void (*probe)()) noexcept {
    g_open_probe.store(probe);
}
#endif

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::stage_rows(
    dstd::SharedPtr<State> self, const engine::Snapshot& view,
    const NamespaceSpec& spec, const Namespace& into, const ScopeKey& scope,
    std::uint64_t build, bool with_stamp) {
    using Failure = dstd::Unexpected<dstd::Error>;
    Store store(self);
    const ByteView stamp_key(internal::STAMP_KEY);
    // The stamp of a copy comes from the current copy alone, never from an
    // older one the merged scan shows. Every other key, also one that starts
    // with the stamp's first byte, is merged.
    const bool stamped = internal::owns_stamp(spec);
    engine::ScanCursor rows = view.scan(spec, scope, ByteView{}, ByteView{});
    std::size_t batch_bytes = 0;
    Batch batch = store.building_batch(into, scope, build);
    while (!rows.at_end()) {
        const ByteView key = rows.key();
        if (stamped && key.size() == stamp_key.size() &&
            std::equal(key.data(), key.data() + key.size(), stamp_key.data())) {
            rows.next();
            continue;
        }
        auto value = rows.value();
        if (!value) co_return Failure(value.error());
        batch.add(key, *value);
        batch_bytes += key.size() + value->size();
        rows.next();
        if (batch_bytes < PACK_BATCH_BYTES) continue;
        auto committed = co_await commit_task(self, std::move(batch));
        if (!committed) co_return Failure(committed.error());
        batch = store.building_batch(into, scope, build);
        batch_bytes = 0;
    }
    if (rows.error()) co_return Failure(*rows.error());
    auto committed = co_await commit_task(self, std::move(batch));
    if (!committed) co_return Failure(committed.error());
    if (!stamped || !with_stamp) co_return dstd::Expected<void, dstd::Error>{};
    auto stamp = view.get_current(spec, scope, stamp_key);
    if (!stamp) co_return Failure(stamp.error());
    if (!stamp->has_value()) co_return dstd::Expected<void, dstd::Error>{};
    Batch stamping = store.building_batch(into, scope, build);
    stamping.add(stamp_key, (*stamp)->bytes());
    co_return co_await commit_task(self, std::move(stamping));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>>
Store::State::copy_scopes_task(dstd::SharedPtr<State> self, Snapshot from,
                               Snapshot seen,
                               dstd::Span<const internal::ScopeCopy> scopes,
                               GroupWork group) {
    using Failure = dstd::Unexpected<dstd::Error>;
    if (self->forked()) co_return Failure(forked_handle_error());
    const engine::Snapshot& source = internal::StoreAccess::impl(from);
    const engine::Snapshot& old = internal::StoreAccess::impl(seen);
    Store store(self);
    const std::uint64_t build = new_build();
    // Copies left building would refuse plain batches.
    auto settled = dstd::defer([&store, build] { store.abandon(build); });
    // Never grown past their size: the targets point into both.
    dstd::Vector<Namespace> handles;
    handles.reserve(scopes.size());
    dstd::Vector<CopyInfo> copies;
    copies.reserve(scopes.size());
    for (const internal::ScopeCopy& copy : scopes) {
        auto handle = store.ns(copy.spec);
        if (!handle) co_return Failure(handle.error());
        handles.push_back(*handle);
        const engine::Snapshot& content = copy.keeps_own ? old : source;
        copies.push_back(content.copy_info(copy.spec, copy.scope));
        const CopyInfo& info = copies.back();
        auto mark = old.scope_mark(copy.spec, copy.scope);
        if (!mark) co_return Failure(mark.error());
        auto newest = source.highest_generation(copy.spec, copy.scope);
        if (!newest) co_return Failure(newest.error());
        group.generation_floor = std::max(group.generation_floor, *newest);
        Publish::Change change = Publish::Change::Ready;
        switch (info.state) {
            case ScopeState::Absent:
                change = Publish::Change::Dropped;
                break;
            case ScopeState::Failed:
                change = Publish::Change::Failed;
                break;
            case ScopeState::Bad:
                co_return Failure(dstd::Error::from_format<
                                  "store: a copy of namespace {} cannot be "
                                  "read, so it is not copied">(
                    dstd::Condition::Parse, copy.spec.name));
            case ScopeState::Ready:
                if (copy.rows != nullptr) {
                    Batch batch =
                        store.building_batch(*handle, copy.scope, build);
                    for (const internal::ScopeRow& row : *copy.rows)
                        batch.put(ByteView(row.key), ByteView(row.value));
                    auto given = co_await commit_task(self, std::move(batch));
                    if (!given) co_return Failure(given.error());
                    break;
                }
                // The later batch wins a key that both hold.
                if (copy.keeps_keys) {
                    auto kept =
                        co_await stage_rows(self, old, copy.spec, *handle,
                                            copy.scope, build, false);
                    if (!kept) co_return kept;
                }
                auto staged = co_await stage_rows(
                    self, content, copy.spec, *handle, copy.scope, build, true);
                if (!staged) co_return staged;
                break;
        }
        group.targets.push_back(OwnedPublish{
            Publish{&handles.back(), &copy.scope, info.params_hash,
                    info.sources.empty() ? nullptr : &info.sources, change,
                    copy.spec.shared && change != Publish::Change::Dropped},
            build});
        group.expects.push_back(
            internal::ScopeExpect{&handles.back(), &copy.scope,
                                  internal::ScopeMark{std::move(*mark)}});
    }
    dstd::Vector<GroupWork> work;
    work.push_back(std::move(group));
    co_return co_await publish_one_task(self, std::move(work));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::State::pack_rewrite(
    dstd::SharedPtr<State> self, const engine::Snapshot& view,
    const engine::PackPlan& plan, PackReport& report) {
    using Failure = dstd::Unexpected<dstd::Error>;
    Store store(self);
    // The writer closes after the rewrite, which drops what the build left.
    const std::uint64_t build = new_build();
    // Namespaces outlive the groups, whose targets point at them.
    dstd::Vector<Namespace> handles;
    handles.reserve(plan.targets.size());
    dstd::Vector<GroupWork> work;
    work.reserve(plan.targets.size());
    for (const engine::PackTarget& target : plan.targets) {
        auto handle = store.ns(target.spec);
        if (!handle) {
            if (!handle.error().is(dstd::Condition::InvalidArgument)) {
                co_return Failure(handle.error());
            }
            ++report.copies_skipped;
            continue;
        }
        // Every copy this rewrite reads must still be the one the scope
        // shows when the rewrite is published.
        auto seen = view.scope_mark(target.spec, target.scope);
        if (!seen) co_return Failure(seen.error());
        handles.push_back(*handle);
        Publish::Change change = Publish::Change::Ready;
        if (target.state == ScopeState::Absent) {
            change = Publish::Change::Dropped;
        } else if (target.state == ScopeState::Failed) {
            change = Publish::Change::Failed;
        } else {
            auto staged = co_await stage_rows(self, view, target.spec, *handle,
                                              target.scope, build, true);
            if (!staged) co_return Failure(staged.error());
        }
        GroupWork group;
        group.targets.push_back(OwnedPublish{
            Publish{nullptr, &target.scope, target.params_hash,
                    target.sources.empty() ? nullptr : &target.sources, change,
                    target.spec.shared && change == Publish::Change::Ready},
            build});
        group.expects.push_back(internal::ScopeExpect{
            nullptr, &target.scope, internal::ScopeMark{std::move(*seen)}});
        work.push_back(std::move(group));
        ++report.copies_written;
    }
    for (std::size_t i = 0; i < work.size(); ++i) {
        work[i].targets[0].target.ns = &handles[i];
        work[i].expects[0].ns = &handles[i];
    }
    fence_probe(internal::FencePoint::PackStaged);
    if (work.empty()) co_return dstd::Expected<void, dstd::Error>{};
    auto results = co_await publish_groups_task(self, std::move(work));
    for (auto& result : results) {
        if (result) continue;
        if (!internal::is_conflict(result.error()))
            co_return Failure(result.error());
        --report.copies_written;
        ++report.copies_skipped;
    }
    co_return dstd::Expected<void, dstd::Error>{};
}

/// The deletion of the data files that pack replaced, proved on a fresh
/// fenced view.
struct Store::State::PackDelete final : Store::State::Change {
    PackDelete(State& of, const PackOptions& with, PackReport& into)
        : state(of), options(with), report(into) {}

    dstd::StringView kind() const override { return "pack"; }

    ViewNeed view_need() const override { return ViewNeed::Fresh; }

    bool moves_epoch() const override { return true; }

    dstd::Expected<Step, dstd::Error> resolve(
        const dstd::SharedPtr<const engine::Snapshot>& view) override {
        // Every file counts as small, so this reads no segment block: only
        // the list of replaced files is used.
        auto planned =
            view->pack_plan(std::numeric_limits<std::uint64_t>::max(), 2.0);
        if (!planned) return dstd::Unexpected<dstd::Error>(planned.error());
        settled = std::move(*planned);
        return settled.replaced.empty() ? Step::Skip : Step::Count;
    }

    coro::CoroTask<dstd::Expected<void, dstd::Error>> apply() override {
        fence_probe(internal::FencePoint::PackProved);
        state.forget_fenced();
        const std::uint64_t now = dstd::system_now_ns();
        const std::uint64_t keep_ns = options.keep_seconds * 1000000000ULL;
        coro::BlockingRegion blocking;
        for (const engine::ReplacedFile& file : settled.replaced) {
            bool old_enough = true;
            for (const dstd::String& name : file.replaced_by) {
                auto stamp = state.dir_hold.stat_at(name);
                if (!stamp) {
                    old_enough = false;
                    break;
                }
                const std::uint64_t age =
                    static_cast<std::uint64_t>(now) > stamp->mtime_ns
                        ? static_cast<std::uint64_t>(now) - stamp->mtime_ns
                        : 0;
                old_enough = old_enough && age >= keep_ns;
            }
            if (!old_enough) continue;
            auto removed = state.dir_hold.remove_at(file.name);
            if (!removed.has_value()) {
                co_return dstd::Unexpected<dstd::Error>(
                    dstd::Error::from_format<"store: cannot delete {}: {}">(
                        dstd::Condition::Io, file.name,
                        removed.error().message()));
            }
            ++report.files_deleted;
            report.bytes_deleted += file.size;
        }
        co_return dstd::Expected<void, dstd::Error>{};
    }

    State& state;
    PackOptions options;
    PackReport& report;
    engine::PackPlan settled;
};

coro::CoroTask<dstd::Expected<PackReport, dstd::Error>> Store::State::pack_task(
    dstd::SharedPtr<State> self, PackOptions options) {
    using Failure = dstd::Unexpected<dstd::Error>;
    if (self->forked()) co_return Failure(forked_handle_error());
    auto closed_before = co_await close_task(self, self->close_scope());
    if (!closed_before) co_return Failure(closed_before.error());

    auto view = [&] {
        coro::BlockingRegion blocking;
        return engine::Snapshot::open(self->dir.str());
    }();
    if (!view) co_return Failure(view.error());
    auto plan = view->pack_plan(options.small_file_bytes, options.dead_ratio);
    if (!plan) co_return Failure(plan.error());

    PackReport report;
    report.files_packed = plan->files_packed;
    auto rewritten = co_await pack_rewrite(self, *view, *plan, report);
    // Also on a failure: copies left building would refuse plain batches. They
    // stay hidden from readers, and the old copies stay current.
    auto closed_after = co_await close_task(self, self->close_scope());
    if (!rewritten) co_return Failure(rewritten.error());
    if (!closed_after) co_return Failure(closed_after.error());

    // The deletion proof runs inside the fence, so no change of another
    // process lands between the proof and the delete.
    PackDelete deletion(*self, options, report);
    auto deleting = fenced(*self, deletion);
    auto deleted = co_await deleting;
    if (!deleted) co_return Failure(deleted.error());
    co_return report;
}

dstd::Expected<Store, dstd::Error> Store::open(dstd::PathView dir) {
    auto state = State::get_or_open(dir);
    if (!state) return dstd::Unexpected<dstd::Error>(state.error());
    return Store(std::move(*state));
}

bool Store::is_current() const { return state_->is_current(); }

std::uint64_t Store::generation() const { return state_->generation; }

dstd::Expected<Namespace, dstd::Error> Store::ns(const NamespaceSpec& spec) {
    if (spec.name.empty()) return invalid_error();
    if (spec.shared && spec.fold != FoldKind::None) return invalid_error();
    if (state_->forked()) {
        return dstd::Unexpected<dstd::Error>(forked_handle_error());
    }
    memory::detail::Scope in_pool(*state_->pool);
    std::lock_guard<std::mutex> lock(state_->mutex);
    for (const Namespace& known : state_->namespaces) {
        if (known.spec.name != spec.name) continue;
        if (known.spec != spec) return invalid_error();
        return known;
    }
    Namespace added;
    added.spec = spec;
    added.id = static_cast<std::uint32_t>(state_->namespaces.size() + 1);
    if (state_->writer) {
        auto registered = state_->writer->add_namespace(spec);
        if (!registered) {
            return dstd::Unexpected<dstd::Error>(registered.error());
        }
        if (registered->value != added.id) {
            return dstd::Unexpected<dstd::Error>(dstd::Error(
                dstd::Condition::Internal, "store: namespace ids diverged"));
        }
    }
    state_->namespaces.push_back(added);
    return added;
}

Batch Store::batch(const Namespace& ns, const ScopeKey& scope,
                   std::uint64_t params_hash,
                   const dstd::Vector<SourceStat>* sources) {
    auto opened = state_->writer_for_use();
    if (!opened) {
        Batch failed;
        failed.error_ = opened.error();
        return failed;
    }
    return (*opened)->batch(engine::NamespaceId{ns.id}, scope, params_hash,
                            sources);
}

Batch Store::building_batch(const Namespace& ns, const ScopeKey& scope) {
    return building_batch(ns, scope, state_->own_build);
}

Batch Store::building_batch(const Namespace& ns, const ScopeKey& scope,
                            std::uint64_t build) {
    auto opened = state_->writer_for_use();
    if (!opened) {
        Batch failed;
        failed.error_ = opened.error();
        return failed;
    }
    return (*opened)->building_batch(engine::NamespaceId{ns.id}, scope, build);
}

std::uint64_t Store::new_build() {
    static std::atomic<std::uint64_t> next{0};
    return next.fetch_add(1, std::memory_order_relaxed) + 1;
}

void Store::abandon(std::uint64_t build) {
    if (build == 0 || state_->forked()) return;
    dstd::SharedPtr<engine::Writer> writer;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        writer = state_->writer;
    }
    if (writer) writer->abandon(build);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::commit(Batch batch) {
    return State::commit_task(state_, std::move(batch));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::commit(
    dstd::Span<Batch> group) {
    dstd::Vector<Batch> owned;
    owned.reserve(group.size());
    for (Batch& batch : group) owned.push_back(std::move(batch));
    return State::commit_task(state_, dstd::nullopt, std::move(owned));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::publish_owned(
    dstd::Span<const OwnedPublish> targets) {
    for (const OwnedPublish& owned : targets) {
        if (owned.target.ns == nullptr || owned.target.scope == nullptr) {
            return State::failed_task(
                dstd::Error(dstd::Condition::InvalidArgument));
        }
    }
    dstd::Vector<State::GroupWork> work(1);
    work[0].targets.assign(targets.begin(), targets.end());
    return State::publish_one_task(state_, std::move(work));
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::publish(
    dstd::Span<const Publish> targets) {
    dstd::Vector<OwnedPublish> owned;
    owned.reserve(targets.size());
    for (const Publish& target : targets)
        owned.push_back(OwnedPublish{target, state_->own_build});
    return publish_owned(
        dstd::Span<const OwnedPublish>(owned.data(), owned.size()));
}

dstd::Expected<void, dstd::Error> Store::fail(const Namespace& ns,
                                              const ScopeKey& scope,
                                              std::uint64_t params_hash) {
    return fail(ns, scope, params_hash, state_->own_build);
}

dstd::Expected<void, dstd::Error> Store::fail(const Namespace& ns,
                                              const ScopeKey& scope,
                                              std::uint64_t params_hash,
                                              std::uint64_t build) {
    return State::change_now(*this, ns, scope, Publish::Change::Failed,
                             params_hash, build);
}

dstd::Expected<void, dstd::Error> Store::drop(const Namespace& ns,
                                              const ScopeKey& scope) {
    return drop(ns, scope, state_->own_build);
}

dstd::Expected<void, dstd::Error> Store::drop(const Namespace& ns,
                                              const ScopeKey& scope,
                                              std::uint64_t build) {
    return State::change_now(*this, ns, scope, Publish::Change::Dropped, 0,
                             build);
}

dstd::Expected<void, dstd::Error> Store::erase(const Namespace& ns,
                                               const ScopeKey& scope,
                                               dstd::ByteView begin,
                                               dstd::ByteView end) {
    return State::erase_in(*this, ns, scope, begin, end, state_->own_build,
                           true);
}

dstd::Expected<void, dstd::Error> Store::erase(const Namespace& ns,
                                               const ScopeKey& scope,
                                               dstd::ByteView begin,
                                               dstd::ByteView end,
                                               std::uint64_t build) {
    return State::erase_in(*this, ns, scope, begin, end, build, false);
}

dstd::Expected<void, dstd::Error> Store::State::erase_in(
    Store& store, const Namespace& ns, const ScopeKey& scope,
    dstd::ByteView begin, dstd::ByteView end, std::uint64_t build,
    bool live_when_unstaged) {
    auto opened = store.state_->writer_for_use();
    if (!opened) return dstd::Unexpected<dstd::Error>(opened.error());
    const dstd::SharedPtr<engine::Writer> writer = *opened;
    const engine::NamespaceId id{ns.id};
    // An erase in a building copy changes no visible copy. The writer picks
    // that copy under its lock, so a publish that ends it meanwhile leaves
    // the erase to the fence below.
    auto staged = writer->erase_staged(id, scope, begin, end, build);
    store.state_->bump_version();
    if (!staged.has_value())
        return dstd::Unexpected<dstd::Error>(staged.error());
    if (*staged || (build != 0 && !live_when_unstaged)) return {};
    // The data written so far is queued outside the fence, so the fence
    // reads its floors before the count and syncs none of it.
    auto settled = run_blocking(writer->settle());
    store.state_->bump_version();
    if (!settled) return settled;
    // The durable data queued so far goes to disk before the fence.
    const std::uint64_t cutoff = writer->cutoff();
    if (auto synced = writer->sync_queued(cutoff); !synced) return synced;
    LiveErase change(writer, ns.spec, id, scope, begin, end, cutoff);
    dstd::Expected<void, dstd::Error> erased =
        run_blocking(fenced(*store.state_, change));
    store.state_->bump_version();
    // The sync after the record runs once the fence is gone.
    if (erased) erased = writer->sync_recorded();
    return erased;
}

coro::CoroTask<dstd::Expected<PackReport, dstd::Error>> Store::pack(
    PackOptions options) {
    return State::pack_task(state_, options);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::flush() {
    return State::flush_task(state_);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> Store::close() {
    // A forked state may hold a mutex of a thread that is gone.
    return State::close_task(
        state_, state_->forked() ? State::CloseScope{} : state_->close_scope());
}

dstd::Expected<void, dstd::Error> Store::refresh() {
    if (state_->forked()) {
        return dstd::Unexpected<dstd::Error>(forked_handle_error());
    }
    memory::detail::Scope in_pool(*state_->pool);
    std::lock_guard<std::mutex> lock(state_->mutex);
    state_->foreign_checked = {};
    state_->refresh_if_changed_locked();
    return {};
}

dstd::Expected<Snapshot, dstd::Error> Store::snapshot() {
    if (state_->forked()) {
        return dstd::Unexpected<dstd::Error>(forked_handle_error());
    }
    auto held = state_->snapshot();
    if (!held) return dstd::Unexpected<dstd::Error>(held.error());
    Snapshot view;
    view.impl_ = std::move(*held);
    return view;
}

dstd::Expected<void, dstd::Error> Store::close_all() {
    dstd::Vector<dstd::SharedPtr<State>> live;
    {
        std::lock_guard<std::mutex> lock(registry_mutex());
        for (const auto& entry : State::registry()) {
            auto state = entry.second.lock();
            if (state && !state->forked()) live.push_back(std::move(state));
        }
    }
    dstd::Expected<void, dstd::Error> first;
    for (const auto& state : live) {
        memory::detail::Scope in_pool(*state->pool);
        state->drop_published();
        auto closed = state->close_blocking(false);
        if (!closed && first) first = std::move(closed);
    }
    return first;
}

void internal::StoreAccess::close_all_at_exit() {
    Store::State::close_all_at_exit();
}

std::size_t internal::StoreAccess::live_stores() {
    std::lock_guard<std::mutex> lock(registry_mutex());
    return Store::State::registry().size();
}

void internal::StoreAccess::renew_registry_in_child() {
    std::construct_at(&Store::State::registry());
}

void Store::State::close_all_at_exit() {
    dstd::Vector<dstd::SharedPtr<State>> live;
    {
        std::lock_guard<std::mutex> lock(registry_mutex());
        for (const auto& entry : registry()) {
            auto state = entry.second.lock();
            if (state && !state->forked()) live.push_back(std::move(state));
        }
    }
    for (const auto& state : live) {
        memory::detail::Scope in_pool(*state->pool);
        state->drop_published();
        auto closed = state->close_blocking(true);
        if (!closed) {
            DFTRACER_UTILS_LOG_ERROR("store: close at exit: {}",
                                     closed.error().format());
        }
    }
}

namespace {

dstd::Expected<dstd::TempDir, dstd::Error> container_next_to(
    dstd::PathView dst, dstd::StringView tag);

/// A claimed removal container in `parent` for the tree `tree_name`, which
/// sweep_removed() of that tree owns once its claim goes.
dstd::Expected<RemovalBox, dstd::Error> make_removal_box(
    const dstd::Dir& parent, dstd::StringView tree_name);

}  // namespace

dstd::Expected<std::size_t, dstd::Error> Store::adopt(dstd::PathView from_dir,
                                                      dstd::PathView to_dir) {
    return internal::StoreAccess::adopt(from_dir, to_dir, false, {});
}

dstd::Expected<std::size_t, dstd::Error> internal::adopt_retire(
    dstd::PathView from_dir, dstd::PathView to_dir,
    dstd::Span<const ScopeCopy> settled) {
    return StoreAccess::adopt(from_dir, to_dir, true, settled);
}

void internal::StoreAccess::mark_retired(
    dstd::Pair<std::uint64_t, std::uint64_t> identity,
    dstd::Vector<dstd::SharedPtr<void>>& keep) {
    dstd::Vector<dstd::SharedPtr<Store::State>> live;
    {
        std::lock_guard<std::mutex> lock(registry_mutex());
        for (const auto& entry : Store::State::registry()) {
            auto state = entry.second.lock();
            if (!state) continue;
            fence_probe(internal::FencePoint::RegistryScan);
            if (state->dir_identity.dev == identity.first &&
                state->dir_identity.ino == identity.second) {
                state->retired.store(true, std::memory_order_release);
                live.push_back(state);
            }
            // Every reference taken here goes in `keep`: the last owner of
            // a state may let it go meanwhile, and its close needs the
            // registry and the locks the caller holds.
            keep.push_back(std::move(state));
        }
    }
    // A cached view of a retired root names files that are gone.
    for (const auto& state : live) state->forget_fenced();
}

dstd::Expected<std::size_t, dstd::Error> internal::StoreAccess::adopt(
    dstd::PathView from_dir, dstd::PathView to_dir, bool retire_source,
    dstd::Span<const ScopeCopy> settled) {
    auto from_resolved = resolve_root(from_dir);
    if (!from_resolved) {
        return dstd::Unexpected<dstd::Error>(from_resolved.error());
    }
    auto to_resolved = resolve_root(to_dir);
    if (!to_resolved) return dstd::Unexpected<dstd::Error>(to_resolved.error());
    const dstd::Path from_key = std::move(*from_resolved);
    const dstd::Path key = std::move(*to_resolved);
    // A destination inside the source would move with a retired source.
    if (key.str().size() > from_key.str().size() &&
        key.str().starts_with(from_key.str()) &&
        key.str()[from_key.str().size()] == '/') {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot adopt {} into {} inside "
                                     "it">(dstd::Condition::InvalidArgument,
                                           from_key.str(), key.str()));
    }
    dstd::Expected<std::size_t, dstd::Error> moved = std::size_t{0};
    // Declared before the locks, so a retired state closes after them.
    dstd::Vector<dstd::SharedPtr<void>> keep;
    {
        coro::BlockingRegion blocking;
        // Both lifecycle locks, in the order of their paths: no replace,
        // install, removal or other adopt of either root runs until the move
        // is done, and a source between the two renames of a replacement is
        // waited for.
        const dstd::PathView roots[] = {from_key.view(), key.view()};
        auto locks = RootLocks::take(roots, false);
        if (!locks) return dstd::Unexpected<dstd::Error>(locks.error());
        // The removal box of a retired source, claimed until every lock
        // below goes.
        dstd::Optional<RemovalBox> box;
        // Every lock of the adopt, each with its handle, until it ends.
        HeldLocks held;
        held.add(std::move(*locks));
        // The source before the destination: a folder that is not there
        // moves nothing and makes no destination. Each step from here names
        // the two directories by descriptor.
        // A retired source that is gone was adopted by an earlier call.
        const auto from_there = dstd::fs::lstat(from_key.view());
        if (!from_there && retire_source &&
            detail::path_is_gone(from_there.error())) {
            return std::size_t{0};
        }
        if (from_there && from_there->kind != dstd::fs::FileKind::Directory) {
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<"store: cannot adopt {}: it is not "
                                         "a directory">(dstd::Condition::Io,
                                                        from_key.str()));
        }
        auto from = pin_root(from_key.view());
        if (!from) {
            if (from.error().is_code(PublishErrc::SourceChanged)) {
                return dstd::Unexpected<dstd::Error>(from.error());
            }
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<"store: cannot adopt {}: {}">(
                    dstd::Condition::Io, from_key.str(),
                    from.error().message()));
        }
        auto made = create_root_locked(key.view());
        if (!made.has_value())
            return dstd::Unexpected<dstd::Error>(made.error());
        auto into = pin_root(key.view());
        if (!into) {
            if (into.error().is_code(PublishErrc::SourceChanged)) {
                return dstd::Unexpected<dstd::Error>(into.error());
            }
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<"store: cannot adopt into {}: {}">(
                    dstd::Condition::Io, key.str(), into.error().message()));
        }
        // One folder under two names is one store.
        if (same_file(from->id, into->id)) return std::size_t{0};
        // A move is a rename, which one file system holds.
        bool other_device = from->id.dev != into->id.dev;
#if DFTRACER_UTILS_TEST_PROBES
        other_device = other_device || engine::g_data_move_support.load() == 3;
#endif
        if (other_device) {
            return dstd::Unexpected<dstd::Error>(dstd::Error(
                PublishErrc::CrossDevice,
                dstd::fmt<"store: {} and {} are on two file systems; adopt "
                          "moves files by rename, nothing moved">(
                    from_key.str(), key.str())));
        }
        if (retire_source) {
            // A store inside the source would move with it, and its locks
            // are not held here.
            bool nested = false;
            auto walked = dstd::fs::walk_strict(
                from->dir, from_key.view(),
                [&](dstd::PathView path, dstd::fs::FileKind kind) {
                    if (kind == dstd::fs::FileKind::File &&
                        names_root_file(path.filename()) &&
                        path.parent().str() != from_key.str()) {
                        nested = true;
                        return dstd::fs::WalkAction::Stop;
                    }
                    return dstd::fs::WalkAction::Continue;
                });
            if (!walked) return dstd::Unexpected<dstd::Error>(walked.error());
            if (nested) {
                return dstd::Unexpected<dstd::Error>(dstd::Error(
                    PublishErrc::TreeBusy,
                    dstd::fmt<"store: {} holds another store root, which an "
                              "adopt does not lock; nothing moved">(
                        from_key.str())));
            }
        }
        // A retired source is fenced in this process too, before any flock,
        // as every fence orders the two.
        if (retire_source) {
            held.add(dstd::make_unique<LocalHold>(from->identity()));
        }
        // The fences in the order of the lifecycle locks.
        const bool from_first =
            root_lock_path(from_key.view()) < root_lock_path(key.view());
        const PinnedRoot& one = from_first ? *from : *into;
        const PinnedRoot& other = from_first ? *into : *from;
        auto first_lock =
            take_publish_lock(one.path.view(), false, &one.dir, &held.ids());
        if (!first_lock) {
            return dstd::Unexpected<dstd::Error>(first_lock.error());
        }
        const dstd::File& first =
            held.add(std::move(*first_lock), one.identity());
        auto second_lock = take_publish_lock(other.path.view(), false,
                                             &other.dir, &held.ids());
        if (!second_lock) {
            return dstd::Unexpected<dstd::Error>(second_lock.error());
        }
        const dstd::File& second =
            held.add(std::move(*second_lock), other.identity());
        fence_probe(internal::FencePoint::AdoptHeld);
        const std::uint64_t locked_ns = dstd::steady_now_ns();
        // The checks below read by path, so both roots must stay at their
        // paths until they end.
        const auto moved_away = [&]() -> dstd::Optional<dstd::Error> {
            if (!from->at_path()) return moved_error(from_key.view());
            if (!into->at_path()) return moved_error(key.view());
            return dstd::nullopt;
        };
        if (auto away = moved_away()) {
            return dstd::Unexpected<dstd::Error>(*away);
        }
        auto names = engine::list_data_files(from->dir, from_key.view());
        if (!names) return dstd::Unexpected<dstd::Error>(names.error());
        // Only closed files move: a file with no close footer may still
        // get records from a writer, of this process or of another.
        for (const dstd::String& name : *names) {
            auto file = engine::DataFileReader::open(
                from_key / name, engine::FooterItems::Directory, &from->dir);
            if (!file && !file.error().is(dstd::Condition::Parse)) {
                return dstd::Unexpected<dstd::Error>(dstd::Error(
                    PublishErrc::ViewIncomplete,
                    dstd::fmt<"store: adopt of {} into {}: cannot read {}: "
                              "{}; nothing moved, retry">(
                        from_key.str(), key.str(), name,
                        file.error().message())));
            }
            if (!file || !file->index().closed) {
                return dstd::Unexpected<dstd::Error>(dstd::Error(
                    PublishErrc::SourceOpen,
                    dstd::fmt<"store: the data file {} of {} is not closed, "
                              "and adopt moves only closed files; nothing "
                              "moved">(name, from_key.str())));
            }
        }
        if (retire_source) {
            // An adopt that ended early left links to some of the files here,
            // and the source still has them all.
            auto dropped =
                engine::drop_shared_links(from->dir, into->dir, *names);
            if (!dropped.has_value()) {
                return dstd::Unexpected<dstd::Error>(
                    dstd::Error::from_format<"store: cannot unlink a data file "
                                             "of {} from {}: {}">(
                        dstd::Condition::Io, from_key.str(), key.str(),
                        dropped.error().message()));
            }
            if (*dropped != 0) {
                auto counted = count_change(from_first ? second : first);
                if (!counted)
                    return dstd::Unexpected<dstd::Error>(counted.error());
            }
        }
        // A name in both roots is refused before the views read either.
        if (auto shared = engine::refuse_shared_names(
                from_key.view(), into->dir, key.view(), *names);
            !shared) {
            return dstd::Unexpected<dstd::Error>(shared.error());
        }
        auto from_view = dstd::Dir::open_fd(from->dir.fd());
        if (!from_view) return dstd::Unexpected<dstd::Error>(from_view.error());
        auto into_view = dstd::Dir::open_fd(into->dir.fd());
        if (!into_view) return dstd::Unexpected<dstd::Error>(into_view.error());
        auto overlap = engine::conflicting_scope(
            from_key.view(), key.view(), settled, retire_source,
            dstd::make_shared<const dstd::Dir>(std::move(*from_view)),
            dstd::make_shared<const dstd::Dir>(std::move(*into_view)));
        if (!overlap) {
            if (overlap.error().is(dstd::Condition::Timeout)) {
                return dstd::Unexpected<dstd::Error>(dstd::Error(
                    PublishErrc::ViewIncomplete,
                    dstd::fmt<"store: adopt of {} into {}: {}; nothing moved, "
                              "retry">(from_key.str(), key.str(),
                                       overlap.error().message())));
            }
            return dstd::Unexpected<dstd::Error>(overlap.error());
        }
        if (overlap->has_value()) {
            return dstd::Unexpected<dstd::Error>(dstd::Error(
                PublishErrc::ScopeClash,
                dstd::fmt<"store: {} and {} both hold a scope of namespace {} "
                          "that reads differently in each, so their files "
                          "cannot share one directory">(from_key.str(),
                                                        key.str(), **overlap)));
        }
        if (auto away = moved_away()) {
            return dstd::Unexpected<dstd::Error>(*away);
        }
        for (const dstd::File* lock : {&first, &second}) {
            auto counted = count_change(*lock);
            if (!counted) return dstd::Unexpected<dstd::Error>(counted.error());
        }
        // The container of a retire comes before the move, so a failure to
        // make it moves nothing. It sits in the parent of the source.
        const auto drop_box = [&] {
            if (!box) return;
            delete_or_log(from->parent, box->name,
                          from_key.view().parent() / box->name, held, keep);
        };
        if (retire_source) {
            auto claimed = make_removal_box(from->parent, from->name());
            if (!claimed) {
                return dstd::Unexpected<dstd::Error>(
                    dstd::Error::from_format<
                        "store: cannot stage next to {}: {}">(
                        dstd::Condition::Io, from_key.str(),
                        claimed.error().message()));
            }
            box.emplace(std::move(*claimed));
        }
        dstd::Vector<dstd::String> moved_names;
        moved = engine::move_data_files(from->dir, from_key.view(), into->dir,
                                        key.view(), *names, &moved_names,
                                        retire_source);
        fence_probe(internal::FencePoint::AdoptMoved);
        // All or nothing: on a failure the files that moved go back, still
        // under both fences, so neither root shows half of the source.
        const auto undo = [&](const dstd::Error& cause) {
            drop_box();
            auto back = engine::return_data_files(
                from->dir, from_key.view(), into->dir, key.view(), moved_names);
            if (back) return cause;
            return dstd::Error::from_format<
                "store: adopt of {} into {} failed ({}), and {}">(
                dstd::Condition::Io, from_key.str(), key.str(), cause.message(),
                back.error().message());
        };
        if (!moved) return dstd::Unexpected<dstd::Error>(undo(moved.error()));
        if (retire_source) {
            // Under the same locks, so no writer of the source records
            // between the move and the removal.
            auto aside = retire_fault(from_key.view(), from->identity());
            if (aside) {
                aside =
                    from->parent.rename(from->name(), box->dir, REMOVAL_TREE);
            }
            if (!aside) {
                return dstd::Unexpected<dstd::Error>(undo(
                    dstd::Error::from_format<"store: cannot retire {}: {}">(
                        dstd::Condition::Io, from_key.str(),
                        aside.error().message())));
            }
            // Marked once the root is out of its path: a failed rename
            // leaves the root and its handles live.
            mark_retired(from->identity(), keep);
            // The delete meets the source and every store inside it, also
            // one opened after the walk above, and takes their locks. Both
            // fences stay held until it ends.
            drop_box();
        }
        log_fence_hold(key.view(), "adopt", dstd::steady_now_ns() - locked_ns);
    }
    dstd::SharedPtr<Store::State> live;
    {
        std::lock_guard<std::mutex> lock(registry_mutex());
        auto found = Store::State::registry().find(key.str());
        if (found != Store::State::registry().end()) {
            live = found->second.lock();
        }
        if (live && live->forked()) live = nullptr;
    }
    if (live) {
        live->forget_fenced();
        std::lock_guard<std::mutex> lock(live->mutex);
        live->foreign_checked = {};
        live->next_look.store(0, std::memory_order_release);
    }
    return moved;
}

dstd::Expected<dstd::Optional<Value>, dstd::Error> internal::get_current_copy(
    const Snapshot& view, const Namespace& ns, const ScopeKey& scope,
    dstd::ByteView key) {
    return StoreAccess::impl(view).get_current(ns.spec, scope, key);
}

dstd::Expected<internal::ScopeMark, dstd::Error> internal::mark(
    const Snapshot& view, const Namespace& ns, const ScopeKey& scope) {
    auto words = StoreAccess::impl(view).scope_mark(ns.spec, scope);
    if (!words) return dstd::Unexpected<dstd::Error>(words.error());
    return ScopeMark{std::move(*words)};
}

coro::CoroTask<dstd::Vector<dstd::Expected<void, dstd::Error>>>
internal::publish_groups(Store& store, dstd::Span<const PublishGroup> groups) {
    return StoreAccess::publish_groups(store, groups);
}

coro::CoroTask<dstd::Vector<dstd::Expected<void, dstd::Error>>>
internal::StoreAccess::publish_groups(Store& store,
                                      dstd::Span<const PublishGroup> groups) {
    dstd::Vector<Store::State::GroupWork> work(groups.size());
    for (std::size_t i = 0; i < groups.size(); ++i) {
        work[i].targets.assign(groups[i].targets.begin(),
                               groups[i].targets.end());
        work[i].expects.assign(groups[i].expects.begin(),
                               groups[i].expects.end());
        work[i].resolve = groups[i].resolve;
        work[i].context = groups[i].context;
        work[i].known_ns = groups[i].known_ns;
        work[i].known_scope = groups[i].known_scope;
    }
    return Store::State::publish_groups_task(store.state_, std::move(work));
}

dstd::Error internal::conflict_error() {
    return dstd::Error(PublishErrc::Conflict,
                       "store: a scope changed after it was read, so its "
                       "group was not published");
}

bool internal::is_conflict(const dstd::Error& error) {
    return error.is_code(PublishErrc::Conflict);
}

bool internal::is_scope_clash(const dstd::Error& error) {
    return error.is_code(PublishErrc::ScopeClash);
}

dstd::Expected<dstd::Vector<internal::ScopeCopy>, dstd::Error>
internal::clashing_scopes(const Snapshot& from, const Snapshot& into,
                          dstd::Span<const ScopeCopy> settled) {
    return engine::clashing_scopes(
        StoreAccess::impl(from), StoreAccess::impl(into),
        std::numeric_limits<std::size_t>::max(), settled, true);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>> internal::copy_scopes(
    Store& store, const Snapshot& from, const Snapshot& seen,
    dstd::Span<const ScopeCopy> scopes, PublishGroup::Resolve resolve,
    void* context) {
    return StoreAccess::copy_scopes(store, from, seen, scopes, resolve,
                                    context);
}

coro::CoroTask<dstd::Expected<void, dstd::Error>>
internal::StoreAccess::copy_scopes(Store& store, const Snapshot& from,
                                   const Snapshot& seen,
                                   dstd::Span<const ScopeCopy> scopes,
                                   PublishGroup::Resolve resolve,
                                   void* context) {
    Store::State::GroupWork group;
    group.resolve = resolve;
    group.context = context;
    return Store::State::copy_scopes_task(store.state_, from, seen, scopes,
                                          std::move(group));
}

namespace {

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<bool> g_no_exchange{false};
std::atomic<bool> g_fail_second_rename{false};
#endif

/// A private container next to `dst` for a staged or retired root: a
/// directory this call made with a name no other call or host picks. Only
/// the container is removed, never a path another builder owns.
dstd::Expected<dstd::TempDir, dstd::Error> container_next_to(
    dstd::PathView dst, dstd::StringView tag) {
    const dstd::PathView parent = dst.parent();
    const dstd::Path in = parent.empty() ? dstd::Path(".") : dstd::Path(parent);
    dstd::fs::create_directories(in.view()).discard();
    auto made = dstd::TempDir::create(dstd::fmt<".{}.{}.">(dst.filename(), tag),
                                      in.view());
    if (!made) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot stage next to {}: {}">(
                dstd::Condition::Io, dst.str(), made.error().message()));
    }
    return made;
}

/// Moves the tree `src` to `to`, which does not exist and is on the file
/// system of the destination: a rename, or else a copy, then a removal of
/// `src`. `to` sits in a private container, so nothing there is visible as
/// a store until a rename names it.
dstd::Expected<void, dstd::Error> move_tree(dstd::PathView src,
                                            dstd::PathView to) {
    if (dstd::fs::rename(src, to)) return {};
    const auto copied =
        dstd::fs::copy_tree(src, to, dstd::fs::CopyMode::FailIfExists);
    if (!copied) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot move {} to {}: {}">(
                dstd::Condition::Io, src.str(), to.str(),
                copied.error().message()));
    }
    dstd::fs::remove_all(src).discard();
    return {};
}

/// The error of an install or a replace that did not put the tree `staged`
/// in place: the tree goes back to `src`, or the container stays and the
/// error names it.
dstd::Error give_back(dstd::PathView staged, dstd::PathView src,
                      dstd::TempDir& container, const dstd::Error& error) {
    if (dstd::fs::rename(staged, src)) return error;
    const dstd::Path kept = container.release();
    return dstd::Error::from_format<"{}; the new root stays in {}">(
        error.condition(), error.message(), kept.str());
}

/// A tree moved into a private container next to its destination.
struct StagedTree {
    /// refuse() moves the tree back here.
    dstd::PathView src;
    /// The one path for the locks, the stats and the renames: a final symlink
    /// is followed, so the renames move the directory the lock names.
    dstd::Path dst;
    dstd::TempDir container;
    dstd::Path tree;

    /// The error of a change that did not put the tree in place.
    dstd::Unexpected<dstd::Error> refuse(const dstd::Error& error) {
        return dstd::Unexpected<dstd::Error>(
            give_back(tree.view(), src, container, error));
    }
};

dstd::Expected<StagedTree, dstd::Error> stage_tree(dstd::PathView src,
                                                   dstd::PathView dst_dir,
                                                   dstd::StringView tag) {
    auto dst = resolve_root(dst_dir);
    if (!dst) return dstd::Unexpected<dstd::Error>(dst.error());
    auto container = container_next_to(dst->view(), tag);
    if (!container) return dstd::Unexpected<dstd::Error>(container.error());
    dstd::Path tree = container->path() / "root";
    auto moved = move_tree(src, tree.view());
    if (!moved) return dstd::Unexpected<dstd::Error>(moved.error());
    return StagedTree{src, std::move(*dst), std::move(*container),
                      std::move(tree)};
}

/// Renames the directory `from` to `to` unless `to` exists, under the
/// lifecycle lock of `to`. False when it exists.
dstd::Expected<bool, dstd::Error> rename_exclusive(dstd::PathView from,
                                                   dstd::PathView to) {
#if DFTRACER_UTILS_TEST_PROBES
    if (g_no_exchange.load()) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::Unsupported, "rename: simulated"));
    }
#endif
    return dstd::fs::rename_no_replace(from, to);
}

dstd::Expected<bool, dstd::Error> rename_into_place(dstd::PathView from,
                                                    dstd::PathView to) {
    auto renamed = rename_exclusive(from, to);
    if (renamed.has_value() ||
        !renamed.error().is(dstd::Condition::Unsupported)) {
        return renamed;
    }
    // No exclusive rename: every creator of `to` takes its lifecycle lock,
    // which the caller holds, so the check and the rename do not race.
    const auto there = dstd::fs::exists(to);
    if (!there.has_value()) return dstd::Unexpected<dstd::Error>(there.error());
    if (*there) return false;
    if (auto moved = dstd::fs::rename(from, to); !moved) {
        return dstd::Unexpected<dstd::Error>(moved.error());
    }
    return true;
}

/// The rename that puts the new root in place after the old one moved aside.
dstd::Expected<void, dstd::Error> rename_second(dstd::PathView from,
                                                dstd::PathView to) {
#if DFTRACER_UTILS_TEST_PROBES
    if (g_fail_second_rename.exchange(false)) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::Io, "rename: simulated"));
    }
#endif
    return dstd::fs::rename(from, to);
}

/// Swaps the roots `staged` and `dst` in one step, or reports Unsupported.
dstd::Expected<void, dstd::Error> exchange_roots(dstd::PathView staged,
                                                 dstd::PathView dst) {
#if DFTRACER_UTILS_TEST_PROBES
    if (g_no_exchange.load()) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error(dstd::Condition::Unsupported, "exchange: simulated"));
    }
#endif
    return dstd::fs::rename_exchange(staged, dst);
}

}  // namespace

dstd::Expected<bool, dstd::Error> internal::install_dir(
    dstd::PathView src, dstd::PathView dst_dir) {
    coro::BlockingRegion blocking;
    auto staged = stage_tree(src, dst_dir, "install");
    if (!staged) return dstd::Unexpected<dstd::Error>(staged.error());
    const dstd::PathView dst = staged->dst.view();
    fence_probe(FencePoint::InstallStaged);
    const dstd::PathView roots[] = {dst};
    auto locks = RootLocks::take(roots, true);
    if (!locks) return staged->refuse(locks.error());
    auto installed = rename_into_place(staged->tree.view(), dst);
    if (!installed.has_value()) {
        return staged->refuse(
            dstd::Error::from_format<"store: cannot install {} as {}: {}">(
                dstd::Condition::Io, src.str(), dst.str(),
                installed.error().message()));
    }
    // A loser's tree goes with its container.
    return *installed;
}

dstd::Expected<void, dstd::Error> internal::replace_dir(
    dstd::PathView src, dstd::PathView dst_dir) {
    coro::BlockingRegion blocking;
    // Declared before the locks, so a retired state closes after them.
    dstd::Vector<dstd::SharedPtr<void>> keep;
    auto prepared = stage_tree(src, dst_dir, "replace");
    if (!prepared) return dstd::Unexpected<dstd::Error>(prepared.error());
    const dstd::PathView dst = prepared->dst.view();
    const dstd::Path& staged = prepared->tree;
    dstd::TempDir& container = prepared->container;
    // Until the swap, a refusal gives the tree back to `src`.
    const auto refuse = [&](const dstd::Error& error) {
        return prepared->refuse(error);
    };
    const dstd::PathView roots[] = {dst};
    auto locks = RootLocks::take(roots, false);
    if (!locks) return refuse(locks.error());
    // The removal box of the old root, claimed until every lock below goes.
    dstd::Optional<RemovalBox> box;
    // Every lock of the replace, each with its handle, until it ends.
    HeldLocks held;
    held.add(std::move(*locks));
    const auto present = dstd::fs::stat(dst);
    if (!present.has_value() && !detail::path_is_gone(present.error())) {
        return refuse(present.error());
    }
    if (!present.has_value()) {
        auto installed = rename_into_place(staged.view(), dst);
        if (!installed.has_value()) return refuse(installed.error());
        if (*installed) return {};
        return refuse(dstd::Error::from_format<
                      "store: {} appeared while {} was installed there">(
            dstd::Condition::Io, dst.str(), src.str()));
    }
    const RootIdentity old_identity(present->dev, present->ino);
    // The process side of the old root's fence, before any flock, as every
    // fence orders the two.
    held.add(dstd::make_unique<LocalHold>(old_identity));
    // The lock of the new root is held before the swap: a publish that finds
    // it waits until the swap is done.
    const auto fresh_id = dstd::fs::stat(staged.view());
    if (!fresh_id) return refuse(fresh_id.error());
    auto fresh_lock =
        take_publish_lock(staged.view(), false, nullptr, &held.ids());
    if (!fresh_lock) return refuse(fresh_lock.error());
    const dstd::File& fresh = held.add(
        std::move(*fresh_lock), RootIdentity(fresh_id->dev, fresh_id->ino));
    auto old_lock = take_publish_lock(dst, false, nullptr, &held.ids());
    if (!old_lock) return refuse(old_lock.error());
    const dstd::File& old = held.add(std::move(*old_lock), old_identity);
    const std::uint64_t locked_ns = dstd::steady_now_ns();
    // Each handle with a cached view of either root reads it again.
    count_change(old).discard();
    count_change(fresh).discard();
    auto swapped = exchange_roots(staged.view(), dst);
    if (!swapped && !swapped.error().is(dstd::Condition::Unsupported)) {
        return refuse(swapped.error());
    }
    // Where the old root is after the swap.
    dstd::Path retired = staged;
    if (!swapped) {
        // Two renames. The path is free between them, and every creator of
        // it waits on the lifecycle lock this call holds.
        retired = container.path() / "old";
        if (auto aside = dstd::fs::rename(dst, retired.view()); !aside) {
            return refuse(
                dstd::Error::from_format<"store: cannot move {} aside: {}">(
                    dstd::Condition::Io, dst.str(), aside.error().message()));
        }
        fence_probe(FencePoint::ReplaceMoved);
        if (auto placed = rename_second(staged.view(), dst); !placed) {
            auto back = dstd::fs::rename(retired.view(), dst);
            if (!back) {
                // Neither root is in place: keep both where they are.
                const dstd::Path kept = container.release();
                return dstd::Unexpected<dstd::Error>(
                    dstd::Error::from_format<
                        "store: cannot move {} to {} ({}) nor the old root "
                        "back ({}); both roots are in {}">(
                        dstd::Condition::Io, staged.str(), dst.str(),
                        placed.error().message(), back.error().message(),
                        kept.str()));
            }
            // The old root is back and keeps its handles; the new tree goes
            // back to the caller.
            return refuse(
                dstd::Error::from_format<"store: cannot move {} to {}: {}">(
                    dstd::Condition::Io, staged.str(), dst.str(),
                    placed.error().message()));
        }
    }
    // The old root is out of every path: its handles are retired, and it is
    // removed before the lifecycle lock goes, so a handle that rechecks under
    // that lock finds it gone.
    StoreAccess::mark_retired(old_identity, keep);
    // It moves into a removal box, which a delete that stops leaves to a
    // sweep; else it goes with the container.
    auto up = dstd::Dir::open(dst.parent());
    if (up) {
        auto made = make_removal_box(*up, dst.filename());
        if (made) box.emplace(std::move(*made));
    }
    if (box) {
        const dstd::Path in_box = dst.parent() / box->name / REMOVAL_TREE;
        if (!dstd::fs::rename(retired.view(), in_box.view())) {
            box->dir.unlink(REMOVAL_CLAIM).discard();
            up->remove_dir(box->name).discard();
            box.reset();
        }
    }
    fence_probe(FencePoint::Replaced);
    log_fence_hold(dst, "replace", dstd::steady_now_ns() - locked_ns);
    // The old root goes by the delete, which takes the lock of each store in
    // it; a container it cannot remove stays. Both fences stay held until it
    // ends.
    if (box) {
        delete_or_log(*up, box->name, dst.parent() / box->name, held, keep);
    } else {
        const dstd::Path kept = container.release();
        if (up) delete_or_log(*up, kept.view().filename(), kept, held, keep);
    }
    held.release();
    return {};
}

namespace {

/// Retires the root `root`, whose lifecycle lock the caller holds: under
/// its fence the root moves by descriptor into a removal container next to
/// it, its handles are then marked retired, and the container is removed.
/// False when `root` does not exist. A failed move leaves the root and its
/// handles live. The marked states go to `keep`. `held` holds the locks of
/// the caller and gets the fence, which it keeps until the caller ends.
/// `box` gets the container, which a delete that stops leaves to a sweep.
dstd::Expected<bool, dstd::Error> retire_locked(
    dstd::PathView root, dstd::Vector<dstd::SharedPtr<void>>& keep,
    HeldLocks& held, dstd::Optional<RemovalBox>& box) {
    auto pin = pin_root(root);
    if (!pin) {
        if (detail::path_is_gone(pin.error())) return false;
        return dstd::Unexpected<dstd::Error>(pin.error());
    }
    auto made = make_removal_box(pin->parent, pin->name());
    if (!made) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot stage next to {}: {}">(
                dstd::Condition::Io, root.str(), made.error().message()));
    }
    box.emplace(std::move(*made));
    const dstd::Path box_path = root.parent() / box->name;
    const auto drop_box = [&] {
        delete_or_log(pin->parent, box->name, box_path.view(), held, keep);
    };
    fence_probe(internal::FencePoint::RetireLocked);
    {
        // The fence of the root, process side first: no change of this or
        // another process is cut in half, and without flock the process side
        // alone orders this process.
        held.add(dstd::make_unique<LocalHold>(pin->identity()));
        auto fence = take_publish_lock(root, true, &pin->dir, &held.ids());
        if (!fence) {
            drop_box();
            return dstd::Unexpected<dstd::Error>(fence.error());
        }
        fence_probe(internal::FencePoint::RetireHeld);
        const std::uint64_t locked_ns = dstd::steady_now_ns();
        count_change(held.add(std::move(*fence), pin->identity())).discard();
        auto aside = retire_fault(root, pin->identity());
        if (aside) {
            aside = pin->parent.rename(pin->name(), box->dir, REMOVAL_TREE);
        }
        if (!aside) {
            drop_box();
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<"store: cannot remove {}: {}">(
                    dstd::Condition::Io, root.str(), aside.error().message()));
        }
        // Marked once the root is out of its path, before the fence goes.
        internal::StoreAccess::mark_retired(pin->identity(), keep);
        log_fence_hold(root, "remove", dstd::steady_now_ns() - locked_ns);
    }
    fence_probe(internal::FencePoint::RetireMoved);
    // Removed before the lifecycle lock goes, so a handle that rechecks
    // under it finds its root gone. The fence stays held until it ends.
    drop_box();
    return true;
}

}  // namespace

dstd::Expected<bool, dstd::Error> internal::remove_root(dstd::PathView dir) {
    coro::BlockingRegion blocking;
    // Declared before the locks, so a retired state closes after them.
    dstd::Vector<dstd::SharedPtr<void>> keep;
    auto resolved = resolve_root(dir);
    if (!resolved) return dstd::Unexpected<dstd::Error>(resolved.error());
    const dstd::Path root = std::move(*resolved);
    const dstd::PathView roots[] = {root.view()};
    auto locks = RootLocks::take(roots, true);
    if (!locks) return dstd::Unexpected<dstd::Error>(locks.error());
    // Declared before the locks, so its claim goes after them.
    dstd::Optional<RemovalBox> box;
    HeldLocks held;
    held.add(std::move(*locks));
    auto retired = retire_locked(root.view(), keep, held, box);
    held.release();
    return retired;
}

namespace {

/// The roots of a list with the deepest first: a root inside another has
/// the longer path.
void deepest_first(dstd::Vector<dstd::Path>& roots) {
    dstd::sort(roots.begin(), roots.end(),
               [](const dstd::Path& a, const dstd::Path& b) {
                   return a.str().size() > b.str().size();
               });
}

dstd::Error busy_error(dstd::PathView tree, dstd::StringView why) {
    return dstd::Error(
        PublishErrc::TreeBusy,
        dstd::fmt<"store: {}: {}; nothing removed, retry">(tree.str(), why));
}

/// The store roots in the tree of the open removal container `box`, shown
/// as `box_path`, as paths below the box, the deepest first. The walk is
/// strict, so a walk that did not see every entry is an error. A removal
/// container inside whose claim is held is a live removal that overlaps
/// this one: TreeBusy.
dstd::Expected<dstd::Vector<dstd::Path>, dstd::Error> roots_inside(
    const dstd::Dir& box, dstd::PathView box_path) {
    dstd::Vector<dstd::Path> found;
    const auto top = box.lstat(REMOVAL_TREE);
    if (!top) {
        if (top.error().is(dstd::Condition::NotFound)) return found;
        return dstd::Unexpected<dstd::Error>(top.error());
    }
    // A file in place of the tree holds no root.
    if (top->kind != dstd::fs::FileKind::Directory) return found;
    auto tree = box.open_dir_nofollow(REMOVAL_TREE);
    if (!tree) return dstd::Unexpected<dstd::Error>(tree.error());
    const dstd::Path tree_path = box_path / REMOVAL_TREE;
    const std::size_t cut = box_path.str().size() + 1;
    dstd::Vector<dstd::Path> removals;
    auto walked = dstd::fs::walk_strict(
        *tree, tree_path.view(),
        [&](dstd::PathView path, dstd::fs::FileKind kind) {
            if (kind == dstd::fs::FileKind::Directory &&
                internal::removed_tree_name(path.filename())) {
                removals.emplace_back(path.str().substr(cut));
            }
            if (kind != dstd::fs::FileKind::File ||
                !names_root_file(path.filename())) {
                return dstd::fs::WalkAction::Continue;
            }
            const dstd::StringView root = path.parent().str().substr(cut);
            for (const dstd::Path& seen : found) {
                if (seen.str() == root) return dstd::fs::WalkAction::Continue;
            }
            found.emplace_back(root);
            return dstd::fs::WalkAction::Continue;
        });
    if (!walked) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot list {}: {}">(
                dstd::Condition::Io, tree_path.str(),
                walked.error().message()));
    }
    for (const dstd::Path& removal : removals) {
        auto inner = open_below(box, removal.str());
        if (!inner) continue;
        auto claim_fd = inner->open_file(REMOVAL_CLAIM, O_RDWR);
        if (!claim_fd) continue;
        const dstd::File claim = file_of(std::move(*claim_fd));
        const auto free = claim.try_lock();
        if (free.has_value() && !*free) {
            return dstd::Unexpected<dstd::Error>(
                busy_error(box_path, dstd::fmt<"it holds the live removal {}">(
                                         (box_path / removal.str()).str())));
        }
    }
    deepest_first(found);
    return found;
}

/// Takes the lifecycle locks of `fixed` and of each root in the tree of the
/// box in one take into `held`, and again while a walk under them finds a
/// root more, so no lock is taken while another is held: `held` lets go of
/// all it holds before each take. Each root is reached by descriptor from
/// the box, and a root that left the box is not locked. `found` gets the
/// roots as paths below the box, the deepest first.
dstd::Expected<void, dstd::Error> lock_roots_inside(
    const dstd::Dir& box, dstd::PathView box_path,
    dstd::Span<const RootLocks::Target> fixed, HeldLocks& held,
    dstd::Vector<dstd::Path>& found) {
    auto walked = roots_inside(box, box_path);
    if (!walked) return dstd::Unexpected<dstd::Error>(walked.error());
    found = std::move(*walked);
    for (;;) {
        held.release();
        dstd::Vector<RootLocks::Target> all(fixed.begin(), fixed.end());
        all.reserve(fixed.size() + found.size());
        for (const dstd::Path& root : found) {
            const dstd::PathView up = root.view().parent();
            auto parent = open_below(box, up.str());
            if (!parent) {
                if (detail::path_is_gone(parent.error())) continue;
                return dstd::Unexpected<dstd::Error>(parent.error());
            }
            const dstd::String name = root_lock_name(root.view().filename());
            all.push_back(RootLocks::Target{
                dstd::make_shared<const dstd::Dir>(std::move(*parent)), name,
                box_path / up.str() / name});
        }
        auto taken = RootLocks::take_at(std::move(all), true, nullptr, true);
        if (!taken) return dstd::Unexpected<dstd::Error>(taken.error());
        held.add(std::move(*taken));
        auto again = roots_inside(box, box_path);
        if (!again) return dstd::Unexpected<dstd::Error>(again.error());
        bool grew = false;
        for (dstd::Path& root : *again) {
            if (std::find(found.begin(), found.end(), root) == found.end()) {
                found.push_back(std::move(root));
                grew = true;
            }
        }
        if (!grew) return {};
        deepest_first(found);
    }
}

/// Retires the roots `roots`, paths below the open removal container `box`
/// shown as `box_path`, whose lifecycle locks the caller holds among
/// `held`. Each root is reached by descriptor from the box, so no rename of
/// an ancestor hides one. Every fence is taken first, in the order of the
/// paths, so a failure retires none; then each count moves and the handles
/// of each root are marked retired, which cannot fail. Each fence joins
/// `held`, which keeps it until the operation ends. A root that left the
/// box is not retired here; nothing of this removal deletes it.
dstd::Expected<void, dstd::Error> retire_all(
    const dstd::Dir& box, dstd::PathView box_path,
    dstd::Span<const dstd::Path> roots, HeldLocks& held,
    dstd::Vector<dstd::SharedPtr<void>>& keep) {
    dstd::Vector<const dstd::Path*> order;
    order.reserve(roots.size());
    for (const dstd::Path& root : roots) order.push_back(&root);
    dstd::sort(order.begin(), order.end(),
               [](const dstd::Path* a, const dstd::Path* b) {
                   return a->str() < b->str();
               });
    struct Retiring {
        RootIdentity identity;
        const dstd::File* fence = nullptr;
    };
    dstd::Vector<Retiring> fenced;
    fenced.reserve(order.size());
    for (const dstd::Path* root : order) {
        auto dir = open_below(box, root->str());
        if (!dir) {
            if (detail::path_is_gone(dir.error())) continue;
            return dstd::Unexpected<dstd::Error>(dir.error());
        }
        const auto now = dir->stat(".");
        if (!now) return dstd::Unexpected<dstd::Error>(now.error());
        const dstd::Path shown = box_path / root->str();
        const RootIdentity identity(now->dev, now->ino);
        if (auto fault = retire_fault(shown.view(), identity); !fault) {
            return dstd::Unexpected<dstd::Error>(
                dstd::Error::from_format<"store: cannot retire {}: {}">(
                    dstd::Condition::Io, shown.str(), fault.error().message()));
        }
        // The process side first, as every fence takes them.
        held.add(dstd::make_unique<LocalHold>(identity));
        auto fence = take_publish_lock(shown.view(), true, &*dir, &held.ids());
        if (!fence) return dstd::Unexpected<dstd::Error>(fence.error());
        fenced.push_back(
            Retiring{identity, &held.add(std::move(*fence), identity)});
    }
    fence_probe(internal::FencePoint::RetireHeld);
    for (Retiring& one : fenced) {
        count_change(*one.fence).discard();
        internal::StoreAccess::mark_retired(one.identity, keep);
    }
    return {};
}

/// True when the open directory `dir`, the entry `name` of `parent`, and
/// its open claim file `claim` are still the entries that those names
/// name: a sweep may have taken a stage before its claim was held.
bool claimed_here(const dstd::Dir& parent, dstd::StringView name,
                  const dstd::Dir& dir, const dstd::File& claim) {
    const auto mine = claim.stat();
    const auto named = dir.lstat(REMOVAL_CLAIM);
    const auto dir_id = dir.stat(".");
    const auto dir_named = parent.lstat(name);
    return mine && named && same_file(*mine, *named) && dir_id && dir_named &&
           same_file(*dir_id, *dir_named);
}

/// Makes a removal container in the open directory `parent` for the tree
/// `tree_name`: made under a stage name, claimed, and only then renamed to
/// its removal name, so a sweep never finds it unclaimed. A stage is
/// removed only under its claim; one whose maker died before the claim is
/// a sweep's.
dstd::Expected<RemovalBox, dstd::Error> make_removal_box(
    const dstd::Dir& parent, dstd::StringView tree_name) {
    constexpr int ATTEMPTS = 8;
    for (int attempt = 0; attempt < ATTEMPTS; ++attempt) {
        auto stage =
            parent.make_unique_dir(dstd::fmt<".{}{}">(tree_name, STAGE_TAG));
        if (!stage) return dstd::Unexpected<dstd::Error>(stage.error());
        fence_probe(internal::FencePoint::RemovalStaged);
        RemovalBox box;
        auto dir = parent.open_dir_nofollow(*stage);
        if (!dir) {
            // A sweep took the stage before the claim.
            if (detail::path_is_gone(dir.error())) continue;
            return dstd::Unexpected<dstd::Error>(dir.error());
        }
        auto claim = dir->open_file(REMOVAL_CLAIM, O_RDWR | O_CREAT);
        if (!claim) {
            if (detail::path_is_gone(claim.error())) continue;
            return dstd::Unexpected<dstd::Error>(claim.error());
        }
        box.claim = file_of(std::move(*claim));
        if (auto locked = box.claim.lock();
            !locked && !locked.error().is(dstd::Condition::Unsupported)) {
            return dstd::Unexpected<dstd::Error>(locked.error());
        }
        if (!claimed_here(parent, *stage, *dir, box.claim)) continue;
        // Under the claim from here: the stage is this call's to remove.
        const auto drop_stage = [&] {
            dir->unlink(REMOVAL_CLAIM).discard();
            parent.remove_dir(*stage).discard();
        };
        const dstd::StringView suffix = dstd::StringView(*stage).substr(
            stage->size() - CONTAINER_SUFFIX_CHARS);
        box.name = dstd::fmt<".{}{}{}">(tree_name, REMOVAL_TAG, suffix);
        auto renamed = parent.rename_no_replace(*stage, parent, box.name);
        if (!renamed.has_value() &&
            renamed.error().is(dstd::Condition::Unsupported)) {
            // The claim makes the stage a directory that is not empty, and a
            // rename does not replace one of those.
            auto plain = parent.rename(*stage, parent, box.name);
            if (plain) {
                renamed = true;
            } else {
                renamed = dstd::Unexpected<dstd::Error>(plain.error());
            }
        }
        if (!renamed.has_value()) {
            drop_stage();
            return dstd::Unexpected<dstd::Error>(renamed.error());
        }
        if (!*renamed) {
            drop_stage();
            continue;
        }
        box.dir = std::move(*dir);
        return box;
    }
    return dstd::Unexpected<dstd::Error>(dstd::Error(
        dstd::Condition::Io,
        dstd::fmt<"store: no free name for a removal container of {}">(
            tree_name)));
}

/// The tree of the container `name`, whose tag is `tag`, else nothing.
dstd::Optional<dstd::StringView> tree_before(dstd::StringView name,
                                             dstd::StringView tag) {
    const std::size_t fixed = 1 + tag.size() + CONTAINER_SUFFIX_CHARS;
    if (name.size() <= fixed || name.front() != '.') return dstd::nullopt;
    const dstd::StringView suffix =
        name.substr(name.size() - CONTAINER_SUFFIX_CHARS);
    for (const char c : suffix) {
        if (!dstd::is_ascii_alnum(c)) return dstd::nullopt;
    }
    const std::size_t tag_at =
        name.size() - CONTAINER_SUFFIX_CHARS - tag.size();
    if (name.substr(tag_at, tag.size()) != tag) return dstd::nullopt;
    return name.substr(1, tag_at - 1);
}

/// sweep_removed() at the end of a removal, which logs a failure: the
/// removal itself held.
void sweep_after(dstd::PathView tree);

}  // namespace

dstd::Optional<dstd::StringView> internal::removed_tree_name(
    dstd::StringView name) {
    return tree_before(name, REMOVAL_TAG);
}

dstd::Optional<dstd::StringView> internal::container_tree_name(
    dstd::StringView name) {
    const auto removed = tree_before(name, REMOVAL_TAG);
    return removed ? removed : tree_before(name, STAGE_TAG);
}

bool internal::is_store_file(dstd::StringView name) {
    return name.ends_with(engine::DATA_FILE_SUFFIX) ||
           name == engine::SUMMARY_FILE_NAME ||
           (name.starts_with("id-") && name.ends_with(".mark")) ||
           name.starts_with(detail::STORE_ID_FILE) || names_root_file(name) ||
           name == REMOVAL_CLAIM;
}

dstd::Expected<bool, dstd::Error> internal::remove_container(
    dstd::PathView container) {
    coro::BlockingRegion blocking;
    // Declared before the locks, so a retired state closes after them.
    dstd::Vector<dstd::SharedPtr<void>> keep;
    const dstd::StringView name = container.filename();
    const dstd::PathView up = container.parent();
    auto parent = dstd::Dir::open(up.empty() ? dstd::PathView(".") : up);
    if (!parent) {
        if (detail::path_is_gone(parent.error())) return false;
        return dstd::Unexpected<dstd::Error>(parent.error());
    }
    auto box = parent->open_dir_nofollow(name);
    if (!box) {
        if (detail::path_is_gone(box.error())) return false;
        return dstd::Unexpected<dstd::Error>(box.error());
    }
    // The claim before anything else: a live removal holds it from the
    // birth of its container. One without a claim file is older, or a
    // stage whose maker died before its claim.
    auto claim_fd = box->open_file(REMOVAL_CLAIM, O_RDWR | O_CREAT);
    if (!claim_fd) {
        if (detail::path_is_gone(claim_fd.error())) return false;
        return dstd::Unexpected<dstd::Error>(claim_fd.error());
    }
    const dstd::File claim = file_of(std::move(*claim_fd));
    auto claimed = claim.try_lock();
    if (!claimed.has_value()) {
        if (claimed.error().is(dstd::Condition::Unsupported)) return false;
        return dstd::Unexpected<dstd::Error>(claimed.error());
    }
    if (!*claimed) return false;
    // Another sweep may have removed the container under this claim.
    if (!claimed_here(*parent, name, *box, claim)) return false;
    // Declared after the claim: every lock goes, in the reverse order of
    // its take, after the delete and before the claim.
    HeldLocks held;
    dstd::Vector<dstd::Path> found;
    auto locked = lock_roots_inside(*box, container, {}, held, found);
    if (!locked) return dstd::Unexpected<dstd::Error>(locked.error());
    auto retired = retire_all(*box, container, found, held, keep);
    if (!retired) return dstd::Unexpected<dstd::Error>(retired.error());
    TreeDelete removal(held, keep);
    auto removed = removal.remove(*parent, name, container);
    if (!removed) return dstd::Unexpected<dstd::Error>(removed.error());
    return true;
}

dstd::Expected<void, dstd::Error> internal::sweep_removed(dstd::PathView tree) {
    const dstd::PathView parent = tree.parent();
    const dstd::Path in = parent.empty() ? dstd::Path(".") : dstd::Path(parent);
    const auto opened = dstd::Dir::open(in.view());
    if (!opened) {
        if (detail::path_is_gone(opened.error())) return {};
        return dstd::Unexpected<dstd::Error>(opened.error());
    }
    auto listing = opened->entries();
    if (!listing) return dstd::Unexpected<dstd::Error>(listing.error());
    dstd::Vector<dstd::String> containers;
    for (const dstd::DirEntry& entry : *listing) {
        const auto named = container_tree_name(entry.name);
        if (named && *named == tree.filename())
            containers.emplace_back(entry.name);
    }
    dstd::Optional<dstd::Error> failed;
    for (const dstd::String& name : containers) {
        auto swept = remove_container((in / name).view());
        if (!swept.has_value() && !failed) failed = swept.error();
    }
    if (failed) return dstd::Unexpected<dstd::Error>(*failed);
    return {};
}

namespace {

void sweep_after(dstd::PathView tree) {
    if (auto swept = internal::sweep_removed(tree); !swept) {
        DFTRACER_UTILS_LOG_WARN("store: sweep next to {}: {}", tree.str(),
                                swept.error().message());
    }
}

}  // namespace

dstd::Expected<void, dstd::Error> internal::remove_tree(
    dstd::PathView tree, dstd::Span<const dstd::PathView> roots) {
    coro::BlockingRegion blocking;
    // Declared before the locks, so a retired state closes after them.
    dstd::Vector<dstd::SharedPtr<void>> keep;
    // The tree by its parent after symlinks and its own name, so a final
    // symlink is removed as itself. The parent is held by descriptor.
    const dstd::Path absolute = directory_key(tree);
    const dstd::StringView name = absolute.view().filename();
    const dstd::PathView up = absolute.view().parent();
    auto real_up = dstd::fs::canonical(up.empty() ? dstd::PathView(".") : up);
    if (!real_up) {
        if (detail::path_is_gone(real_up.error())) return {};
        return dstd::Unexpected<dstd::Error>(real_up.error());
    }
    const dstd::Path parent_path = dstd::normalize(*real_up);
    const dstd::Path tree_path = parent_path / name;
    auto parent = dstd::Dir::open(parent_path.view());
    if (!parent) {
        if (detail::path_is_gone(parent.error())) return {};
        return dstd::Unexpected<dstd::Error>(parent.error());
    }
    const auto parent_id = parent->stat(".");
    if (!parent_id) return dstd::Unexpected<dstd::Error>(parent_id.error());
    const auto parent_moved = [&] {
        const auto now = dstd::fs::stat(parent_path.view());
        return !now || !same_file(*now, *parent_id);
    };
    // One sorted take: the lock of the tree, next to it, and those of the
    // roots given. The tree's own lock is taken when it is a root or its
    // lock file is there already, so a removal of a plain folder leaves no
    // lock file next to it.
    dstd::Vector<dstd::Path> resolved;
    resolved.reserve(roots.size() + 1);
    bool tree_locked = parent->lstat(root_lock_name(name)).has_value();
    for (const dstd::StringView file :
         {detail::STORE_ID_FILE,
          dstd::StringView(
              common::constants::store::STORE_PUBLISH_LOCK_NAME)}) {
        if (tree_locked) break;
        tree_locked = dstd::fs::lstat((tree_path / file).view()).has_value();
    }
    if (tree_locked) resolved.push_back(tree_path);
    for (const dstd::PathView root : roots) {
        auto one = resolve_root(root);
        if (!one) return dstd::Unexpected<dstd::Error>(one.error());
        if (std::find(resolved.begin(), resolved.end(), *one) ==
            resolved.end()) {
            resolved.push_back(std::move(*one));
        }
    }
    dstd::Vector<dstd::PathView> views;
    views.reserve(resolved.size());
    for (const dstd::Path& root : resolved) views.push_back(root.view());
    auto first_locks = RootLocks::take(
        dstd::Span<const dstd::PathView>(views.data(), views.size()), true,
        true);
    if (!first_locks) return dstd::Unexpected<dstd::Error>(first_locks.error());
    // The later takes name these same files by their directories.
    const dstd::Vector<RootLocks::Target> fixed = first_locks->targets();
    // Declared before the locks, so its claim goes after them.
    dstd::Optional<RemovalBox> box;
    // Every lock of the removal, each with its handle, until it ends.
    HeldLocks held;
    held.add(std::move(*first_locks));
    fence_probe(internal::FencePoint::TreeLocked);
    if (parent_moved()) {
        return dstd::Unexpected<dstd::Error>(busy_error(
            tree_path, "an ancestor moved while the removal waited"));
    }
    const auto there = parent->lstat(name);
    if (!there) {
        held.release();
        if (!detail::path_is_gone(there.error())) {
            return dstd::Unexpected<dstd::Error>(there.error());
        }
        sweep_after(tree_path);
        return {};
    }
    auto made = make_removal_box(*parent, name);
    if (!made) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot stage next to {}: {}">(
                dstd::Condition::Io, tree_path.str(), made.error().message()));
    }
    box.emplace(std::move(*made));
    const dstd::Path box_path = parent_path / box->name;
    // Removed under the claim, so no sweep takes it meanwhile.
    const auto drop_box = [&] {
        delete_or_log(*parent, box->name, box_path.view(), held, keep);
    };
    // The tree leaves its path in one rename, with the lock files of the
    // roots inside, so no lock file is unlinked while an open may still
    // take it, and an open from now on makes a tree of its own.
    if (auto moved = parent->rename(name, box->dir, REMOVAL_TREE); !moved) {
        drop_box();
        held.release();
        if (detail::path_is_gone(moved.error())) {
            sweep_after(tree_path);
            return {};
        }
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot remove {}: {}">(
                dstd::Condition::Io, tree_path.str(), moved.error().message()));
    }
    fence_probe(internal::FencePoint::TreeMoved);
    // Before any retire a failure puts the tree back while its path is
    // free; else the container stays for a later sweep.
    const auto put_back = [&](const dstd::Error& cause) {
        const auto typed = [&](dstd::String message) {
            if (cause.is_code(PublishErrc::TreeBusy)) {
                return dstd::Error(PublishErrc::TreeBusy, std::move(message));
            }
            return dstd::Error(dstd::Condition::Io, std::move(message));
        };
        auto back = box->dir.rename_no_replace(REMOVAL_TREE, *parent, name);
        if (back.has_value() && *back) {
            drop_box();
            return typed(dstd::fmt<"store: cannot remove {}: {}">(
                tree_path.str(), cause.message()));
        }
        return typed(
            dstd::fmt<"store: cannot remove {}: {}; {} stays for a later "
                      "sweep">(tree_path.str(), cause.message(),
                               box_path.str()));
    };
    dstd::Vector<dstd::Path> found;
    auto locked = lock_roots_inside(
        box->dir, box_path.view(),
        dstd::Span<const RootLocks::Target>(fixed.data(), fixed.size()), held,
        found);
    if (!locked) return dstd::Unexpected<dstd::Error>(put_back(locked.error()));
    if (parent_moved()) {
        return dstd::Unexpected<dstd::Error>(put_back(busy_error(
            tree_path, "an ancestor moved while the removal waited")));
    }
    fence_probe(internal::FencePoint::RootsLocked);
    auto retired = retire_all(box->dir, box_path.view(), found, held, keep);
    if (!retired) {
        return dstd::Unexpected<dstd::Error>(put_back(retired.error()));
    }
    // Every root is retired: from here the tree never goes back. The delete
    // does not trust the walks: it meets each root still in the tree, also
    // one opened after them, and takes its locks before its files go.
    dstd::Expected<void, dstd::Error> removed;
    {
        TreeDelete removal(held, keep);
        removed = removal.remove(*parent, box->name, box_path.view());
    }
    held.release();
    if (!removed) {
        return dstd::Unexpected<dstd::Error>(
            dstd::Error::from_format<"store: cannot remove {}: {}; {} stays "
                                     "for a later sweep">(
                dstd::Condition::Io, tree_path.str(), removed.error().message(),
                box_path.str()));
    }
    box->claim.close().discard();
    sweep_after(tree_path);
    return {};
}

internal::FenceStats internal::fence_stats() noexcept {
    return FenceStats{g_fence_holds.load(std::memory_order_relaxed),
                      g_fence_ns.load(std::memory_order_relaxed),
                      g_fence_max_ns.load(std::memory_order_relaxed),
                      g_fence_views.load(std::memory_order_relaxed)};
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

using internal::FencePoint;

/// Makes a probe of the engine report as `POINT` to the fence probe, when one
/// is set.
template <FencePoint POINT>
void wire(std::atomic<void (*)()>& engine_probe) noexcept {
    engine_probe.store(g_fence_probe.load() != nullptr
                           ? +[] { fence_probe(POINT); }
                           : nullptr);
}

void wire_committer_probes() noexcept {
    wire<FencePoint::Drained>(engine::g_drain_probe);
    wire<FencePoint::PendingDrained>(engine::g_pending_drain_probe);
    wire<FencePoint::TicketSync>(engine::g_ticket_sync_probe);
    wire<FencePoint::ReleaseWait>(engine::g_release_wait_probe);
    wire<FencePoint::QueuedSync>(engine::g_queued_sync_probe);
}

void wire_writer_probes() noexcept {
    wire<FencePoint::StagedErase>(engine::g_staged_erase_probe);
    wire<FencePoint::Admitted>(engine::g_admitted_probe);
    wire<FencePoint::LandWait>(engine::g_land_wait_probe);
    wire<FencePoint::BigWrite>(engine::g_big_write_probe);
    wire<FencePoint::CloseSyncing>(engine::g_close_sync_probe);
    wire<FencePoint::BigPlaced>(engine::g_big_placed_probe);
}

}  // namespace

void internal::set_fence_probe(void (*probe)(FencePoint point)) noexcept {
    g_fence_probe.store(probe);
    // The engine's own points report to the same probe.
    wire_committer_probes();
    wire_writer_probes();
    wire<FencePoint::AdoptChecked>(engine::g_data_move_probe);
}

void internal::fail_data_move(std::uint32_t nth) noexcept {
    engine::g_fail_data_move.store(nth);
}

void internal::set_data_move_support(int level) noexcept {
    engine::g_data_move_support.store(level);
}

void internal::fail_undo_move(std::uint32_t nth) noexcept {
    engine::g_fail_undo_move.store(nth);
}

void internal::fail_floor_reads(bool fail) noexcept {
    engine::g_fail_floor_reads.store(fail);
}

void internal::hold_record_tasks(bool hold) noexcept {
    g_hold_record_tasks.store(hold);
}

std::uint64_t internal::floor_reads() noexcept {
    return engine::g_floor_reads.load(std::memory_order_relaxed);
}

std::uint64_t internal::lane_seals() noexcept {
    return engine::g_lane_seals.load(std::memory_order_relaxed);
}

void internal::close_all_at_exit() noexcept {
    internal::StoreAccess::close_all_at_exit();
}

std::size_t internal::live_stores() noexcept {
    return internal::StoreAccess::live_stores();
}

void internal::set_lock_errno(int error, std::uint32_t times) noexcept {
    g_lock_errno_left.store(error == 0 ? 0 : times);
    g_lock_errno.store(error);
}

void internal::set_no_exchange(bool simulated) noexcept {
    g_no_exchange.store(simulated);
}

void internal::fail_next_second_rename() noexcept {
    g_fail_second_rename.store(true);
}

void internal::fail_next_retire_rename() noexcept {
    g_fail_retire_rename.store(true);
}

void internal::fail_retire_rename_of(dstd::PathView root) {
    auto resolved = resolve_root(root);
    const auto found = dstd::fs::stat(root);
    std::lock_guard<std::mutex> lock(g_fail_retire_mutex);
    g_fail_retire_root.emplace(resolved ? std::move(*resolved)
                                        : dstd::Path(root));
    g_fail_retire_identity.reset();
    if (found) g_fail_retire_identity.emplace(found->dev, found->ino);
}
#endif

}  // namespace dftracer::utils::store
