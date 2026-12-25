// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/trace/index/event_cost.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <unistd.h>

#include <algorithm>

namespace dftracer::utils::trace::index {

namespace {

std::atomic<std::uint64_t> g_file_peak{0};
std::atomic<std::uint64_t> g_build_cap{0};
std::atomic<std::uint64_t> g_passed{0};
std::atomic<std::uint64_t> g_extended{0};
// What each pool of the build held at its peak, for the report, and the names
// of the pools, copied: a pool is gone when the report runs. A name read while
// it is written is mixed, which only a report line shows.
std::array<std::atomic<std::uint64_t>, FileCharge::MAX_POOLS> g_pools_at_peak{};
std::atomic<std::uint64_t> g_outside_at_peak{0};
constexpr std::size_t POOL_NAME_BYTES = 32;
std::array<std::array<std::atomic<char>, POOL_NAME_BYTES>,
           FileCharge::MAX_POOLS>
    g_pool_names{};

void keep_pool_name(std::size_t slot, const memory::Pool& pool) noexcept {
    const auto name = pool.name();
    for (std::size_t i = 0; i + 1 < POOL_NAME_BYTES; ++i)
        g_pool_names[slot][i].store(i < name.size() ? name[i] : '\0',
                                    std::memory_order_relaxed);
}

// Runs at exit when the memory report is on, before the pool line.
void report_charges() noexcept {
    const auto on =
        common::Env::get<int>(common::constants::memory_settings::REPORT_ENV);
    if (!on || *on == 0) return;
    char line[1024];
    auto made = dstd::fmt_to<
        "dftracer-utils memory: file charge peak={} build_peak={} "
        "build_cap={} passed={} extended={} outside_pools={}\n">(
        line, sizeof(line), g_file_peak.load(),
        event_cost::g_charge_peak.load(), g_build_cap.load(), g_passed.load(),
        g_extended.load(), g_outside_at_peak.load());
    std::size_t n = std::min(made.size, sizeof(line) - 1);
    for (std::size_t i = 0; i < FileCharge::MAX_POOLS; ++i) {
        const std::uint64_t held = g_pools_at_peak[i].load();
        if (held == 0) continue;
        std::array<char, POOL_NAME_BYTES> name{};
        for (std::size_t c = 0; c < POOL_NAME_BYTES; ++c)
            name[c] = g_pool_names[i][c].load(std::memory_order_relaxed);
        auto more = dstd::fmt_to<"  at build peak: {}={}\n">(
            line + n, sizeof(line) - n, dstd::StringView{name.data()}, held);
        n = std::min(n + more.size, sizeof(line) - 1);
    }
    const char* p = line;
    while (n > 0) {
        const ssize_t w = ::write(STDERR_FILENO, p, n);
        if (w <= 0) break;
        p += w;
        n -= static_cast<std::size_t>(w);
    }
}

void register_report() noexcept {
    static std::atomic<bool> registered{false};
    if (!registered.exchange(true, std::memory_order_relaxed))
        memory::detail::add_exit_hook(&report_charges);
}

std::uint64_t sat_add(std::uint64_t a, std::uint64_t b) noexcept {
    return a > std::numeric_limits<std::uint64_t>::max() - b
               ? std::numeric_limits<std::uint64_t>::max()
               : a + b;
}

std::uint64_t non_negative(std::ptrdiff_t bytes) noexcept {
    return bytes > 0 ? static_cast<std::uint64_t>(bytes) : 0;
}

}  // namespace

std::uint64_t doubled_run_bytes(std::uint64_t base, std::size_t runs) noexcept {
    using common::constants::file_admission::MAX_SPILL_DOUBLINGS;
    using common::constants::file_admission::SPILL_RUNS_PER_DOUBLING;
    const std::size_t doublings =
        std::min(runs / SPILL_RUNS_PER_DOUBLING, MAX_SPILL_DOUBLINGS);
    return base > (std::numeric_limits<std::uint64_t>::max() >> doublings)
               ? std::numeric_limits<std::uint64_t>::max()
               : base << doublings;
}

std::uint64_t passed_items() noexcept {
    return g_passed.load(std::memory_order_relaxed);
}

std::uint64_t extended_caps() noexcept {
    return g_extended.load(std::memory_order_relaxed);
}

void FileCharge::Allowance::end() noexcept {
    if (charge_ == nullptr) return;
    charge_->close(bytes_, token_);
    charge_ = nullptr;
    bytes_ = 0;
    token_ = false;
}

FileCharge::FileCharge(std::uint64_t cap, dstd::SharedPtr<FileCharge> parent,
                       Level level) noexcept
    : cap_(cap),
      parent_(std::move(parent)),
      level_(level),
      root_(parent_ ? parent_->root_ : this) {
    register_report();
    if (level_ == Level::Build) event_cost::note_max(g_build_cap, cap);
}

FileCharge::~FileCharge() {
    if (level_ == Level::File) publish(0);
}

void FileCharge::measure(memory::Pool* pool) noexcept {
    if (level_ == Level::File) {
        if (pool == nullptr) publish(0);
        pools_[0].store(pool, std::memory_order_relaxed);
        pool_count_.store(pool != nullptr ? 1 : 0, std::memory_order_release);
        return;
    }
    if (pool == nullptr) return;
    // Files add a pool they share from many threads: a pool counts once, and
    // a slot is taken before the count shows it.
    for (;;) {
        const std::size_t n = pool_count_.load(std::memory_order_acquire);
        for (std::size_t i = 0; i < n; ++i)
            if (pools_[i].load(std::memory_order_relaxed) == pool) return;
        if (n >= MAX_POOLS) return;
        memory::Pool* free = nullptr;
        if (pools_[n].compare_exchange_strong(free, pool,
                                              std::memory_order_relaxed)) {
            keep_pool_name(n, *pool);
            pool_count_.store(n + 1, std::memory_order_release);
            return;
        }
        if (free == pool) return;
    }
}

void FileCharge::set_threads(std::size_t threads) noexcept {
    root_->threads_.store(std::max<std::size_t>(threads, 1),
                          std::memory_order_relaxed);
}

template <class Read>
std::uint64_t FileCharge::sum_pools(Read read) const noexcept {
    std::uint64_t n = 0;
    const std::size_t count = pool_count_.load(std::memory_order_acquire);
    for (std::size_t i = 0; i < count; ++i)
        if (const memory::Pool* p = pools_[i].load(std::memory_order_relaxed))
            n += non_negative(read(*p));
    return n;
}

std::uint64_t FileCharge::pool_fast() const noexcept {
    return sum_pools([](const memory::Pool& pool) {
        return memory::detail::PoolAccess::flushed_bytes(pool);
    });
}

std::uint64_t FileCharge::pool_exact() const noexcept {
    return sum_pools([](const memory::Pool& pool) {
        return memory::detail::PoolAccess::own_bytes(pool);
    });
}

std::uint64_t FileCharge::fast() const noexcept {
    const std::uint64_t own = pool_fast();
    return level_ == Level::File ? own : own + outside() + files();
}

std::uint64_t FileCharge::files() const noexcept {
    return non_negative(files_.load(std::memory_order_relaxed));
}

std::uint64_t FileCharge::outside() const noexcept {
    return non_negative(outside_.load(std::memory_order_relaxed));
}

void FileCharge::count_outside(std::int64_t bytes) noexcept {
    root_->outside_.fetch_add(bytes, std::memory_order_relaxed);
    if (bytes > 0) root_->note_peak(root_->fast());
}

void FileCharge::trim_idle() noexcept {
    if (auto* trim = root_->trim_.load(std::memory_order_acquire))
        trim(root_->idle_owner_);
}

std::uint64_t FileCharge::exact() noexcept {
    const std::uint64_t own = pool_exact();
    if (level_ == Level::File) {
        publish(own);
        note_peak(own);
        return own;
    }
    const std::uint64_t used = own + outside() + files();
    note_peak(used);
    return used;
}

std::uint64_t FileCharge::slack() const noexcept {
    return root_->threads_.load(std::memory_order_relaxed) *
           static_cast<std::uint64_t>(
               memory::detail::PoolAccess::UNFLUSHED_PER_THREAD);
}

void FileCharge::publish(std::uint64_t used) noexcept {
    const std::uint64_t was =
        published_.exchange(used, std::memory_order_relaxed);
    if (!parent_ || was == used) return;
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_publish_probe.load(std::memory_order_relaxed)) probe();
#endif
    parent_->files_.fetch_add(
        static_cast<std::int64_t>(used) - static_cast<std::int64_t>(was),
        std::memory_order_relaxed);
    if (used > was) parent_->note_peak(parent_->fast());
}

void FileCharge::note_peak(std::uint64_t used) noexcept {
    if (used <= peak_.load(std::memory_order_relaxed)) return;
    event_cost::note_max(peak_, used);
    if (level_ == Level::File) {
        event_cost::note_max(g_file_peak, used);
        return;
    }
    event_cost::note_max(event_cost::g_charge_peak, used);
    if (used < event_cost::g_charge_peak.load(std::memory_order_relaxed))
        return;
    const std::size_t count = pool_count_.load(std::memory_order_acquire);
    for (std::size_t i = 0; i < MAX_POOLS; ++i) {
        const memory::Pool* p =
            i < count ? pools_[i].load(std::memory_order_relaxed) : nullptr;
        g_pools_at_peak[i].store(
            p ? non_negative(memory::detail::PoolAccess::own_bytes(*p)) : 0,
            std::memory_order_relaxed);
    }
    g_outside_at_peak.store(outside(), std::memory_order_relaxed);
}

std::uint64_t FileCharge::parent_fast() const noexcept {
    return parent_ ? parent_->fast() : 0;
}

// The part of a build's cap its idle bytes keep while it is past its mark.
constexpr std::uint64_t IDLE_SHARE = 8;

bool FileCharge::due() noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    audit::g_due_reads.fetch_add(1, std::memory_order_relaxed);
#endif
    // Each edge tells the build what the file holds: a file under its own
    // mark takes no exact read, and the build must still see it grow.
    if (level_ == Level::File) publish(pool_fast());
    const std::uint64_t slack = this->slack();
    // The slack of every thread passes a small mark: confirm exactly.
    auto past = [slack](FileCharge& c) {
        return sat_add(sat_add(c.fast(), slack), c.open_bytes()) > c.mark() &&
               sat_add(c.exact(), c.open_bytes()) > c.mark();
    };
    auto any = [&] { return past(*this) || (parent_ && past(*parent_)); };
    if (!any()) return false;
    // Idle bytes past their share go before a fold writes what it holds.
    if (root_->trim_.load(std::memory_order_acquire) == nullptr ||
        root_->idle_bytes_(root_->idle_owner_) <= root_->cap() / IDLE_SHARE)
        return true;
#if DFTRACER_UTILS_TEST_PROBES
    audit::g_due_trims.fetch_add(1, std::memory_order_relaxed);
#endif
    trim_idle();
    return any();
}

bool FileCharge::room_for(std::uint64_t used,
                          std::uint64_t bytes) const noexcept {
    return sat_add(sat_add(used, open_bytes()), bytes) <= cap();
}

bool FileCharge::fits(std::uint64_t bytes) noexcept {
    const std::uint64_t slack = this->slack();
    if (room_for(sat_add(fast(), slack), bytes) &&
        (!parent_ || parent_->room_for(sat_add(parent_fast(), slack), bytes)))
        return true;
    const std::uint64_t used = exact();
    const bool build_fits =
        !parent_ || parent_->room_for(parent_->exact(), bytes);
    if (room_for(used, bytes) && build_fits) return true;
    return build_fits && lift(sat_add(sat_add(used, open_bytes()), bytes));
}

bool FileCharge::under_mark() noexcept {
    if (sat_add(exact(), open_bytes()) > mark()) return false;
    return !parent_ ||
           sat_add(parent_->exact(), parent_->open_bytes()) <= parent_->mark();
}

dstd::Optional<FileCharge::Allowance> FileCharge::open(
    std::uint64_t bytes) noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    if (audit::g_refuse_open.load(std::memory_order_relaxed))
        return dstd::nullopt;
#endif
    if (!fits(bytes)) return dstd::nullopt;
    return grant(bytes, false);
}

dstd::Result<FileCharge::Allowance> FileCharge::open_now(
    std::uint64_t bytes, dstd::StringView unit) noexcept {
    if (auto room = open(bytes)) return std::move(*room);
    trim_idle();
    if (auto room = open(bytes)) return std::move(*room);
    const std::uint64_t used = exact();
    return refused(parent_ ? parent_->exact() : used, bytes, unit);
}

dstd::Unexpected<dstd::Error> FileCharge::refused(
    std::uint64_t build_used, std::uint64_t bytes,
    dstd::StringView unit) const noexcept {
    const FileCharge& build = parent_ ? *parent_ : *this;
    return common::make_error<
        "the index build of a file needs {} bytes for {} next to the {} it "
        "holds, past its budget of {} bytes">(
        common::ErrorCode::MemoryBudgetExceeded, bytes, unit,
        sat_add(build_used, build.open_bytes()), build.cap());
}

dstd::Result<FileCharge::Allowance> FileCharge::open_oversized(
    std::uint64_t bytes, dstd::StringView unit) noexcept {
    const std::uint64_t used = exact();
    FileCharge& build = parent_ ? *parent_ : *this;
    const std::uint64_t build_used = parent_ ? parent_->exact() : used;
    if (build.room_for(build_used, bytes)) {
        g_passed.fetch_add(1, std::memory_order_relaxed);
        return grant(bytes, true);
    }
    return refused(build_used, bytes, unit);
}

FileCharge::Allowance FileCharge::grant(std::uint64_t bytes,
                                        bool token) noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    event_cost::note_max(audit::g_largest_unit, bytes);
#endif
    open_.fetch_add(bytes, std::memory_order_relaxed);
    if (parent_) parent_->open_.fetch_add(bytes, std::memory_order_relaxed);
    return Allowance(this, bytes, token);
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {
void keep_most(std::atomic<std::int64_t>& most, std::int64_t seen) noexcept {
    std::int64_t old = most.load(std::memory_order_relaxed);
    while (seen > old && !most.compare_exchange_weak(old, seen)) {
    }
}
}  // namespace

void FileCharge::audit_pools() noexcept {
    keep_most(audit::g_general_peak,
              memory::detail::PoolAccess::own_bytes(
                  memory::detail::Manager::get().general()));
    if (root_->pool_count_.load(std::memory_order_acquire) == 0) return;
    const memory::Pool* root = root_->pools_[0].load(std::memory_order_relaxed);
    if (root == nullptr) return;
    keep_most(audit::g_build_root_peak,
              memory::detail::PoolAccess::own_bytes(*root));
    // The pools below the build's: the ones a meter reads, the one that only
    // reserves, and the two whose own limits bound them, the store's and the
    // reader's buffers.
    constexpr std::array<dstd::StringView, 5> NAMED{
        "index file", "fold buffers", "index files", "index store",
        "index read"};
    const auto pools = memory::detail::pool_stats();
    const auto below = root->path();
    std::int64_t unnamed = 0;
    for (const auto& pool : pools) {
        const dstd::StringView path(pool.path);
        const dstd::StringView name = path.substr(path.rfind('/') + 1);
        if (path.size() <= below.size() || !path.starts_with(below) ||
            path[below.size()] != '/' ||
            std::find(NAMED.begin(), NAMED.end(), name) != NAMED.end())
            continue;
        std::int64_t own = static_cast<std::int64_t>(pool.live);
        for (const auto& child : pools)
            if (child.parent == pool.id)
                own -= static_cast<std::int64_t>(child.live);
        unnamed += std::max<std::int64_t>(own, 0);
    }
    keep_most(audit::g_unnamed_peak, unnamed);
}
#endif

void FileCharge::close(std::uint64_t bytes, bool token) noexcept {
#if DFTRACER_UTILS_TEST_PROBES
    if (audit::g_unit_reads.load(std::memory_order_relaxed)) {
        const auto over =
            static_cast<std::int64_t>(exact()) -
            static_cast<std::int64_t>(sat_add(cap(), open_bytes()));
        keep_most(audit::g_unit_over, over);
    }
#endif
    open_.fetch_sub(bytes, std::memory_order_relaxed);
    if (parent_) parent_->open_.fetch_sub(bytes, std::memory_order_relaxed);
    if (token) root_->token_.release(1);
}

bool FileCharge::lift(std::uint64_t need) noexcept {
    if (!parent_ || level_ != Level::File) return false;
    for (;;) {
        std::uint64_t cap = this->cap();
        if (need <= cap) return true;
        const std::uint64_t build_used =
            sat_add(parent_->exact(), parent_->open_bytes());
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe = g_lift_probe.load()) probe();
#endif
        // The build counts what the file holds now and its open units, which
        // `need` holds too.
        const std::uint64_t held =
            sat_add(published_.load(std::memory_order_relaxed), open_bytes());
        const std::uint64_t extra = need > held ? need - held : 0;
        const std::uint64_t build_cap = parent_->cap();
        if (sat_add(build_used, extra) > build_cap) return false;
        const std::uint64_t room = build_cap - build_used - extra;
        const std::uint64_t more = std::min(
            room,
            std::max(need / 4,
                     common::constants::file_admission::CHARGE_STEP_BYTES));
        if (cap_.compare_exchange_weak(cap, need + more,
                                       std::memory_order_relaxed)) {
            g_extended.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
    }
}

dstd::Result<void> FileCharge::settle(std::uint64_t allowance,
                                      dstd::StringView where) noexcept {
    const std::uint64_t used = exact();
    // One read of the build for the decision and the error text: another
    // file may stage between two reads.
    const std::uint64_t build_used = parent_ ? parent_->exact() : 0;
    const std::uint64_t build_cap = parent_ ? parent_->cap() : 0;
    const bool build_fits = !parent_ || build_used <= build_cap;
    if (used <= cap() && build_fits) return {};
    if (build_fits && lift(used)) return {};
    const bool build_near =
        !parent_ || build_used <= sat_add(build_cap, allowance);
    if (used <= sat_add(cap(), allowance) && build_near) {
        g_passed.fetch_add(1, std::memory_order_relaxed);
        return {};
    }
    if (!build_near)
        return common::make_error<
            "the index build needs {} bytes at {} after its file released "
            "what it could, past its budget of {} bytes">(
            common::ErrorCode::MemoryBudgetExceeded, build_used, where,
            build_cap);
    return common::make_error<
        "the index build of a file needs {} bytes at {} after it released "
        "what it could, past its budget of {} bytes">(
        common::ErrorCode::MemoryBudgetExceeded, used, where, cap());
}

void FileCharge::set_headroom(std::uint64_t bytes) noexcept {
    event_cost::note_max(
        headroom_,
        std::min(
            bytes,
            cap() / common::constants::file_admission::PIECE_ROOM_DIVISOR));
}

}  // namespace dftracer::utils::trace::index
