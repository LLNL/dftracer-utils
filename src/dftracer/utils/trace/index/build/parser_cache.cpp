// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/trace/index/build/parser_cache.h>
#include <dftracer/utils/trace/index/file_charge.h>

#include <algorithm>
#include <array>
#include <utility>

namespace dftracer::utils::trace::index::build {

namespace {

// The idle parsers. A slot is one word, null or a parser no lease holds, so a
// fork finds no half-taken slot.
constexpr std::size_t PARSER_SLOTS = 256;
using ParserSlot = std::atomic<KeptParser*>;
std::array<ParserSlot, PARSER_SLOTS> g_slots{};
// Every parser is in a slot below this. In one total order with the slots and
// g_closed, so a close scans each slot that a give saw open.
std::atomic<std::size_t> g_slots_used{0};
std::atomic<std::int64_t> g_idle_bytes{0};
// No parser is idle before the shutdown hook that frees it is Added.
enum class Hook : std::uint8_t { None, Adding, Added };
std::atomic<Hook> g_hook{Hook::None};
// Set at shutdown: a parser given back later is freed.
std::atomic<bool> g_closed{false};

dstd::UniquePtr<KeptParser> take_from(ParserSlot& slot) noexcept {
    if (slot.load(std::memory_order_seq_cst) == nullptr) return nullptr;
    dstd::UniquePtr<KeptParser> parser(
        slot.exchange(nullptr, std::memory_order_seq_cst));
    if (parser)
        g_idle_bytes.fetch_sub(parser->bytes(), std::memory_order_relaxed);
    return parser;
}

// The slot this thread gave to last. What is there goes with the thread.
struct Last {
    ParserSlot* slot = nullptr;
    ~Last() {
        if (slot) take_from(*slot).reset();
    }
};

Last& last_of_thread() {
    thread_local Last last;
    return last;
}

dstd::UniquePtr<KeptParser> take() noexcept {
    if (g_idle_bytes.load(std::memory_order_relaxed) == 0) return nullptr;
    if (ParserSlot* last = last_of_thread().slot)
        if (auto parser = take_from(*last)) return parser;
    const std::size_t used = g_slots_used.load(std::memory_order_acquire);
    for (std::size_t i = 0; i < used; ++i)
        if (auto parser = take_from(g_slots[i])) return parser;
    return nullptr;
}

bool put_in(ParserSlot& slot, dstd::UniquePtr<KeptParser>& parser) noexcept {
    KeptParser* empty = nullptr;
    if (slot.load(std::memory_order_relaxed) != nullptr ||
        !slot.compare_exchange_strong(empty, parser.get(),
                                      std::memory_order_seq_cst))
        return false;
    static_cast<void>(parser.release());
    last_of_thread().slot = &slot;
    // A close between the first look and the put has trimmed already.
    if (g_closed.load(std::memory_order_seq_cst)) take_from(slot).reset();
    return true;
}

void close_cache() noexcept {
    g_closed.store(true, std::memory_order_seq_cst);
    trim_idle_parsers();
}

// False while another thread adds the hook.
bool hooked() noexcept {
    Hook seen = g_hook.load(std::memory_order_acquire);
    if (seen == Hook::Added) return true;
    if (seen != Hook::None ||
        !g_hook.compare_exchange_strong(seen, Hook::Adding))
        return false;
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_parser_hook_probe.load()) probe();
#endif
    dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches, &close_cache);
    // The hooks have run already when the first parser comes back this late.
    if (dstd::shutdown_started()) close_cache();
    g_hook.store(Hook::Added, std::memory_order_release);
    return true;
}

void give(dstd::UniquePtr<KeptParser> parser) noexcept {
    const std::int64_t bytes = parser->bytes();
    if (bytes == 0 || g_closed.load(std::memory_order_relaxed) || !hooked())
        return;
    // Gives at once may each count the other and free both parsers. A take
    // lowers the count after its slot is empty, so the count may be high.
    if (g_idle_bytes.fetch_add(bytes, std::memory_order_relaxed) + bytes <=
        IDLE_PARSER_BYTES) {
        if (ParserSlot* last = last_of_thread().slot)
            if (put_in(*last, parser)) return;
        for (std::size_t i = 0; i < PARSER_SLOTS; ++i) {
            std::size_t used = g_slots_used.load();
            while (used <= i &&
                   !g_slots_used.compare_exchange_weak(used, i + 1)) {
            }
            if (put_in(g_slots[i], parser)) return;
        }
    }
    g_idle_bytes.fetch_sub(bytes, std::memory_order_relaxed);
}

// In a forked child. A thread of the parent may have been between a slot and
// the count, or about to add the hook.
void count_again() noexcept {
    std::int64_t bytes = 0;
    for (const ParserSlot& slot : g_slots)
        if (const KeptParser* parser = slot.load(std::memory_order_relaxed))
            bytes += parser->bytes();
    g_idle_bytes.store(bytes, std::memory_order_relaxed);
    Hook adding = Hook::Adding;
    g_hook.compare_exchange_strong(adding, Hook::None);
}

[[maybe_unused]] const bool FORK_HOOKED = [] {
    memory::detail::add_fork_hook(&count_again);
    return true;
}();

}  // namespace

memory::Pool& parse_scratch_pool() {
    static memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("index parse scratch",
                                                    memory::PoolKind::Results);
    return pool ? *pool : memory::detail::Manager::get().general();
}

KeptParser::KeptParser() {
#if DFTRACER_UTILS_TEST_PROBES
    g_parsers_created.fetch_add(1);
#endif
}

KeptParser::~KeptParser() {
#if DFTRACER_UTILS_TEST_PROBES
    g_parser_live_capacity.fetch_sub(held_);
#endif
}

void KeptParser::reserve(std::size_t bytes) {
    bytes = std::min(bytes, trace::PARSE_BATCH_BYTES);
    if (parser.capacity() >= bytes) return;
    std::size_t want = 1u << 16;
    while (want < bytes) want <<= 1;
    if (parser.allocate(want))
        dstd::fatal("the record parser could not allocate its buffers");
    record();
}

void KeptParser::release() {
    record();
    if (parser.capacity() > PARSER_RETAIN_BYTES) parser = json::RecordParser();
    // Its decoded strings are in the pool of the events, which may close.
    document.reset();
    record();
}

void KeptParser::make_way() {
    record();
    if (parser.capacity() <= PARSER_RETAIN_BYTES) return;
    parser = json::RecordParser();
    parser.threaded = false;
    record();
}

void KeptParser::record() {
    const auto now_bytes = static_cast<std::int64_t>(
        dom_parser_bytes(parser.capacity()) +
        (document
             ? document_bytes(document->capacity()) + document->text_bytes()
             : 0));
    if (user_) user_->count_outside(now_bytes - counted_);
    counted_ = now_bytes;
#if DFTRACER_UTILS_TEST_PROBES
    const std::uint64_t now = parser.capacity();
    const std::uint64_t live =
        g_parser_live_capacity.fetch_add(now - held_) + now - held_;
    held_ = now;
    std::uint64_t peak = g_parser_peak_capacity.load();
    while (live > peak &&
           !g_parser_peak_capacity.compare_exchange_weak(peak, live)) {
    }
#endif
}

ParserLease::ParserLease(FileCharge* user) : parser_(take()) {
    if (!parser_) {
        // The parser outlives the file, so it stays out of its pool.
        memory::detail::Scope scratch(parse_scratch_pool());
        parser_ = dstd::make_unique<KeptParser>();
    }
    parser_->user_ = user;
    if (user) user->count_outside(parser_->counted_);
}

ParserLease::~ParserLease() {
    if (parser_->user_) parser_->user_->count_outside(-parser_->counted_);
    parser_->user_ = nullptr;
    give(std::move(parser_));
}

std::uint64_t idle_parser_bytes() noexcept {
    return static_cast<std::uint64_t>(std::max<std::int64_t>(
        g_idle_bytes.load(std::memory_order_relaxed), 0));
}

void trim_idle_parsers() noexcept {
    const std::size_t used = g_slots_used.load();
    for (std::size_t i = 0; i < used; ++i) take_from(g_slots[i]).reset();
}

}  // namespace dftracer::utils::trace::index::build
