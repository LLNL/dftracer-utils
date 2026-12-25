// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_BUILD_INDEX_FOLD_DRIVER_H
#define DFTRACER_UTILS_TRACE_INDEX_BUILD_INDEX_FOLD_DRIVER_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/memory/allocator.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/trace/index/build/index_visitor.h>
#include <dftracer/utils/trace/index/build/parse_gate.h>
#include <dftracer/utils/trace/index/build/parser_cache.h>
#include <dftracer/utils/trace/index/build/table_rows.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/extension_registry.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/parse_inflated.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <simdjson.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace dftracer::utils::trace::index::build {

#if DFTRACER_UTILS_TEST_PROBES
/// Idle fold event buffers freed to cover a reservation. For tests.
inline std::atomic<std::uint64_t> g_fold_buffers_freed{0};
/// Value tables a file let go to start a new one. For tests.
inline std::atomic<std::uint64_t> g_value_table_turns{0};
/// When not 0, the bytes a value table holds before it turns. For tests.
inline std::atomic<std::uint64_t> g_value_table_turn_bytes{0};
/// When not 0, the first piece edge of a file takes this many bytes and
/// holds them while the file builds: in the general pool while
/// g_stray_general is set, in a new pool below the file's that no meter knows
/// while g_stray_child is set, else in the pool the file reads in. For tests.
inline std::atomic<std::uint64_t> g_stray_bytes{0};
inline std::atomic<bool> g_stray_general{false};
inline std::atomic<bool> g_stray_child{false};

/// While set, every parsed piece records the peak of live bytes. For tests.
inline std::atomic<bool> g_probe_parse{false};
inline std::atomic<std::uint64_t> g_parse_peak_live{0};

/// The most pieces of one file parsed at once. For tests.
inline std::atomic<std::uint64_t> g_max_parse_in_flight{0};

/// Pieces an aggregation task left to its driver, as its fold had stopped. For
/// tests.
inline std::atomic<std::uint64_t> g_agg_parked{0};
/// Runs on a worker before it parses a piece of the given checkpoint. For
/// tests.
inline std::atomic<void (*)(std::size_t)> g_parse_probe{nullptr};
/// Runs when a driver ends. For tests.
inline std::atomic<void (*)()> g_driver_end_probe{nullptr};
/// Parses that a release waited for, counted before the wait. For tests.
inline std::atomic<std::uint64_t> g_parses_awaited{0};
/// Times the ladder ran again after the parses in flight ended. For tests.
inline std::atomic<std::uint64_t> g_second_ladders{0};
/// Bloom runs that found no room under the claim and gave it back. For tests.
inline std::atomic<std::uint64_t> g_bloom_runs_refused{0};

/// While set, seal() xors a digest of the file's intern into
/// g_intern_order_digest. For tests.
inline std::atomic<bool> g_probe_intern_order{false};
inline std::atomic<std::uint64_t> g_intern_order_digest{0};
#endif

/// The pool a file's string tables allocate in: the calling thread's, which
/// is the file's pool while its build runs.
inline memory::Pool* intern_pool() noexcept {
    return &memory::detail::current_pool();
}

/// Event buffers parsed chunks decode into. A buffer goes back from whichever
/// thread ends its chunk and keeps its capacity. Idle buffers are reclaimable
/// and are freed at the next take() or give() to cover a posted request. Growth
/// while a chunk decodes goes to the buffers' own pool. Idle buffers hold at
/// most an eighth of the build's bytes, and a buffer that does not fit is
/// freed when it comes back.
class FoldBufferPool final : public memory::detail::Reclaimer {
   public:
    using EventBuffer = trace::views::detail::FoldEventBuffer;

    FoldBufferPool()
        // Results: a decoder's thread scratch may grow in it while a chunk
        // decodes and outlive the build.
        : pool_(memory::detail::current_pool().child(
              "fold buffers", memory::PoolKind::Results)),
          free_(memory::PoolAllocator<Idle>(
              pool_ ? *pool_ : memory::detail::current_pool())) {
        if (pool_) slot_ = memory::detail::PoolAccess::attach(*pool_, *this);
    }
    FoldBufferPool(const FoldBufferPool&) = delete;
    FoldBufferPool& operator=(const FoldBufferPool&) = delete;

    dstd::UniquePtr<EventBuffer> take() {
        std::lock_guard<std::mutex> lock(mu_);
        answer_request();
        if (free_.empty()) {
            if (!pool_) return dstd::make_unique<EventBuffer>();
            memory::detail::Scope scope{*pool_};
            return dstd::make_unique<EventBuffer>();
        }
        Idle idle = std::move(free_.back());
        free_.pop_back();
        idle_bytes_ -= idle.bytes;
        slot_.set_reclaimable(idle_bytes_);
        return std::move(idle.buffer);
    }

    void give(dstd::UniquePtr<EventBuffer> b) {
        if (!b) return;
        b->clear();
        const std::uint64_t bytes = b->bytes();
        std::lock_guard<std::mutex> lock(mu_);
        if (idle_bytes_ + bytes > idle_limit_) {
            b.reset();
            answer_request();
            return;
        }
        free_.push_back(Idle{std::move(b), bytes});
        idle_bytes_ += bytes;
        answer_request();
    }

    /// Keeps idle buffers of at most 1 / IDLE_SHARE of @p cap, the bytes of
    /// the build every file shares the buffers with.
    void limit_idle(std::uint64_t cap) {
        std::lock_guard<std::mutex> lock(mu_);
        idle_limit_ = cap / IDLE_SHARE;
        if (idle_bytes_ > idle_limit_) trim_locked();
    }

    /// Frees every idle buffer. The bytes freed, for the first step of the
    /// ladder.
    std::uint64_t trim() {
        std::lock_guard<std::mutex> lock(mu_);
        return trim_locked();
    }

    std::size_t idle() const {
        std::lock_guard<std::mutex> lock(mu_);
        return free_.size();
    }

    std::uint64_t idle_bytes() const noexcept {
        return idle_bytes_.load(std::memory_order_relaxed);
    }

    /// The pool the buffers and their growth go to, or null.
    memory::Pool* pool() const noexcept { return pool_.get(); }

    std::size_t reclaimable() const override { return 0; }
    std::size_t reclaim(std::size_t) override { return 0; }

   private:
    struct Idle {
        dstd::UniquePtr<EventBuffer> buffer;
        std::uint64_t bytes = 0;
    };

    static constexpr std::uint64_t IDLE_SHARE = 8;

    std::uint64_t trim_locked() {
        const std::uint64_t freed = idle_bytes_;
        free_.clear();
        idle_bytes_ = 0;
        slot_.set_reclaimable(0);
        return freed;
    }

    void answer_request() {
        std::uint64_t want = slot_.take_request();
        while (want > 0 && !free_.empty()) {
            const std::uint64_t bytes = free_.back().bytes;
            free_.pop_back();
            idle_bytes_ -= bytes;
            want -= std::min(want, std::max<std::uint64_t>(bytes, 1));
#if DFTRACER_UTILS_TEST_PROBES
            g_fold_buffers_freed.fetch_add(1, std::memory_order_relaxed);
#endif
        }
        slot_.set_reclaimable(idle_bytes_);
    }

    // Declared first, so the pool closes after the slot detaches and the idle
    // buffers free.
    memory::PoolHandle pool_;
    dstd::PoolVector<Idle> free_;
    memory::detail::ReclaimSlot slot_;
    mutable std::mutex mu_;
    // Written under the lock, read without it.
    std::atomic<std::uint64_t> idle_bytes_{0};
    std::uint64_t idle_limit_ = std::numeric_limits<std::uint64_t>::max();
};

/// Releases what the folds of one file hold, once none of them steps. The parse
/// and the last writes of a file both end here before a unit is refused. The
/// order is fixed: the spare slots and closed rows of the aggregation, the
/// finished chunks of the bloom fold, what waits in the build, and last the
/// open rows. A null member is a part the file does not have.
class FoldRelief final : public Relief {
   public:
    FileCharge* charge = nullptr;
    trace::index::FileBuild* build = nullptr;
    trace::index::extensions::BloomFold* bloom = nullptr;
    trace::index::schemas::dft::agg::AggregationFold* agg = nullptr;

    /// Whether relief can stop: the exact use is below the mark and `want` more
    /// bytes fit.
    bool roomy(std::uint64_t want) const {
        return charge->under_mark() && (want == 0 || charge->fits(want));
    }

    /// With `held`, a last write runs: the aggregation puts its closed rows
    /// itself, and no chunk of the file gets more events.
    coro::CoroTask<dstd::Result<void>> release_for(
        std::uint64_t want, trace::index::Claim* held) override {
        // A step below asks for room of its own.
        if (running_) co_return dstd::Result<void>{};
        running_ = true;
        auto released = co_await release(want, held);
        running_ = false;
        co_return released;
    }

   private:
    coro::CoroTask<dstd::Result<void>> release(std::uint64_t want,
                                               trace::index::Claim* held) {
        if (agg && held == nullptr) {
            if (agg->trim() && roomy(want)) co_return dstd::Result<void>{};
            if (agg->holds_rows()) {
                co_await agg->drain();
                if (roomy(want)) co_return dstd::Result<void>{};
            }
        }
        if (bloom && bloom->spills()) {
            co_await bloom->spill_now(want, held);
            if (roomy(want)) co_return dstd::Result<void>{};
        }
        if (build) {
            dstd::UniquePtr<trace::index::Claim> own;
            if (held == nullptr) own = co_await trace::index::claim(*build);
            auto staged = co_await (own ? own.get() : held)->stage();
            if (!staged) co_return staged;
        }
        if (agg && !roomy(want)) co_await agg->spill_open(held);
        co_return dstd::Result<void>{};
    }

    bool running_ = false;
};

/// Drives index folds (BloomFold, DictFold, AggregationFold) from the gzip
/// index parse: it is an IndexVisitor, so it slots into Indexer::VisitorList;
/// its on_chunk parses each member's plaintext into owned FoldEvents and steps
/// the folds. Reuses parse_buffer + strip_array_delimiters so array-wrapped
/// traces and lines that straddle chunk boundaries are handled identically to
/// the dispatcher. The caller owns the folds and calls seal() once the file's
/// members are done, then writes each fold via its write method.
class IndexFoldDriver : public trace::index::build::IndexVisitor,
                        private Relief {
   public:
    IndexFoldDriver(dftracer::utils::dstd::StringIntern& intern,
                    dstd::Span<trace::views::detail::Fold* const> folds,
                    dstd::Path file_path, dstd::Path index_path,
                    dstd::Vector<dstd::String> extra_fields = {})
        : intern_(&intern),
          folds_(folds.begin(), folds.end()),
          file_path_(std::move(file_path)),
          index_path_(std::move(index_path)),
          extra_fields_(std::move(extra_fields)) {
        for (auto* f : folds_) {
            if (auto* b = dynamic_cast<trace::index::extensions::BloomFold*>(f))
                bloom_ = b;
            if (auto* a = dynamic_cast<
                    trace::index::schemas::dft::agg::AggregationFold*>(f))
                agg_ = a;
            relief_.bloom = bloom_;
            relief_.agg = agg_;
            needs_args_ |= f->needs_args();
            capture_schema_ |= f->wants_schema();
            skip_never_indexed_ &= !f->reads_never_indexed();
            add_captures(*f);
        }
        if (needs_args_) trace::views::detail::drop_decoded_args(extra_fields_);
        trace::views::detail::order_captures(extra_fields_);
    }

    /// Decode records as `schema` says: by path with its declared fields, or
    /// as dftracer events. `schema` is registered, so it outlives the driver.
    void set_record_schema(const trace::index::RecordSchema& schema) {
        decoder_ = schema.decoder;
        record_schema_ = schema.fields.empty() ? nullptr : &schema;
    }

    /// Shares `pool` with other drivers instead of using one of its own. `pool`
    /// must outlive the driver and every batch it hands out. Call before the
    /// first chunk.
    void share_buffers(FoldBufferPool& pool) {
        buffers_ = &pool;
        own_buffers_.reset();
    }

    /// Also hand each chunk's record lines to `builders`, which must outlive
    /// the parse.
    void set_plugin_builders(
        trace::index::extensions::ExtensionBuilders* builders) {
        builders_ = builders;
    }

    /// Parses pieces ahead of the folds in parallel, as many as `gate` has
    /// workers and memory for. Without a gate each chunk is parsed in
    /// on_chunk. `gate` must outlive the driver and every batch it hands out.
    void set_parse_gate(ParseGate& gate) { gate_ = &gate; }

    /// Measures the file with `charge`: each piece opens its allowance there
    /// before it is cut, and at each edge past the mark, or for a unit that
    /// finds no room, the file releases what it can, in a fixed order.
    void charge_to(dstd::SharedPtr<FileCharge> charge) {
        charge_ = std::move(charge);
        relief_.charge = charge_.get();
        intern_base_ = intern_->allocated_bytes();
        if (!charge_) return;
        charge_->relieve_with(this);
        buffers_->limit_idle(
            (charge_->parent() ? *charge_->parent() : *charge_).cap());
    }

    /// The build the folds put into, which the wait stages. It must outlive
    /// the parse.
    void stage_to(trace::index::FileBuild& build) { relief_.build = &build; }

    /// Bytes the file's string table grew by while it was measured.
    std::uint64_t intern_charged() const {
        const std::uint64_t now = intern_->allocated_bytes();
        return now > intern_base_ ? now - intern_base_ : 0;
    }

    /// A chunk is parsed in pieces of whole lines, so a worker holds a piece
    /// and its events, not a chunk.
    static constexpr std::size_t PARSE_PIECE_BYTES = 4u << 20;
    static constexpr std::size_t PARSE_PIECE_LINES = 8192;
    /// A growth of this many bytes or more asks the meter before it lands.
    static constexpr std::uint64_t BIG_BLOCK_BYTES = std::uint64_t{1} << 20;

    /// True when a value table holding @p held bytes turns at the next
    /// checkpoint: past value_turn_bytes(), or past one piece while the file
    /// is past its mark, or while a file that parses @p alone took mostly new
    /// values in its last chunk (@p fresh).
    static bool value_turn_due(std::uint64_t held, FileCharge* charge,
                               bool alone = false,
                               bool fresh = false) noexcept {
        if (held >= value_turn_bytes(charge, alone)) return true;
        if (held < ParseGate::piece_bytes(PARSE_PIECE_BYTES)) return false;
        return (alone && fresh) || (charge != nullptr && charge->due());
    }

    /// The bytes a file's value table holds before it turns at the next
    /// checkpoint: 1 / VALUE_TABLE_DIVISOR of its cap, at least one piece,
    /// and at most VALUE_TABLE_ALONE_PIECES pieces for a file that parses
    /// @p alone. A new table interns again the values the next chunks
    /// repeat, so a table that turns at each chunk pays that per chunk. With
    /// no charge, one piece.
    static std::uint64_t value_turn_bytes(const FileCharge* charge,
                                          bool alone = false) noexcept {
        const std::uint64_t piece = ParseGate::piece_bytes(PARSE_PIECE_BYTES);
        if (charge == nullptr) return piece;
        const std::uint64_t share = std::max(
            piece, charge->cap() /
                       common::constants::file_admission::VALUE_TABLE_DIVISOR);
        if (!alone) return share;
        return std::min(
            share, common::constants::file_admission::VALUE_TABLE_ALONE_PIECES *
                       piece);
    }

    void begin(std::size_t /*checkpoint_count*/) override {}
    void bind_scope(coro::Scope* scope) override { scope_ = scope; }
    coro::CoroTask<dstd::Result<void>> on_checkpoint(
        std::size_t /*cp*/) override {
        co_return dstd::Result<void>{};
    }

    // The parse and the folds run in the pool the driver was made in, which
    // the build audit reads, not in the pool of the reader that feeds it.
    coro::CoroTask<dstd::Result<void>> on_line_cut(
        std::size_t checkpoint_idx) override {
        StateScope in_state(state_pool_);
        return line_cut_task(checkpoint_idx);
    }

    coro::CoroTask<dstd::Result<void>> on_chunk(
        dstd::StringView chunk, std::size_t checkpoint_idx) override {
        StateScope in_state(state_pool_);
        return chunk_task(chunk, checkpoint_idx);
    }

    /// Steps the folds with every chunk still being parsed, in chunk order.
    /// The first error a fold step gave, once every task in flight is done.
    coro::CoroTask<dstd::Result<void>> flush() override {
        StateScope in_state(state_pool_);
        return flush_task();
    }

   private:
    // The reader asks too, for its records, from its own pool. The holder of a
    // claim may be a task that these steps wait for, so it gets no more, and
    // this reads nothing of the driver for it.
    coro::CoroTask<dstd::Result<void>> release_for(
        std::uint64_t want, trace::index::Claim* held) override {
        StateScope in_state(state_pool_);
        return release_task(want, held);
    }
    coro::CoroTask<dstd::Result<void>> release_task(std::uint64_t want,
                                                    trace::index::Claim* held) {
        if (held != nullptr) co_return dstd::Result<void>{};
        if (!releasing_ && !error_) co_await release(want);
        if (error_) co_return *error_;
        co_return dstd::Result<void>{};
    }

    struct StateScope {
        explicit StateScope(memory::Pool* pool) {
            if (pool) scope.emplace(*pool);
        }
        dstd::Optional<memory::detail::Scope> scope;
    };

    coro::CoroTask<dstd::Result<void>> line_cut_task(
        std::size_t checkpoint_idx) {
        if (partial_.empty()) co_return dstd::Result<void>{};
        static constexpr char NEWLINE = '\n';
        auto parsed =
            co_await on_chunk(dstd::StringView(&NEWLINE, 1), checkpoint_idx);
        plain_offset_ -= 1;
        co_return parsed;
    }

    coro::CoroTask<dstd::Result<void>> chunk_task(dstd::StringView chunk,
                                                  std::size_t checkpoint_idx) {
        const std::size_t chunk_begin = plain_offset_;
        plain_offset_ += chunk.size();
        if (!table_probed_) probe_table_header(chunk);
        // A line straddling this chunk's end is carried into the next chunk, so
        // it is parsed once and attributed to the chunk where it completes.
        const std::size_t cut = chunk.rfind('\n');
        if (cut == dstd::StringView::npos) {
            co_await carry(chunk, false);
            co_return co_await chunk_end();
        }
        const std::size_t whole = cut + 1;
        const bool dynamic = scope_ && gate_;
        std::size_t off = 0;
        while (off < whole) {
#if DFTRACER_UTILS_TEST_PROBES
            probe_edge();
#endif
            if (charge_ && charge_->due())
                co_await relieve(ParseGate::piece_bytes(PARSE_PIECE_BYTES),
                                 "a piece edge");
            if (error_) co_return co_await chunk_end();
            const Cut piece_cut = cut_piece(chunk, off, whole);
            const std::size_t end = piece_cut.end;
            const std::uint64_t bytes = piece_room(piece_cut, end - off);
            Admit admit;
            if (dynamic) {
                admit = co_await admit_piece(bytes);
            } else {
                admit.room = co_await make_room(bytes, "a parse piece");
            }
            if (error_) co_return co_await chunk_end();
            auto piece = dstd::make_unique<Parsed>();
            piece->checkpoint_idx = checkpoint_idx;
            piece->chunk_begin = chunk_begin;
            piece->chunk_end = plain_offset_;
            piece->room = std::move(admit.room);
            piece->batch = buffers_->take();
            piece->buf = dstd::make_shared<dstd::String>();
            piece->buf->reserve(partial_.size() + (end - off) +
                                simdjson::SIMDJSON_PADDING);
            piece->buf->append(partial_);
            piece->buf->append(chunk.substr(off, end - off));
            piece->held = std::move(admit.mem);
            if (admit.extra) piece->extra = gate_;
            piece->alive = &alive_;
            alive_.fetch_add(1, std::memory_order_relaxed);
            drop_carry();
            off = end;
            piece->local =
                dstd::make_unique<dftracer::utils::dstd::StringIntern>(
                    intern_pool());
            // Only the piece's own parse inserts.
            piece->local->set_single_writer();
            if (!dynamic || admit.inline_) {
                SlotGuard slot{dynamic ? gate_ : nullptr};
                parse_into(*config(), *piece);
                slot.release();
                co_await step_parsed(std::move(piece));
                continue;
            }
            auto parse = scope_->spawn_future(
                [cfg = config(), p = piece.get(), gate = gate_]() mutable {
                    return parse_task(std::move(cfg), p, gate);
                });
            in_flight_.push_back({std::move(piece), std::move(parse)});
        }
        co_await carry(chunk.substr(whole), true);
        co_return co_await chunk_end();
    }

    // The first error, once every task in flight is done.
    coro::CoroTask<dstd::Result<void>> chunk_end() {
        if (!error_) co_return dstd::Result<void>{};
        co_await drain_all();
        co_return *error_;
    }

    // The line carried to the next chunk. A new buffer opens its room next to
    // the old one, which goes once the line is copied. Small growths ask
    // together, once they add up to a block. The return is an edge, which
    // after a fresh line also ends the last piece.
    coro::CoroTask<void> carry(dstd::StringView more, bool fresh) {
        if (fresh) {
            partial_.clear();
            carry_unasked_ = 0;
        }
        const std::size_t want = partial_.size() + more.size();
        if (want <= partial_.capacity()) {
            partial_.append(more.data(), more.size());
        } else {
            std::size_t grown =
                std::max<std::size_t>(want, 2 * partial_.capacity());
            FileCharge::Allowance room;
            carry_unasked_ += grown;
            if (charge_ && carry_unasked_ >= BIG_BLOCK_BYTES) {
                carry_unasked_ = 0;
                if (auto open = charge_->open(grown)) {
                    room = std::move(*open);
                } else {
                    // The line is near its cap: the next growth asks too.
                    carry_unasked_ = BIG_BLOCK_BYTES;
                    grown = want;
                    room = co_await make_room(grown, "a carried line");
                    if (error_) co_return;
                }
            }
            dstd::String line;
            line.reserve(grown);
            line.append(partial_);
            line.append(more.data(), more.size());
            partial_.swap(line);
        }
        if (charge_ && charge_->due())
            co_await relieve(fresh ? ParseGate::piece_bytes(PARSE_PIECE_BYTES)
                                   : BIG_BLOCK_BYTES,
                             "a carried line");
    }

    // A piece took the carried line. A buffer a long line grew is freed.
    void drop_carry() {
        partial_.clear();
        if (partial_.capacity() <= PARSE_PIECE_BYTES) return;
        dstd::String().swap(partial_);
    }

    /// Reads line 1 of the file once it is whole, to learn whether the file is
    /// a dftu.table. The first chunk of a file starts at its first line.
    void probe_table_header(dstd::StringView chunk) {
        static constexpr std::size_t MAX_HEADER_LINE = std::size_t{16} << 20;
        const std::size_t nl = chunk.find('\n');
        if (nl == dstd::StringView::npos) {
            if (partial_.size() + chunk.size() > MAX_HEADER_LINE)
                table_probed_ = true;
            return;
        }
        table_probed_ = true;
        if (decoder_ != trace::index::Decoder::Dftracer) return;
        dstd::String line = partial_;
        line.append(chunk.substr(0, nl));
        table_ = TableShape::from_header_line(line);
    }

    coro::CoroTask<dstd::Result<void>> flush_task() {
        co_await drain_all();
        if (error_) co_return *error_;
        // The end of a member is an edge, and ends its last piece.
        if (charge_ && charge_->due()) {
            co_await relieve(ParseGate::piece_bytes(PARSE_PIECE_BYTES),
                             "the end of a member");
            if (error_) co_return *error_;
        }
        // A run below run_limit waits for the tier write, which takes the
        // queued chunks first.
        co_await write_bloom_run();
        if (error_) co_return *error_;
        co_return dstd::Result<void>{};
    }

   public:
    /// Publish accumulated fold state once the file's members are all parsed.
    /// The dictionary is file-global, so one seal attributes every entry to the
    /// file; BloomFold buckets by checkpoint and does not need a per-member
    /// seal.
    /// Lines the DOM parser refused and the on-demand read could not keep, such
    /// as a cropped line. Complete once flush() has stepped every piece.
    std::size_t dropped_lines() const { return dropped_lines_; }

    /// Whether the file is a dftu.table whose rows are all whole: every line
    /// after the header, `total_lines - 1` of them, is valid JSON that names
    /// every declared field, and they are as many as the header says. Complete
    /// once flush() has stepped every piece.
    bool table_rows_complete(std::uint64_t total_lines) const {
        return table_ && table_rows_complete(total_lines, table_->nrows());
    }

    /// The same for a header that holds `header_rows` as its row count, for a
    /// writer that patches the header after the rows.
    bool table_rows_complete(std::uint64_t total_lines,
                             std::int64_t header_rows) const {
        return table_ && dropped_lines_ == 0 && header_rows >= 0 &&
               table_rows_ == static_cast<std::uint64_t>(header_rows) &&
               total_lines == table_rows_ + 1;
    }

    void seal() {
        keep_values();
        trace::views::detail::ScanUnit unit;
        unit.file_path = file_path_;
        unit.index_path = index_path_;
        for (auto* f : folds_) f->seal_unit(unit);
        if (builders_) builders_->finish();
#if DFTRACER_UTILS_TEST_PROBES
        if (g_probe_intern_order.load(std::memory_order_relaxed))
            probe_intern_order();
#endif
    }

    // A caller that skips seal() still lets the bloom fold copy the values
    // it names before the last table goes.
    ~IndexFoldDriver() override {
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe = g_driver_end_probe.load()) probe();
#endif
        if (charge_ && charge_->relief() == this)
            charge_->relieve_with(nullptr);
        keep_values();
    }
    IndexFoldDriver(const IndexFoldDriver&) = delete;
    IndexFoldDriver& operator=(const IndexFoldDriver&) = delete;

   private:
    void add_captures(const trace::views::detail::Fold& fold) {
        for (dstd::String& name : fold.extra_captures())
            if (std::find(extra_fields_.begin(), extra_fields_.end(), name) ==
                extra_fields_.end())
                extra_fields_.push_back(std::move(name));
    }
    // The tier write reads the auto values after the last table goes, so the
    // bloom fold copies them once, when the file ends.
    void keep_values() {
        if (sealed_) return;
        sealed_ = true;
        if (bloom_ && values_) bloom_->keep_value_texts();
    }

    // What a parse needs from the driver, shared with the parse tasks so a
    // task never reads the driver itself.
    struct ParseConfig {
        dftracer::utils::dstd::StringIntern* intern;
        trace::index::Decoder decoder;
        const trace::index::RecordSchema* record_schema;
        bool needs_args;
        bool capture_schema;
        bool skip_never_indexed;
        bool keep_lines;
        dstd::Vector<dstd::String> extra_fields;
        dstd::SharedPtr<const TableShape> table;
        // The pool a piece's event buffer grows in, which keeps it across
        // files.
        memory::Pool* events;
        // The meter a parse counts its parser in, or null.
        dstd::SharedPtr<FileCharge> charge;
#if DFTRACER_UTILS_TEST_PROBES
        mutable std::atomic<std::uint64_t> parsing{0};
#endif
    };

    using EventBuffer = FoldBufferPool::EventBuffer;

    // The value strings of the pieces committed since the table last turned:
    // string arg values, fhash and hhash. Attached to the file's string table
    // at its slot, so a fold resolves their ids there. The last piece that
    // names the table frees it, and its charge.
    struct ValueTable {
        ValueTable(dftracer::utils::dstd::StringIntern& keys_,
                   std::size_t slot_)
            : intern(intern_pool()), keys(&keys_), slot(slot_) {
            // Only commit_ids() inserts, one piece at a time.
            intern.set_single_writer();
            keys->attach_values(slot, &intern);
        }
        ValueTable(const ValueTable&) = delete;
        ValueTable& operator=(const ValueTable&) = delete;
        ~ValueTable() { keys->attach_values(slot, nullptr); }

        dftracer::utils::dstd::StringIntern intern;
        dftracer::utils::dstd::StringIntern* keys;
        std::size_t slot;
    };

    // One chunk of whole lines, its events and the lines plugin builders read.
    // The events and lines point into `buf`.
    struct Parsed {
        Parsed() = default;
        Parsed(const Parsed&) = delete;
        Parsed& operator=(const Parsed&) = delete;
        ~Parsed() {
            if (extra) extra->drop_piece();
            if (alive) alive->fetch_sub(1, std::memory_order_release);
        }

        dstd::SharedPtr<dstd::String> buf;
        std::size_t checkpoint_idx = 0;
        std::size_t chunk_begin = 0;
        std::size_t chunk_end = 0;
        dstd::UniquePtr<EventBuffer> batch;
        dstd::Vector<dstd::StringView> lines;
        // Lines the DOM parser refused and the on-demand read could not keep.
        std::size_t dropped = 0;
        // Table rows of the piece that hold every declared field.
        std::size_t table_rows = 0;
        // The strings of a piece, interned here with ids of their own, and
        // given the file's ids in piece order when the folds see it.
        dstd::UniquePtr<dftracer::utils::dstd::StringIntern> local;
        // Per local string, ROLE_KEY and ROLE_VALUE as the piece's events
        // name it. Found by the parse, so the in-order commit walks the
        // events once.
        dstd::Vector<std::uint8_t> roles;
        // The value table that holds the piece's values once committed.
        dstd::SharedPtr<ValueTable> values;
        // The piece's allowance, open until its parse ends: what it holds
        // then is measured, and it may wait for the pieces before it.
        FileCharge::Allowance room;
        memory::Reservation held;
        ParseGate* extra = nullptr;
        std::atomic<std::size_t>* alive = nullptr;
    };

    // `inline_` parses on the thread that cut the piece, since no worker is
    // free.
    struct Admit {
        memory::Reservation mem;
        FileCharge::Allowance room;
        bool extra = false;
        bool inline_ = true;
    };

    // A parse that ends early gives the slot back.
    struct SlotGuard {
        ParseGate* gate;
        void release() noexcept {
            if (gate) gate->give_slot();
            gate = nullptr;
        }
        ~SlotGuard() { release(); }
    };

    // Where a piece ends, the length of its first line, which completes the
    // carried one, and the longest of the others.
    struct Cut {
        std::size_t end = 0;
        std::size_t first = 0;
        std::size_t longest = 0;
    };

    static Cut cut_piece(dstd::StringView data, std::size_t off,
                         std::size_t whole) {
        const std::size_t limit = std::min(whole, off + PARSE_PIECE_BYTES);
        Cut cut{off, 0, 0};
        std::size_t lines = 0;
        while (cut.end < limit && lines < PARSE_PIECE_LINES) {
            const void* nl =
                std::memchr(data.data() + cut.end, '\n', whole - cut.end);
            const std::size_t end =
                static_cast<const char*>(nl) - data.data() + 1;
            if (lines == 0)
                cut.first = end - cut.end;
            else
                cut.longest = std::max(cut.longest, end - cut.end);
            cut.end = end;
            ++lines;
        }
        return cut;
    }

    // What a piece of `fresh` bytes of a chunk and the carried line before
    // them makes: its text and events, and the parser a line past a batch
    // grows. The carried line's own buffer goes before that parser grows.
    std::uint64_t piece_room(const Cut& cut, std::size_t fresh) const {
        const std::uint64_t bytes =
            ParseGate::piece_bytes(fresh + partial_.size());
        const std::size_t longest =
            std::max(partial_.size() + cut.first, cut.longest);
        if (longest <= trace::PARSE_BATCH_BYTES) return bytes;
        const std::uint64_t parser = dom_parser_bytes(longest);
        const std::uint64_t freed =
            partial_.capacity() > PARSE_PIECE_BYTES ? partial_.capacity() : 0;
        return bytes + parser - std::min(parser, freed);
    }

    dstd::SharedPtr<const ParseConfig> config() {
        if (!config_ && builders_ && record_schema_)
            builders_->set_never_index(record_schema_->never_index);
        if (!config_)
            config_ = dstd::make_shared<const ParseConfig>(
                intern_, decoder_, record_schema_, needs_args_, capture_schema_,
                skip_never_indexed_, builders_ && builders_->takes_lines(),
                extra_fields_, table_, buffers_->pool(), charge_);
        return config_;
    }

    static void parse_into(const ParseConfig& cfg, Parsed& c) {
        const ParserLease lease(cfg.charge.get());
        KeptParser& local = *lease;
        {
            // The parser is kept across files, so its buffers go to the scratch
            // pool, not to the file being parsed.
            memory::detail::Scope scratch(parse_scratch_pool());
            local.reserve(c.buf->size());
        }
        {
            dstd::Optional<memory::detail::Scope> events;
            if (cfg.events) events.emplace(*cfg.events);
#if DFTRACER_UTILS_TEST_PROBES
            if (g_probe_parse.load(std::memory_order_relaxed)) {
                ProbedParse probed(cfg);
                parse_with(cfg, local, c);
                probe_live();
            } else {
                parse_with(cfg, local, c);
            }
#else
            parse_with(cfg, local, c);
#endif
        }
        {
            memory::detail::Scope scratch(parse_scratch_pool());
            local.release();
        }
        mark_roles(c);
        c.room.end();
    }

    static constexpr std::uint8_t ROLE_KEY = 1;
    static constexpr std::uint8_t ROLE_VALUE = 2;

    static void mark_roles(Parsed& c) {
        if (!c.local) return;
        c.roles.assign(c.local->size(), 0);
        for (auto& ev : c.batch->events_mut())
            trace::views::detail::visit_ids(
                ev, [&c](std::uint32_t& id) { c.roles[id] |= ROLE_KEY; },
                [&c](std::uint32_t& id) { c.roles[id] |= ROLE_VALUE; });
    }

#if DFTRACER_UTILS_TEST_PROBES
    struct ProbedParse {
        explicit ProbedParse(const ParseConfig& cfg) : cfg_(cfg) {
            const std::uint64_t now =
                cfg_.parsing.fetch_add(1, std::memory_order_relaxed) + 1;
            std::uint64_t seen = g_max_parse_in_flight.load();
            while (now > seen &&
                   !g_max_parse_in_flight.compare_exchange_weak(seen, now)) {
            }
        }
        ~ProbedParse() { cfg_.parsing.fetch_sub(1, std::memory_order_relaxed); }
        ProbedParse(const ProbedParse&) = delete;
        ProbedParse& operator=(const ProbedParse&) = delete;

       private:
        const ParseConfig& cfg_;
    };

    void probe_intern_order() const {
        std::uint64_t digest = 0;
        for (std::size_t n = 0; n < intern_->entry_count(); ++n) {
            const std::uint32_t id = intern_->entry_id(n);
            digest = digest * dstd::hash::FNV1A_PRIME + id;
            digest = digest * dstd::hash::FNV1A_PRIME +
                     dstd::Hash<dstd::StringView>{}(intern_->resolve(id));
        }
        g_intern_order_digest.fetch_xor(digest);
    }

    static void probe_live() {
        const std::uint64_t live = memory::detail::Manager::get().stats().live;
        std::uint64_t peak = g_parse_peak_live.load();
        while (live > peak &&
               !g_parse_peak_live.compare_exchange_weak(peak, live)) {
        }
    }
#endif

    // The document's buffers go to the scratch pool, as the parser's do.
    static auto parse_refused(KeptParser& local, dstd::StringView line,
                              std::size_t capacity) {
        memory::detail::Scope scratch(parse_scratch_pool());
        local.make_way();
        if (!local.document) local.document.emplace();
        auto parsed = local.document->parse_in_place(line, capacity);
        local.record();
        return parsed;
    }

    // A line the DOM parser refuses is read on demand by `document`, in its
    // place among the other lines, so it is indexed and no other line is lost.
    static void parse_with(const ParseConfig& cfg, KeptParser& local,
                           Parsed& c) {
        json::RecordParser& parser = local.parser;
        dftracer::utils::dstd::StringIntern& intern =
            c.local ? *c.local : *cfg.intern;
        std::size_t total = c.buf->size();
        trace::strip_array_delimiters(c.buf->data(), total);
        c.buf->resize(total + simdjson::SIMDJSON_PADDING, '\0');
        trace::views::detail::DecodeHints hints;
        dftracer::utils::dstd::InternCache cache(intern);
        if (cfg.decoder == trace::index::Decoder::Path) {
            const trace::views::detail::DecodeOptions options{
                .record_schema = cfg.record_schema,
                .max_children = trace::views::detail::INDEX_MAX_CHILDREN,
                .hints = &hints,
                .skip_never_indexed = cfg.skip_never_indexed};
            trace::views::detail::DecodeHints refused_hints;
            trace::views::detail::DecodeOptions refused = options;
            refused.hints = &refused_hints;
            trace::parse_lines(
                parser, dstd::StringView(c.buf->data(), total),
                [&](simdjson::dom::element root, dstd::StringView line) {
                    if (!root.is_object()) return;
                    if (cfg.keep_lines) c.lines.push_back(line);
                    trace::views::detail::decode_record_into(
                        c.batch->append(), root, intern, options);
                },
                [&](dstd::StringView line, std::size_t capacity) {
                    auto parsed = parse_refused(local, line, capacity);
                    if (!parsed) {
                        ++c.dropped;
                        return;
                    }
                    json::Value& record = *parsed;
                    if (record.type() != json::Value::Type::Object) return;
                    trace::views::detail::decode_record_into(
                        c.batch->append(), record, intern, refused, &cache);
                    if (json::detail::ValueAccess::broken(record)) {
                        c.batch->discard_last();
                        ++c.dropped;
                        return;
                    }
                    if (cfg.keep_lines) c.lines.push_back(line);
                });
        } else {
            trace::views::detail::DecodeHints refused_hints;
            dstd::Optional<TableRowCheck> table;
            if (cfg.table) table.emplace(*cfg.table);
            trace::parse_lines(
                parser, dstd::StringView(c.buf->data(), total),
                [&](simdjson::dom::element root, dstd::StringView line) {
                    if (table) table->row(root);
                    if (!trace::views::detail::append_dftracer_record(
                            *c.batch, root, intern, cfg.needs_args,
                            cfg.capture_schema, hints, &cache, line))
                        return;
                    if (cfg.keep_lines) c.lines.push_back(line);
                    for (const auto& name : cfg.extra_fields)
                        trace::views::detail::capture_extra_field(
                            c.batch->events_mut().back(), root, intern, name,
                            cfg.needs_args);
                },
                [&](dstd::StringView line, std::size_t capacity) {
                    auto parsed = parse_refused(local, line, capacity);
                    if (!parsed) {
                        ++c.dropped;
                        return;
                    }
                    if (table) table->row(*parsed);
                    if (!trace::views::detail::append_dftracer_record(
                            *c.batch, *parsed, intern, cfg.needs_args,
                            cfg.capture_schema, refused_hints, &cache,
                            &cfg.extra_fields)) {
                        if (json::detail::ValueAccess::broken(*parsed))
                            ++c.dropped;
                        return;
                    }
                    if (cfg.keep_lines) c.lines.push_back(line);
                });
            if (table) c.table_rows = table->complete_rows();
        }
    }

    // A named coroutine with by-value parameters, not a capturing lambda
    // (CP.51): the task owns its configuration and parser. The driver owns the
    // chunk, as a result no one reads goes only after the scope has joined.
    static coro::CoroTask<void> parse_task(
        dstd::SharedPtr<const ParseConfig> cfg, Parsed* chunk,
        ParseGate* gate) {
        SlotGuard slot{gate};
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe = g_parse_probe.load()) probe(chunk->checkpoint_idx);
#endif
        parse_into(*cfg, *chunk);
        slot.release();
        co_return;
    }

    trace::views::detail::ScanUnit unit_of(const Parsed& c) const {
        trace::views::detail::ScanUnit unit;
        unit.file_path = file_path_;
        unit.index_path = index_path_;
        unit.checkpoint_idx = c.checkpoint_idx;
        unit.start_byte = c.chunk_begin;
        unit.end_byte = c.chunk_end;
        return unit;
    }

    bool ahead() const { return scope_ && gate_; }

    static constexpr std::size_t MAX_PIECES_HELD = 64;

    // Gives a flag back its value at the end of a block.
    struct Raised {
        explicit Raised(bool& flag) : flag_(&flag), was_(flag) { flag = true; }
        Raised(const Raised&) = delete;
        Raised& operator=(const Raised&) = delete;
        ~Raised() { *flag_ = was_; }

       private:
        bool* flag_;
        bool was_;
    };

    // A want that no file has room for, so the ladder runs to its end.
    static constexpr std::uint64_t EVERYTHING =
        std::numeric_limits<std::uint64_t>::max();

    // Releases what the file can until relief_.roomy(want). True when it is.
    // A step that found no room next to the parses in flight may find it once
    // they end, so the ladder then runs once more. The caller holds no room,
    // token or claim.
    coro::CoroTask<bool> release(std::uint64_t want = 0) {
        co_await run_ladder(want);
        if (error_) co_return false;
        if (relief_.roomy(want)) co_return true;
        // The mark alone is no reason to wait for the parses.
        if (in_flight_.empty() || (want != 0 && charge_->fits(want)))
            co_return false;
        co_await await_parses();
#if DFTRACER_UTILS_TEST_PROBES
        g_second_ladders.fetch_add(1, std::memory_order_relaxed);
#endif
        co_await run_ladder(want);
        co_return !error_ && relief_.roomy(want);
    }

    // The ladder: the steps in their order, up to the one that makes the room.
    coro::CoroTask<void> run_ladder(std::uint64_t want) {
        if (relief_.roomy(want)) co_return;
        buffers_->trim();
        trim_idle_parsers();
        if (relief_.roomy(want)) co_return;
        // The pieces after the one that steps now wait for it.
        if (in_step_)
            co_await drain_held();
        else
            co_await drain_all();
        if (error_ || relief_.roomy(want)) co_return;
        const Raised releasing(releasing_);
        auto released = co_await relief_.release_for(want, nullptr);
        if (!released) error_ = released.error();
    }

    // Ends every parse in flight, so its allowance closes. The pieces stay in
    // the queue and step in their turn. A parse waits for nothing but a worker,
    // and holds no claim or token that it still has to get, so this ends.
    coro::CoroTask<void> await_parses() {
        for (InFlight& piece : in_flight_) {
            if (piece.is_parsed) continue;
#if DFTRACER_UTILS_TEST_PROBES
            g_parses_awaited.fetch_add(1);
#endif
            co_await std::move(piece.parse);
            piece.is_parsed = true;
        }
    }

    // Writes the bloom run that waits. The run ends before a chunk that finds
    // no room, and the file releases what it can for that chunk here, since
    // the run holds the claim on the build. The room seen before the claim may
    // be gone under it, so a refused run counts, not that read: only a run
    // after the whole ladder may fail the file.
    coro::CoroTask<void> write_bloom_run() {
        while (bloom_ && bloom_->spill_pending() && !error_) {
            const std::uint64_t bytes = bloom_->next_run_bytes();
            if (charge_ && !charge_->fits(bytes)) co_await release(bytes);
            if (error_ || !bloom_->spill_pending()) co_return;
            const bool wrote = co_await bloom_->write_run(false);
            if (wrote) continue;
#if DFTRACER_UTILS_TEST_PROBES
            g_bloom_runs_refused.fetch_add(1, std::memory_order_relaxed);
#endif
            co_await release(EVERYTHING);
            if (error_ || !bloom_->spill_pending()) co_return;
            co_await bloom_->write_run(true);
        }
    }

    // The ladder at an edge past the mark. Then the file fits, or passes by
    // at most `allowance`, or the build ends with MemoryBudgetExceeded.
    coro::CoroTask<void> relieve(std::uint64_t allowance,
                                 dstd::StringView where) {
        const bool under = co_await release();
        if (under || error_) co_return;
        auto settled = charge_->settle(allowance, where);
        if (!settled) error_ = settled.error();
    }

    // The room of a unit of `bytes`, as unit_room() finds it. Sets error_ when
    // it does not.
    coro::CoroTask<FileCharge::Allowance> make_room(std::uint64_t bytes,
                                                    dstd::StringView unit) {
        auto room = co_await trace::index::unit_room(charge_.get(), bytes, unit,
                                                     nullptr);
        if (room) co_return std::move(*room);
        if (!error_) error_ = room.error();
        co_return FileCharge::Allowance{};
    }

    coro::CoroTask<void> step_folds(Parsed& c) {
        dropped_lines_ += c.dropped;
        table_rows_ += c.table_rows;
        const auto unit = unit_of(c);
        const trace::views::detail::FoldBatch batch{c.batch->events(), unit};
        for (auto* f : folds_) {
            if (f == agg_) {
                co_await step_agg(batch, 0);
            } else {
                auto stepped = f->step(batch);
                if (!stepped) error_ = stepped.error();
            }
            if (error_) co_return;
        }
        if (builders_)
            builders_->step(c.checkpoint_idx, c.lines, c.batch->events(),
                            *intern_);
    }

    // Steps the aggregation fold from event `at` on. A unit that stops it
    // waits here for its room, so the file fails only when nothing it could
    // release made some. No other fold steps.
    coro::CoroTask<void> step_agg(const trace::views::detail::FoldBatch& batch,
                                  std::size_t at) {
        while (!agg_->step_from(batch, at)) {
            auto ran = co_await agg_->run_stopped();
            if (!ran && !error_) error_ = ran.error();
            if (error_) co_return;
        }
    }

    // The rows and runs the folds put into the build after an in-order step,
    // so no worker blocks on the store.
    coro::CoroTask<void> stage_agg() {
        if (agg_ && agg_->drain_due()) co_await agg_->drain();
        co_await write_bloom_run();
    }

    // The folds see a parsed piece, in order.
    coro::CoroTask<void> step_parsed(dstd::UniquePtr<Parsed> piece) {
        {
            const Raised stepping(in_step_);
            if (!error_ && piece->local) co_await commit(*piece);
            if (!error_ && chained_)
                co_await step_ahead(std::move(piece));
            else if (!error_)
                co_await step_folds(*piece);
        }
        // The chains took the piece, and stage the rows of the aggregation.
        if (!piece) {
            co_await write_bloom_run();
            co_return;
        }
        buffers_->give(std::move(piece->batch));
        if (!error_) co_await stage_agg();
    }

    struct PieceRelease {
        coro::AsyncSemaphore* permits;
        FoldBufferPool* buffers;
        void operator()(Parsed* p) const {
            buffers->give(std::move(p->batch));
            dstd::UniquePtr<Parsed> owner(p);
            owner.reset();
            permits->release(1);
        }
    };

    // Each fold steps on its own chain of tasks, so it sees every batch in
    // order while the folds and this thread run at once.
    coro::CoroTask<void> step_ahead(dstd::UniquePtr<Parsed> done) {
        dropped_lines_ += done->dropped;
        table_rows_ += done->table_rows;
        if (builders_)
            builders_->step(done->checkpoint_idx, done->lines,
                            done->batch->events(), *intern_);
        if (!permits_) {
            permits_ = dstd::make_unique<coro::AsyncSemaphore>(MAX_PIECES_HELD);
            tails_.resize(folds_.size());
        }
        co_await permits_->acquire(1);
        // A stop gives a permit to wake this task, so it never waits here for
        // pieces that wait for it.
        while (stops_.stopped.load(std::memory_order_acquire)) {
            permits_->release(1);
            co_await drain_held();
            co_await permits_->acquire(1);
        }
        if (error_) {
            PieceRelease{permits_.get(), buffers_}(done.release());
            co_return;
        }
        dstd::SharedPtr<const Parsed> piece = dstd::adopt_shared_ptr(
            done.release(), PieceRelease{permits_.get(), buffers_});
        for (std::size_t i = 0; i < folds_.size(); ++i) {
            if (folds_[i] == bloom_) continue;
            dstd::Optional<coro::SpawnFuture<dstd::Result<void>>> prev =
                std::move(tails_[i]);
            tails_[i].reset();
            tails_[i].emplace(scope_->spawn_future(
                [fold = folds_[i], agg = folds_[i] == agg_ ? agg_ : nullptr,
                 stops = &stops_, permits = permits_.get(), piece,
                 unit = unit_of(*piece), prev = std::move(prev)]() mutable {
                    return agg ? agg_task(agg, stops, permits, std::move(piece),
                                          std::move(unit), std::move(prev))
                               : fold_task(fold, std::move(piece),
                                           std::move(unit), std::move(prev));
                }));
        }
        if (bloom_) co_await step_bloom(std::move(piece));
    }

    // The piece the aggregation fold stopped in, with the event it stopped at,
    // and the pieces that came after it. The tasks of the chain add to it one
    // after the other, and the driver takes it once they are done.
    struct AggStops {
        struct Piece {
            dstd::SharedPtr<const Parsed> parsed;
            trace::views::detail::ScanUnit unit;
            std::size_t at = 0;
        };
        std::atomic<bool> stopped{false};
        dstd::Vector<Piece> pieces;
    };

    // fold_task() for the aggregation fold, whose rows are staged here so no
    // worker blocks on the store. A task of a chain cannot release what other
    // folds hold, so a stop leaves its piece and the later ones to the driver.
    static coro::CoroTask<dstd::Result<void>> agg_task(
        trace::index::schemas::dft::agg::AggregationFold* agg, AggStops* stops,
        coro::AsyncSemaphore* permits, dstd::SharedPtr<const Parsed> c,
        trace::views::detail::ScanUnit unit,
        dstd::Optional<coro::SpawnFuture<dstd::Result<void>>> prev) {
        if (prev) {
            auto before = co_await std::move(*prev);
            if (!before) {
                c.reset();
                co_return before;
            }
        }
        const bool waits = stops->stopped.load(std::memory_order_relaxed);
        std::size_t at = 0;
        if (waits || !agg->step_from({c->batch->events(), unit}, at)) {
            stops->pieces.push_back({std::move(c), std::move(unit), at});
#if DFTRACER_UTILS_TEST_PROBES
            g_agg_parked.fetch_add(1, std::memory_order_relaxed);
#endif
            if (!waits) {
                stops->stopped.store(true, std::memory_order_release);
                permits->release(1);
            }
            co_return dstd::Result<void>{};
        }
        c.reset();
        if (agg->drain_due()) co_await agg->drain();
        co_return dstd::Result<void>{};
    }

    // Spawned frames are destroyed after their future completes, so a task
    // drops its piece itself: the last owner returns the permit to the driver.
    static coro::CoroTask<dstd::Result<void>> fold_task(
        trace::views::detail::Fold* fold, dstd::SharedPtr<const Parsed> c,
        trace::views::detail::ScanUnit unit,
        dstd::Optional<coro::SpawnFuture<dstd::Result<void>>> prev) {
        if (prev) {
            auto before = co_await std::move(*prev);
            if (!before) {
                c.reset();
                co_return before;
            }
        }
        auto stepped = fold->step({c->batch->events(), unit});
        c.reset();
        co_return stepped;
    }

    // The bloom fold's state is per checkpoint, so batches of different
    // checkpoints are observed at once; a batch waits for the batch of its
    // checkpoint before it. With spilling, the chunks a spill writes are
    // observed first.
    coro::CoroTask<void> step_bloom(dstd::SharedPtr<const Parsed> c) {
        const std::size_t cp = c->checkpoint_idx;
        const std::uint64_t lag = bloom_->spill_lag(cp);
        while (!bloom_steps_.empty() &&
               (bloom_steps_.size() >= MAX_PIECES_HELD ||
                (bloom_->spills() &&
                 bloom_steps_.front().checkpoint_idx + lag < cp)))
            co_await await_bloom_front();
        const auto unit = unit_of(*c);
        const auto lane = bloom_->open({c->batch->events(), unit}, lag);
        dstd::Optional<coro::SpawnFuture<void>> prev;
        if (!bloom_steps_.empty() && bloom_steps_.back().checkpoint_idx == cp) {
            prev.emplace(std::move(bloom_steps_.back().done));
            bloom_steps_.pop_back();
        }
        bloom_steps_.push_back(
            {cp, scope_->spawn_future([bloom = bloom_, lane, c = std::move(c),
                                       prev = std::move(prev)]() mutable {
                 return observe_task(bloom, lane, std::move(c),
                                     std::move(prev));
             })});
    }

    static coro::CoroTask<void> observe_task(
        trace::index::extensions::BloomFold* bloom,
        trace::index::extensions::BloomFold::Lane lane,
        dstd::SharedPtr<const Parsed> c,
        dstd::Optional<coro::SpawnFuture<void>> prev) {
        if (prev) co_await std::move(*prev);
        trace::views::detail::ScanUnit unit;
        unit.checkpoint_idx = c->checkpoint_idx;
        bloom->observe(lane, {c->batch->events(), unit});
        c.reset();
    }

    coro::CoroTask<void> await_bloom_front() {
        auto done = std::move(bloom_steps_.front().done);
        bloom_steps_.pop_front();
        co_await std::move(done);
    }

    // Awaits every chain, keeping the first error a fold step gave, and steps
    // the pieces that a stop left. Call when no observe() runs.
    coro::CoroTask<void> await_tails() {
        for (auto& tail : tails_) {
            if (!tail) continue;
            auto done = std::move(*tail);
            tail.reset();
            auto finished = co_await std::move(done);
            if (!finished && !error_) error_ = finished.error();
        }
        if (!stops_.stopped.load(std::memory_order_acquire)) co_return;
        // The permit that woke this task, or would have.
        co_await permits_->acquire(1);
        auto pieces = std::move(stops_.pieces);
        stops_.pieces.clear();
        stops_.stopped.store(false, std::memory_order_relaxed);
        const Raised stepping(in_step_);
        for (auto& piece : pieces) {
            if (!error_) {
                const trace::views::detail::FoldBatch batch{
                    piece.parsed->batch->events(), piece.unit};
                co_await step_agg(batch, piece.at);
            }
            piece.parsed.reset();
            if (!error_ && agg_->drain_due()) co_await agg_->drain();
        }
    }

    // Awaits every task in flight, so none outlives the driver. A step after
    // the first error is skipped.
    coro::CoroTask<void> drain_all() {
        while (!in_flight_.empty()) co_await step_oldest();
        while (!bloom_steps_.empty()) co_await await_bloom_front();
        co_await await_tails();
    }

    // Pieces come here in order. The value table turns at the first piece of
    // a new checkpoint once turn_due(), so a file holds the values of a few
    // checkpoints, not of all.
    coro::CoroTask<void> commit(Parsed& c) {
        if (!values_ || (c.checkpoint_idx > values_cp_ &&
                         turn_due(values_->intern.allocated_bytes())))
            co_await turn_values();
        if (c.checkpoint_idx > values_cp_) values_seen_ = values_new_ = 0;
        values_cp_ = std::max(values_cp_, c.checkpoint_idx);
        // The headroom covers the texts of a piece. A long line's do not fit
        // it, so they open their room before they are copied.
        FileCharge::Allowance room;
        const std::uint64_t texts = c.local->allocated_bytes();
        if (texts > PARSE_PIECE_BYTES) {
            room = co_await make_room(texts, "the texts of a long line");
            if (error_) co_return;
        }
        commit_ids(c);
    }

    // value_turn_due(), or the line a test sets.
    bool turn_due(std::uint64_t held) const noexcept {
#if DFTRACER_UTILS_TEST_PROBES
        if (const std::uint64_t probe =
                g_value_table_turn_bytes.load(std::memory_order_relaxed))
            return held >= probe;
#endif
        // A turn waits for the pieces parsed ahead, so only a file that
        // parses one piece at a time turns early.
        const bool alone = gate_ == nullptr || !gate_->spare_workers();
        return value_turn_due(held, charge_.get(), alone,
                              2 * values_new_ > values_seen_);
    }

#if DFTRACER_UTILS_TEST_PROBES
    void probe_edge() {
        if (charge_ && trace::index::audit::g_pool_audit.load())
            charge_->audit_pools();
        const std::uint64_t stray = g_stray_bytes.load();
        if (stray == 0 || !stray_.empty()) return;
        if (g_stray_child.load()) {
            stray_pool_ =
                intern_pool()->child("stray", memory::PoolKind::Scratch);
            memory::detail::Scope child(*stray_pool_);
            stray_.resize(stray, 's');
            return;
        }
        if (g_stray_general.load()) {
            memory::detail::Scope general(
                memory::detail::Manager::get().general());
            stray_.resize(stray, 's');
        } else {
            stray_.resize(stray, 's');
        }
    }
    memory::PoolHandle stray_pool_;
    dstd::String stray_;
#endif

    // The bloom fold copies the values it keeps by id, the plugin builders
    // end their granule, and a new table takes a free slot. The pieces that
    // name the old table free it.
    coro::CoroTask<void> turn_values() {
        if (values_) {
#if DFTRACER_UTILS_TEST_PROBES
            g_value_table_turns.fetch_add(1, std::memory_order_relaxed);
#endif
            while (!bloom_steps_.empty()) co_await await_bloom_front();
            if (bloom_) bloom_->keep_value_texts();
            if (builders_) builders_->close_granule();
            values_.reset();
        }
        constexpr std::size_t SLOTS =
            dftracer::utils::dstd::StringIntern::VALUE_SLOTS;
        for (bool drained = false;; drained = true) {
            for (std::size_t n = 0; n < SLOTS; ++n) {
                const std::size_t slot = (next_slot_ + n) % SLOTS;
                if (intern_->attached_values(slot) != nullptr) continue;
                values_ = dstd::make_shared<ValueTable>(*intern_, slot);
                next_slot_ = (slot + 1) % SLOTS;
                co_return;
            }
            if (drained) dstd::fatal("a file's value tables stayed in use");
            co_await drain_held();
        }
    }

    // A string gets the id of its first piece however the parses ran: keys
    // in the file's table, values in the value table, each in the order the
    // piece interned them.
    void commit_ids(Parsed& c) {
        auto& local = *c.local;
        remap_.assign(local.size(), 0);
        value_remap_.assign(local.size(), 0);
        const std::size_t had = values_->intern.entry_count();
        for (std::size_t n = 0; n < local.entry_count(); ++n) {
            const std::uint32_t id = local.entry_id(n);
            const std::uint8_t role = c.roles[id];
            if (role == 0) continue;
            const dstd::StringView text = local.resolve(id);
            if ((role & ROLE_KEY) != 0)
                remap_[id] = intern_->get_or_insert(text);
            if ((role & ROLE_VALUE) != 0) {
                value_remap_[id] =
                    dftracer::utils::dstd::StringIntern::value_id(
                        values_->slot, values_->intern.get_or_insert(text));
                ++values_seen_;
            }
        }
        values_new_ += values_->intern.entry_count() - had;
        for (auto& ev : c.batch->events_mut())
            trace::views::detail::remap_ids(ev, remap_, value_remap_);
        c.local.reset();
        c.roles = {};
        c.values = values_;
    }

    coro::CoroTask<void> drain_held() {
        while (!bloom_steps_.empty()) co_await await_bloom_front();
        co_await await_tails();
    }

    // A file with no piece parsing takes a slot by force, and its piece the
    // room make_room() finds. Another piece waits for a free worker, its own
    // bytes and its allowance, and steps the oldest parse while it has none.
    coro::CoroTask<Admit> admit_piece(std::uint64_t bytes) {
        for (;;) {
            Admit a;
            if (in_flight_.empty()) {
                const bool first = alive_.load(std::memory_order_acquire) == 0;
                if (first || gate_->try_piece(bytes, a.mem)) {
                    a.room = co_await make_room(bytes, "a parse piece");
                    if (error_) {
                        if (!first) gate_->drop_piece();
                        co_return Admit{};
                    }
                    a.extra = !first;
                    a.inline_ = !gate_->spare_workers();
                    gate_->take_slot();
                    co_return a;
                }
                co_await drain_held();
                continue;
            }
            if (gate_->spare_workers() && gate_->try_slot()) {
                if (gate_->try_piece(bytes, a.mem)) {
                    dstd::Optional<FileCharge::Allowance> room;
                    if (charge_) room = charge_->open(bytes);
                    if (!charge_ || room) {
                        if (room) a.room = std::move(*room);
                        a.extra = true;
                        a.inline_ = false;
                        co_return a;
                    }
                    a.mem = memory::Reservation{};
                    gate_->drop_piece();
                }
                gate_->give_slot();
            }
            co_await step_oldest();
        }
    }

    // Steps the folds with the oldest chunk in flight.
    coro::CoroTask<void> step_oldest() {
        // A stop of this wait must leave the piece in the queue for its parse.
        InFlight& oldest = in_flight_.front();
        if (!oldest.is_parsed) co_await std::move(oldest.parse);
        dstd::UniquePtr<Parsed> piece = std::move(oldest.piece);
        in_flight_.pop_front();
        chained_ = chained_ || ahead();
        co_await step_parsed(std::move(piece));
    }

    dstd::SharedPtr<const ParseConfig> config_;
    coro::Scope* scope_ = nullptr;
    ParseGate* gate_ = nullptr;
    // Once a piece goes to the fold chains every later piece follows it, so a
    // fold sees its pieces one at a time and in order.
    bool chained_ = false;
    std::atomic<std::size_t> alive_{0};
    dstd::Vector<std::uint32_t> remap_;
    dstd::Vector<std::uint32_t> value_remap_;
    // The table committed pieces put their values in, the highest checkpoint
    // committed into it, and the slot the next table tries first.
    dstd::SharedPtr<ValueTable> values_;
    std::size_t values_cp_ = 0;
    // Values the table took in this checkpoint, and how many were new.
    std::uint64_t values_seen_ = 0;
    std::uint64_t values_new_ = 0;
    std::size_t next_slot_ = 0;
    // A piece parsed ahead. Only its parse uses the piece until that is
    // awaited.
    struct InFlight {
        dstd::UniquePtr<Parsed> piece;
        coro::SpawnFuture<void> parse;
        bool is_parsed = false;
    };
    dstd::Deque<InFlight> in_flight_;
    struct BloomStep {
        std::size_t checkpoint_idx;
        coro::SpawnFuture<void> done;
    };
    dstd::Deque<BloomStep> bloom_steps_;
    trace::index::extensions::BloomFold* bloom_ = nullptr;
    trace::index::schemas::dft::agg::AggregationFold* agg_ = nullptr;
    dstd::UniquePtr<coro::AsyncSemaphore> permits_;
    dstd::Vector<dstd::Optional<coro::SpawnFuture<dstd::Result<void>>>> tails_;
    dstd::Optional<dstd::Error> error_;
    // Shared by every file of a build, so a slot keeps its capacity from file
    // to file.
    dstd::Optional<FoldBufferPool> own_buffers_{std::in_place};
    FoldBufferPool* buffers_ = &*own_buffers_;
    dftracer::utils::dstd::StringIntern* intern_;
    dstd::Vector<trace::views::detail::Fold*> folds_;
    trace::index::Decoder decoder_ = trace::index::Decoder::Dftracer;
    const trace::index::RecordSchema* record_schema_ = nullptr;
    bool needs_args_ = false;
    bool capture_schema_ = false;
    bool skip_never_indexed_ = true;
    dstd::String partial_;
    // The bytes of the carried line's new buffers since one last asked.
    std::uint64_t carry_unasked_ = 0;
    FoldRelief relief_;
    // The folds of the file release now, so a unit of theirs asks for no more.
    bool releasing_ = false;
    // A piece is on its way through the folds.
    bool in_step_ = false;
    std::size_t plain_offset_ = 0;
    dstd::Path file_path_;
    std::size_t dropped_lines_ = 0;
    // Set when line 1 of the file is a dftu.table header; its rows are then
    // checked as they are parsed.
    dstd::SharedPtr<const TableShape> table_;
    bool table_probed_ = false;
    std::size_t table_rows_ = 0;
    dstd::Path index_path_;
    dstd::Vector<dstd::String> extra_fields_;
    trace::index::extensions::ExtensionBuilders* builders_ = nullptr;
    dstd::SharedPtr<FileCharge> charge_;
    // What the string table held when the file was measured.
    std::uint64_t intern_base_ = 0;
    bool sealed_ = false;
    // Its pieces go back to buffers_ and permits_, so it goes before them.
    AggStops stops_;
    // The file's pool, which the parse and the folds run in.
    memory::Pool* state_pool_ = intern_pool();
};

}  // namespace dftracer::utils::trace::index::build

#endif  // DFTRACER_UTILS_TRACE_INDEX_BUILD_INDEX_FOLD_DRIVER_H
