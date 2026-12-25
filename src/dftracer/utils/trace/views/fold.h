// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_FOLD_H
#define DFTRACER_UTILS_TRACE_VIEWS_FOLD_H

#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/coverage.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view_scan.h>

#include <atomic>
#include <cstdint>
#include <mutex>

// The fold-fusion scan core; see the project_fold_fuse_architecture memory.
namespace dftracer::utils::trace::views::detail {

struct FoldBatch {
    dstd::Span<const FoldEvent> events;  // valid for the `step` call only
    const ScanUnit& unit;
    // Raw NDJSON lines, populated only when a wants_raw() fold is present, in
    // scan order. A raw fold parses these itself (arbitrary-JSON access); a
    // FoldEvent fold ignores them. Valid for the `step` call only.
    dstd::Span<const dstd::StringView> raw = {};
};

/// Per-worker keyed byte scratchpad so a producer fold can hand a derived value
/// to a later consumer fold in the same batch. Single-threaded, unlocked;
/// consume borrows the bytes until the next clear.
class FoldPortBus {
   public:
    void publish(std::uint64_t key, const void* data, std::uint32_t len);
    /// NULL if `key` was not published since the last clear.
    const void* consume(std::uint64_t key, std::uint32_t* out_size) const;
    void clear();
    /// The bytes published since the last clear.
    std::size_t size_bytes() const { return arena_.size(); }
    /// What reserve() of `added` bytes allocates.
    std::size_t reserve_room(std::size_t added) const {
        return added <= arena_.capacity() - arena_.size()
                   ? 0
                   : arena_.size() + added;
    }
    /// Takes `added` more bytes of publishes without a new allocation.
    void reserve(std::size_t added) { arena_.reserve(arena_.size() + added); }

    /// The batch as a frame after the last transforming fold, for every fold
    /// stepped after it in the same batch; unset until a fold rewrites it,
    /// and each later fold then reads this instead of the events.
    dstd::Optional<dftracer::utils::dataframe::DataFrame> frame;

   private:
    struct Entry {
        std::size_t offset;
        std::uint32_t len;
    };
    dstd::HashMap<std::uint64_t, Entry> index_;
    dstd::Vector<std::byte> arena_;
};

/// A push Sink over the fused scan, batch-grained so the virtual call amortizes
/// across the batch. A returning fold exposes a typed result the caller pulls
/// after fuse; a persisting fold writes inside finalize.
class Fold {
   public:
    virtual ~Fold() = default;

    /// The scan must already deliver what this fold needs; it is never widened
    /// to satisfy one.
    virtual bool accepts(const ScanShape& shape) const = 0;

    /// ORed across folds, so args are extracted only when some fold needs them.
    virtual bool needs_args() const { return false; }

    /// A fold that consumes FoldBatch::raw (raw NDJSON lines it parses itself)
    /// rather than the parsed FoldEvent stream. ORed across folds so the scan
    /// keeps raw lines when any is present.
    virtual bool wants_raw() const { return false; }

    /// A fold that reads FoldEvent::schema_leaves (every scalar leaf of the
    /// record, arbitrarily nested) for schemaless column discovery. ORed across
    /// folds; the scan enumerates leaves only when some fold asks, so the query
    /// path pays nothing.
    virtual bool wants_schema() const { return false; }

    /// Whether the fold reads the values at `never_index` paths. When no fold
    /// of a schema-capturing scan does, the path decoder records such a leaf
    /// in `schema_leaves` only and interns no value.
    virtual bool reads_never_indexed() const { return true; }

    /// Whether the fold reads fields it cannot name up front, so a
    /// path-decoded scan decodes every path for it. ORed across folds.
    virtual bool reads_every_field() const { return false; }

    /// Whether the fold reads metadata (`ph=4`) records. ORed across folds;
    /// when none does, the scan neither emits them nor reads chunks for them.
    virtual bool wants_metadata() const { return true; }

    /// Extra fields (top-level type/ph/id, or nested a.b/a[0]) this fold needs
    /// captured into each event beyond what the POD carries and beyond flat
    /// args (which needs_args() already covers). Merged with the plan's own
    /// captures.
    virtual dstd::Vector<dstd::String> extra_captures() const { return {}; }

    /// One per worker slot, folded lock-free, merged after the fan-out joins.
    virtual dstd::UniquePtr<Fold> slice() const = 0;

    virtual dstd::Result<void> step(const FoldBatch& batch) = 0;
    virtual void seal_unit(const ScanUnit& unit) = 0;
    virtual void drop_unit(const ScanUnit& unit) = 0;
    /// A unit the scan passes over unread (covered or pruned mid-scan).
    virtual void skip_unit(const ScanUnit&) {}
    virtual dstd::Result<void> merge(Fold& slice) = 0;

    /// `covered` bounds what a fold may claim. Returns false to persist
    /// nothing.
    virtual coro::CoroTask<dstd::Result<bool>> finalize(
        const CoverageSet& covered) = 0;

    /// The async task the last `step` produced, or null when synchronous; the
    /// driver awaits it before the next step. The fold keeps owning it.
    virtual coro::CoroTask<void>* take_pending() { return nullptr; }

    /// The fuse driver binds its per-worker bus so a fold may publish/consume
    /// per-batch values; folds that do not communicate ignore it.
    virtual void bind_port_bus(FoldPortBus*) {}
};

/// A Fold that keeps no per-unit state: sealing or dropping a unit does
/// nothing.
class UnitlessFold : public Fold {
   public:
    void seal_unit(const ScanUnit&) override {}
    void drop_unit(const ScanUnit&) override {}
};

/// Advisory, mutable narrowing state a running fuse() scan consults before
/// claiming each remaining unit: once populated, fuse_worker skips an
/// excluded file or checkpoint without decompressing it. This is the backing
/// state behind dataframe::Cursor::narrow() - a source (ViewSource's
/// streaming cursor) writes exclusions into it, computed with the same
/// bloom/dictionary chunk-pruning path gather_units uses for the static
/// prune, while the scan gather_units already started is still draining
/// `units`. Thread-safe: writers (the cursor's narrow() calls) and readers
/// (every fuse worker) run concurrently.
class DynamicPrune {
   public:
    /// Excludes every checkpoint of `file_path` from the remaining scan.
    void exclude_file(dstd::PathView file_path);
    /// Excludes `checkpoints` of `file_path`; merges into any prior
    /// exclusion for the same file.
    void exclude_checkpoints(dstd::PathView file_path,
                             dstd::Vector<std::uint64_t> checkpoints);
    bool is_excluded(dstd::PathView file_path,
                     std::uint64_t checkpoint_idx) const;
    /// Called by a fuse worker for each unit it skips because of this prune.
    void record_skip() { skipped_.fetch_add(1, std::memory_order_relaxed); }
    std::uint64_t skipped() const {
        return skipped_.load(std::memory_order_relaxed);
    }

   private:
    mutable std::mutex mu_;
    dstd::HashSet<dstd::String> excluded_files_;
    dstd::HashMap<dstd::String, dstd::HashSet<std::uint64_t>>
        excluded_checkpoints_;
    std::atomic<std::uint64_t> skipped_{0};
};

/// One traversal driving every fold with per-worker slices merged at the end.
/// `intern` is shared across workers and caller-owned; every fold must resolve
/// ids through it. Units `covered` already accounts for are skipped.
/// `dyn_prune` (optional), when non-null, is polled per unit so a cursor's
/// narrow() call mid-scan can still take effect on units not yet claimed.
/// `gate` (optional) holds one permit per unit a worker may claim; its owner
/// returns a permit as each unit's output is consumed, which bounds how far
/// claims run ahead of the oldest open unit. The first error of gather_units,
/// a unit read or a fold step ends the scan and is the result.
coro::CoroTask<dstd::Result<ExportStats>> fuse(
    const ViewPlan& plan, const ViewDefinition& vdef,
    dstd::Span<Fold* const> folds, dftracer::utils::dstd::StringIntern& intern,
    const CoverageSet* covered = nullptr, std::uint64_t limit = 0,
    DynamicPrune* dyn_prune = nullptr, coro::AsyncSemaphore* gate = nullptr);

/// Fields the scanner must capture into each event for this plan: the Field
/// group keys, computed inputs and aggregate fields that the POD does not
/// natively carry (b, type/ph, a.b, a[0]). Empty for a plain plan.
dstd::Vector<dstd::String> extra_capture_fields(const ViewPlan& plan);

/// Drops the captures named under `args.`, which decoded args already hold.
/// Keeps those that is_left_out_of_args names and `args.0`: args that are a
/// list are not decoded.
void drop_decoded_args(dstd::Vector<dstd::String>& names);

/// Order `names` so that a field is captured before an object that holds it.
/// The first value under a key is the one read, and an object can hold a second
/// value for the path of the field (`{"b.c": 1, "b": {"c": 2}}`).
void order_captures(dstd::Vector<dstd::String>& names);

/// Appends the fields pod_matches reads for `query`, if any.
void add_query_reads(const dstd::Optional<duql::Query>& query,
                     dstd::Vector<dstd::String>& out);

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_FOLD_H
