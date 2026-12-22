// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg_spill.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/spill.h>  // spill::Dir
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <utility>

namespace dftracer::utils::dataframe {
namespace {

/// Groups merged before a chunk is finalized and released. Bounds the drain
/// peak to one chunk of partial state plus the finalized rows so far.
constexpr std::int64_t AGG_SPILL_CHUNK_GROUPS = 4096;

/// Ops whose finalized column is List/Struct. concat_columns cannot rejoin a
/// nested column, so a state holding one of these finalizes in a single call
/// instead of in chunks.
bool op_is_nested(AggOp op) {
    return op == AggOp::Hist || op == AggOp::Sample ||
           op == AggOp::ListSorted || op == AggOp::TopK ||
           op == AggOp::BottomK || op == AggOp::ApproxTopK;
}

// A key-ordered stream of single-group states, so the drain merge is a k-way
// merge over readers however the groups are stored.
class GroupSource {
   public:
    virtual ~GroupSource() = default;
    virtual bool valid() const = 0;
    virtual const AggState& state() const = 0;
    virtual dstd::Result<void> advance() = 0;
};

class RunSource : public GroupSource {
   public:
    static dstd::Result<dstd::UniquePtr<GroupSource>> open(
        dstd::CStringView path, std::size_t group_fixed) {
        auto reader = spill::AggRunReader::open(path, group_fixed);
        if (!reader) return reader.error();
        return dstd::UniquePtr<GroupSource>(
            dstd::make_unique<RunSource>(std::move(*reader)));
    }
    explicit RunSource(dstd::UniquePtr<spill::AggRunReader> reader)
        : reader_(std::move(reader)) {}
    bool valid() const override { return reader_->valid(); }
    const AggState& state() const override { return reader_->state(); }
    dstd::Result<void> advance() override { return reader_->advance(); }

   private:
    dstd::UniquePtr<spill::AggRunReader> reader_;
};

// The still-live state, read in key order without mutating (and so without
// copying) it: the groups are visited through a sorted index.
class LiveSource : public GroupSource {
   public:
    explicit LiveSource(const AggState& live) : live_(&live) {
        order_.resize(static_cast<std::size_t>(agg_group_count(live)));
        std::iota(order_.begin(), order_.end(), std::int64_t{0});
        std::sort(order_.begin(), order_.end(),
                  [&](std::int64_t a, std::int64_t b) {
                      return agg_key_cmp(live, a, live, b) < 0;
                  });
        step();
    }
    bool valid() const override { return valid_; }
    const AggState& state() const override { return *cur_; }
    dstd::Result<void> advance() override {
        step();
        return {};
    }

   private:
    void step() {
        if (at_ >= order_.size()) {
            valid_ = false;
            return;
        }
        cur_ = agg_extract_group(*live_, order_[at_++]);
        valid_ = true;
    }

    const AggState* live_;
    dstd::Vector<std::int64_t> order_;
    std::size_t at_ = 0;
    AggStatePtr cur_;
    bool valid_ = false;
};

}  // namespace

struct AggSpiller::Impl {
    std::uint64_t budget = 0;
    dstd::Vector<dstd::SharedPtr<spill::Dir>> dirs;
    dstd::Vector<dstd::Path> runs;
    int next_id = 0;

    dstd::Result<dstd::Path> new_run_path() {
        if (dirs.empty()) {
            auto dir = spill::Dir::create();
            if (!dir) return dir.error();
            dirs.push_back(std::move(*dir));
        }
        runs.push_back(dirs.back()->run_path(next_id++));
        return runs.back();
    }
};

AggSpiller::AggSpiller(std::uint64_t budget)
    : impl_(dstd::make_unique<Impl>()) {
    impl_->budget = memory::resolve_spill_budget(budget);
}
AggSpiller::~AggSpiller() = default;
AggSpiller::AggSpiller(AggSpiller&&) noexcept = default;
AggSpiller& AggSpiller::operator=(AggSpiller&&) noexcept = default;

std::size_t AggSpiller::runs() const { return impl_->runs.size(); }

dstd::Result<bool> AggSpiller::maybe_spill(AggStatePtr& state) {
    if (!state || impl_->budget == memory::NO_SPILL_BUDGET) return false;
    if (agg_approx_bytes(*state) <= impl_->budget) return false;
    dstd::Vector<AggSpec> specs = agg_specs(*state);
    auto path = impl_->new_run_path();
    if (!path) return path.error();
    auto written = spill::write_agg_run(*state, *path);
    if (!written) {
        impl_->dirs.back()->remove_run(impl_->runs.back());
        impl_->runs.pop_back();
        return written.error();
    }
    DFTRACER_UTILS_LOG_DEBUG(
        "Aggregation spilled run {} ({} groups) past the {} byte budget",
        impl_->next_id - 1, static_cast<long long>(agg_group_count(*state)),
        static_cast<unsigned long long>(impl_->budget));
    state = agg_new(std::move(specs));
    return true;
}

void AggSpiller::adopt(AggSpiller& other) {
    for (auto& d : other.impl_->dirs) impl_->dirs.push_back(std::move(d));
    for (auto& r : other.impl_->runs) impl_->runs.push_back(std::move(r));
    other.impl_->dirs.clear();
    other.impl_->runs.clear();
    // A future run of ours must not reuse an adopted id in the shared dir.
    impl_->next_id = static_cast<int>(impl_->runs.size());
}

dstd::Result<DataFrame> AggSpiller::drain(
    const AggState& live, dstd::Span<const dstd::String> key_names) const {
    if (impl_->runs.empty()) {
        DataFrame whole = agg_finalize(live, key_names);
        if (dstd::Result<void> checked = agg_check(live); !checked)
            return checked.error();
        return whole;
    }

    const dstd::Vector<AggSpec> specs = agg_specs(live);
    const bool nested =
        std::any_of(specs.begin(), specs.end(),
                    [](const AggSpec& s) { return op_is_nested(s.op); });
    const std::int64_t chunk = nested ? std::numeric_limits<std::int64_t>::max()
                                      : AGG_SPILL_CHUNK_GROUPS;

    const std::size_t group_fixed =
        dstd::bits::add_sat(agg_empty_bytes(specs), agg_group_bytes(specs));
    // Every run is open at once, so under the hard cap the readers of all
    // runs, each with its read buffer, are asked first. Each reader asks for
    // the state it reads itself, and that state stays in the heap until the
    // next one replaces it.
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        const std::size_t need = dstd::bits::mul_sat(
            impl_->runs.size(), sizeof(spill::AggRunReader));
        room = memory::detail::current_pool().try_reserve(need);
        if (!room)
            return dstd::Unexpected(
                dstd::Error::from_format<"agg spill: no memory for {} bytes "
                                         "to read the runs">(
                    dstd::Condition::OutOfMemory, need));
    }
    dstd::Vector<dstd::UniquePtr<GroupSource>> sources;
    sources.reserve(impl_->runs.size() + 1);
    for (const dstd::Path& path : impl_->runs) {
        auto source = RunSource::open(path, group_fixed);
        if (!source) return source.error();
        sources.push_back(std::move(*source));
    }
    room.release();
    sources.push_back(dstd::make_unique<LiveSource>(live));

    dstd::Vector<DataFrame> parts;
    AggStatePtr merged = agg_new(specs);
    std::int64_t in_chunk = 0;
    for (;;) {
        int best = -1;
        for (std::size_t i = 0; i < sources.size(); ++i) {
            if (!sources[i]->valid()) continue;
            if (best < 0 ||
                agg_key_cmp(sources[i]->state(), 0,
                            sources[static_cast<std::size_t>(best)]->state(),
                            0) < 0)
                best = static_cast<int>(i);
        }
        if (best < 0) break;
        // Snapshot the winning key: advancing its own source mid-loop would
        // otherwise mutate the state the remaining comparisons read.
        const AggStatePtr win = agg_extract_group(
            sources[static_cast<std::size_t>(best)]->state(), 0);
        for (auto& src : sources) {
            if (!src->valid()) continue;
            if (agg_key_cmp(src->state(), 0, *win, 0) != 0) continue;
            agg_merge(*merged, src->state());
            auto advanced = src->advance();
            if (!advanced) return advanced.error();
        }
        if (++in_chunk >= chunk) {
            parts.push_back(agg_finalize(*merged, key_names));
            if (dstd::Result<void> checked = agg_check(*merged); !checked)
                return checked.error();
            merged = agg_new(specs);
            in_chunk = 0;
        }
    }
    if (in_chunk > 0 || parts.empty()) {
        parts.push_back(agg_finalize(*merged, key_names));
        if (dstd::Result<void> checked = agg_check(*merged); !checked)
            return checked.error();
    }
    if (parts.size() == 1) return std::move(parts.front());

    dstd::Vector<const DataFrame*> refs;
    refs.reserve(parts.size());
    for (const DataFrame& p : parts) refs.push_back(&p);
    return concat(refs);
}

}  // namespace dftracer::utils::dataframe
