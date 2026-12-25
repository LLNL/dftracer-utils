// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H
#define DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/queue.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

namespace dftracer::utils::common {

/// Sorts fixed-size records that do not fit in memory. Records are buffered up
/// to `budget_bytes`; a full buffer is sorted and written as a run to a
/// @ref SpillFile, and drain() or next() merges the runs. Input that fits the
/// budget never touches disk. The merge reads each run through a buffer sized
/// so that all of them together stay within `budget_bytes` (down to 64 records
/// per run). `Less` must be a strict total order for a deterministic result;
/// equal records come out run by run. A record has no padding bytes (checked at
/// compile time). Not thread-safe. Errors are @ref SpillFile's.
template <class Rec, class Less>
class ExternalSorter {
    static_assert(std::is_trivially_copyable_v<Rec>);
    static_assert(std::has_unique_object_representations_v<Rec>,
                  "records go to disk as raw bytes, so they must have no "
                  "padding; add an explicit zeroed pad member");

   public:
    ExternalSorter(Less less, std::uint64_t budget_bytes)
        : less_(std::move(less)),
          cap_(std::max<std::size_t>(1, budget_bytes / sizeof(Rec))) {}

    dstd::Result<void> add(const Rec& r) {
        if (buf_.size() == buf_.capacity())
            buf_.reserve(std::min(
                cap_, std::max<std::size_t>(1024, buf_.capacity() * 2)));
        buf_.push_back(r);
        if (buf_.size() >= cap_) return flush();
        return {};
    }

    /// Sorts `run` and writes it as a run of its own, then clears it, for a
    /// caller that fills buffers on several threads. Calls of add_run() may
    /// overlap each other, not add() or drain().
    dstd::Result<void> add_run(dstd::Vector<Rec>& run) {
        std::sort(run.begin(), run.end(), less_);
        SpillFile* file = nullptr;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (!file_) {
                auto created = SpillFile::create();
                if (!created) return dstd::Unexpected(created.error());
                file_ = std::move(*created);
            }
            file = file_.get();
        }
        auto at = file->append(run.data(), run.size() * sizeof(Rec));
        if (!at) return dstd::Unexpected(at.error());
        {
            std::lock_guard<std::mutex> lock(mu_);
            runs_.push_back({*at, run.size()});
        }
        run.clear();
        return {};
    }

    std::size_t runs() const noexcept { return runs_.size(); }

    /// Whether the merge of the records added so far stays within
    /// `budget_bytes`: false once 64 records of each run pass it.
    bool merge_fits() const noexcept {
        const std::size_t last = buf_.empty() ? 0 : 1;
        return runs_.empty() || runs_.size() + last <= cap_ / MIN_CHUNK;
    }

    /// Whether a sorter of `budget_bytes` can merge the runs of `bytes` of
    /// records given to add().
    static constexpr bool merge_fits(std::uint64_t bytes,
                                     std::uint64_t budget_bytes) noexcept {
        const std::uint64_t cap = budget_bytes / sizeof(Rec);
        return cap != 0 && bytes / sizeof(Rec) / cap < cap / MIN_CHUNK;
    }

    /// Calls `f(const Rec&)` for every record in order. One-shot.
    template <class F>
    dstd::Result<void> drain(F&& f) {
        auto done = advance([&](const Rec& r) {
            f(r);
            return true;
        });
        dstd::Vector<Rec>().swap(buf_);
        return done;
    }

    /// Writes the next records in order to `out` and returns how many, fewer
    /// than it holds only after the last one. No add() may follow the first
    /// call.
    dstd::Result<std::size_t> next(dstd::Span<Rec> out) {
        std::size_t n = 0;
        if (out.empty()) return n;
        auto done = advance([&](const Rec& r) {
            out[n++] = r;
            return n < out.size();
        });
        if (!done) return dstd::Unexpected(done.error());
        return n;
    }

   private:
    static constexpr std::size_t MIN_CHUNK = 64;

    struct Run {
        std::uint64_t offset;
        std::uint64_t count;
    };

    struct Reader {
        dstd::Vector<Rec> buf;
        std::size_t pos = 0;
        std::uint64_t next = 0;
    };

    struct After {
        const ExternalSorter* s;
        bool operator()(std::size_t a, std::size_t b) const {
            const Rec& x = s->readers_[a].buf[s->readers_[a].pos];
            const Rec& y = s->readers_[b].buf[s->readers_[b].pos];
            if (s->less_(x, y)) return false;
            if (s->less_(y, x)) return true;
            return a > b;
        }
    };

    dstd::Result<void> flush() {
        std::sort(buf_.begin(), buf_.end(), less_);
        if (!file_) {
            auto created = SpillFile::create();
            if (!created) return dstd::Unexpected(created.error());
            file_ = std::move(*created);
        }
        auto at = file_->append(buf_.data(), buf_.size() * sizeof(Rec));
        if (!at) return dstd::Unexpected(at.error());
        runs_.push_back({*at, buf_.size()});
        buf_.clear();
        return {};
    }

    /// 1 when a chunk was read, 0 at the end of the run.
    dstd::Result<bool> refill(std::size_t run) {
        const std::size_t chunk = std::max(MIN_CHUNK, cap_ / runs_.size());
        const Run& r = runs_[run];
        Reader& rd = readers_[run];
        if (rd.next >= r.count) return false;
        const std::size_t n = static_cast<std::size_t>(
            std::min<std::uint64_t>(chunk, r.count - rd.next));
        rd.buf.resize(n);
        auto got = file_->read(r.offset + rd.next * sizeof(Rec), rd.buf.data(),
                               n * sizeof(Rec));
        if (!got) return dstd::Unexpected(got.error());
        rd.next += n;
        rd.pos = 0;
        return true;
    }

    dstd::Result<void> open() {
        opened_ = true;
        if (runs_.empty()) {
            std::sort(buf_.begin(), buf_.end(), less_);
            return {};
        }
        if (!buf_.empty()) {
            auto flushed = flush();
            if (!flushed) return flushed;
        }
        dstd::Vector<Rec>().swap(buf_);
        readers_.resize(runs_.size());
        for (std::size_t i = 0; i < runs_.size(); ++i) {
            auto more = refill(i);
            if (!more.has_value()) return dstd::Unexpected(more.error());
            if (*more) heap_.push(i);
        }
        return {};
    }

    /// Gives `f` the next records in order until it returns false.
    template <class F>
    dstd::Result<void> advance(F&& f) {
        if (!opened_) {
            auto opened = open();
            if (!opened) return opened;
        }
        if (runs_.empty()) {
            while (at_ < buf_.size() && f(std::as_const(buf_[at_++]))) {
            }
            return {};
        }
        bool wanted = true;
        while (wanted && !heap_.empty()) {
            const std::size_t i = heap_.top();
            heap_.pop();
            Reader& rd = readers_[i];
            wanted = f(std::as_const(rd.buf[rd.pos]));
            if (++rd.pos < rd.buf.size()) {
                heap_.push(i);
                continue;
            }
            auto more = refill(i);
            if (!more.has_value()) return dstd::Unexpected(more.error());
            if (*more)
                heap_.push(i);
            else
                dstd::Vector<Rec>().swap(rd.buf);
        }
        return {};
    }

    Less less_;
    std::size_t cap_;
    dstd::Vector<Rec> buf_;
    dstd::Vector<Run> runs_;
    // The merge: the runs with a record left, the least one on top.
    dstd::Vector<Reader> readers_;
    dstd::PriorityQueue<std::size_t, After> heap_{After{this}};
    std::size_t at_ = 0;
    bool opened_ = false;
    dstd::UniquePtr<SpillFile> file_;
    std::mutex mu_;
};

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_EXTERNAL_SORT_H
