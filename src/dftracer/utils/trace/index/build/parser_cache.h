// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_BUILD_PARSER_CACHE_H
#define DFTRACER_UTILS_TRACE_INDEX_BUILD_PARSER_CACHE_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/trace/parse_inflated.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::memory {
class Pool;
}  // namespace dftracer::utils::memory

namespace dftracer::utils::trace::index {
class FileCharge;
}  // namespace dftracer::utils::trace::index

namespace dftracer::utils::trace::index::build {

#if DFTRACER_UTILS_TEST_PROBES
/// RecordParsers created so far and the peak capacity bytes they held. For
/// tests.
inline std::atomic<std::uint64_t> g_parsers_created{0};
inline std::atomic<std::uint64_t> g_parser_peak_capacity{0};
inline std::atomic<std::uint64_t> g_parser_live_capacity{0};
/// Runs before the first parser given back adds the shutdown hook. For tests.
inline std::atomic<void (*)()> g_parser_hook_probe{nullptr};
#endif

/// The pool the record parsers of every thread keep their buffers in. An idle
/// parser outlives each build, so the pool lives for the process.
memory::Pool& parse_scratch_pool();

/// What a DOM parser of @p capacity bytes holds: its tape, its strings, the
/// index of its structural bytes and its containers. simdjson sizes them so.
constexpr std::uint64_t dom_parser_bytes(std::uint64_t capacity) noexcept {
    constexpr std::uint64_t CONTAINERS = std::uint64_t{10} << 10;
    return capacity == 0
               ? 0
               : 8 * capacity + 5 * capacity / 3 + 4 * capacity + CONTAINERS;
}

/// What an on-demand parser of @p capacity bytes holds: its strings and the
/// index of its structural bytes.
constexpr std::uint64_t document_bytes(std::uint64_t capacity) noexcept {
    return 5 * capacity / 3 + 4 * capacity;
}

/// A parser grown past this by a long line drops its buffers.
inline constexpr std::size_t PARSER_RETAIN_BYTES = 2 * trace::PARSE_BATCH_BYTES;

/// The most bytes the idle parsers of the process hold, about 37 of a batch.
/// No build is charged for them.
inline constexpr std::int64_t IDLE_PARSER_BYTES = std::int64_t{64} << 20;

/// A record parser kept across pieces and files. The parser library allocates
/// with the global new, outside every pool, and the rest goes to the scratch
/// pool, which no meter reads. So the parser counts its known sizes itself.
class KeptParser {
   public:
    KeptParser();
    ~KeptParser();
    KeptParser(const KeptParser&) = delete;
    KeptParser& operator=(const KeptParser&) = delete;

    json::RecordParser parser;
    // Made for the first line the DOM parser refuses.
    dstd::Optional<json::Document> document;

    /// Rounded up to a power of two so pieces of similar sizes do not each
    /// regrow it.
    void reserve(std::size_t bytes);
    /// Drops the buffers a long line grew, and the document.
    void release();
    /// The document is about to read a line the DOM parser refused: its
    /// buffers go first when a long line grew them, so the two never hold
    /// that line's share at once.
    void make_way();
    /// Counts what the parser holds now in the build that uses it.
    void record();
    std::int64_t bytes() const noexcept { return counted_; }

   private:
    friend class ParserLease;

    // The build a lease counts the parser in, null while it is idle.
    FileCharge* user_ = nullptr;
    std::int64_t counted_ = 0;
#if DFTRACER_UTILS_TEST_PROBES
    std::uint64_t held_ = 0;
#endif
};

/// A parser for one parse: an idle one, the thread's last when it is still
/// there, else a new one. The lease owns the parser, and its bytes count in
/// the build of @p user, or nowhere when that is null. The end of the lease
/// makes the parser idle, or frees it when the idle ones are at their bound.
/// @p user must outlive the lease.
class ParserLease {
   public:
    explicit ParserLease(FileCharge* user = nullptr);
    ~ParserLease();
    ParserLease(const ParserLease&) = delete;
    ParserLease& operator=(const ParserLease&) = delete;

    KeptParser& operator*() const noexcept { return *parser_; }

   private:
    dstd::UniquePtr<KeptParser> parser_;
};

/// The bytes of the parsers no lease holds.
std::uint64_t idle_parser_bytes() noexcept;

/// Frees the parsers no lease holds.
void trim_idle_parsers() noexcept;

}  // namespace dftracer::utils::trace::index::build

#endif  // DFTRACER_UTILS_TRACE_INDEX_BUILD_PARSER_CACHE_H
