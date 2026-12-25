// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_CHUNK_VERIFIER_UTILITY_H
#define DFTRACER_UTILS_TRACE_CHUNK_VERIFIER_UTILITY_H

#include <dftracer/utils/coro/combinators.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>

namespace dftracer::utils::trace {

/**
 * @brief Input for chunk verification.
 */
template <typename ChunkType, typename MetadataType>
struct ChunkVerificationUtilityInput {
    dstd::Vector<ChunkType> chunks;
    dstd::Vector<MetadataType> metadata;

    ChunkVerificationUtilityInput() = default;

    ChunkVerificationUtilityInput(dstd::Vector<ChunkType> c,
                                  dstd::Vector<MetadataType> m)
        : chunks(std::move(c)), metadata(std::move(m)) {}

    static ChunkVerificationUtilityInput<ChunkType, MetadataType> from_chunks(
        dstd::Vector<ChunkType> c) {
        ChunkVerificationUtilityInput<ChunkType, MetadataType> input;
        input.chunks = std::move(c);
        return input;
    }

    ChunkVerificationUtilityInput<ChunkType, MetadataType>& with_metadata(
        dstd::Vector<MetadataType> m) {
        metadata = std::move(m);
        return *this;
    }

    bool operator==(
        const ChunkVerificationUtilityInput<ChunkType, MetadataType>& other)
        const {
        return chunks == other.chunks && metadata == other.metadata;
    }
};

/**
 * @brief Output from chunk verification.
 */
struct ChunkVerificationUtilityOutput {
    bool passed = false;
    std::uint64_t input_hash = 0;
    std::uint64_t output_hash = 0;
    dstd::String error_message;

    ChunkVerificationUtilityOutput() = default;

    static ChunkVerificationUtilityOutput success(std::uint64_t input_h,
                                                  std::uint64_t output_h) {
        ChunkVerificationUtilityOutput result;
        result.passed = true;
        result.input_hash = input_h;
        result.output_hash = output_h;
        return result;
    }

    static ChunkVerificationUtilityOutput failure(std::uint64_t input_h,
                                                  std::uint64_t output_h,
                                                  dstd::StringView error) {
        ChunkVerificationUtilityOutput result;
        result.passed = false;
        result.input_hash = input_h;
        result.output_hash = output_h;
        result.error_message = error;
        return result;
    }

    bool operator==(const ChunkVerificationUtilityOutput& other) const {
        return passed == other.passed && input_hash == other.input_hash &&
               output_hash == other.output_hash &&
               error_message == other.error_message;
    }
};

/**
 * @brief Generic chunk verifier that compares input and output events.
 *
 * @tparam ChunkType Type of chunks (e.g., ChunkResult)
 * @tparam MetadataType Type of metadata (e.g., FileMetadata)
 * @tparam EventType Type of events (e.g., @ref EventId)
 */
template <typename ChunkType, typename MetadataType, typename EventType>
class ChunkVerifierUtility {
   public:
    using InputHashFn =
        dstd::Function<std::uint64_t(const dstd::Vector<MetadataType>&)>;
    using EventCollectorFn =
        dstd::Function<dstd::Vector<EventType>(coro::Scope&, const ChunkType&)>;
    using EventHashFn =
        dstd::Function<std::uint64_t(const dstd::Vector<EventType>&)>;

   private:
    InputHashFn input_hasher_;
    EventCollectorFn event_collector_;
    EventHashFn event_hasher_;

   public:
    /**
     * @brief Construct verifier with hash and collection functions.
     *
     * @param input_hasher Function to compute hash from metadata
     * @param event_collector Function to collect events from chunks
     * @param event_hasher Function to compute hash from events
     */
    ChunkVerifierUtility(InputHashFn input_hasher,
                         EventCollectorFn event_collector,
                         EventHashFn event_hasher)
        : input_hasher_(std::move(input_hasher)),
          event_collector_(std::move(event_collector)),
          event_hasher_(std::move(event_hasher)) {}

    /**
     * @brief Verify that output chunks contain the same events as input.
     *
     * @param ctx Coroutine scope for async execution
     * @param input Verification input with chunks and metadata
     * @return Verification result with pass/fail and hashes
     */
    coro::CoroTask<ChunkVerificationUtilityOutput> operator()(
        coro::Scope& ctx,
        const ChunkVerificationUtilityInput<ChunkType, MetadataType>& input) {
        // Step 1: Compute input hash
        std::uint64_t input_hash = input_hasher_(input.metadata);

        // Spawn parallel event collection for each chunk
        const auto collect =
            [this,
             &ctx](ChunkType chunk) -> coro::CoroTask<dstd::Vector<EventType>> {
            co_return event_collector_(ctx, chunk);
        };
        const coro::ParallelOptions all{.max_in_flight = input.chunks.size()};
        auto collecting = coro::parallel_map(input.chunks, collect, all);
        auto chunk_results = co_await std::move(collecting);

        // Flatten results
        dstd::Vector<EventType> output_events;
        for (auto& events : chunk_results) {
            output_events.insert(output_events.end(),
                                 std::make_move_iterator(events.begin()),
                                 std::make_move_iterator(events.end()));
        }

        // Step 5: Sort events for consistent hashing
        std::sort(output_events.begin(), output_events.end());

        // Step 6: Compute output hash
        std::uint64_t output_hash = event_hasher_(output_events);

        // Step 7: Compare hashes
        if (input_hash == output_hash) {
            co_return ChunkVerificationUtilityOutput::success(input_hash,
                                                              output_hash);
        } else {
            co_return ChunkVerificationUtilityOutput::failure(
                input_hash, output_hash,
                "Hash mismatch: input and output events differ");
        }
    }
};

}  // namespace dftracer::utils::trace

#endif  // DFTRACER_UTILS_TRACE_CHUNK_VERIFIER_UTILITY_H
