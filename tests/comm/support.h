// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_COMM_SUPPORT_H
#define DFTRACER_UTILS_TESTS_COMM_SUPPORT_H

// Helpers shared by the comm tests: a rank runner, an executor that only
// queues, byte buffers and the clock the deadlines use.

#include <dftracer/utils/comm/backend/messaging.h>
#include <dftracer/utils/comm/channel.h>
#include <dftracer/utils/comm/codec.h>
#include <dftracer/utils/comm/group.h>
#include <dftracer/utils/comm/op.h>
#include <dftracer/utils/coro/detail/parked.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <task_result.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <thread>
#include <utility>

namespace dftu_comm_test {

using dftracer::utils::coro::CoroTask;
using dftracer::utils::coro::Scope;
using dftracer::utils::dstd::Error;
using dftracer::utils::dstd::Optional;
using dftracer::utils::dstd::Result;
using dftracer::utils::dstd::Span;
using dftracer::utils::dstd::StringView;
using dftracer::utils::dstd::Vector;

/// What a rank body of check_world and run_world gives back.
using RankTask = CoroTask<Result<void>>;

/// A deadline that a call of a healthy test never reaches.
inline constexpr std::uint64_t LONG_NS = 20'000'000'000ull;

/// A deadline @p ns nanoseconds from now, in the unit of the deadlines.
inline std::uint64_t deadline_after(std::uint64_t ns) noexcept {
    return dftracer::utils::dstd::steady_now_ns() + ns;
}

/// Call options whose deadline is @p ns nanoseconds from now.
inline dftracer::utils::comm::CallOpts within(std::uint64_t ns) noexcept {
    dftracer::utils::comm::CallOpts opts;
    opts.deadline_ns = deadline_after(ns);
    return opts;
}

/// A local communicator of @p ranks ranks on @p exec.
inline dftracer::utils::comm::Communicator make_communicator(
    std::uint32_t ranks, dftracer::utils::coro::Executor& exec) {
    auto started =
        dftracer::utils::comm::Communicator::start_local(ranks, exec);
    REQUIRE(started.has_value());
    return std::move(*started);
}

using Bytes = Vector<std::byte>;

inline Span<std::byte> view(Bytes& bytes) {
    return Span<std::byte>(bytes.data(), bytes.size());
}

inline Span<const std::byte> cview(const Bytes& bytes) {
    return Span<const std::byte>(bytes.data(), bytes.size());
}

inline bool same(Span<const std::byte> a, Span<const std::byte> b) {
    return a.size() == b.size() &&
           (a.empty() || std::memcmp(a.data(), b.data(), a.size()) == 0);
}

/// True when @p error names @p text.
inline bool has_text(const Error& error, StringView text) {
    return error.message().find(text) != StringView::npos;
}

/// How many times @p error names @p text.
inline std::size_t count_text(const Error& error, StringView text) {
    const StringView message = error.message();
    const StringView needle = text;
    std::size_t count = 0;
    std::size_t at = message.find(needle);
    while (at != StringView::npos) {
        ++count;
        at = message.find(needle, at + needle.size());
    }
    return count;
}

/// Checks that @p error names one group and each of @p texts.
inline void check_group_error(const Error& error,
                              Span<const StringView> texts) {
    for (const StringView text : texts) {
        INFO(dftracer::utils::dstd::String(text));
        CHECK(has_text(error, text));
    }
    CHECK(count_text(error, "group ") == 1);
}

/// An executor that only queues, so a test thread decides when a woken
/// coroutine runs and on which thread. It registers parked waiters, as a
/// shutting-down executor reaches them.
struct QueueExecutor : dftracer::utils::coro::Executor {
    void post(std::coroutine_handle<> handle) noexcept override {
        if (!handle) return;
        std::lock_guard<std::mutex> lock(mutex);
        ready.push_back(handle);
        posted.fetch_add(1, std::memory_order_relaxed);
    }

    /// Runs the queued handles, then the handles they post.
    void run() {
        for (;;) {
            std::coroutine_handle<> handle;
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (ready.empty()) break;
                handle = ready.front();
                ready.erase(ready.begin());
            }
            if (!handle.done()) {
                dftracer::utils::coro::resume_on(*this, handle);
            }
        }
        dftracer::utils::coro::drain_thread_local_destroys();
    }

    std::size_t queued() {
        std::lock_guard<std::mutex> lock(mutex);
        return ready.size();
    }

    dftracer::utils::coro::detail::ParkNode* park(
        void* waiter,
        dftracer::utils::coro::detail::ParkCancelFn cancel) noexcept override {
        return registry.park(waiter, cancel);
    }

    void unpark(
        dftracer::utils::coro::detail::ParkNode* node) noexcept override {
        registry.unpark(node);
    }

    void wake_cancelled() noexcept override {
        if (registry.cancel_requested_waiters())
            dftracer::utils::coro::detail::sweep_later(this);
    }

    /// Wakes every parked waiter, as a shutdown does.
    void cancel_all() noexcept { registry.cancel_all(); }

    /// Waiters parked here now.
    std::size_t parked() const noexcept { return registry.size(); }

    std::mutex mutex;
    Vector<std::coroutine_handle<>> ready;
    std::atomic<int> posted{0};
    dftracer::utils::coro::detail::ParkRegistry registry;
};

/// Runs `body(rank)` for every rank at once on @p rt, blocks until they end,
/// and gives the error each rank ended with, if any.
template <class Body>
Vector<Optional<Error>> run_ranks(dftracer::utils::Runtime& rt,
                                  std::uint32_t ranks, Body body) {
    Vector<Optional<Error>> errors(ranks);
    auto driver = dftracer::utils::coro::with_scope(
        [ranks, &body, &errors](Scope& scope) -> CoroTask<void> {
            for (std::uint32_t rank = 0; rank < ranks; ++rank) {
                scope.spawn([&body, &errors, rank]() -> CoroTask<void> {
                    auto outcome = co_await body(rank);
                    if (!outcome) errors[rank] = std::move(outcome).error();
                });
            }
            co_return;
        });
    auto result = rt.block_on(std::move(driver));
    dftu_utils_test::ok(std::move(result));
    return errors;
}

/// run_ranks over every rank of @p communicator, giving @p body the world
/// group of the rank and the rank.
template <class Body>
Vector<Optional<Error>> run_world(
    dftracer::utils::Runtime& rt,
    dftracer::utils::comm::Communicator& communicator, Body body) {
    return run_ranks(rt, communicator.size(),
                     [&communicator, &body](std::uint32_t rank) {
                         return body(communicator.world(rank), rank);
                     });
}

/// A runtime of four threads and a local communicator on it.
struct World {
    explicit World(std::uint32_t ranks)
        : communicator(make_communicator(ranks, *rt.executor())) {}

    template <class Body>
    Vector<Optional<Error>> run(Body body) {
        return run_world(rt, communicator, std::move(body));
    }

    dftracer::utils::Runtime rt{4};
    dftracer::utils::comm::Communicator communicator;
};

/// Runs `body(group, rank)` on every rank of a fresh local world of @p ranks
/// ranks and checks that no rank ended with an error.
template <class Body>
void check_world(std::uint32_t ranks, Body body) {
    World world(ranks);
    auto errors = world.run(std::move(body));
    for (std::uint32_t rank = 0; rank < ranks; ++rank) {
        CHECK_FALSE(errors[rank].has_value());
    }
}

/// One barrier of @p group.
inline CoroTask<Result<void>> barrier_once(dftracer::utils::comm::Group group,
                                           std::uint32_t) {
    auto outcome = co_await group.barrier();
    co_return outcome;
}

/// Yields this coroutine until @p flag holds.
inline CoroTask<void> wait_flag(std::atomic<bool>& flag) {
    bool waiting = true;
    while (waiting) {
        co_await dftracer::utils::coro::yield();
        waiting = !flag.load(std::memory_order_acquire);
    }
}

/// Yields this coroutine until @p counter reaches @p wanted.
inline CoroTask<void> wait_count(std::atomic<int>& counter, int wanted) {
    bool waiting = true;
    while (waiting) {
        co_await dftracer::utils::coro::yield();
        waiting = counter.load(std::memory_order_acquire) < wanted;
    }
}

/// Spins on @p holds until it is true, and gives false when @p limit passes:
/// the limit is only a net against a hang, never the thing a test waits for.
template <class Pred>
bool spin_until(Pred holds,
                std::chrono::seconds limit = std::chrono::seconds(20)) {
    const auto stop = dftracer::utils::dstd::steady_now() + limit;
    while (!holds()) {
        if (dftracer::utils::dstd::steady_now() >= stop) return false;
        std::this_thread::yield();
    }
    return true;
}

/// Passes every call on to the messaging it wraps. A subclass overrides the
/// calls it changes.
class ForwardingMessaging : public dftracer::utils::comm::backend::Messaging {
   public:
    explicit ForwardingMessaging(dftracer::utils::dstd::SharedPtr<
                                 dftracer::utils::comm::backend::Messaging>
                                     inner)
        : inner_(std::move(inner)) {}

    dftracer::utils::comm::backend::OpId send(
        const dftracer::utils::comm::backend::MessageKey& key,
        dftracer::utils::comm::backend::Payload payload,
        dftracer::utils::comm::backend::StreamOpts opts,
        SendDone done) override {
        return inner_->send(key, std::move(payload), opts, std::move(done));
    }

    dftracer::utils::comm::backend::OpId recv(
        const dftracer::utils::comm::backend::MessageKey& key,
        RecvDone done) override {
        return inner_->recv(key, std::move(done));
    }

    dftracer::utils::comm::backend::OpId recv_any_source(
        const dftracer::utils::comm::backend::MessageKey& key,
        std::uint32_t senders, RecvFromDone done) override {
        return inner_->recv_any_source(key, senders, std::move(done));
    }

    dftracer::utils::comm::backend::OpId recv_into(
        const dftracer::utils::comm::backend::MessageKey& key,
        std::uint32_t senders, dftracer::utils::dstd::Span<std::byte> buffer,
        RecvIntoDone done) override {
        return inner_->recv_into(key, senders, buffer, std::move(done));
    }

    bool cancel(const dftracer::utils::comm::backend::MessageKey& key,
                dftracer::utils::comm::backend::OpId op,
                dftracer::utils::dstd::Error why) override {
        return inner_->cancel(key, op, std::move(why));
    }

    void close(const dftracer::utils::comm::backend::MessageKey& key) override {
        inner_->close(key);
    }

    void abort(std::uint64_t group, dftracer::utils::dstd::Error why) override {
        inner_->abort(group, std::move(why));
    }

    void release(std::uint64_t group) override { inner_->release(group); }

    void bind_group(
        std::uint64_t group,
        dftracer::utils::dstd::Span<const std::uint32_t> members) override {
        inner_->bind_group(group, members);
    }

   protected:
    dftracer::utils::dstd::SharedPtr<dftracer::utils::comm::backend::Messaging>
        inner_;
};

/// The string codec, refusing to deserialize the text "bad".
struct PickyCodec {
    std::size_t serialized_size(
        dftracer::utils::dstd::StringView value) const noexcept {
        return dftracer::utils::comm::StringCodec{}.serialized_size(value);
    }

    dftracer::utils::dstd::Result<std::size_t> serialize(
        dftracer::utils::dstd::StringView value,
        dftracer::utils::dstd::Span<std::byte> out) const {
        return dftracer::utils::comm::StringCodec{}.serialize(value, out);
    }

    dftracer::utils::dstd::Result<dftracer::utils::dstd::String> deserialize(
        dftracer::utils::dstd::Span<const std::byte> bytes) const {
        auto made = dftracer::utils::comm::StringCodec{}.deserialize(bytes);
        if (made && *made == dftracer::utils::dstd::String("bad")) {
            return dftracer::utils::dstd::Unexpected(
                dftracer::utils::dstd::Error::from_format<"refused bad">(
                    dftracer::utils::dstd::Condition::InvalidArgument));
        }
        return made;
    }
};

static_assert(
    dftracer::utils::comm::Codec<PickyCodec, dftracer::utils::dstd::String>);

/// Every rank sends one value to the next rank of @p group and checks the one
/// it gets from the previous rank.
inline dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<void>>
pass_around_ring(dftracer::utils::comm::Group group) {
    const std::uint32_t n = group.size();
    const std::uint32_t me = group.rank();
    auto channel = group.channel<std::uint64_t>("ring");
    auto sent = co_await channel.send((me + 1) % n, 100 + me);
    if (!sent) co_return sent;
    auto message = co_await channel.recv_from((me + n - 1) % n);
    if (!message) co_return std::move(message).error();
    CHECK(message->value() == 100 + (me + n - 1) % n);
    co_return {};
}

/// Rank 0 calls a barrier and every other rank calls a split of @p group, so
/// the ranks disagree on the call they make.
inline RankTask barrier_or_split(dftracer::utils::comm::Group group,
                                 std::uint32_t rank) {
    if (rank == 0) {
        auto ended = co_await group.barrier();
        co_return ended;
    }
    auto child = co_await group.split(1, 0);
    if (!child) co_return std::move(child).error();
    co_return {};
}

}  // namespace dftu_comm_test

#endif  // DFTRACER_UTILS_TESTS_COMM_SUPPORT_H
