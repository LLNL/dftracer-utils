// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/row_id_pack.h>
#include <dftracer/utils/trace/views/stream_row_fold.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace;

namespace {

// The row id a fold gives the rows of scan unit `seq`, or no id when its step
// fails (the error is then loud, not a wrong order).
dstd::Optional<std::int64_t> id_of_unit(std::size_t seq, bool& failed) {
    auto intern = dstd::make_shared<dstd::StringIntern>();
    auto channel =
        dstd::make_shared<coro::UnboundedChannel<dataframe::Morsel>>();
    auto budget = dstd::make_shared<coro::AsyncSemaphore>(1ull << 30);
    views::detail::StreamRowFold fold(channel, budget, intern, {}, 1.0, false,
                                      false, nullptr, nullptr, true);
    dstd::Vector<views::detail::FoldEvent> events(2);
    for (views::detail::FoldEvent& ev : events) {
        ev.phase = RecordPhase::Complete;
        ev.by_path = true;
    }
    views::detail::ScanUnit unit;
    unit.seq = seq;
    views::detail::FoldBatch batch{
        dstd::Span<const views::detail::FoldEvent>(events), unit};
    auto stepped = fold.step(batch);
    failed = !stepped;
    if (failed) return dstd::nullopt;
    dstd::Optional<std::int64_t> id;
    auto drain = [&]() -> coro::CoroTask<void> {
        if (auto* t = fold.take_pending())
            co_await *reinterpret_cast<coro::CoroTask<void>*>(t);
    };
    REQUIRE(default_runtime().submit(drain()).get().has_value());
    dataframe::Morsel m;
    if (channel->try_receive(m) && m.numbered) id = m.row_id();
    return id;
}

}  // namespace

TEST_SUITE("RowIdPack") {
    TEST_CASE("the row id of a later unit is above that of an earlier one") {
        constexpr std::size_t UNITS = std::size_t{1} << 22;
        const std::size_t seqs[] = {0,          1,          UNITS - 2,
                                    UNITS - 1,  UNITS,      (UNITS << 1) - 1,
                                    UNITS << 1, UNITS << 2, (UNITS << 2) + 1};
        dstd::Optional<std::int64_t> before;
        for (const std::size_t seq : seqs) {
            bool failed = false;
            const auto id = id_of_unit(seq, failed);
            INFO("unit ", seq);
            // A unit the id cannot number fails; one it numbers is positive
            // and past every unit before it.
            if (failed) continue;
            REQUIRE(id.has_value());
            CHECK(*id >= 0);
            if (before) CHECK(*id > *before);
            before = id;
        }
    }

    TEST_CASE("a unit or a row past the id is an error, never a wrong id") {
        const std::size_t units = views::detail::MAX_NUMBERED_UNITS;
        const std::size_t rows = views::detail::MAX_NUMBERED_UNIT_ROWS;
        auto last = views::detail::pack_row_id(units - 1, rows - 1, 1);
        REQUIRE(last.has_value());
        CHECK(*last > 0);
        CHECK(*last < (std::int64_t{1} << 62));
        CHECK_FALSE(views::detail::pack_row_id(units, 0, 1).has_value());
        CHECK_FALSE(views::detail::pack_row_id(0, rows, 1).has_value());
        CHECK_FALSE(views::detail::pack_row_id(0, rows - 1, 2).has_value());
        auto next = views::detail::pack_row_id(1, 0, 1);
        auto end = views::detail::pack_row_id(0, rows - 1, 1);
        REQUIRE(next.has_value());
        REQUIRE(end.has_value());
        CHECK(*end < *next);
    }

    TEST_CASE("the last unit a row id numbers still numbers its rows") {
        bool failed = false;
        const auto id = id_of_unit((std::size_t{1} << 22) - 1, failed);
        CHECK_FALSE(failed);
        REQUIRE(id.has_value());
        CHECK(*id > 0);
    }
}
