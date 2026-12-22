// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <doctest/doctest.h>

#include <atomic>
#include <cstddef>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

// A plan that copies are made of while the fold slices of a scan build and
// drop its resolver: every read and write of the resolver pointer must be
// safe, as a copy of a plan can run on any thread.
TEST_SUITE("PlanResolverRace") {
    TEST_CASE(
        "copies of a plan read its resolver while it is built and reset") {
        detail::ViewPlan plan;
        plan.group_by.push_back(GroupKey{GroupKey::Kind::FilePath, {}});
        constexpr std::size_t ROUNDS = 20000;
        std::atomic<bool> stop{false};
        std::atomic<std::size_t> copies{0};
        dstd::Vector<dstd::Thread> readers;
        for (int t = 0; t < 4; ++t)
            readers.emplace_back([&] {
                while (!stop.load(std::memory_order_relaxed)) {
                    detail::ViewPlan copy(plan);
                    copies.fetch_add(1, std::memory_order_relaxed);
                }
            });
        dstd::Vector<dstd::Thread> builders;
        for (int t = 0; t < 2; ++t)
            builders.emplace_back([&] {
                for (std::size_t i = 0; i < ROUNDS; ++i) {
                    auto built = detail::ensure_resolver(plan);
                    CHECK(built != nullptr);
                    plan.resolver.reset();
                }
            });
        for (auto& b : builders) b.join();
        stop.store(true);
        for (auto& r : readers) r.join();
        CHECK(copies.load() > 0);
    }
}
