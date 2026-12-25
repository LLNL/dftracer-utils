// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <thread>

using namespace dftracer::utils;

namespace {

struct Rec {
    std::int64_t key;
    std::int64_t seq;
};

struct Less {
    bool operator()(const Rec& a, const Rec& b) const {
        return a.key != b.key ? a.key < b.key : a.seq < b.seq;
    }
};

dstd::Vector<Rec> shuffled(std::size_t n) {
    std::mt19937_64 rng(7);
    dstd::Vector<Rec> v;
    for (std::size_t i = 0; i < n; ++i)
        v.push_back({static_cast<std::int64_t>(rng() % 50),
                     static_cast<std::int64_t>(i)});
    return v;
}

dstd::Vector<Rec> sorted_through(dstd::Span<const Rec> in, std::uint64_t budget,
                                 std::size_t* runs) {
    dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{}, budget);
    for (const Rec& r : in) REQUIRE(s.add(r).has_value());
    dstd::Vector<Rec> out;
    REQUIRE(s.drain([&](const Rec& r) { out.push_back(r); }).has_value());
    if (runs) *runs = s.runs();
    return out;
}

/// Checks that @p out holds the records of @p in in sorted order.
void check_sorted_of(dstd::Span<const Rec> out, dstd::Span<const Rec> in) {
    dstd::Vector<Rec> want(in.begin(), in.end());
    std::sort(want.begin(), want.end(), Less{});
    REQUIRE(out.size() == want.size());
    for (std::size_t i = 0; i < out.size(); ++i)
        CHECK(out[i].seq == want[i].seq);
}

}  // namespace

TEST_CASE("input within the budget is sorted without a spill file") {
    const auto in = shuffled(1000);
    std::size_t runs = 99;
    auto out = sorted_through(in, 1 << 20, &runs);
    CHECK(runs == 0);
    check_sorted_of(out, in);
}

TEST_CASE("input above the budget spills runs and merges to the same order") {
    const auto in = shuffled(100000);
    std::size_t runs = 0;
    auto out = sorted_through(in, 64 * sizeof(Rec) * 16, &runs);
    CHECK(runs > 50);
    auto want = in;
    std::sort(want.begin(), want.end(), Less{});
    REQUIRE(out.size() == want.size());
    for (std::size_t i = 0; i < out.size(); ++i) {
        REQUIRE(out[i].key == want[i].key);
        REQUIRE(out[i].seq == want[i].seq);
    }
}

TEST_CASE("the records pulled in blocks are the drained ones") {
    const auto in = shuffled(20000);
    for (const std::uint64_t budget :
         {std::uint64_t{1} << 20, std::uint64_t{64 * sizeof(Rec) * 16}})
        for (const std::size_t block : {1U, 7U, 20000U, 30000U}) {
            CAPTURE(budget);
            CAPTURE(block);
            dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{},
                                                                 budget);
            for (const Rec& r : in) REQUIRE(s.add(r).has_value());
            dstd::Vector<Rec> out, part(block);
            for (;;) {
                const auto got = s.next(part);
                REQUIRE(got.has_value());
                out.insert(out.end(), part.begin(),
                           part.begin() + static_cast<std::ptrdiff_t>(*got));
                if (*got < block) break;
            }
            CHECK((s.runs() > 0) == (budget < in.size() * sizeof(Rec)));
            REQUIRE(s.next(part).has_value());
            CHECK(*s.next(part) == 0);
            check_sorted_of(out, in);
        }
}

TEST_CASE("a merge that is done holds no buffer") {
    constexpr std::size_t BUDGET = 1 << 20;
    const auto in = shuffled(4 * BUDGET / sizeof(Rec));
    const memory::Pool& all = memory::detail::Manager::get().root();
    dstd::Vector<Rec> out(in.size() + 1);
    for (const bool pulled : {false, true}) {
        CAPTURE(pulled);
        const std::size_t before = all.live();
        common::ExternalSorter<Rec, Less> s(Less{}, BUDGET);
        for (const Rec& r : in) REQUIRE(s.add(r).has_value());
        std::size_t n = 0;
        if (pulled)
            n = s.next(out).value();
        else
            REQUIRE(s.drain([&](const Rec& r) { out[n++] = r; }).has_value());
        CHECK(n == in.size());
        CHECK(s.runs() == 4);
        CHECK(all.live() - before < BUDGET / 16);
    }
}

TEST_CASE("a pull of an empty block takes no record") {
    const auto in = shuffled(1000);
    for (const std::uint64_t budget :
         {std::uint64_t{1} << 20, std::uint64_t{100 * sizeof(Rec)}}) {
        CAPTURE(budget);
        dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{}, budget);
        for (const Rec& r : in) REQUIRE(s.add(r).has_value());
        const auto none = s.next({});
        REQUIRE(none.has_value());
        CHECK(*none == 0);
        dstd::Vector<Rec> out(in.size());
        const auto got = s.next(out);
        REQUIRE(got.has_value());
        CHECK(*got == in.size());
        check_sorted_of(out, in);
    }
}

TEST_CASE("a pull from a spill file that was cut short is an error") {
    const auto in = shuffled(4096);
    // The spill file takes the lowest free descriptor.
    const int fd = ::open("/dev/null", O_RDONLY);
    REQUIRE(fd >= 0);
    REQUIRE(::close(fd) == 0);
    dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{},
                                                         1024 * sizeof(Rec));
    for (const Rec& r : in) REQUIRE(s.add(r).has_value());
    REQUIRE(s.runs() == 4);
    struct stat st{};
    REQUIRE(::fstat(fd, &st) == 0);
    REQUIRE(static_cast<std::size_t>(st.st_size) == in.size() * sizeof(Rec));
    dstd::Vector<Rec> part(100);
    const auto first = s.next(part);
    REQUIRE(first.has_value());
    REQUIRE(*first == part.size());
    REQUIRE(::ftruncate(fd, 0) == 0);
    auto got = s.next(part);
    while (got && *got == part.size()) got = s.next(part);
    REQUIRE_FALSE(got.has_value());
    CHECK(common::errorcode_of(got.error()) == common::ErrorCode::Io);
}

TEST_CASE("the merge fits while 64 records of each run fit the budget") {
    // 256 records, so four runs.
    using Sorter = dftracer::utils::common::ExternalSorter<Rec, Less>;
    constexpr std::uint64_t BUDGET = 256 * sizeof(Rec);
    Sorter s(Less{}, BUDGET);
    for (std::int64_t i = 0; i < 4 * 256; ++i)
        REQUIRE(s.add({i, 0}).has_value());
    CHECK(s.runs() == 4);
    CHECK(s.merge_fits());
    REQUIRE(s.add({0, 0}).has_value());
    CHECK_FALSE(s.merge_fits());
    CHECK(Sorter::merge_fits(4 * BUDGET - 1, BUDGET));
    CHECK_FALSE(Sorter::merge_fits(4 * BUDGET, BUDGET));
    CHECK_FALSE(Sorter::merge_fits(1, sizeof(Rec) - 1));
}

TEST_CASE("an empty sorter drains nothing") {
    CHECK(sorted_through({}, 1024, nullptr).empty());
}

TEST_CASE("a spill file returns what was appended at the returned offsets") {
    auto made = dftracer::utils::common::SpillFile::create();
    REQUIRE(made.has_value());
    dftracer::utils::common::SpillFile& f = **made;
    const char a[] = "abcdef";
    const char b[] = "XYZ";
    const auto oa = *f.append(a, 6);
    const auto ob = *f.append(b, 3);
    char buf[7] = {};
    REQUIRE(f.read(ob, buf, 3).has_value());
    CHECK(dstd::StringView(buf, 3) == "XYZ");
    REQUIRE(f.read(oa, buf, 6).has_value());
    CHECK(dstd::StringView(buf, 6) == "abcdef");
    CHECK_FALSE(f.read(ob, buf, 7).has_value());
}

TEST_CASE("runs added from several threads merge to the sorted order") {
    const auto in = shuffled(20000);
    dftracer::utils::common::ExternalSorter<Rec, Less> s(Less{}, 1 << 20);
    dstd::Vector<dstd::Thread> threads;
    for (std::size_t t = 0; t < 4; ++t) {
        threads.emplace_back([&, t] {
            dstd::Vector<Rec> run;
            for (std::size_t i = t; i < in.size(); i += 4) {
                run.push_back(in[i]);
                if (run.size() == 1000) REQUIRE(s.add_run(run).has_value());
            }
            if (!run.empty()) REQUIRE(s.add_run(run).has_value());
        });
    }
    for (auto& th : threads) th.join();
    CHECK(s.runs() == 20);
    dstd::Vector<Rec> out;
    REQUIRE(s.drain([&](const Rec& r) { out.push_back(r); }).has_value());
    check_sorted_of(out, in);
}
