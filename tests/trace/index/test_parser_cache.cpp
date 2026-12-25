// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/trace/index/build/parser_cache.h>
#include <dftracer/utils/trace/index/file_charge.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;
using namespace dftracer::utils::trace::index::build;

namespace {

constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
constexpr std::uint64_t PARSER = dom_parser_bytes(trace::PARSE_BATCH_BYTES);

dstd::SharedPtr<FileCharge> build_charge() {
    return dstd::make_shared<FileCharge>(256 * MIB, nullptr,
                                         FileCharge::Level::Build);
}

using Leases = dstd::Vector<dstd::UniquePtr<ParserLease>>;

Leases take_parsers(std::size_t n, FileCharge* user = nullptr) {
    Leases leases;
    for (std::size_t i = 0; i < n; ++i) {
        leases.push_back(dstd::make_unique<ParserLease>(user));
        (**leases.back()).reserve(trace::PARSE_BATCH_BYTES);
    }
    return leases;
}

// Ends a child that found what it was forked for.
constexpr int FOUND = 7;

bool child_found(void (*body)()) {
    constexpr unsigned SECONDS = 60;
    int status = memory_test::run_in_child(body, SECONDS);
    return WIFEXITED(status) && WEXITSTATUS(status) == FOUND;
}

}  // namespace

TEST_SUITE("ParserCache") {
    // First in the file: a process adds the shutdown hook once. The thread
    // that adds it is not in a child forked meanwhile, so the child adds its
    // own before it keeps a parser.
    TEST_CASE("a child forked before the shutdown hook is added adds it") {
        CHECK(child_found([] {
            static bool found = false;
            g_parser_hook_probe.store([] {
                g_parser_hook_probe.store(nullptr);
                found = child_found([] {
                    {
                        const auto held = take_parsers(2);
                    }
                    if (idle_parser_bytes() != 2 * PARSER) return;
                    dstd::shutdown();
                    if (idle_parser_bytes() == 0) ::_exit(FOUND);
                });
            });
            {
                const auto held = take_parsers(1);
            }
            if (found) ::_exit(FOUND);
        }));
    }

    TEST_CASE("a parser counts in the build whose lease holds it") {
        trim_idle_parsers();
        const auto one = build_charge();
        const auto other = build_charge();
        auto file = dstd::make_shared<FileCharge>(8 * MIB, one);
        {
            // A lease of a file counts in its build.
            const auto held = take_parsers(3, file.get());
            CHECK(one->exact() == 3 * PARSER);
            CHECK(other->exact() == 0);
            CHECK(idle_parser_bytes() == 0);
        }
        CHECK(one->exact() == 0);
        CHECK(idle_parser_bytes() == 3 * PARSER);
        {
            // An idle parser moves to the build that takes it.
            const auto held = take_parsers(1, other.get());
            CHECK(other->exact() == PARSER);
            CHECK(one->exact() == 0);
            CHECK(idle_parser_bytes() == 2 * PARSER);
        }
        trim_idle_parsers();
        CHECK(idle_parser_bytes() == 0);
        // The meter keeps the most the leases held.
        CHECK(one->peak() == 3 * PARSER);
    }

    TEST_CASE("the idle parsers stay within their bound") {
        trim_idle_parsers();
        const auto bound = static_cast<std::uint64_t>(IDLE_PARSER_BYTES);
        {
            const auto held = take_parsers(bound / PARSER + 40);
        }
        CHECK(idle_parser_bytes() <= bound);
        CHECK(idle_parser_bytes() > bound - 2 * PARSER);
        trim_idle_parsers();
        CHECK(idle_parser_bytes() == 0);
    }

    TEST_CASE("a parser is used again, and a long line's buffers are not") {
        trim_idle_parsers();
        {
            const auto held = take_parsers(1);
        }
        const auto created = g_parsers_created.load();
        for (int i = 0; i < 10; ++i) {
            const auto held = take_parsers(1);
            CHECK(idle_parser_bytes() == 0);
        }
        CHECK(g_parsers_created.load() == created);
        {
            const auto charge = build_charge();
            ParserLease lease(charge.get());
            REQUIRE_FALSE((*lease).parser.allocate(4 * PARSER_RETAIN_BYTES));
            (*lease).record();
            CHECK(charge->exact() == dom_parser_bytes(4 * PARSER_RETAIN_BYTES));
            (*lease).release();
            CHECK(charge->exact() == 0);
            // The strings a refused line decodes go to the pool of its reader,
            // which may close before the parser is used again.
            (*lease).document.emplace();
            (*lease).release();
            CHECK_FALSE((*lease).document.has_value());
        }
        trim_idle_parsers();
        CHECK(idle_parser_bytes() == 0);
    }

    TEST_CASE("threads take, give and trim at once and the count ends right") {
        trim_idle_parsers();
        const auto charge = build_charge();
        std::atomic<bool> stop{false};
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < 4; ++t)
            threads.emplace_back([&] {
                for (int i = 0; i < 400; ++i) {
                    const auto held = take_parsers(2, charge.get());
                }
            });
        dstd::Thread trimmer([&] {
            while (!stop.load()) trim_idle_parsers();
        });
        for (auto& thread : threads) thread.join();
        stop.store(true);
        trimmer.join();
        CHECK(charge->exact() == 0);
        trim_idle_parsers();
        CHECK(idle_parser_bytes() == 0);
    }

    TEST_CASE("a thread that ends frees the parser it used last") {
        trim_idle_parsers();
        dstd::Thread([] { const auto held = take_parsers(1); }).join();
        CHECK(idle_parser_bytes() == 0);
    }

    // The threads that hold the leases are not in the child.
    TEST_CASE("a forked child has no parser in use and a right count") {
        trim_idle_parsers();
        {
            const auto held = take_parsers(2);
        }
        std::atomic<bool> holds{false};
        std::atomic<bool> stop{false};
        dstd::Thread holder([&] {
            // Moves the count and the slots while the forks run.
            const auto held = take_parsers(1);
            holds.store(true);
            while (!stop.load()) {
                const auto moved = take_parsers(1);
            }
        });
        while (!holds.load()) {
        }
        for (int i = 0; i < 40; ++i) {
            CHECK(child_found([] {
                trim_idle_parsers();
                if (idle_parser_bytes() != 0) return;
                {
                    const auto held = take_parsers(3);
                }
                if (idle_parser_bytes() != 3 * PARSER) return;
                trim_idle_parsers();
                if (idle_parser_bytes() == 0) ::_exit(FOUND);
            }));
        }
        stop.store(true);
        holder.join();
        trim_idle_parsers();
        CHECK(idle_parser_bytes() == 0);
    }

    TEST_CASE("a lease held at a fork ends well in the child") {
        trim_idle_parsers();
        static dstd::Optional<Leases> held;
        held = take_parsers(2);
        CHECK(child_found([] {
            for (const auto& lease : *held)
                (**lease).reserve(2 * trace::PARSE_BATCH_BYTES);
            {
                const auto more = take_parsers(1);
            }
            if (idle_parser_bytes() != PARSER) return;
            held.reset();
            if (idle_parser_bytes() == 3 * PARSER) ::_exit(FOUND);
        }));
        held.reset();
    }

    TEST_CASE("a fork and its own fork under a lease exit clean") {
        static dstd::Optional<Leases> held;
        // A lease that no child ends, as one of a thread that is not in the
        // child. A static holds it, so the leak check at the exit finds it.
        static dstd::NoDestructor<dstd::Optional<Leases>> other;
        // What the parsers hold that no child frees.
        static std::uint64_t inherited;
        static bool should_shut_down;
        // Leaves through exit(), which runs the shutdown hooks that did not
        // run before it, and the leak checks.
        static const auto end = [] {
            memory::detail::set_exit_check(!*other);
            {
                const auto more = take_parsers(1);
            }
            held.reset();
            if (idle_parser_bytes() != 3 * PARSER) return;
            if (should_shut_down) {
                dstd::shutdown();
                if (idle_parser_bytes() != 0) return;
                if (g_parser_live_capacity.load() != inherited) return;
            }
            std::exit(FOUND);
        };
        for (const bool is_shared : {false, true}) {
            CAPTURE(is_shared);
            trim_idle_parsers();
            // The thread ends before a fork, or its own blocks count as leaks.
            if (is_shared)
                dstd::Thread([] { *other = take_parsers(1); }).join();
            inherited = g_parser_live_capacity.load();
            CHECK((inherited > 0) == is_shared);
            held = take_parsers(2);
            for (const bool is_explicit : {false, true}) {
                // Beside the other lease only the explicit shutdown can tell
                // what stays.
                if (is_shared && !is_explicit) continue;
                CAPTURE(is_explicit);
                should_shut_down = is_explicit;
                CHECK(child_found([] { end(); }));
                CHECK(child_found([] {
                    if (child_found([] { end(); })) end();
                }));
            }
            other->reset();
            held.reset();
            trim_idle_parsers();
            CHECK(idle_parser_bytes() == 0);
        }
    }

    // Runs in a child, since a process shuts down once.
    TEST_CASE("the shutdown frees the idle parsers and keeps none after it") {
        trim_idle_parsers();
        CHECK(child_found([] {
            auto late = take_parsers(2);
            {
                const auto held = take_parsers(2);
            }
            if (idle_parser_bytes() != 2 * PARSER) return;
            dstd::shutdown();
            if (idle_parser_bytes() != 0) return;
            late.clear();
            if (idle_parser_bytes() == 0) ::_exit(FOUND);
        }));
        CHECK(child_found([] {
            // The first parser comes back after the shutdown.
            const auto late = dstd::make_unique<Leases>(take_parsers(1));
            dstd::shutdown();
            late->clear();
            if (idle_parser_bytes() == 0) ::_exit(FOUND);
        }));
    }
}
