// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/fold.h>
#include <doctest/doctest.h>
#include <simdjson.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/fold_event_helpers.h>
#include <trace/views/test_view_common.h>

#include <array>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <utility>
#include <variant>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

using namespace dftracer::utils::trace::views::detail;
using namespace fold_event_helpers;

namespace {

void add_indexed_mixed_file(ViewPlan& plan, TestEnvironment& env) {
    dstd::Path gz = create_mixed_trace(env, 30, 20);
    dstd::Path idx = determine_index_path(gz);
    StringSink s;
    dftu_utils_test::ok(
        View::from_file(dstd::Path(gz), idx).sink_json(s).get());
    ViewFile f;
    f.file_path = gz;
    f.index_path = idx;
    plan.files.push_back(f);
}

// A minimal fold: counts events and sums ts, to validate the traversal
// (slice/step/merge, coverage, fan-out) independent of any artifact logic.
struct CountingFold : Fold {
    std::uint64_t count = 0;
    std::uint64_t ts_sum = 0;
    std::uint64_t sealed_units = 0;

    bool accepts(const ScanShape&) const override { return true; }
    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<CountingFold>();
    }
    dstd::Result<void> step(const FoldBatch& b) override {
        for (const auto& e : b.events) {
            ++count;
            ts_sum += e.ts;
        }
        return {};
    }
    void seal_unit(const ScanUnit&) override { ++sealed_units; }
    void drop_unit(const ScanUnit&) override {}
    dstd::Result<void> merge(Fold& other) override {
        auto& o = static_cast<CountingFold&>(other);
        count += o.count;
        ts_sum += o.ts_sum;
        sealed_units += o.sealed_units;
        return {};
    }
    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        co_return true;
    }
};

struct FailingFold : Fold {
    bool accepts(const ScanShape&) const override { return true; }
    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<FailingFold>();
    }
    dstd::Result<void> step(const FoldBatch&) override {
        return common::make_error<"fold step failed">(
            common::ErrorCode::Internal);
    }
    void seal_unit(const ScanUnit&) override {}
    void drop_unit(const ScanUnit&) override {}
    dstd::Result<void> merge(Fold&) override { return {}; }
    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        co_return true;
    }
};

}  // namespace

TEST_SUITE("Fold") {
    // The reason FoldEvent exists: a batch of them must survive the parser that
    // produced them. Extract from A, then reuse the SAME parser on B (which
    // invalidates A's buffer), and A must still resolve correctly.
    TEST_CASE("an extracted event outlives the parser buffer") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;

        dstd::String a = padded(
            R"({"ph":1,"name":"read","cat":"POSIX","pid":7,"tid":9,"ts":100,"dur":5,"args":{"fhash":"fhA"}})");
        std::size_t a_size = a.size() - simdjson::SIMDJSON_PADDING;
        auto ra = parser.parse(a.data(), a_size, false);
        REQUIRE_FALSE(ra.error());
        FoldEvent ea = extract_fold_event(ra.value_unsafe(), intern, false);

        // Reuse the parser on a different document: this is what invalidates a
        // string_view held into the parser buffer.
        dstd::String b = padded(
            R"({"ph":1,"name":"write","cat":"STDIO","pid":1,"tid":1,"ts":200,"dur":3,"args":{"fhash":"fhB"}})");
        auto rb = parser.parse(b.data(), b.size() - simdjson::SIMDJSON_PADDING,
                               false);
        REQUIRE_FALSE(rb.error());
        FoldEvent eb = extract_fold_event(rb.value_unsafe(), intern, false);

        // ea must be unchanged despite the parser having moved on.
        CHECK(ea.pid == 7);
        CHECK(ea.tid == 9);
        CHECK(ea.ts == 100);
        CHECK(ea.dur == 5);
        CHECK(ea.has_dur);
        CHECK(intern.resolve(ea.name_id) == "read");
        CHECK(intern.resolve(ea.cat_id) == "POSIX");
        CHECK(intern.resolve(ea.fhash_id) == "fhA");

        CHECK(intern.resolve(eb.name_id) == "write");
        CHECK(intern.resolve(eb.fhash_id) == "fhB");
        // Distinct strings interned to distinct ids.
        CHECK(ea.name_id != eb.name_id);
    }

    TEST_CASE("args are captured only when asked, fhash always") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        dstd::String line = padded(
            R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,"dur":1,"args":{"fhash":"fh1","size":4096,"mode":"r"}})");
        auto r = parser.parse(line.data(),
                              line.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(r.error());

        SUBCASE("needs_args=false drops args but keeps fhash") {
            FoldEvent e = extract_fold_event(r.value_unsafe(), intern, false);
            CHECK(e.args.empty());
            CHECK(intern.resolve(e.fhash_id) == "fh1");
        }

        SUBCASE("needs_args=true captures numeric and string args") {
            FoldEvent e = extract_fold_event(r.value_unsafe(), intern, true);
            CHECK(e.args.size() == 2);  // size + mode, not fhash
            bool saw_size = false, saw_mode = false;
            const auto size_id = intern.get_or_insert("size");
            const auto mode_id = intern.get_or_insert("mode");
            for (const auto& [k, v] : e.args) {
                if (k == size_id) {
                    saw_size = true;
                    CHECK(std::get<std::int64_t>(v) == 4096);
                } else if (k == mode_id) {
                    saw_mode = true;
                    CHECK(intern.resolve(std::get<std::uint32_t>(v)) == "r");
                }
            }
            CHECK(saw_size);
            CHECK(saw_mode);
        }
    }

    // Integer args are kept as int64, not double, so a value above 2^53
    // survives exactly; a fractional value stays a double.
    TEST_CASE("integer args wider than 2^53 keep exact precision") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        // 2^53 + 1 is the smallest positive integer a double cannot represent.
        dstd::String line = padded(
            R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,"dur":1,"args":{"offset":9007199254740993,"ratio":0.5}})");
        auto r = parser.parse(line.data(),
                              line.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(r.error());

        FoldEvent e = extract_fold_event(r.value_unsafe(), intern, true);
        const auto offset_id = intern.get_or_insert("offset");
        const auto ratio_id = intern.get_or_insert("ratio");
        bool saw_offset = false, saw_ratio = false;
        for (const auto& [k, v] : e.args) {
            if (k == offset_id) {
                saw_offset = true;
                CHECK(std::get<std::int64_t>(v) == 9007199254740993LL);
            } else if (k == ratio_id) {
                saw_ratio = true;
                CHECK(std::get<double>(v) == doctest::Approx(0.5));
            }
        }
        CHECK(saw_offset);
        CHECK(saw_ratio);
    }

    // The traversal drives a fold over a real trace: every event reaches the
    // fold exactly once, and per-worker slices merge into one count.
    TEST_CASE("fuse drives a fold over every event exactly once") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_mixed_trace(env, 30, 20);  // 50 events
        dstd::Path idx = determine_index_path(gz);
        {
            StringSink s;
            dftu_utils_test::ok(
                View::from_file(dstd::Path(gz), idx).sink_json(s).get());
        }

        ViewPlan plan;
        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        plan.files.push_back(f);
        ViewDefinition vdef;
        vdef.include_metadata = false;

        dstd::StringIntern intern;
        CountingFold cf;
        std::array<Fold*, 1> folds{&cf};
        auto stats = dftu_utils_test::ok(fuse(plan, vdef, folds, intern).get());

        CHECK(cf.count == 50);
        CHECK(stats.events_matched == 50);
        CHECK(cf.sealed_units >= 1);
    }

    TEST_CASE(
        "fuse delivers metadata events to a fold under include_metadata") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // One FH and one HH metadata record, then data events.
        dstd::Path pfw = env.dir() / "meta.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"name":"HH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"node0","value":"hh1"}})"
                << "\n";
            ofs << R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/a.bin","value":"fh1"}})"
                << "\n";
            for (int i = 0; i < 5; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
                    << (100 + i) << R"(,"dur":2,"args":{"fhash":"fh1"}})"
                    << "\n";
        }
        dstd::Path gz = dftu_utils_test::with_suffix(pfw, ".gz");
        dftu_utils_test::compress_file_to_gzip(pfw.str(), gz);
        dstd::fs::remove(pfw).has_value();
        dstd::Path idx = determine_index_path(gz);
        {
            StringSink s;
            dftu_utils_test::ok(
                View::from_file(dstd::Path(gz), idx).sink_json(s).get());
        }

        // A minimal dictionary fold: collects (type -> {name -> value}) from
        // metadata FoldEvents.
        struct DictProbe : Fold {
            const dstd::StringIntern* in;
            dstd::Map<dstd::String, dstd::Pair<dstd::String, dstd::String>> got;
            explicit DictProbe(const dstd::StringIntern& i) : in(&i) {}
            bool accepts(const ScanShape&) const override { return true; }
            bool needs_args() const override { return true; }
            dstd::UniquePtr<Fold> slice() const override {
                return dstd::make_unique<DictProbe>(*in);
            }
            dstd::Result<void> step(const FoldBatch& b) override {
                for (const auto& e : b.events) {
                    if (e.phase !=
                        dftracer::utils::trace::RecordPhase::Metadata)
                        continue;
                    dstd::String type(in->resolve(e.name_id));
                    dstd::String name, value;
                    for (const auto& [k, v] : e.args) {
                        auto key = in->resolve(k);
                        if (const auto* id = std::get_if<std::uint32_t>(&v)) {
                            if (key == "name")
                                name = dstd::String(in->resolve(*id));
                            else if (key == "value")
                                value = dstd::String(in->resolve(*id));
                        }
                    }
                    if (!name.empty()) got[type] = {name, value};
                }
                return {};
            }
            void seal_unit(const ScanUnit&) override {}
            void drop_unit(const ScanUnit&) override {}
            dstd::Result<void> merge(Fold& o) override {
                for (auto& [t, nv] : static_cast<DictProbe&>(o).got)
                    got.insert({t, nv});
                return {};
            }
            coro::CoroTask<dstd::Result<bool>> finalize(
                const CoverageSet&) override {
                co_return true;
            }
        };

        ViewPlan plan;
        ViewFile f;
        f.file_path = gz;
        f.index_path = idx;
        plan.files.push_back(f);
        ViewDefinition vdef;
        vdef.include_metadata = true;

        dstd::StringIntern intern;
        DictProbe probe(intern);
        std::array<Fold*, 1> folds{&probe};
        dftu_utils_test::ok(fuse(plan, vdef, folds, intern).get());

        REQUIRE(probe.got.count("FH") == 1);
        CHECK(probe.got["FH"].first == "/data/a.bin");
        CHECK(probe.got["FH"].second == "fh1");
        REQUIRE(probe.got.count("HH") == 1);
        CHECK(probe.got["HH"].first == "node0");
        CHECK(probe.got["HH"].second == "hh1");
    }

    // The dictionary fold reads metadata (FH/HH/SH/PR) from the same POD: the
    // record type is name_id, and args carries the registered name and its hash
    // value. Confirm they survive extraction so the fold need not re-parse.
    TEST_CASE("a metadata event's type, name and value are captured") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        dstd::String line = padded(
            R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"hhash":"hh9","name":"/data/x.bin","value":"fh7"}})");
        auto r = parser.parse(line.data(),
                              line.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(r.error());
        FoldEvent e = extract_fold_event(r.value_unsafe(), intern, true);

        CHECK(e.phase == dftracer::utils::trace::RecordPhase::Metadata);
        CHECK(intern.resolve(e.name_id) == "FH");
        CHECK(intern.resolve(e.hhash_id) == "hh9");  // hhash always harvested

        const auto name_id = intern.get_or_insert("name");
        const auto value_id = intern.get_or_insert("value");
        bool saw_name = false, saw_value = false;
        for (const auto& [k, v] : e.args) {
            if (k == name_id) {
                saw_name = true;
                CHECK(intern.resolve(std::get<std::uint32_t>(v)) ==
                      "/data/x.bin");
            } else if (k == value_id) {
                saw_value = true;
                CHECK(intern.resolve(std::get<std::uint32_t>(v)) == "fh7");
            }
        }
        CHECK(saw_name);
        CHECK(saw_value);
    }

    TEST_CASE("absent fields stay at their sentinels") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        // No cat, no args.
        dstd::String line =
            padded(R"({"ph":1,"name":"n","pid":1,"tid":1,"ts":1})");
        auto r = parser.parse(line.data(),
                              line.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(r.error());
        FoldEvent e = extract_fold_event(r.value_unsafe(), intern, true);

        CHECK(e.cat_id == dstd::StringIntern::NO_ID);
        CHECK(e.fhash_id == dstd::StringIntern::NO_ID);
        CHECK(e.hhash_id == dstd::StringIntern::NO_ID);
        CHECK_FALSE(e.has_dur);
        CHECK(e.args.empty());
    }

    TEST_CASE("nested and array args flatten to dotted keys, bools to 0/1") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        dstd::String line = padded(
            R"({"ph":1,"name":"n","pid":1,"tid":1,"ts":1,"args":{"dur":{"p99":7000},"hosts":["a","b"],"ok":true,"no":false,"nil":null,"x":[{"y":1.5}]}})");
        auto r = parser.parse(line.data(),
                              line.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(r.error());
        FoldEvent e = extract_fold_event(r.value_unsafe(), intern, true);

        dstd::Map<dstd::String, FoldEvent::ArgValue> got;
        for (const auto& [k, v] : e.args)
            CHECK(got.emplace(dstd::String(intern.resolve(k)), v).second);
        CHECK(got.size() == 6);
        CHECK(std::get<std::int64_t>(got.at("dur.p99")) == 7000);
        CHECK(intern.resolve(std::get<std::uint32_t>(got.at("hosts.0"))) ==
              "a");
        CHECK(intern.resolve(std::get<std::uint32_t>(got.at("hosts.1"))) ==
              "b");
        CHECK(std::get<std::int64_t>(got.at("ok")) == 1);
        CHECK(std::get<std::int64_t>(got.at("no")) == 0);
        CHECK(std::get<double>(got.at("x.0.y")) == 1.5);

        FoldEvent flat = extract_fold_event(r.value_unsafe(), intern, false);
        CHECK(flat.args.empty());
    }

    TEST_CASE("an extra field without the args. prefix resolves under args") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        dstd::String line = padded(
            R"({"ph":1,"name":"n","pid":1,"tid":1,"ts":1,"dur":42,"args":{"dur":{"p99":7000},"type":"arg"}})");
        auto r = parser.parse(line.data(),
                              line.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(r.error());
        const dstd::Vector<dstd::String> extra = {"dur.p99", "type"};
        FoldEvent e =
            extract_fold_event(r.value_unsafe(), intern, false, &extra);

        CHECK(e.args.empty());
        REQUIRE(e.arg_captures.size() == 1);
        CHECK(intern.resolve(e.arg_captures[0].first) == "dur.p99");
        CHECK(std::get<std::int64_t>(e.arg_captures[0].second) == 7000);
        // A bare schema field never falls back to a same-named arg.
        CHECK(e.top_fields.empty());
    }

    TEST_CASE("schema leaves list every array element") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        dstd::String line = padded(
            R"({"ph":1,"name":"n","pid":1,"tid":1,"ts":1,"args":{"hosts":["a","b","c"]}})");
        auto r = parser.parse(line.data(),
                              line.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(r.error());
        FoldEvent e =
            extract_fold_event(r.value_unsafe(), intern, false, nullptr, true);
        dstd::Vector<dstd::String> leaves;
        for (const auto& [id, tag] : e.schema_leaves)
            if (intern.resolve(id).rfind("args.hosts.", 0) == 0)
                leaves.emplace_back(intern.resolve(id));
        CHECK(leaves == dstd::Vector<dstd::String>{
                            "args.hosts.0", "args.hosts.1", "args.hosts.2"});
    }

    TEST_CASE(
        "a reused buffer slot decodes as a fresh event and keeps capacity") {
        dstd::StringIntern intern;
        simdjson::dom::parser parser;
        dstd::String wide = padded(
            R"({"ph":1,"name":"read","cat":"POSIX","pid":7,"tid":9,"ts":100,"dur":5,"args":{"a":1,"b":2,"c":"x","d":null,"e":true,"f":3.5}})");
        dstd::String narrow = padded(
            R"({"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":2,"dur":1,"args":{"a":9}})");
        auto rw = parser.parse(wide.data(),
                               wide.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(rw.error());
        FoldEventBuffer buf;
        extract_fold_event_into(buf.append(), rw.value_unsafe(), intern, true);
        REQUIRE(buf.size() == 1);
        const std::size_t wide_args = buf.back().args.size();
        CHECK(wide_args == 5);
        CHECK_FALSE(buf.back().specials.empty());

        buf.clear();
        CHECK(buf.empty());
        simdjson::dom::parser parser2;
        auto rn = parser2.parse(
            narrow.data(), narrow.size() - simdjson::SIMDJSON_PADDING, false);
        REQUIRE_FALSE(rn.error());
        extract_fold_event_into(buf.append(), rn.value_unsafe(), intern, true);
        const FoldEvent fresh =
            extract_fold_event(rn.value_unsafe(), intern, true);
        const FoldEvent& got = buf.back();
        CHECK(got.name_id == fresh.name_id);
        CHECK(got.pid == 1);
        CHECK(got.ts == 2);
        CHECK(got.args == fresh.args);
        CHECK(got.args.size() == 1);
        // Nothing of the wide record survives in the reused slot.
        CHECK(got.specials.empty());
        CHECK(buf.events().size() == 1);
    }

    TEST_CASE("clearing a buffer cuts back what a huge batch grew") {
        using Arena = ChunkArena<FoldEvent::Arg>;
        FoldEventBuffer buf;
        const std::size_t slots = FoldEventBuffer::RETAIN_SLOTS + 100;
        for (std::size_t i = 0; i < slots; ++i) {
            FoldEvent& ev = buf.append();
            ev.args.resize(64);
            ev.schema_leaves.resize(64);
        }
        CHECK(buf.slot_capacity() >= slots);
        const std::size_t grown = buf.bytes();
        buf.clear();
        CHECK(buf.empty());
        CHECK(buf.slot_capacity() <= FoldEventBuffer::RETAIN_SLOTS);
        const std::size_t kept =
            FoldEventBuffer::RETAIN_SLOTS * sizeof(FoldEvent) +
            Arena::RETAIN_CHUNKS * Arena::CHUNK_ENTRIES *
                (sizeof(FoldEvent::Arg) + sizeof(FoldEvent::SpecialValue) +
                 sizeof(FoldEvent::SchemaLeaf));
        CHECK(buf.bytes() <= kept);
        CHECK(buf.bytes() < grown);
        // A slot reused after clear() starts empty.
        CHECK(buf.append().args.empty());
    }

    TEST_CASE("the events of a batch share chunks for their lists") {
        using Arena = ChunkArena<FoldEvent::Arg>;
        constexpr std::size_t EVENTS = 1000;
        constexpr std::size_t ARGS = 5;
        FoldEventBuffer buf;
        for (std::size_t i = 0; i < EVENTS; ++i) {
            FoldEvent& ev = buf.append();
            for (std::size_t a = 0; a < ARGS; ++a)
                ev.args.emplace_back(static_cast<std::uint32_t>(a),
                                     FoldEvent::ArgValue{std::int64_t{1}});
        }
        // Each list grows in place at the end of its chunk, to 8 entries at
        // most: no per-event block and no slack past one doubling.
        const std::size_t arena =
            buf.bytes() - buf.slot_capacity() * sizeof(FoldEvent);
        CHECK(arena <= (EVENTS * 8 / Arena::CHUNK_ENTRIES + 1) *
                           Arena::CHUNK_ENTRIES * sizeof(FoldEvent::Arg));
        for (const FoldEvent& ev : buf.events()) CHECK(ev.args.size() == ARGS);
    }

    TEST_CASE("an event copied out of a buffer outlives the buffer's reuse") {
        FoldEventBuffer buf;
        FoldEvent& ev = buf.append();
        ev.args.emplace_back(7u, FoldEvent::ArgValue{std::int64_t{42}});
        ev.schema_leaves.emplace_back(3u, std::uint8_t{1});
        const FoldEvent copy = ev;
        buf.clear();
        FoldEvent& reused = buf.append();
        reused.args.emplace_back(9u, FoldEvent::ArgValue{std::int64_t{-1}});
        REQUIRE(copy.args.size() == 1);
        CHECK(copy.args[0].first == 7u);
        CHECK(std::get<std::int64_t>(copy.args[0].second) == 42);
        REQUIRE(copy.schema_leaves.size() == 1);
        CHECK(copy.schema_leaves[0].first == 3u);
    }

    TEST_CASE("EventRows over a pick list reads only the picked events") {
        dstd::Vector<FoldEvent> evs(5);
        for (std::size_t i = 0; i < evs.size(); ++i) evs[i].ts = 10 * i;
        const dstd::Vector<std::uint32_t> pick{1, 3, 4};
        EventRows rows(evs, pick);
        REQUIRE(rows.size() == 3);
        dstd::Vector<std::uint64_t> seen;
        for (const FoldEvent& e : rows) seen.push_back(e.ts);
        CHECK(seen == dstd::Vector<std::uint64_t>{10, 30, 40});
        CHECK(EventRows(evs).size() == 5);
    }

    // A worker parked on the gate must wake when another worker's fold step
    // fails; the scan returns that error instead of waiting for a permit.
    TEST_CASE("an ordered scan ends with the error of a failing fold step") {
        TestEnvironment env_a(200), env_b(200), env_c(200), env_d(200);
        ViewPlan plan;
        for (TestEnvironment* env : {&env_a, &env_b, &env_c, &env_d}) {
            add_indexed_mixed_file(plan, *env);
        }
        ViewDefinition vdef;
        vdef.include_metadata = false;

        struct Outcome {
            std::mutex mu;
            std::condition_variable cv;
            bool done = false;
            bool failed = false;
            dstd::String message;
        };
        auto outcome = dstd::make_shared<Outcome>();
        dstd::Thread([outcome, plan, vdef]() mutable {
            dstd::StringIntern intern;
            FailingFold ff;
            std::array<Fold*, 1> folds{&ff};
            coro::AsyncSemaphore gate(1);
            auto r = fuse(plan, vdef, folds, intern, nullptr, 0, nullptr, &gate)
                         .get();
            std::lock_guard<std::mutex> lock(outcome->mu);
            outcome->failed = !r.has_value();
            if (!r.has_value()) outcome->message = r.error().c_str();
            outcome->done = true;
            outcome->cv.notify_all();
        }).detach();
        std::unique_lock<std::mutex> lock(outcome->mu);
        const bool finished = outcome->cv.wait_for(
            lock, std::chrono::seconds(20), [&] { return outcome->done; });
        REQUIRE_MESSAGE(finished, "fuse hung with a worker parked on the gate");
        CHECK(outcome->failed);
        CHECK(outcome->message.find("fold step failed") != dstd::String::npos);
    }

    // Several workers can fail before the stop reaches them; the scan returns
    // one error and handles the others.
    TEST_CASE("a scan where every worker fails returns one error") {
        dstd::Vector<dstd::UniquePtr<TestEnvironment>> envs;
        ViewPlan plan;
        for (int i = 0; i < 8; ++i) {
            envs.push_back(dstd::make_unique<TestEnvironment>(200));
            add_indexed_mixed_file(plan, *envs.back());
        }
        ViewDefinition vdef;
        vdef.include_metadata = false;
        for (int round = 0; round < 20; ++round) {
            dstd::StringIntern intern;
            FailingFold ff;
            std::array<Fold*, 1> folds{&ff};
            auto r =
                fuse(plan, vdef, folds, intern, nullptr, 0, nullptr, nullptr)
                    .get();
            REQUIRE_FALSE(r.has_value());
            CHECK(
                dstd::StringView(r.error().c_str()).find("fold step failed") !=
                dstd::StringView::npos);
        }
    }
}
