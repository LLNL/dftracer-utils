// SPDX-License-Identifier: MIT
// A trace rewritten after its root was indexed is rebuilt through a view with
// the aggregation settings the root was built with, whatever they are, and the
// tier of the other trace folder that shares the root is left as it was.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/dstd/big_endian.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <fstream>
#include <type_traits>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

constexpr std::size_t MEMBER_BYTES = 2048;
constexpr std::uint64_t BASE_TS = 1'000'000'000;

void write_trace(dstd::PathView gz_path, int pid, int reads, int writes) {
    const dstd::String gz(gz_path);
    const dstd::String plain = gz.substr(0, gz.size() - 3);
    {
        dftu_utils_test::FileOut o(plain);
        for (int j = 0; j < reads; ++j)
            o << R"({"ph":1,"name":"read","cat":"POSIX","pid":)" << pid
              << R"(,"tid":1,"ts":)" << (BASE_TS + j * 100) << R"(,"dur":)"
              << 10 + j % 7 << R"(,"args":{"hhash":"h"}})" << "\n";
        for (int j = 0; j < writes; ++j)
            o << R"({"ph":1,"name":"fwrite","cat":"STDIO","pid":)" << pid
              << R"(,"tid":1,"ts":)" << (BASE_TS + 50000 + j * 100)
              << R"(,"dur":)" << 20 + j % 5 << R"(,"args":{"hhash":"h"}})"
              << "\n";
    }
    REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(plain, gz,
                                                               MEMBER_BYTES));
    REQUIRE(dstd::fs::remove(plain).has_value());
}

dstd::Result<dataframe::DataFrame> collect_of(dstd::Vector<ViewFile> files) {
    return View::from_files(files)
        .group_by({GroupKey::name()})
        .agg({{AggOp::Count, "", "n"}})
        .collect()
        .get();
}

dstd::Map<dstd::String, double> counts_of(dstd::Vector<ViewFile> files) {
    const dataframe::DataFrame got = dftu_utils_test::ok(collect_of(files));
    dstd::Map<dstd::String, double> out =
        test_view_common::number_by_key(got, "name", "n");
    return out;
}

dstd::Map<dstd::String, double> expect(int reads, int writes) {
    dstd::Map<dstd::String, double> out;
    if (reads) out["read"] = reads;
    if (writes) out["fwrite"] = writes;
    return out;
}

dstd::Map<dstd::String, double> plus(dstd::Map<dstd::String, double> a,
                                     const dstd::Map<dstd::String, double>& b) {
    for (const auto& [k, v] : b) a[k] += v;
    return a;
}

dstd::Vector<dstd::Path> write_two_dirs(TestEnvironment& env) {
    dstd::Vector<dstd::Path> gz;
    for (int i = 0; i < 2; ++i) {
        const dstd::Path dir =
            env.dir() / (dstd::String("d") + dstd::to_string(i));
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        gz.push_back(dir / "t.pfw.gz");
    }
    write_trace(gz[0], 100, 60, 20);
    write_trace(gz[1], 101, 40, 30);
    return gz;
}

dstd::Path index_two_dirs(dstd::Span<const dstd::Path> gz,
                          const trace::index::IndexerOptions& o) {
    dftu_utils_test::ok(
        dftu_utils_test::ok(
            trace::index::Indexer::open(dftu_utils_test::dstd_paths(gz), o))
            .build());
    return determine_index_path(gz.front(), o.index_dir);
}

void rewritten_trace_keeps_the_root_config(
    trace::index::schemas::dft::agg::AggregationConfig config) {
    TestEnvironment env{10};
    REQUIRE(env.is_valid());
    const dstd::Vector<dstd::Path> gz = write_two_dirs(env);

    trace::index::IndexerOptions o;
    o.index_dir = env.dir() / "idx";
    o.checkpoint_size = MEMBER_BYTES;
    o.aggregation = config;
    const dstd::Path root = index_two_dirs(gz, o);
    const dstd::Vector<ViewFile> left{{gz[0], root}};
    const dstd::Vector<ViewFile> right{{gz[1], root}};
    const dstd::Vector<ViewFile> both{{gz[0], root}, {gz[1], root}};

    CHECK(counts_of(left) == expect(60, 20));
    CHECK(counts_of(right) == expect(40, 30));

    write_trace(gz[0], 100, 7, 33);
    CHECK(counts_of(left) == expect(7, 33));
    // The other folder's tier answers with its trace gone.
    REQUIRE(dstd::fs::remove(gz[1]).has_value());
    CHECK(counts_of(right) == expect(40, 30));
    CHECK(counts_of(both) == plus(expect(7, 33), expect(40, 30)));

    auto index = dftu_utils_test::ok(trace::index::Index::open(root));
    const auto stored =
        dftu_utils_test::ok(trace::index::schemas::dft::agg::tier::read_config(
            dftu_utils_test::ok(index.snapshot())));
    REQUIRE(stored);
    CHECK(stored->params_hash == config.params_hash());
}

// A root of two dirs whose config record cannot be read back. A changed trace
// of one dir must not clear the tier of the other: the read of the changed
// dir is an error that names the root, and the other dir keeps its records.
template <class Record>
void unreadable_config_clears_nothing(const Record& record) {
    TestEnvironment env{10};
    REQUIRE(env.is_valid());
    const dstd::Vector<dstd::Path> gz = write_two_dirs(env);
    trace::index::IndexerOptions o;
    o.index_dir = env.dir() / "idx";
    o.checkpoint_size = MEMBER_BYTES;
    const dstd::Path root = index_two_dirs(gz, o);
    auto index = dftu_utils_test::ok(trace::index::Index::open(root));
    if constexpr (std::is_same_v<Record, dstd::String>) {
        run(trace::index::put_agg_meta(index, "config", record));
    } else {
        dftu_utils_test::ok(
            trace::index::schemas::dft::agg::tier::write_config(index, record));
    }

    auto right_ready = [&] {
        auto snapshot = dftu_utils_test::ok(index.snapshot());
        const auto file = snapshot.file(fileio::get_logical_path(gz[1]));
        REQUIRE(file);
        const auto state = trace::index::extension_state(
            snapshot, *file, trace::index::store::IndexExtension::Agg);
        return state && state->ready;
    };
    REQUIRE(right_ready());

    write_trace(gz[0], 100, 7, 33);
    REQUIRE(dstd::fs::remove(gz[1]).has_value());
    const auto changed = collect_of({{gz[0], root}});
    REQUIRE(!changed.has_value());
    CHECK(changed.error().message().find(root.str()) != dstd::String::npos);
    // The other dir either answers from its tier or errors; its records stay.
    const auto other = collect_of({{gz[1], root}});
    if (other.has_value()) {
        dstd::Map<dstd::String, double> got;
        for (std::int64_t r = 0; r < other->num_rows(); ++r)
            got[bstr(*other, r, "name")] = bnum(*other, r, "n");
        CHECK(got == expect(40, 30));
    }
    CHECK(right_ready());
}

// AggregationConfig::params_hash of the standard settings under the metric
// rules named "aggregated_totals".
constexpr std::uint64_t EARLIER_STANDARD_HASH = 3434365935238110453ULL;
constexpr dstd::StringView EARLIER_RULES = "aggregated_totals";

// The size and offset of one failed read at -4 beside a read of 8 at 16.
dstd::Vector<AggSpec> size_and_offset() {
    return {{AggOp::Mean, "size", "size"}, {AggOp::Min, "offset", "offset"}};
}

dstd::String answer_of(const View& view) {
    const dataframe::DataFrame got =
        dftu_utils_test::ok(view.agg(size_and_offset()).collect().get());
    REQUIRE(got.num_rows() == 1);
    return dstd::fmt<"size {} offset {}">(cell_text(got, 0, "size"),
                                          cell_text(got, 0, "offset"));
}

// The key under which the metric rules `rules` save a rollup of
// size_and_offset() over `gz`, and the key of its rest when `bucket` is empty.
std::uint64_t rollup_key(dstd::PathView gz, dstd::StringView rules,
                         dstd::StringView bucket) {
    dstd::String key;
    const auto add = [&](dstd::StringView s) {
        key.append(s);
        key.push_back('\0');
    };
    common::InputFileStat st;
    REQUIRE(common::stat_input(gz, st));
    add("3");
    add("reads=root");
    add(dstd::to_string(
        dftu_utils_test::ok(trace::index::get_schema("dftracer"))
            ->params_hash()));
    add(gz.str());
    add(dstd::to_string(st.size));
    add(dstd::to_string(static_cast<long long>(st.mtime)));
    add("");
    add(dstd::to_string(static_cast<int>(Phase::Any)));
    add("rows=data");
    add(dstd::to_string(1.0));
    for (const AggSpec& a : size_and_offset()) {
        add(dstd::to_string(static_cast<int>(a.op)));
        add(a.field);
        add(a.out_name);
        add("");
    }
    for (const dstd::StringView flag : {"0", "0", "0", "0", "accumfmt3"})
        add(flag);
    add(rules);
    if (!bucket.empty()) add(bucket);
    return dstd::hash::xxh3_64(key);
}

// Rewrites the tier of `gz` as the earlier rules built it: the failed read has
// size 0 and offset 0.
void write_earlier_tier(dstd::PathView root, dstd::PathView gz) {
    using trace::index::schemas::dft::agg::AggPartial;
    const auto index = dftu_utils_test::ok(trace::index::Index::open(root));
    const auto snapshot = dftu_utils_test::ok(index.snapshot());
    const dstd::String logical = fileio::get_logical_path(gz);
    const auto file = snapshot.file(logical);
    REQUIRE(file);
    auto build = dftu_utils_test::ok(trace::index::rebuild(index, logical));
    std::size_t partial_count = 0;
    dftu_utils_test::ok(trace::index::for_each_agg_partial(
        snapshot, *file,
        [&](std::uint64_t chunk, std::uint32_t cat, std::uint32_t name,
            std::uint32_t host, std::uint32_t extra,
            trace::index::schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            AggPartial p = dftu_utils_test::ok(AggPartial::deserialize(bytes));
            p.size = {};
            p.offset = {};
            for (const std::uint64_t v : {0, 8}) p.size.add(v);
            for (const std::uint64_t v : {0, 16}) p.offset.add(v);
            dstd::Vector<std::uint8_t> out;
            p.serialize_into(out);
            trace::index::put_agg_partial(
                build, chunk, cat, name, host, extra,
                static_cast<std::uint8_t>(kind),
                dstd::StringView(reinterpret_cast<const char*>(out.data()),
                                 out.size()));
            ++partial_count;
            return true;
        }));
    REQUIRE(partial_count == 1);
    dstd::HashMap<std::uint32_t, dstd::String> texts;
    dftu_utils_test::ok(trace::index::agg_file_texts(snapshot, *file, texts));
    for (const auto& [id, text] : texts)
        trace::index::put_agg_dictionary_entry(build, id, text);
    build.finish(trace::index::store::IndexExtension::Agg,
                 EARLIER_STANDARD_HASH);
    dftu_utils_test::ok(build.commit().get());

    auto config = trace::index::schemas::dft::agg::tier::make_config(
        trace::index::schemas::dft::agg::standard_aggregation_config());
    config.params_hash = EARLIER_STANDARD_HASH;
    dftu_utils_test::ok(
        trace::index::schemas::dft::agg::tier::write_config(index, config));
}

}  // namespace

TEST_SUITE("ViewAggConfigRebuild") {
    TEST_CASE("a tier and a rollup of the earlier metric rules are not read") {
        TestEnvironment env{10};
        REQUIRE(env.is_valid());
        // `ret` and `offset` of the first read.
        const auto trace_of = [&](dstd::StringView name, int ret, int offset) {
            const dstd::Path plain = env.dir() / name;
            {
                dftu_utils_test::FileOut o(plain);
                const int reads[2][2] = {{ret, offset}, {8, 16}};
                for (const auto& read : reads)
                    o << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                      << R"("tid":1,"ts":1000,"dur":5,"args":{"ret":)"
                      << read[0] << R"(,"offset":)" << read[1] << "}}\n";
            }
            const dstd::Path gz = dftu_utils_test::with_suffix(plain, ".gz");
            REQUIRE(dftu_utils_test::compress_file_to_gzip(plain, gz));
            return gz;
        };
        const dstd::Path gz = trace_of("t.pfw", -1, -4);
        trace::index::IndexerOptions o;
        o.index_dir = env.dir() / "idx";
        const auto index = [&](const dstd::Path& file) {
            return index_two_dirs({&file, 1}, o);
        };
        const dstd::Path root = index(gz);
        const View from_tier = View::from_file(gz, root);
        const dstd::Path rollups = env.dir() / "rollups";
        const View from_rollup = from_tier.rollup_root(rollups);
        const auto save = [&](const View& view) {
            dftu_utils_test::ok(
                view.agg(size_and_offset()).materialize().get());
        };

        // The state of another trace stands for the earlier answer.
        const dstd::Path other = trace_of("other.pfw", 4, 0);
        save(View::from_file(other, index(other)).rollup_root(rollups));
        {
            const auto db = trace::index::cache::open_rollup_db(
                rollups, trace::index::cache::CacheStore::Mode::ReadWrite);
            REQUIRE(db);
            const auto saved = dftu_utils_test::ok(db->usage());
            REQUIRE(saved.size() == 1);
            // The earlier key must differ from a key of today by the rules.
            REQUIRE(saved[0].sig ==
                    rollup_key(other,
                               trace::index::schemas::dft::agg::METRIC_RULES,
                               "0"));
            const auto earlier = dftu_utils_test::ok(
                trace::index::cache::read_rollup(*db, saved[0].sig));
            dftu_utils_test::ok(trace::index::cache::persist_rollup(
                *db, rollup_key(gz, EARLIER_RULES, "0"),
                rollup_key(gz, EARLIER_RULES, ""), 0, {}, *earlier));
        }
        write_earlier_tier(root, gz);

        CHECK(answer_of(from_rollup) == "size 8 offset -4");
        CHECK(answer_of(from_tier) == "size 8 offset -4");

        CHECK(index(gz) == root);
        dstd::fs::remove(gz).discard();
        CHECK(answer_of(from_tier) == "size 8 offset -4");
    }

    TEST_CASE("the standard settings") {
        rewritten_trace_keeps_the_root_config(
            trace::index::schemas::dft::agg::standard_aggregation_config());
    }

    TEST_CASE("compute_percentiles off") {
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        c.compute_percentiles = false;
        rewritten_trace_keeps_the_root_config(c);
    }

    TEST_CASE("relative time") {
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        c.use_relative_time = true;
        c.reference_timestamp = BASE_TS - 5;
        rewritten_trace_keeps_the_root_config(c);
    }

    TEST_CASE("normalize_time") {
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        c.normalize_time = true;
        rewritten_trace_keeps_the_root_config(c);
    }

    TEST_CASE("compute_statistics off") {
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        c.compute_statistics = false;
        rewritten_trace_keeps_the_root_config(c);
    }

    TEST_CASE("another percentile list") {
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        c.percentiles = {0.5, 0.99};
        rewritten_trace_keeps_the_root_config(c);
    }

    TEST_CASE("another sketch accuracy") {
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        c.sketch_accuracy = 0.05;
        rewritten_trace_keeps_the_root_config(c);
    }

    TEST_CASE("a config record of the earlier layout, short") {
        dstd::String record;
        dstd::append_u64_be(record, 1'000'000);
        dstd::append_u64_be(record, 0x1234);
        record.push_back('\x01');
        unreadable_config_clears_nothing(record);
    }

    TEST_CASE("a config record of the earlier layout, with extra keys") {
        dstd::String record;
        dstd::append_u64_be(record, 1'000'000);
        dstd::append_u64_be(record, 0x1234);
        record.push_back('\x01');
        record += "first_extra_group_key\x1fsecond_extra_group_key";
        REQUIRE(record.size() >= 37);
        unreadable_config_clears_nothing(record);
    }

    TEST_CASE("a stored hash its settings do not give") {
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        auto stored = trace::index::schemas::dft::agg::tier::make_config(c);
        stored.params_hash ^= 1;
        unreadable_config_clears_nothing(stored);
    }

    TEST_CASE("partials of other aggregation rules are not read") {
        TestEnvironment env{10};
        REQUIRE(env.is_valid());
        const dstd::Vector<dstd::Path> gz = write_two_dirs(env);
        trace::index::IndexerOptions o;
        o.index_dir = env.dir() / "idx";
        o.checkpoint_size = MEMBER_BYTES;
        const dstd::Path root = index_two_dirs(gz, o);
        const View view =
            View::from_files(dstd::Vector<ViewFile>{{gz[0], root}})
                .group_by({GroupKey::name()})
                .agg({{AggOp::Count, "", "n"}});
        const auto records = [&] {
            return default_runtime().submit(view.collect_index_records()).get();
        };
        CHECK(dftu_utils_test::ok(records()).regular.num_rows() == 2);

        // The files and the record agree on a hash that the settings do not
        // give now, which is how an index of an earlier version looks.
        {
            auto index = dftu_utils_test::ok(trace::index::Index::open(root));
            auto stored = trace::index::schemas::dft::agg::tier::make_config(
                trace::index::schemas::dft::agg::standard_aggregation_config());
            stored.compute_percentiles = !stored.compute_percentiles;
            dftu_utils_test::ok(
                trace::index::schemas::dft::agg::tier::write_config(index,
                                                                    stored));
        }
        const auto refused = records();
        REQUIRE(!refused.has_value());
        CHECK(refused.error().message().find("other aggregation rules") !=
              dstd::String::npos);
        CHECK(counts_of({{gz[0], root}}) == expect(60, 20));
    }

    TEST_CASE("an extra group key the record cannot hold is refused") {
        TestEnvironment env{10};
        REQUIRE(env.is_valid());
        auto index = dftu_utils_test::ok(
            trace::index::Index::open((env.dir() / ".dftindex").str()));
        for (const char* bad : {"",
                                "a\x1f"
                                "b"}) {
            auto c =
                trace::index::schemas::dft::agg::standard_aggregation_config();
            c.extra_group_keys = {"fine", bad};
            const auto written =
                trace::index::schemas::dft::agg::tier::write_config(
                    index,
                    trace::index::schemas::dft::agg::tier::make_config(c));
            CHECK(!written.has_value());
        }
        auto c = trace::index::schemas::dft::agg::standard_aggregation_config();
        c.extra_group_keys = {"epoch", "step"};
        dftu_utils_test::ok(trace::index::schemas::dft::agg::tier::write_config(
            index, trace::index::schemas::dft::agg::tier::make_config(c)));
        const auto read = dftu_utils_test::ok(
            trace::index::schemas::dft::agg::tier::read_config(
                dftu_utils_test::ok(index.snapshot())));
        REQUIRE(read);
        CHECK(read->extra_group_keys == c.extra_group_keys);
    }
}
