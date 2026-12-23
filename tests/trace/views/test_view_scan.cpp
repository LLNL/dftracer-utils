// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/fileio/gzip_line_writer.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <atomic>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

TEST_SUITE("View") {
    TEST_CASE(
        "View - builder ops return independent views (lazy, no shared state)") {
        const auto& s = shared_trace();
        View base = View::from_file(dstd::Path(s.gz), s.idx);
        View posix = base.duql(R"(cat == "POSIX")");
        View stdio = base.duql(R"(cat == "STDIO")");

        // Deriving posix/stdio must not mutate base or each other.
        StringSink s_base, s_posix, s_stdio;
        dftu_utils_test::ok(base.sink_json(s_base).get());
        dftu_utils_test::ok(posix.sink_json(s_posix).get());
        dftu_utils_test::ok(stdio.sink_json(s_stdio).get());

        CHECK(s_base.lines().size() == 50);
        CHECK(s_posix.lines().size() == 30);
        CHECK(s_stdio.lines().size() == 20);
    }

    TEST_CASE("View - query filters to matching events") {
        const auto& s = shared_trace();
        StringSink sink;
        auto stats =
            dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                    .duql(R"(cat == "POSIX")")
                                    .sink_json(sink)
                                    .get());

        auto lines = sink.lines();
        CHECK(lines.size() == 30);
        CHECK(count_containing(lines, "POSIX") == 30);
        CHECK(count_containing(lines, "STDIO") == 0);
        CHECK(stats.events_matched == 30);
        CHECK(stats.events_scanned >= 30);
    }

    TEST_CASE("View - chained filters AND together") {
        const auto& s = shared_trace();
        StringSink sink;
        dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                .duql(R"(cat == "POSIX")")
                                .duql(R"(name == "read")")
                                .sink_json(sink)
                                .get());

        CHECK(sink.lines().size() == 30);  // all POSIX are "read"
    }

    TEST_CASE("View - no filter streams all events") {
        const auto& s = shared_trace();
        StringSink sink;
        auto stats = dftu_utils_test::ok(
            View::from_file(dstd::Path(s.gz), s.idx).sink_json(sink).get());

        CHECK(sink.lines().size() == 50);
        CHECK(stats.events_matched == 50);
    }

    TEST_CASE("View - a record after any JSON blank streams with no filter") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const dstd::Path pfw = env.dir() / "blanks.pfw";
        dftu_utils_test::FileOut ofs(pfw);
        const char* const leads[] = {"", " ", "\t", "\r", " \r\t"};
        int ts = 0;
        for (const char* lead : leads)
            ofs << lead
                << R"({"ph":"X","name":"read","cat":"POSIX","pid":1,"tid":1,)"
                << R"("ts":)" << ts++ << R"(,"dur":1,"args":{}})" << "\n";
        ofs.close();
        const dstd::Path gz = gzip_pfw_and_index(pfw);

        StringSink all;
        auto stats = dftu_utils_test::ok(view_of(gz).sink_json(all).get());
        CHECK(all.lines().size() == 5);
        CHECK(stats.events_matched == 5);
        StringSink filtered;
        dftu_utils_test::ok(
            view_of(gz).duql(R"(cat == "POSIX")").sink_json(filtered).get());
        CHECK(filtered.lines().size() == 5);
    }

    TEST_CASE("View - head caps exported events") {
        const auto& s = shared_trace();
        StringSink sink;
        auto stats =
            dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                    .head(10)
                                    .sink_json(sink)
                                    .get());

        CHECK(sink.lines().size() == 10);
        CHECK(stats.truncated);
    }

    TEST_CASE("View - head/slice paginate collect rows") {
        const auto& s = shared_trace();
        auto full = dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                            .group_by({GroupKey::name()})
                                            .collect()
                                            .get());
        REQUIRE(full.num_rows() == 2);  // read (POSIX), fwrite (STDIO)

        auto one = dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                           .group_by({GroupKey::name()})
                                           .head(1)
                                           .collect()
                                           .get());
        CHECK(one.num_rows() == 1);

        auto rest = dftu_utils_test::ok(
            View::from_file(dstd::Path(s.gz), s.idx)
                .group_by({GroupKey::name()})
                .slice(1, std::numeric_limits<std::int64_t>::max())
                .collect()
                .get());
        CHECK(rest.num_rows() == 1);
    }

    TEST_CASE("View - a completed scan covers every chunk it read") {
        const auto& s = shared_trace();
        StringSink sink;
        auto stats = dftu_utils_test::ok(
            View::from_file(dstd::Path(s.gz), s.idx).sink_json(sink).get());

        CHECK(stats.chunks_scanned > 0);
        CHECK(stats.chunks_covered == stats.chunks_scanned);
    }

    // Coverage is what the scan read, not what it returned: a head stops the
    // fan-out but does not un-read a chunk the scan had already drained.
    TEST_CASE("View - a head does not retract coverage of a drained chunk") {
        const auto& s = shared_trace();
        StringSink sink;
        auto stats =
            dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                    .head(10)
                                    .sink_json(sink)
                                    .get());

        CHECK(stats.truncated);
        CHECK(stats.chunks_covered == stats.chunks_scanned);
    }

    // The invariant an artifact built during a scan depends on: a chunk cut
    // short must never be claimed, or a later query prunes against data that
    // was never seen and silently loses matches.
    TEST_CASE("View - a chunk abandoned mid-scan is never claimed") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // A chunk is handed over one 4 MB read at a time, so it takes a chunk
        // bigger than that for a cancel to land inside one rather than
        // between two. 60k events is about 5 MB uncompressed.
        dstd::Path gz = create_mixed_trace(env, 60000, 0);
        dstd::Path idx = determine_index_path(gz);

        SUBCASE("cancelled before the first batch") {
            StringSink sink;
            auto stats =
                dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                        .cancel_when([] { return true; })
                                        .sink_json(sink)
                                        .get());
            CHECK(stats.chunks_covered == 0);
        }

        SUBCASE("cancelled part-way through a chunk") {
            // Flips once the first batch has been handed over, so the scan is
            // inside a chunk when it sees the cancel.
            struct CancelAfterFirstBatch : ExportSink {
                std::atomic<std::uint64_t> events{0};
                void write(dstd::StringView data) override {
                    if (data == "\n") events.fetch_add(1);
                }
            } sink;

            auto stats = dftu_utils_test::ok(
                View::from_file(gz, idx)
                    .cancel_when([&] { return sink.events.load() > 0; })
                    .sink_json(sink)
                    .get());

            REQUIRE(stats.chunks_scanned == 1);
            // Part of the chunk, but not all of it, and so none of it.
            CHECK(sink.events.load() > 0);
            CHECK(sink.events.load() < 60000);
            CHECK(stats.chunks_covered == 0);
        }
    }

    // Regression: a multi-member gzip must not drop the event straddling each
    // member boundary. Small members force many boundaries; every event must be
    // read exactly once (no drop, no duplicate).
    TEST_CASE("View - multi-member scan reads every event") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const int n = 60;  // ~10 members at 512 bytes
        dstd::Path gz = create_multimember_trace(env, n, 512);
        dstd::Path idx = determine_index_path(gz);
        dftu_utils_test::ok(
            dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                    {dstd::String(gz.str())}))
                .build());

        StringSink sink;
        auto stats =
            dftu_utils_test::ok(View::from_file(gz, idx).sink_json(sink).get());

        CHECK(stats.events_matched == static_cast<std::uint64_t>(n));
        CHECK(sink.lines().size() == static_cast<std::size_t>(n));
    }

    // sink_trace writes the events back out through the parallel writer as a
    // multi-member gzip trace; every event must survive the round-trip.
    TEST_CASE("View - sink_trace round-trips every event") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        const int n = 60;  // multi-member source; small members below
        dstd::Path gz = create_multimember_trace(env, n, 512);
        dstd::Path idx = determine_index_path(gz);

        dstd::Path out = env.dir() / "merged.pfw.gz";
        TraceWriteOptions opts;
        opts.output_path = out.str();
        opts.member_size = 4096;  // small members -> many boundaries
        opts.worker_count = 4;
        opts.compress = true;
        auto stats = dftu_utils_test::ok(
            View::from_file(gz, idx).sink_trace(opts).get());
        CHECK(stats.events_matched == static_cast<std::uint64_t>(n));

        dstd::Path oidx = determine_index_path(out);
        StringSink sink;
        auto rstats = dftu_utils_test::ok(
            View::from_file(out, oidx).sink_json(sink).get());
        CHECK(rstats.events_matched == static_cast<std::uint64_t>(n));
        CHECK(sink.lines().size() == static_cast<std::size_t>(n));
    }

    // A write that cannot open its output fails before any scan starts.
    TEST_CASE("View - an indexed sink_trace to an unwritable path fails") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_multimember_trace(env, 300, 512);
        dstd::Path idx = determine_index_path(gz);
        const dstd::Path blocker = env.dir() / "a_file";
        REQUIRE(dstd::fs::write_file(blocker, "x").has_value());
        TraceWriteOptions opts;
        opts.output_path = (blocker / "out.pfw.gz").str();
        opts.member_size = 4096;
        opts.worker_count = 4;
        opts.build_index = true;
        dftu_utils_test::expect_error(
            View::from_file(gz, idx).sink_trace(opts).get(),
            dftracer::utils::common::ErrorCode::Io);
    }

    // The index built inline during sink_trace (build_index) must be
    // byte-for-byte equivalent, for reads and pruned queries, to one built
    // lazily by the standard indexer over the identical output bytes.
    TEST_CASE("View - fused inline index matches a lazily-built index") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Mixed cats so a cat filter can prune whole members.
        dstd::Path gz = create_mixed_trace(env, 20, 20);
        dstd::Path idx = determine_index_path(gz);

        // A: write the output with the index fused into the write.
        dstd::Path dir_a = env.dir() / "a";
        REQUIRE(dstd::fs::create_directories(dir_a).has_value());
        const dstd::Path out_agz = dir_a / "out.pfw.gz";
        TraceWriteOptions opts;
        opts.output_path = out_agz.str();
        opts.member_size = 512;  // small members -> several to key per-member
        opts.worker_count = 4;
        opts.compress = true;
        opts.build_index = true;
        auto st = dftu_utils_test::ok(
            View::from_file(gz, idx).sink_trace(opts).get());
        REQUIRE(dstd::fs::exists(out_agz).value());
        const dstd::Path idx_a = determine_index_path(out_agz);
        // The write built the index, not a separate pass.
        REQUIRE(dstd::fs::exists(idx_a).value());

        // B: identical output bytes in a fresh dir; View auto-indexes it lazily
        // via the standard indexer (the ground truth).
        dstd::Path dir_b = env.dir() / "b";
        REQUIRE(dstd::fs::create_directories(dir_b).has_value());
        const dstd::Path out_bgz = dir_b / "out.pfw.gz";
        REQUIRE(dstd::fs::copy_file(out_agz, out_bgz,
                                    dstd::fs::CopyMode::FailIfExists)
                    .has_value());
        const dstd::Path idx_b = determine_index_path(out_bgz);

        auto run = [](dstd::PathView f, dstd::PathView ix, dstd::StringView q) {
            StringSink s;
            View v = View::from_file(dstd::Path(f), dstd::Path(ix));
            if (!q.empty()) v = v.duql(q);
            dftu_utils_test::ok(v.sink_json(s).get());
            auto ls = s.lines();
            std::sort(ls.begin(), ls.end());
            return ls;
        };

        // Full scan and pruned queries: fused (A) must equal lazy (B).
        CHECK(run(out_agz, idx_a, {}) == run(out_bgz, idx_b, {}));
        CHECK(run(out_agz, idx_a, R"(cat == "POSIX")") ==
              run(out_bgz, idx_b, R"(cat == "POSIX")"));
        CHECK(run(out_agz, idx_a, R"(cat == "STDIO")") ==
              run(out_bgz, idx_b, R"(cat == "STDIO")"));
        // A query matching nothing: the bloom must prune without dropping a
        // real match (both empty).
        CHECK(run(out_agz, idx_a, R"(name == "does_not_exist")").empty());
        CHECK(run(out_bgz, idx_b, R"(name == "does_not_exist")").empty());
        // Fused full scan returns every written event.
        CHECK(run(out_agz, idx_a, {}).size() == st.events_matched);
    }

    // Parts are folded and compressed on parallel workers, so the member
    // table, the bloom pruning and the columns must still equal a fresh build
    // of the same bytes.
    TEST_CASE("View - fused multi-part index matches a lazily-built index") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_mixed_trace(env, 400, 400);
        dstd::Path idx = determine_index_path(gz);

        dstd::Path dir_a = env.dir() / "a";
        dstd::Path dir_b = env.dir() / "b";
        REQUIRE(dstd::fs::create_directories(dir_a).has_value());
        REQUIRE(dstd::fs::create_directories(dir_b).has_value());
        TraceWriteOptions opts;
        opts.output_path = (dir_a / "out").str();
        opts.member_size = 512;
        opts.part_size = 8192;
        opts.worker_count = 4;
        opts.build_index = true;
        dftu_utils_test::ok(View::from_file(gz, idx).sink_trace(opts).get());

        dstd::Vector<dstd::String> parts_a, parts_b;
        const auto part_path = [&](int i) {
            return dstd::PathView(opts.output_path) /
                   dstd::fmt<"part-{:05}.pfw.gz">(i);
        };
        for (int i = 0; dstd::fs::exists(part_path(i)).value(); ++i) {
            parts_a.emplace_back(part_path(i).str());
            parts_b.push_back(dstd::String(
                (dir_b / dstd::PathView(parts_a.back()).filename()).str()));
            REQUIRE(dstd::fs::copy_file(parts_a.back(), parts_b.back(),
                                        dstd::fs::CopyMode::FailIfExists)
                        .has_value());
        }
        REQUIRE(parts_a.size() > 2);

        const dstd::Path idx_a = determine_index_path(parts_a[0]);
        const dstd::Path idx_b = determine_index_path(parts_b[0]);
        std::uint64_t scanned_a = 0, scanned_b = 0, matched_a = 0,
                      matched_b = 0;
        dstd::Vector<dstd::String> cols_a, cols_b;
        for (std::size_t i = 0; i < parts_a.size(); ++i) {
            auto q = [&](dstd::PathView f, dstd::PathView ix, std::uint64_t& sc,
                         std::uint64_t& mt, dstd::Vector<dstd::String>& cols) {
                StringSink sink;
                auto stt = dftu_utils_test::ok(
                    View::from_file(dstd::Path(f), dstd::Path(ix))
                        .duql(R"(cat == "STDIO")")
                        .sink_json(sink)
                        .get());
                sc += stt.events_scanned;
                mt += stt.events_matched;
                for (auto& c : dftu_utils_test::ok(
                         View::from_file(dstd::Path(f), dstd::Path(ix))
                             .columns()))
                    cols.emplace_back(c);
            };
            q(parts_a[i], idx_a, scanned_a, matched_a, cols_a);
            q(parts_b[i], idx_b, scanned_b, matched_b, cols_b);
        }
        CHECK(matched_a == 400);
        CHECK(matched_a == matched_b);
        CHECK(scanned_a == scanned_b);
        CHECK(cols_a == cols_b);

        for (std::size_t i = 0; i < parts_a.size(); ++i) {
            auto ma = dftu_utils_test::indexed_members(idx_a, parts_a[i]);
            auto mb = dftu_utils_test::indexed_members(idx_b, parts_b[i]);
            REQUIRE(!ma.empty());
            REQUIRE(ma.size() == mb.size());
            for (std::size_t k = 0; k < ma.size(); ++k) {
                CHECK(ma[k].member_idx == mb[k].member_idx);
                CHECK(ma[k].c_offset == mb[k].c_offset);
                CHECK(ma[k].c_size == mb[k].c_size);
                CHECK(ma[k].uc_offset == mb[k].uc_offset);
                CHECK(ma[k].uc_size == mb[k].uc_size);
                CHECK(ma[k].first_line_num == mb[k].first_line_num);
                CHECK(ma[k].last_line_num == mb[k].last_line_num);
            }
        }
    }

    // A cancel while batches are on the way to the writer ends the write: the
    // producers stop, the writer aborts and nothing is left at the target.
    TEST_CASE("View - a sink_trace cancelled mid-write leaves nothing") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_multimember_trace(env, 3000, 512);
        dstd::Path idx = determine_index_path(gz);
        const dstd::Path dir = env.dir() / "out";
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        TraceWriteOptions opts;
        opts.output_path = (dir / "c.pfw.gz").str();
        opts.member_size = 1024;
        opts.build_index = true;
        auto polls = dstd::make_shared<std::atomic<int>>(0);
        auto result = View::from_file(gz, idx)
                          .cancel_when([polls] { return ++*polls > 20; })
                          .sink_trace(opts)
                          .get();
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().is(dstd::Condition::Cancelled));
        CHECK(*polls > 20);
        std::size_t left = 0;
        auto walked =
            dstd::fs::walk(dir, [&](dstd::PathView path, dstd::fs::FileKind) {
                if (path.str() == dir.str())
                    return dstd::fs::WalkAction::Continue;
                ++left;
                return dstd::fs::WalkAction::SkipDir;
            });
        REQUIRE(walked.has_value());
        CHECK(left == 0);
    }

    // The index fed by the write leaves the aggregation tier unbuilt, so the
    // tier of the output, read in a root where other files have theirs,
    // holds every event.
    TEST_CASE("View - the aggregation tier of an indexed sink_trace is whole") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_mixed_trace(env, 30, 20);
        const dstd::Path root = env.dir() / "shared";
        const View source =
            View::from_file(gz, determine_index_path(gz, root.str()));
        const auto regular =
            dftu_utils_test::ok(source.collect_index_records().get()).regular;
        REQUIRE(regular.num_rows() > 0);
        const dstd::Path out = env.dir() / "agg.pfw.gz";
        TraceWriteOptions opts;
        opts.output_path = out.str();
        opts.member_size = 512;
        opts.build_index = true;
        opts.index_dir = root.str();
        dftu_utils_test::ok(source.sink_trace(opts).get());
        const auto written =
            dftu_utils_test::ok(
                View::from_file(out, determine_index_path(out, root.str()))
                    .collect_index_records()
                    .get())
                .regular;
        CHECK(written.num_rows() == regular.num_rows());
    }

    TEST_CASE("View - sink_trace writes the plan's select and take") {
        const auto& s = shared_trace();  // 30 POSIX + 20 STDIO
        TestEnvironment env(0);
        const auto written = [&](View v, dstd::StringView name) {
            TraceWriteOptions opts;
            opts.output_path = (env.dir() / name).str();
            dftu_utils_test::ok(v.sink_trace(opts).get());
            StringSink sink;
            dftu_utils_test::ok(
                View::from_file(opts.output_path,
                                determine_index_path(opts.output_path))
                    .sink_json(sink)
                    .get());
            return sink.lines();
        };
        const View base = View::from_file(s.gz, s.idx);
        const auto taken =
            written(base.duql(R"(cat == "POSIX" | take 7)"), "take.pfw.gz");
        CHECK(taken.size() == 7);
        const auto projected =
            written(base.duql(R"(cat == "STDIO")").select({"name", "dur"}),
                    "select.pfw.gz");
        REQUIRE(projected.size() == 20);
        for (const auto& line : projected) {
            CHECK(dstd::StringView(line).find("\"cat\"") ==
                  dstd::StringView::npos);
            CHECK(dstd::StringView(line).find("\"dur\"") !=
                  dstd::StringView::npos);
        }
    }

    TEST_CASE("View - group_by + agg (count/sum/min/max/mean)") {
        const auto& s = shared_trace();  // POSIX dur 10..39
        auto table =
            dftu_utils_test::ok(View::from_file(s.gz, s.idx)
                                    .group_by({GroupKey::cat()})
                                    .agg({{AggOp::Count, "", "n"},
                                          {AggOp::Sum, "dur", "sum_dur"},
                                          {AggOp::Min, "dur", "min_dur"},
                                          {AggOp::Max, "dur", "max_dur"},
                                          {AggOp::Mean, "dur", "mean_dur"}})
                                    .collect()
                                    .get());

        CHECK(bhas(table, "cat"));
        REQUIRE(table.num_rows() == 2);  // POSIX, STDIO

        std::int64_t posix = -1;
        for (std::int64_t i = 0; i < table.num_rows(); ++i)
            if (bstr(table, i, "cat") == "posix") posix = i;
        REQUIRE(posix >= 0);
        // 30 POSIX events, dur = 10,11,...,39
        CHECK(bnum(table, posix, "n") == doctest::Approx(30));        // count
        CHECK(bnum(table, posix, "sum_dur") ==
              doctest::Approx(30 * 24.5));                            // sum
        CHECK(bnum(table, posix, "min_dur") == doctest::Approx(10));  // min
        CHECK(bnum(table, posix, "max_dur") == doctest::Approx(39));  // max
        CHECK(bnum(table, posix, "mean_dur") == doctest::Approx(24.5));  // mean
    }

    TEST_CASE("View - collect with no group_by returns the matching events") {
        const auto& s = shared_trace();  // 30 POSIX + 20 STDIO = 50 events
        auto table =
            dftu_utils_test::ok(View::from_file(s.gz, s.idx).collect().get());
        REQUIRE(table.num_rows() == 50);
        // Every event row carries the top-level columns.
        for (const char* c : {"name", "cat", "pid", "tid", "ts", "dur", "ph"})
            CHECK(bhas(table, c));
        // Not an aggregate: there is no synthesized count column.
        CHECK_FALSE(bhas(table, "count"));

        // A filter narrows the event rows; select projects columns.
        auto posix = dftu_utils_test::ok(View::from_file(s.gz, s.idx)
                                             .duql(R"(cat == "POSIX")")
                                             .select({"name", "dur"})
                                             .collect()
                                             .get());
        CHECK(posix.num_rows() == 30);
        REQUIRE(posix.num_columns() == 2);
        CHECK(bhas(posix, "name"));
        CHECK(bhas(posix, "dur"));
    }

    TEST_CASE(
        "View - a flattened arg named like a top-level field stays a "
        "distinct args.<key> column") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // Each event's top-level "name" is "read"/"write"; its arg "name" is a
        // different string, so the row frame must carry both "name" (top-level)
        // and "args.name" (the arg) without a schema collision.
        dstd::Path pfw = env.dir() / "collide.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,)"
                   R"("ts":1000,"dur":10,"args":{"name":"inner_read"}})"
                << "\n";
            ofs << R"({"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":1,)"
                   R"("ts":1100,"dur":10,"args":{"name":"inner_write"}})"
                << "\n";
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);

        // Empty select: every column, including both "name" and "args.name".
        dataframe::DataFrame all =
            dftu_utils_test::ok(View::from_file(gz, idx).collect().get());
        REQUIRE(bhas(all, "name"));
        REQUIRE(bhas(all, "args.name"));
        dstd::Map<dstd::String, dstd::String> top_by_arg =
            test_view_common::text_by_key(all, "name", "args.name");
        CHECK(top_by_arg["read"] == "inner_read");
        CHECK(top_by_arg["write"] == "inner_write");

        // A bare "name" select still resolves to the top-level field; the arg
        // is only reachable via its "args." prefix.
        dataframe::DataFrame bare_name = dftu_utils_test::ok(
            View::from_file(gz, idx).select({"name"}).collect().get());
        REQUIRE(bare_name.num_columns() == 1);
        CHECK(bhas(bare_name, "name"));
        CHECK_FALSE(bhas(bare_name, "args.name"));

        dataframe::DataFrame arg_name = dftu_utils_test::ok(
            View::from_file(gz, idx).select({"args.name"}).collect().get());
        REQUIRE(arg_name.num_columns() == 1);
        CHECK(bhas(arg_name, "args.name"));
        CHECK_FALSE(bhas(arg_name, "name"));
    }

    TEST_CASE(
        "View - nested args are columns and short names resolve to args") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "nested.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"ph":1,"name":"hot","cat":"APP","pid":1,"tid":1,)"
                   R"("ts":1000,"dur":42,"args":{"dur":{"p99":7000},)"
                   R"("counters":{"X":{"p50":3}},"label":{"v":"A"},)"
                   R"("cqe.raw_ns":5}})"
                << "\n";
            ofs << R"({"ph":1,"name":"cold","cat":"APP","pid":1,"tid":1,)"
                   R"("ts":1010,"dur":20,"args":{"dur":{"p99":500},)"
                   R"("counters":{"X":{"p50":3}},"label":{"v":"B"}}})"
                << "\n";
            ofs << R"({"ph":1,"name":"flat","cat":"APP","pid":1,"tid":1,)"
                   R"("ts":2000,"dur":7,"args":{"run":1}})"
                << "\n";
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        View v = test_view_common::indexed_view(gz);

        dataframe::DataFrame all = dftu_utils_test::ok(v.collect().get());
        REQUIRE(all.num_rows() == 3);
        dstd::Vector<dstd::String> collected = dstd::to_strings(all.names);
        dstd::Vector<dstd::String> declared = v.lazy().schema();
        std::sort(collected.begin(), collected.end());
        std::sort(declared.begin(), declared.end());
        auto joined = [](dstd::Span<const dstd::String> xs) {
            dstd::String out;
            for (const auto& x : xs) out += x + ",";
            return out;
        };
        CAPTURE(joined(collected));
        CAPTURE(joined(declared));
        CHECK(collected == declared);
        for (const char* c : {"args.dur.p99", "args.counters.X.p50",
                              "args.label.v", "args.cqe.raw_ns", "args.run"})
            CHECK(std::binary_search(collected.begin(), collected.end(),
                                     dstd::String(c)));
        dstd::Vector<dstd::String> index_cols;
        for (const auto& name : dftu_utils_test::ok(v.columns()))
            index_cols.emplace_back(name);
        for (const dstd::String& c : collected) {
            if (c.rfind("args.", 0) != 0) continue;
            CAPTURE(c);
            CHECK(std::find(index_cols.begin(), index_cols.end(),
                            dstd::String(c.substr(5))) != index_cols.end());
        }

        dataframe::DataFrame sel = dftu_utils_test::ok(
            v.select({"name", "dur", "dur.p99"}).collect().get());
        REQUIRE(dstd::to_strings(sel.names) ==
                dstd::Vector<dstd::String>{"name", "dur", "args.dur.p99"});
        dstd::Map<dstd::String, dstd::Pair<double, double>> by_name;
        for (std::int64_t i = 0; i < sel.num_rows(); ++i)
            if (bstr(sel, i, "name") != "flat")
                by_name[bstr(sel, i, "name")] = {bnum(sel, i, "dur"),
                                                 bnum(sel, i, "args.dur.p99")};
        CHECK(by_name["hot"] == dstd::Pair<double, double>{42, 7000});
        CHECK(by_name["cold"] == dstd::Pair<double, double>{20, 500});

        dataframe::DataFrame grouped =
            dftu_utils_test::ok(v.group_by({GroupKey::field("counters.X.p50")})
                                    .agg({{AggOp::Count, "", "n"}})
                                    .collect()
                                    .get());
        REQUIRE(grouped.num_rows() == 2);
        dstd::Map<dstd::String, double> counts;
        for (std::int64_t i = 0; i < grouped.num_rows(); ++i)
            counts[dstd::String(dataframe::cell_to_string(
                grouped.columns[0], i))] = bnum(grouped, i, "n");
        CHECK(counts["3"] == 2);

        dataframe::DataFrame tree = test_view_common::run(
            v.duql(R"(name != "flat")")
                .call_tree({"pid", "tid"}, "ts", "dur", "label.v")
                .collect());
        dstd::Vector<dstd::String> labels;
        for (std::int64_t i = 0; i < tree.num_rows(); ++i)
            labels.push_back(bstr(tree, i, "name"));
        std::sort(labels.begin(), labels.end());
        CHECK(labels == dstd::Vector<dstd::String>{"A", "B"});
    }

    TEST_CASE(
        "View - a batched call tree on a nested arg keeps refused lines") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path pfw = env.dir() / "refused.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            for (int i = 0; i < 20; ++i)
                ofs << R"({"ph":1,"name":"plain","cat":"APP","pid":2,)"
                       R"("tid":1,"ts":)"
                    << 5000 + i * 100
                    << R"(,"dur":10,"args":{"label":)"
                       R"({"v":"P"}}})"
                    << "\n";
            ofs << R"({"ph":1,"name":"hot","cat":"APP","pid":1,"tid":1,)"
                   R"("ts":1000,"dur":42,"args":{"label":{"v":"A"},)"
                   R"("f":1e400,"big":123456789012345678901234567890}})"
                << "\n";
            ofs << R"({"ph":1,"name":"mid","cat":"APP","pid":1,"tid":1,)"
                   R"("ts":1010,"dur":20,"args":{"label":{"v":"B"},)"
                   R"("s":"x\qy"}})"
                << "\n";
            ofs << "{\"ph\":1,\"name\":\"cold\",\"cat\":\"APP\",\"pid\":1,"
                   "\"tid\":1,\"ts\":1020,\"dur\":5,\"args\":{\"label\":"
                   "{\"v\":\"C\"},\"s\":\"p\xff"
                   "q\"}}\n";
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        View v = test_view_common::indexed_view(gz);
        const auto [tree, flame] = test_view_common::run(dataframe::collect_all(
            v.call_tree({"pid", "tid"}, "ts", "dur", "label.v"),
            v.flamegraph({"pid", "tid"}, "ts", "dur", "label.v")));
        CHECK(flame.num_rows() > 0);
        dstd::Vector<dstd::String> labels;
        for (std::int64_t i = 0; i < tree.num_rows(); ++i)
            if (bstr(tree, i, "name") != "P")
                labels.push_back(bstr(tree, i, "name"));
        std::sort(labels.begin(), labels.end());
        CHECK(tree.num_rows() == 23);
        CHECK(labels == dstd::Vector<dstd::String>{"A", "B", "C"});
    }

    TEST_CASE(
        "View - agg_numeric_args aggregates every numeric arg as a mean") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_trace_with_counters(env);
        dstd::Path idx = determine_index_path(gz);

        // ph=2 cpu counters: (user_pct,idle_pct) = (40,60) and (80,20).
        auto table = dftu_utils_test::ok(View::from_file(gz, idx)
                                             .phase(Phase::Counters)
                                             .group_by({GroupKey::name()})
                                             .agg_numeric_args()
                                             .collect()
                                             .get());

        // No fixed agg -> "count", then the sorted union of numeric args.
        CHECK(bhas(table, "name"));
        CHECK(bhas(table, "count"));
        CHECK(bhas(table, "idle_pct"));
        CHECK(bhas(table, "user_pct"));

        REQUIRE(table.num_rows() == 1);
        CHECK(bstr(table, 0, "name") == "cpu");
        CHECK(bnum(table, 0, "count") == doctest::Approx(2));  // count
        CHECK(bnum(table, 0, "idle_pct") ==
              doctest::Approx(40));                            // mean (60,20)
        CHECK(bnum(table, 0, "user_pct") ==
              doctest::Approx(60));                            // mean (40,80)
    }

    TEST_CASE(
        "View - agg_numeric_args applies a set of reductions per numeric arg") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_trace_with_counters(env);
        dstd::Path idx = determine_index_path(gz);

        // ph=2 cpu counters: user_pct=(40,80), idle_pct=(60,20).
        auto table = dftu_utils_test::ok(
            View::from_file(gz, idx)
                .phase(Phase::Counters)
                .group_by({GroupKey::name()})
                .agg_numeric_args({AggSpec(AggOp::Sum), AggSpec(AggOp::Max),
                                   AggSpec(AggOp::Mean)})
                .collect()
                .get());

        REQUIRE(table.num_rows() == 1);
        // Each arg emits one <op>_<arg> column; the legacy bare name is gone.
        CHECK_FALSE(bhas(table, "user_pct"));
        CHECK(bnum(table, 0, "sum_user_pct") == doctest::Approx(120));  // 40+80
        CHECK(bnum(table, 0, "max_user_pct") == doctest::Approx(80));
        CHECK(bnum(table, 0, "mean_user_pct") == doctest::Approx(60));
        CHECK(bnum(table, 0, "sum_idle_pct") == doctest::Approx(80));   // 60+20
        CHECK(bnum(table, 0, "max_idle_pct") == doctest::Approx(60));
        CHECK(bnum(table, 0, "mean_idle_pct") == doctest::Approx(40));
    }

    TEST_CASE(
        "View - select a counter arg then group_by/agg over it (expr path)") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        // ph=1 events with no "cycles", plus ph=2 counters whose "cycles"
        // arg is a string, so the selected column is String-typed. The Python
        // two-step .group_by(k).agg("count:cycles"/"sum:cycles") lowers to
        // group_agg_expr, which used to feed an invalid (non-numeric) evaluated
        // column into the aggregator and segfault.
        dstd::Path pfw = env.dir() / "cyc.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            for (int i = 0; i < 4; ++i)
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
                    << (1000 + i * 100) << R"(,"dur":10,"args":{}})" << "\n";
            const char* vals[] = {"lots", "few", "some"};
            for (int i = 0; i < 6; ++i) {
                const char* nm = (i % 2 == 0) ? "cpu" : "gpu";
                ofs << R"({"ph":2,"name":")" << nm
                    << R"(","cat":"sys","pid":0,"tid":0,"ts":)"
                    << (2000 + i * 10) << R"(,"args":{"cycles":")"
                    << vals[i % 3] << R"("}})"
                    << "\n";
            }
        }
        dstd::Path gz = test_view_common::gzip_pfw(pfw.str());
        dstd::Path idx = determine_index_path(gz);

        // Non-deterministic corruption: repeat so an uninitialized/garbage read
        // has several chances to surface.
        for (int rep = 0; rep < 8; ++rep) {
            dataframe::DataFrame rows =
                dftu_utils_test::ok(View::from_file(gz, dstd::Path(idx))
                                        .select({"name", "cycles"})
                                        .collect()
                                        .get());
            REQUIRE(rows.num_columns() == 2);
            REQUIRE(bhas(rows, "args.cycles"));
            REQUIRE(rows.num_rows() == 10);
            REQUIRE(rows.columns[static_cast<std::size_t>(
                                     bcol(rows, "args.cycles"))]
                        .type() == dataframe::TypeId::String);

            // Tally (name, cycles) pairs; a null cycles reads as empty.
            dstd::Map<dstd::String, int> name_counts, cyc_counts;
            int nnull = 0;
            for (std::int64_t i = 0; i < rows.num_rows(); ++i) {
                name_counts[bstr(rows, i, "name")]++;
                const dstd::String c = bstr(rows, i, "args.cycles");
                if (c.empty())
                    nnull++;
                else
                    cyc_counts[c]++;
            }
            CHECK(name_counts["read"] == 4);
            CHECK(name_counts["cpu"] == 3);
            CHECK(name_counts["gpu"] == 3);
            CHECK(nnull == 4);  // the 4 ph=1 rows lack "cycles"
            CHECK(cyc_counts["lots"] == 2);
            CHECK(cyc_counts["few"] == 2);
            CHECK(cyc_counts["some"] == 2);

            // The expr-aggregate path the Python GroupBy uses: count carries a
            // value expr (ignored), count_valid counts the present strings,
            // and a numeric sum over the String value is refused rather than
            // reported as a number.
            dstd::Vector<const dataframe::Series*> inputs;
            for (const auto& col : rows.columns) inputs.push_back(&col);
            const auto cyc = dataframe::expr_col(
                static_cast<std::int32_t>(bcol(rows, "args.cycles")));
            const auto key = dataframe::expr_col(
                static_cast<std::int32_t>(bcol(rows, "name")));
            dstd::Vector<dataframe::AggExprSpec> specs = {
                dataframe::agg_count("count_cycles")};
            specs[0].value = cyc;
            dataframe::AggExprSpec present;
            present.op = dataframe::AggOp::CountValid;
            present.value = cyc;
            present.out = "present_cycles";
            specs.push_back(present);
            dataframe::DataFrame g = dftu_utils_test::ok(
                dataframe::group_agg_expr(key, specs, inputs, "name"));

            REQUIRE(bhas(g, "count_cycles"));
            REQUIRE(bhas(g, "present_cycles"));
            REQUIRE(g.num_rows() == 3);  // read, cpu, gpu
            for (std::int64_t i = 0; i < g.num_rows(); ++i) {
                const dstd::String nm = bstr(g, i, "name");
                CHECK(bnum(g, i, "count_cycles") ==
                      doctest::Approx(nm == "read" ? 4 : 3));
                CHECK(bnum(g, i, "present_cycles") ==
                      doctest::Approx(nm == "read" ? 0 : 3));
            }
            auto refused = dataframe::group_agg_expr(
                key,
                dftu_utils_test::span_of<
                    dftracer::utils::dataframe::AggExprSpec>(
                    {dataframe::agg_sum(cyc, "sum_cycles")}),
                inputs, "name");
            REQUIRE(!refused.has_value());
            CHECK(common::errorcode_of(refused.error()) ==
                  common::ErrorCode::InvalidArgument);
        }
    }

    TEST_CASE("View - sink_counters emits a ph=2 event per group") {
        TestEnvironment env(200);
        REQUIRE(env.is_valid());
        dstd::Path gz = create_trace_with_counters(env);
        dstd::Path idx = determine_index_path(gz);

        StringSink sink;
        dftu_utils_test::ok(View::from_file(dstd::Path(gz), idx)
                                .phase(Phase::Counters)
                                .group_by({GroupKey::name()})
                                .agg_numeric_args()
                                .sink_counters(sink)
                                .get());

        auto lines = sink.lines();
        REQUIRE(lines.size() == 1);
        CHECK(lines[0].find(R"("name":"cpu")") != dstd::String::npos);
        CHECK(lines[0].find(R"("ph":2)") != dstd::String::npos);
        CHECK(lines[0].find(R"("user_pct":60)") != dstd::String::npos);
        CHECK(lines[0].find(R"("idle_pct":40)") != dstd::String::npos);
    }

    TEST_CASE("View - from_directory scans a tree of traces") {
        TestEnvironment env{200};
        dstd::Path dir = env.dir() / "tree";
        REQUIRE(dstd::fs::create_directories(dir / "sub").has_value());

        // Distinct cat + pid per file so the grouped counts unambiguously
        // report which files (and how many events) the scan actually read.
        auto write_trace = [](dstd::PathView gz, dstd::StringView cat, int pid,
                              int n) {
            dstd::String pfw(
                gz.str().substr(0, gz.str().size() - 3));  // drop ".gz"
            dftu_utils_test::FileOut ofs(pfw);
            for (int i = 0; i < n; ++i)
                ofs << R"({"ph":1,"name":"read","cat":")" << cat
                    << R"(","pid":)" << pid << R"(,"tid":1,"ts":)" << (1000 + i)
                    << R"(,"dur":5,"args":{}})" << "\n";
            ofs.close();
            dftu_utils_test::compress_file_to_gzip(pfw, dstd::Path(gz));
            dstd::fs::remove(pfw).discard();
        };
        write_trace(dir / "a.pfw.gz", "AAA", 1, 10);
        write_trace(dir / "b.pfw.gz", "BBB", 2, 20);
        write_trace(dir / "sub" / "c.pfw.gz", "CCC", 3,
                    5);  // nested: recursive

        View v = dftu_utils_test::ok(View::from_directory(dir).get());
        auto table = dftu_utils_test::ok(v.phase(Phase::Events)
                                             .group_by({GroupKey::cat()})
                                             .agg({{AggOp::Count, "", "count"}})
                                             .collect()
                                             .get());

        dstd::Map<dstd::String, double> counts =
            test_view_common::number_by_key(table, "cat", "count");
        CHECK(counts["aaa"] == doctest::Approx(10.0));  // cat is lowercased
        CHECK(counts["bbb"] == doctest::Approx(20.0));
        CHECK(counts["ccc"] == doctest::Approx(5.0));
    }
}

namespace {

using namespace dftracer::utils::trace;

constexpr int DICT_ROWS = 1000;

// Row i: cat c<i%3>, name n<i%2>, args.path p<i%900>, and args.metric
// m<i%3> on even i only.
View dict_trace(TestEnvironment& env) {
    const dstd::Path pfw = env.dir() / "dict.pfw";
    {
        dftu_utils_test::FileOut o(pfw);
        for (int i = 0; i < DICT_ROWS; ++i) {
            o << R"({"ph":1,"name":"n)" << i % 2 << R"(","cat":"c)" << i % 3
              << R"(","pid":1,"tid":1,"ts":)" << 1000 + i * 10
              << R"(,"dur":5,"args":{"path":"p)" << i % 900 << '"';
            if (i % 2 == 0) o << R"(,"metric":"m)" << i % 3 << '"';
            o << "}}\n";
        }
    }
    const dstd::Path gz = test_view_common::gzip_pfw_and_index(pfw.str());
    return view_of(gz);
}

dstd::String cell(const dataframe::Series& s, std::int64_t r) {
    return s.is_null(r) ? "<null>" : dstd::String(s.string_at(r));
}

}  // namespace

TEST_SUITE("View scan string columns") {
    TEST_CASE(
        "a scan batch is a dictionary or a view column over intern chunks") {
        dstd::Vector<std::uint32_t> cat_ids, path_ids;
        dataframe::Series cat, path;
        {
            dstd::StringIntern intern;
            for (int i = 0; i < 1000; ++i) {
                cat_ids.push_back(
                    intern.get_or_insert("category-" + dstd::to_string(i % 3)));
                path_ids.push_back(intern.get_or_insert(
                    "/data/dir/file-" + dstd::to_string(i % 900)));
            }
            cat_ids[7] = dstd::StringIntern::NO_ID;
            cat = views::detail::interned_column(cat_ids, intern);
            path = views::detail::interned_column(path_ids, intern);
        }

        CHECK(cat.encoding() == dataframe::Encoding::Dictionary);
        CHECK(cat.handle()->child()->length == 3);
        CHECK(path.encoding() == dataframe::Encoding::View);
        REQUIRE(cat.length() == 1000);
        REQUIRE(path.length() == 1000);
        CHECK(cat.null_count() == 1);
        for (std::int64_t r = 0; r < 1000; ++r) {
            CHECK(cell(cat, r) ==
                  (r == 7 ? "<null>" : "category-" + dstd::to_string(r % 3)));
            CHECK(cell(path, r) ==
                  "/data/dir/file-" + dstd::to_string(r % 900));
        }
    }

    TEST_CASE("repeated, unique and null-bearing string columns") {
        TestEnvironment env(10);
        const dataframe::DataFrame f =
            test_view_common::run(dict_trace(env).collect());
        REQUIRE(f.num_rows() == DICT_ROWS);

        const dataframe::Series cat = f.column("cat");

        const dataframe::Series path = f.column("args.path");

        const dataframe::Series metric = f.column("args.metric");

        const dataframe::Series ts = f.column("ts");
        for (std::int64_t r = 0; r < f.num_rows(); ++r) {
            const auto i = (ts.data<std::uint64_t>()[r] - 1000) / 10;
            CAPTURE(i);
            CHECK(cell(cat, r) == "c" + dstd::to_string(i % 3));
            CHECK(cell(path, r) == "p" + dstd::to_string(i % 900));
            CHECK(cell(metric, r) ==
                  (i % 2 == 0 ? "m" + dstd::to_string(i % 3) : "<null>"));
        }
    }

    TEST_CASE("filter, group and sort read string values") {
        TestEnvironment env(10);
        const View v = dict_trace(env);
        auto q = [&](dstd::StringView text) {
            return test_view_common::run(v.duql(text).collect());
        };

        CHECK(q(R"(where cat == "c1")").num_rows() == 333);
        CHECK(q(R"(where starts_with(cat, "c"))").num_rows() == DICT_ROWS);
        CHECK(q(R"(where args.metric == "m0")").num_rows() == 167);

        const dataframe::DataFrame g =
            q("group cat { n = count() } | sort cat");
        REQUIRE(g.num_rows() == 3);
        const dataframe::Series gc = g.column("cat");
        CHECK(cell(gc, 0) == "c0");
        CHECK(cell(gc, 1) == "c1");
        CHECK(cell(gc, 2) == "c2");

        const dataframe::DataFrame s = q("sort -cat | take 1 | select cat");
        REQUIRE(s.num_rows() == 1);
        CHECK(cell(s.column("cat"), 0) == "c2");
    }
}
