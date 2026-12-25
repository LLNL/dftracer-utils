// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/result_join.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/agg_parity_common.h>

#include <optional>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace test_view_common;
using namespace aggparity;

using namespace dftracer::utils::trace;

TEST_SUITE("View") {
    TEST_CASE(
        "Trace scan - agg engine composite keys match the GroupMap path") {
        REQUIRE(parity_env().is_valid());
        const dstd::Path gz = write_agg_engine_trace(parity_sub("base"));
        const dstd::Path idx = determine_index_path(gz);

        SUBCASE("group_by (name, pid)") {
            run_both_multi({{gz, idx}}, {GroupKey::name(), GroupKey::pid()},
                           {"name", "pid"}, 0);
        }
        SUBCASE("group_by (name, pid, tid), forced spill") {
            run_both_multi({{gz, idx}},
                           {GroupKey::name(), GroupKey::pid(), GroupKey::tid()},
                           {"name", "pid", "tid"}, 128);
        }
        SUBCASE("group_by (cat, io_cat)") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_multi({{gz, idx}},
                               {GroupKey::cat(), GroupKey::io_cat()},
                               {"cat", "io_cat"}, budget);
            }
        }
        // Two files, so fhash genuinely varies across groups (not just pid).
        const char* const cats_two[] = {"POSIX"};
        const int pids_two[] = {1, 2, 3};
        const dstd::Path gz2 = cycling_trace(parity_sub("two"), "agg_engine2",
                                             "", cats_two, pids_two, 60, 11);
        const dstd::Path idx2 = determine_index_path(gz2);
        const dstd::Path gz2a = write_agg_engine_trace(parity_sub("two"));
        SUBCASE("group_by (pid, fhash) across two files") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_multi({{gz2a, idx2}, {gz2, idx2}},
                               {GroupKey::pid(), GroupKey::fhash()},
                               {"pid", "fhash"}, budget);
            }
        }
        // Mixed-case cat values: the GroupMap path lowercases the group key
        // (str_format.h lower_ascii), so "POSIX"/"posix"/"Stdio"/"STDIO" must
        // merge into two groups ("posix", "stdio") in both paths.
        const char* const cats_cat[] = {"POSIX", "posix", "Stdio", "STDIO"};
        const int pids_cat[] = {1, 2};
        const dstd::Path gz3 =
            cycling_trace(parity_sub("cat"), "agg_engine_cat", "", cats_cat,
                          pids_cat, 80, 13);
        const dstd::Path idx3 = determine_index_path(gz3);
        SUBCASE("group_by cat, mixed case merges") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_file(gz3, idx3, GroupKey::cat(), "cat", budget);
            }
        }
        SUBCASE("group_by (cat, pid), mixed case merges") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_multi({{gz3, idx3}},
                               {GroupKey::cat(), GroupKey::pid()},
                               {"cat", "pid"}, budget);
            }
        }
        // Resolved-name keys (FilePath/FileName/HostName): each file declares
        // its own fhash/hhash via FH/HH metadata and every event references it,
        // so the two files genuinely resolve to different names (distinct
        // basenames, so FileName has no cross-file collision to merge).
        const dstd::Path rdir = parity_sub("resolved");
        const char* const cats_resolved[] = {"POSIX"};
        const int pids_resolved[] = {1, 2};
        const dstd::Path gz4 = cycling_trace(
            rdir, "agg_engine_resolved_a",
            R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/dirA/a.h5","value":"FA1"}})"
            "\n"
            R"({"name":"HH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"nodeA","value":"HA1"}})"
            "\n",
            cats_resolved, pids_resolved, 30, 11,
            R"({"fhash":"FA1","hhash":"HA1"})");
        const dstd::Path idx4 = determine_index_path(gz4);
        const dstd::Path gz5 = cycling_trace(
            rdir, "agg_engine_resolved_b",
            R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/dirB/b.h5","value":"FB1"}})"
            "\n"
            R"({"name":"HH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"nodeB","value":"HB1"}})"
            "\n",
            cats_resolved, pids_resolved, 20, 7,
            R"({"fhash":"FB1","hhash":"HB1"})");
        const dstd::Path idx5 = determine_index_path(gz5);
        SUBCASE("group_by file_path across two files") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_multi({{gz4, idx4}, {gz5, idx5}},
                               {GroupKey::file_path()}, {"file_path"}, budget);
            }
        }
        SUBCASE("group_by file_name across two files") {
            run_both_multi({{gz4, idx4}, {gz5, idx5}}, {GroupKey::file_name()},
                           {"file_name"}, 0);
        }
        SUBCASE("group_by host_name across two files") {
            run_both_multi({{gz4, idx4}, {gz5, idx5}}, {GroupKey::host_name()},
                           {"host_name"}, 0);
        }
        SUBCASE("group_by (file_path, pid) across two files") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_multi({{gz4, idx4}, {gz5, idx5}},
                               {GroupKey::file_path(), GroupKey::pid()},
                               {"file_path", "pid"}, budget);
            }
        }
        // Rank is a resolved-like key harvested from PR metadata: each pid is
        // declared once (pid -> rank), events group on pid, and both paths must
        // relabel the pid groups to the same rank strings.
        const char* const cats_rank[] = {"POSIX"};
        const int pids_rank[] = {100, 200, 300};
        const dstd::Path gz6 = cycling_trace(
            parity_sub("rank"), "agg_engine_rank",
            R"({"ph":4,"name":"PR","cat":"dftracer","pid":100,"tid":0,"args":{"name":"rank","value":"0"}})"
            "\n"
            R"({"ph":4,"name":"PR","cat":"dftracer","pid":200,"tid":0,"args":{"name":"rank","value":"1"}})"
            "\n"
            R"({"ph":4,"name":"PR","cat":"dftracer","pid":300,"tid":0,"args":{"name":"rank","value":"2"}})"
            "\n",
            cats_rank, pids_rank, 90, 17);
        const dstd::Path idx6 = determine_index_path(gz6);
        SUBCASE("group_by rank") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_file(gz6, idx6, GroupKey::rank(), "rank", budget);
            }
        }
        // An Arg/Field key derives a group-key column from a flattened arg (or,
        // for Field, a top-level-then-arg lookup); both paths must render the
        // same key text, including a null key for the events missing the arg.
        // The read events carry arg x, the write events carry arg y, so
        // grouping by x exercises the present-and-missing split.
        const dstd::Path gz7 =
            dstd::PathView(parity_sub("arg")) / "agg_engine_arg.pfw.gz";
        const dstd::Path idx7 = determine_index_path(gz7);
        if (!dstd::fs::exists(gz7).value()) {
            dstd::Path pfw7 =
                dstd::PathView(parity_sub("arg")) / "agg_engine_arg.pfw";
            dftu_utils_test::FileOut ofs(pfw7);
            int ts = 1000;
            for (int i = 0; i < 30; ++i) {
                ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,)"
                       R"("tid":10,"ts":)"
                    << ts << R"(,"dur":)" << (5 + (i % 11))
                    << R"(,"args":{"x":)" << (i % 5) << R"(}})" << "\n";
                ts += 100;
            }
            for (int i = 0; i < 30; ++i) {
                ofs << R"({"ph":1,"name":"write","cat":"STDIO","pid":2,)"
                       R"("tid":20,"ts":)"
                    << ts << R"(,"dur":)" << (5 + (i % 13))
                    << R"(,"args":{"y":)" << (i % 4) << R"(}})" << "\n";
                ts += 100;
            }
            ofs.close();
            dftu_utils_test::compress_file_to_gzip(pfw7.str(), gz7);
            dstd::fs::remove(pfw7).discard();
        }
        SUBCASE("group_by arg x") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_file(gz7, idx7, GroupKey::of_arg("x"), "x", budget);
            }
        }
        SUBCASE("group_by field name") {
            run_both_file(gz7, idx7, GroupKey::field("name"), "name", 0);
        }
        SUBCASE("group_by field x (arg via field)") {
            run_both_file(gz7, idx7, GroupKey::field("x"), "x", 0);
        }
        SUBCASE("group_by (name, arg x)") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_multi({{gz7, idx7}},
                               {GroupKey::name(), GroupKey::of_arg("x")},
                               {"name", "x"}, budget);
            }
        }
        // auto_numeric_metrics discovers the numeric args at scan (gz7's read
        // events carry x, write events carry y), so both the bare-mean legacy
        // path and explicit per-arg reductions must emit the same discovered
        // columns (x/y), with 0.0 where an arg never appears in a group.
        // Grouped by name so read has x-present/y-absent and write the reverse.
        auto run_both_dyn =
            [&](const dstd::Function<views::detail::scan::ScanPlan(
                    views::detail::scan::ScanPlan)>& agg_of,
                std::uint64_t mem_budget) {
                auto build = [&] {
                    views::detail::scan::ScanPlan v =
                        aggparity::budgeted_plan(gz7.str(), idx7, mem_budget);
                    return agg_of(
                        views::detail::scan::group_by(v, {GroupKey::name()}));
                };
                check_parity(build);
            };
        SUBCASE("group_by name + auto_numeric_metrics (legacy bare mean)") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_dyn(
                    [](views::detail::scan::ScanPlan v) {
                        return views::detail::scan::agg_numeric_args(v);
                    },
                    budget);
            }
        }
        SUBCASE("group_by name + explicit numeric_arg_aggs") {
            run_both_dyn(
                [](views::detail::scan::ScanPlan v) {
                    return views::detail::scan::agg_numeric_args(
                        v, {
                               AggSpec(AggOp::Sum),
                               AggSpec(AggOp::Mean),
                               AggSpec(AggOp::Min),
                               AggSpec(AggOp::Max),
                               AggSpec(AggOp::SumSq),
                               AggSpec(AggOp::Var),
                               AggSpec(AggOp::Std),
                               AggSpec(AggOp::Skew),
                               AggSpec(AggOp::Kurt),
                               AggSpec(AggOp::Pct, "", "p90", "", 0.9),
                           });
                },
                0);
        }
        SUBCASE("group_by name + explicit numeric_arg_aggs, forced spill") {
            run_both_dyn(
                [](views::detail::scan::ScanPlan v) {
                    return views::detail::scan::agg_numeric_args(
                        v, {
                               AggSpec(AggOp::Sum),
                               AggSpec(AggOp::Mean),
                               AggSpec(AggOp::Var),
                               AggSpec(AggOp::Pct, "", "p90", "", 0.9),
                           });
                },
                128);
        }
        // A trace whose events carry no numeric args discovers nothing, so the
        // dyn path collapses to just the group count column in both paths.
        SUBCASE("group_by name + auto_numeric_metrics, no numeric args") {
            auto build = [&] {
                return views::detail::scan::agg_numeric_args(
                    views::detail::scan::group_by(
                        views::detail::scan::from_file(gz, idx),
                        {GroupKey::name()}));
            };
            check_parity(build);
        }
        // Single-scan dyn: the engine (no name pre-scan) must byte-match the
        // GroupMap oracle for an auto_numeric_metrics plan, in-memory and
        // spilled.
        auto run_single_scan_dyn = [&](std::uint64_t mem_budget) {
            auto build = [&] {
                views::detail::scan::ScanPlan v =
                    aggparity::budgeted_plan(gz7.str(), idx7, mem_budget);
                return views::detail::scan::agg_numeric_args(
                    views::detail::scan::group_by(v, {GroupKey::name()}),
                    {AggSpec(AggOp::Mean), AggSpec(AggOp::Sum),
                     AggSpec(AggOp::Min), AggSpec(AggOp::Max)});
            };
            check_parity(build);
        };
        SUBCASE("group_by name + auto_numeric single scan") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_single_scan_dyn(budget);
            }
        }
        // Dyn coexists with fixed value/text columns and occupancy in one scan:
        // explicit group key + auto-numeric args + an explicit value agg +
        // occupancy, byte-matching the oracle in-memory and spilled.
        auto run_mixed = [&](std::uint64_t mem_budget) {
            auto build = [&] {
                views::detail::scan::ScanPlan v =
                    aggparity::budgeted_plan(gz7.str(), idx7, mem_budget);
                return views::detail::scan::agg_numeric_args(
                    views::detail::scan::agg(
                        views::detail::scan::group_by(v, {GroupKey::name()}),
                        {{AggOp::Sum, "dur", "sum_dur"},
                         {AggOp::Busy, "", "busy"}}),
                    {AggSpec(AggOp::Mean), AggSpec(AggOp::Sum)});
            };
            check_parity(build);
        };
        SUBCASE("group_by name + value agg + occupancy + auto_numeric") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_mixed(budget);
            }
        }

        // time_bucket is a computed key too: the bucket column goes first
        // (agg_fold.h prepends it before plan.group_by), so pair rows by
        // [time_bucket, ...extra_key_cols] the same way check_match_multi
        // pairs any other composite key. `bucket_of` applies time_scale/
        // time_bucket(_min); group_by (if any) runs first, matching the
        // group_by-then-time_bucket order used elsewhere in this file.
        auto run_both_bucket =
            [&](const dstd::Function<views::detail::scan::ScanPlan(
                    views::detail::scan::ScanPlan)>& bucket_of,
                dstd::Vector<GroupKey> extra_gks,
                dstd::Vector<dstd::String> extra_key_cols,
                std::uint64_t mem_budget) {
                auto build = [&] {
                    views::detail::scan::ScanPlan v =
                        aggparity::budgeted_plan(gz, idx, mem_budget);
                    views::detail::scan::ScanPlan grouped =
                        extra_gks.empty()
                            ? v
                            : views::detail::scan::group_by(v, extra_gks);
                    return views::detail::scan::agg(
                        bucket_of(grouped),
                        {
                            {AggOp::Count, "", "n"},
                            {AggOp::Sum, "dur", "sum_dur"},
                            {AggOp::Mean, "dur", "mean_dur"},
                        });
                };
                // Warm the on-disk index once so legacy and engine below see
                // the same (already-built) index: bucket_origin_min reads its
                // zone maps and falls back to origin 0 on a first-touch/missing
                // index, so comparing a first-touch run against a second-touch
                // run would compare two different origins, not the same
                // formula.
                dftu_utils_test::ok(
                    views::detail::scan::collect(build()).collect().get());
                dataframe::DataFrame legacy = collect_groupmap_plan(build());
                dataframe::DataFrame engine = collect_engine_plan(build());
                dstd::Vector<dstd::String> keys = {"time_bucket"};
                for (const dstd::String& k : extra_key_cols)
                    keys.emplace_back(k);
                check_match_multi(legacy, engine, keys);
            };

        SUBCASE("time_bucket alone") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_bucket(
                    [](views::detail::scan::ScanPlan v) {
                        return views::detail::scan::time_bucket(v, 1000);
                    },
                    {}, {}, budget);
            }
        }
        SUBCASE("time_bucket + name") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_bucket(
                    [](views::detail::scan::ScanPlan v) {
                        return views::detail::scan::time_bucket(v, 1000);
                    },
                    {GroupKey::name()}, {"name"}, budget);
            }
        }
        SUBCASE("time_bucket with an explicit origin") {
            run_both_bucket(
                [](views::detail::scan::ScanPlan v) {
                    return views::detail::scan::time_bucket(v, 700, 500);
                },
                {}, {}, 0);
        }
        SUBCASE("time_bucket_min (trace-min-aligned origin)") {
            run_both_bucket(
                [](views::detail::scan::ScanPlan v) {
                    return views::detail::scan::time_bucket_min(v, 700);
                },
                {}, {}, 0);
        }
        SUBCASE("time_bucket with a non-1.0 time_scale") {
            run_both_bucket(
                [](views::detail::scan::ScanPlan v) {
                    return views::detail::scan::time_bucket(
                        views::detail::scan::time_scale(v, 0.01), 10);
                },
                {}, {}, 0);
        }

        auto build_postop_base = [&] {
            return views::detail::scan::agg(
                views::detail::scan::group_by(
                    views::detail::scan::from_file(gz, idx),
                    {GroupKey::name()}),
                {
                    {AggOp::Count, "", "n"},
                    {AggOp::Sum, "dur", "sum_dur"},
                });
        };
        SUBCASE("group_by name + sort_by") {
            auto build = [&] {
                return views::detail::scan::sort_by(build_postop_base(),
                                                    "sum_dur");
            };
            check_parity(build);
        }
        SUBCASE("group_by name + topk") {
            auto build = [&] {
                return views::detail::scan::topk(build_postop_base(), "sum_dur",
                                                 2);
            };
            dataframe::DataFrame legacy = collect_groupmap_plan(build());
            dataframe::DataFrame engine = collect_engine_plan(build());
            REQUIRE(legacy.num_rows() == 2);
            check_match(legacy, engine, "name");
        }
        SUBCASE("group_by name + offset/limit") {
            auto build = [&] {
                return views::detail::scan::limit(
                    views::detail::scan::offset(
                        views::detail::scan::sort_by(build_postop_base(),
                                                     "name"),
                        1),
                    1);
            };
            dataframe::DataFrame legacy = collect_groupmap_plan(build());
            dataframe::DataFrame engine = collect_engine_plan(build());
            REQUIRE(legacy.num_rows() == 1);
            check_match(legacy, engine, "name");
        }
        SUBCASE("group_by name + select") {
            auto build = [&] {
                return views::detail::scan::select(build_postop_base(),
                                                   {"name", "sum_dur"});
            };
            dataframe::DataFrame legacy = collect_groupmap_plan(build());
            dataframe::DataFrame engine = collect_engine_plan(build());
            REQUIRE(legacy.names.size() == 2);
            check_match(legacy, engine, "name");
        }

        // Engine Hist must match GroupMap bin for bin, including under forced
        // spill - the k-way merge path that once could not concat the nested
        // column. Rows are paired by cat text (not sort_by, which would take()
        // the nested column) so a differing group order still compares right.
        auto run_both_hist = [&](std::uint64_t mem_budget) {
            auto build = [&] {
                views::detail::scan::ScanPlan v =
                    aggparity::budgeted_plan(gz, idx, mem_budget);
                return views::detail::scan::agg(
                    views::detail::scan::group_by(v, {GroupKey::cat()}),
                    {{AggOp::Count, "", "n"}, {AggOp::Hist, "dur", "h"}});
            };
            dataframe::DataFrame legacy = collect_groupmap_plan(build());
            dataframe::DataFrame engine = collect_engine_plan(build());
            REQUIRE(legacy.num_rows() == engine.num_rows());
            for (std::int64_t lr = 0; lr < legacy.num_rows(); ++lr) {
                const dstd::String cat = bstr(legacy, lr, "cat");
                std::int64_t er = -1;
                for (std::int64_t r = 0; r < engine.num_rows(); ++r)
                    if (bstr(engine, r, "cat") == cat) {
                        er = r;
                        break;
                    }
                REQUIRE(er >= 0);
                CHECK(bnum(legacy, lr, "n") ==
                      doctest::Approx(bnum(engine, er, "n")));
                check_hist_cell(legacy, lr, engine, er, "h");
            }
        };
        SUBCASE("group_by cat + Hist") {
            for (const std::uint64_t budget : {0, 1}) {
                CAPTURE(budget);
                run_both_hist(budget);
            }
        }

        // materialize() through the engine's collect_frame path persists the
        // rollup (the side effect this phase added), so a later coarser query
        // is served by re-aggregating that rollup (find_subsuming_rollup) and
        // must match a fresh pre-rollup scan. Distinct from the subcase above
        // that materializes via the legacy .run() terminal.
        SUBCASE(
            "engine materialize() persists a rollup a coarser query reads") {
            auto fine = [&] {
                return views::detail::scan::agg(
                    views::detail::scan::group_by(
                        views::detail::scan::from_file(gz, idx),
                        {GroupKey::cat(), GroupKey::name()}),
                    {{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "sum_dur"}});
            };
            auto coarse = [&] {
                return views::detail::scan::agg(
                    views::detail::scan::group_by(
                        views::detail::scan::from_file(gz, idx),
                        {GroupKey::cat()}),
                    {{AggOp::Count, "", "n"}, {AggOp::Sum, "dur", "sum_dur"}});
            };
            dataframe::DataFrame expect = collect_groupmap_plan(coarse());
            // The plan collect routes through collect_frame, where the engine
            // materialize persist lives (collect_engine bypasses it).
            dftu_utils_test::ok(
                views::detail::scan::collect(
                    views::detail::scan::materialize(fine(), 0, 0))
                    .collect()
                    .get());
            dataframe::DataFrame engine_served = collect_engine_plan(coarse());
            check_match(expect, engine_served, "cat");
        }

        auto with_tf = [](GroupKey g, GroupKey::Transform t,
                          dstd::Vector<dstd::String> a = {}) {
            g.transform = t;
            g.transform_args = std::move(a);
            return g;
        };

        // Resolved-name key transforms: dirname/basename apply to the resolved
        // path (gz4 -> /data/dirA/a.h5, gz5 -> /data/dirB/b.h5), so both paths
        // must resolve then transform to the same key text.
        SUBCASE("group_by file_path + basename transform") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_multi({{gz4, idx4}, {gz5, idx5}},
                               {with_tf(GroupKey::file_path(),
                                        GroupKey::Transform::Basename)},
                               {"file_path"}, budget);
            }
        }
        SUBCASE("group_by file_path + dirname transform") {
            run_both_multi(
                {{gz4, idx4}, {gz5, idx5}},
                {with_tf(GroupKey::file_path(), GroupKey::Transform::Dirname)},
                {"file_path"}, 0);
        }
        // A dirname transform coarsens: two distinct file hashes in the same
        // directory fold to one key, so both paths must MERGE their events into
        // a single group (a relabel-after-aggregate would leave two rows).
        const dstd::Path ddir = parity_sub("samedir");
        const dstd::Path gz8 = ddir / "agg_engine_dir.pfw.gz";
        dstd::Path idx8 = determine_index_path(gz8);
        if (!dstd::fs::exists(gz8).value()) {
            dstd::Path pfw8 = ddir / "agg_engine_dir.pfw";
            dftu_utils_test::FileOut ofs(pfw8);
            ofs << R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/shared/f1.h5","value":"FS1"}})"
                << "\n"
                << R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":4,"args":{"name":"/data/shared/f2.h5","value":"FS2"}})"
                << "\n";
            const char* fhs[] = {"FS1", "FS2"};
            const char* names[] = {"read", "write", "open"};
            int ts = 1000;
            for (int i = 0; i < 40; ++i) {
                ofs << R"({"ph":1,"name":")" << names[i % 3]
                    << R"(","cat":"POSIX","pid":1,"tid":10,"ts":)" << ts
                    << R"(,"dur":)" << (5 + (i % 11)) << R"(,"args":{"fhash":")"
                    << fhs[i % 2] << R"("}})" << "\n";
                ts += 100;
            }
            ofs.close();
            dftu_utils_test::compress_file_to_gzip(pfw8.str(), gz8);
            dstd::fs::remove(pfw8).has_value();
        }
        SUBCASE(
            "group_by file_path + dirname transform merges same-dir files") {
            for (const std::uint64_t budget : {0, 128}) {
                CAPTURE(budget);
                run_both_file(gz8, idx8,
                              with_tf(GroupKey::file_path(),
                                      GroupKey::Transform::Dirname),
                              "file_path", budget);
            }
        }

        // A bucket transform maps a value to the first matching substring
        // (empty when none matches) over the lowercased cat key; "o" matches
        // both "posix" and "stdio", so gz3's four mixed-case cats coarsen to a
        // single "o" group that both paths must merge identically.
        SUBCASE("group_by cat + bucket transform coarsens to one group") {
            run_both_file(
                gz3, idx3,
                with_tf(GroupKey::cat(), GroupKey::Transform::Bucket, {"o"}),
                "cat", 0);
        }
        SUBCASE("group_by cat + bucket transform, forced spill") {
            run_both_file(gz3, idx3,
                          with_tf(GroupKey::cat(), GroupKey::Transform::Bucket,
                                  {"posix"}),
                          "cat", 128);
        }

        // Count(field) counts only field-present rows (gz7: read carries x,
        // write carries y), unlike Count() which is the group row count.
        SUBCASE("group_by name + Count over a sometimes-absent field") {
            check_agg_parity(gz7, idx7, {GroupKey::name()},
                             {{AggOp::Count, "", "n"},
                              {AggOp::Count, "x", "n_x"},
                              {AggOp::Count, "y", "n_y"}});
        }
        SUBCASE("group_by name + Count(field), forced spill") {
            check_agg_parity(
                gz7, idx7, {GroupKey::name()},
                {{AggOp::Count, "", "n"}, {AggOp::Count, "x", "n_x"}}, 128);
        }
        // dyn Count is the same per-arg present count (Float64 in both paths).
        SUBCASE("group_by name + dyn Count/Sum") {
            check_parity(
                [&] {
                    return views::detail::scan::agg_numeric_args(
                        views::detail::scan::group_by(
                            views::detail::scan::from_file(gz7, idx7),
                            {GroupKey::name()}),
                        {AggSpec(AggOp::Count), AggSpec(AggOp::Sum)});
                },
                "name");
        }

        // Aggregates over an arbitrary arg value field. `v` is present in every
        // group so Sum keeps its exact integer domain in both paths; Mean is
        // Float64 and ArgMax reprs the arg's raw value.
        const dstd::Path gz9 = write_arg_trace(
            parity_sub("argval"), "agg_engine_argval",
            [](int i) { return dstd::fmt<"{\"v\":{}}">(i % 7); });
        const dstd::Path idx9 = determine_index_path(gz9);
        SUBCASE("group_by name + Sum/Mean/ArgMax over an arg value field") {
            check_agg_parity(gz9, idx9, {GroupKey::name()},
                             {{AggOp::Sum, "v", "sum_v"},
                              {AggOp::Mean, "v", "mean_v"},
                              {AggOp::ArgMax, "v", "top_v", "dur"}});
        }
        SUBCASE("group_by name + arg value-field aggs, forced spill") {
            check_agg_parity(
                gz9, idx9, {GroupKey::name()},
                {{AggOp::Sum, "v", "sum_v"}, {AggOp::Mean, "v", "mean_v"}},
                128);
        }

        // Fold-derived value fields as agg targets: "size" is the io-cat byte
        // size (POSIX read/write ret) and "te" is ts+dur, both computed by the
        // fold. The engine projects each as a typed U64 column, so Sum/Min/Max
        // match GroupMap column-for-column. ret>0 on every event, so size is
        // present in both groups (no all-absent group to widen).
        const dstd::Path gz_sz =
            write_arg_trace(parity_sub("size"), "agg_engine_size", [](int i) {
                return dstd::fmt<"{\"ret\":{}}">(100 + (i % 7) * 10);
            });
        const dstd::Path idx_sz = determine_index_path(gz_sz);
        SUBCASE("group_by name + Sum/Min/Max over derived size and te") {
            auto build = [&] {
                return views::detail::scan::agg(
                    views::detail::scan::group_by(
                        views::detail::scan::from_file(gz_sz, idx_sz),
                        {GroupKey::name()}),
                    {{AggOp::Sum, "size", "sum_size"},
                     {AggOp::Min, "size", "min_size"},
                     {AggOp::Max, "size", "max_size"},
                     {AggOp::Sum, "te", "sum_te"},
                     {AggOp::Min, "te", "min_te"},
                     {AggOp::Max, "te", "max_te"}});
            };
            REQUIRE(!views::detail::scan::is_row_query(build()));
            check_parity(build);
        }
        SUBCASE("derived size/te aggs, forced spill") {
            check_agg_parity(gz_sz, idx_sz, {GroupKey::name()},
                             {{AggOp::Sum, "size", "sum_size"},
                              {AggOp::Sum, "te", "sum_te"}},
                             128);
        }

        // A nested value path (args.n.v) is resolved by the GroupMap fold via
        // number_typed; the engine projects it as a value column, resolving the
        // full-name-captured arg exactly like PodSource::find_arg. Present in
        // every event, so both paths keep the exact integer domain.
        const dstd::Path gz_nv = write_arg_trace(
            parity_sub("nested"), "agg_engine_nested",
            [](int i) { return dstd::fmt<"{\"n\":{\"v\":{}}}">(i % 9); });
        const dstd::Path idx_nv = determine_index_path(gz_nv);
        SUBCASE("group_by name + Sum/Mean/ArgMax over a nested value path") {
            auto build = [&] {
                return views::detail::scan::agg(
                    views::detail::scan::group_by(
                        views::detail::scan::from_file(gz_nv, idx_nv),
                        {GroupKey::name()}),
                    {{AggOp::Sum, "args.n.v", "sum_nv"},
                     {AggOp::Mean, "args.n.v", "mean_nv"},
                     {AggOp::ArgMax, "args.n.v", "top_nv", "dur"}});
            };
            REQUIRE(!views::detail::scan::is_row_query(build()));
            check_parity(build);
        }
        SUBCASE("nested value path aggs, forced spill") {
            check_agg_parity(gz_nv, idx_nv, {GroupKey::name()},
                             {{AggOp::Sum, "args.n.v", "sum_nv"},
                              {AggOp::Mean, "args.n.v", "mean_nv"}},
                             128);
        }

        // Intentional divergence (the dropped GroupMap quirk): a domain-
        // sensitive reduction (Sum) over an int arg absent from an ENTIRE
        // group. GroupMap widens the whole column to Float64 because the
        // all-absent group demotes to the F64 default; the engine keeps the
        // field's stable natural type (Int64). The values still agree, so the
        // type is asserted directly rather than check_match-ed against
        // GroupMap. gz7's read events carry x and write events do not, so the
        // write group is all-absent.
        SUBCASE("Sum over an int arg absent from a group keeps engine's type") {
            auto build = [&] {
                return views::detail::scan::agg(
                    views::detail::scan::group_by(
                        views::detail::scan::from_file(gz7, idx7),
                        {GroupKey::name()}),
                    {{AggOp::Sum, "x", "sum_x"}});
            };
            REQUIRE(!views::detail::scan::is_row_query(build()));
            dataframe::DataFrame legacy = collect_groupmap_plan(build());
            dataframe::DataFrame engine = collect_engine_plan(build());
            CHECK(
                engine.columns[static_cast<std::size_t>(bcol(engine, "sum_x"))]
                    .type() == dataframe::TypeId::Int64);
            CHECK(
                legacy.columns[static_cast<std::size_t>(bcol(legacy, "sum_x"))]
                    .type() == dataframe::TypeId::Float64);
            dataframe::DataFrame a =
                dftu_utils_test::ok(legacy.sort_by("name", false));
            dataframe::DataFrame b =
                dftu_utils_test::ok(engine.sort_by("name", false));
            REQUIRE(a.num_rows() == b.num_rows());
            for (std::int64_t r = 0; r < a.num_rows(); ++r)
                CHECK(bnum(a, r, "sum_x") ==
                      doctest::Approx(bnum(b, r, "sum_x")));
        }
    }

    // A missing or JSON-null Arg/Field value is its own group with a null key
    // cell, never merged with a real "" (string) or 0 (int) value.
    TEST_CASE("View - a missing or null arg key groups as null, not \"\"") {
        REQUIRE(parity_env().is_valid());
        const dstd::Path dir = parity_sub("nullkey");
        const dstd::Path gz = dir / "agg_null_key.pfw.gz";
        dstd::Path idx = determine_index_path(gz);
        if (!dstd::fs::exists(gz).value()) {
            const dstd::Path pfw = dir / "agg_null_key.pfw";
            dftu_utils_test::FileOut ofs(pfw);
            const char* names[] = {"read", "read", "write", "write"};
            const char* args[] = {R"({"k":5,"s":"x","e":[]})",
                                  R"({"k":0,"s":"","e":{}})", R"({})",
                                  R"({"k":null,"s":null,"e":null})"};
            for (int i = 0; i < 4; ++i)
                ofs << R"({"ph":1,"name":")" << names[i]
                    << R"(","cat":"POSIX","pid":1,"tid":10,"ts":)"
                    << (1000 + 100 * i) << R"(,"dur":5,"args":)" << args[i]
                    << "}\n";
            ofs.close();
            dftu_utils_test::compress_file_to_gzip(pfw.str(), gz);
            dstd::fs::remove(pfw).has_value();
        }

        using Key = dstd::Vector<dstd::Optional<dstd::String>>;
        using Groups = dstd::Map<Key, std::int64_t>;
        const dstd::NullOpt null = dstd::nullopt;
        auto groups = [](const dataframe::DataFrame& f,
                         dstd::Vector<dstd::String> keys) {
            Groups g;
            for (std::int64_t r = 0; r < f.num_rows(); ++r) {
                Key k;
                for (const auto& name : keys) {
                    const auto& c =
                        f.columns[static_cast<std::size_t>(bcol(f, name))];
                    REQUIRE(c.type() == dataframe::TypeId::String);
                    if (c.is_null(r))
                        k.emplace_back();
                    else
                        k.emplace_back(dstd::String(c.string_at(r)));
                }
                CHECK(g.emplace(k, static_cast<std::int64_t>(bnum(f, r, "n")))
                          .second);
            }
            return g;
        };
        const dstd::Vector<AggSpec> count{{AggOp::Count, "", "n"}};
        auto view = [&](dstd::Vector<GroupKey> gb) {
            return View::from_files({{gz, idx}}).group_by(gb).agg(count);
        };
        auto plan = [&](dstd::Vector<GroupKey> gb) {
            return views::detail::scan::agg(
                views::detail::scan::group_by(
                    views::detail::scan::from_file(gz, idx), gb),
                count);
        };

        struct Probe {
            dstd::Vector<GroupKey> gb;
            dstd::Vector<dstd::String> cols;
            Groups want;
        };
        const dstd::Vector<Probe> probes{
            {{GroupKey::field("args.s")},
             {"args.s"},
             {{{"x"}, 1}, {{""}, 1}, {{null}, 2}}},
            {{GroupKey::field("args.k")},
             {"args.k"},
             {{{"5"}, 1}, {{"0"}, 1}, {{null}, 2}}},
            {{GroupKey::of_arg("s")},
             {"s"},
             {{{"x"}, 1}, {{""}, 1}, {{null}, 2}}},
            {{GroupKey::of_arg("k")},
             {"k"},
             {{{"5"}, 1}, {{"0"}, 1}, {{null}, 2}}},
            {{GroupKey::field("args.e")}, {"args.e"}, {{{null}, 4}}},
            {{GroupKey::name(), GroupKey::field("args.s")},
             {"name", "args.s"},
             {{{"read", "x"}, 1}, {{"read", ""}, 1}, {{"write", null}, 2}}},
            {{GroupKey::name(), GroupKey::of_arg("k")},
             {"name", "k"},
             {{{"read", "5"}, 1}, {{"read", "0"}, 1}, {{"write", null}, 2}}},
        };

        SUBCASE("collect") {
            for (const Probe& p : probes)
                CHECK(groups(dftu_utils_test::ok(view(p.gb).collect().get()),
                             p.cols) == p.want);
        }
        SUBCASE("engine collect, forced spill") {
            for (const Probe& p : probes)
                CHECK(groups(collect_engine_plan(
                                 views::detail::scan::memory_budget(plan(p.gb),
                                                                    128)),
                             p.cols) == p.want);
        }
        SUBCASE("GroupMap oracle agrees") {
            run_both_file(gz, idx, GroupKey::field("args.s"), "args.s", 0);
            run_both_file(gz, idx, GroupKey::of_arg("k"), "k", 0);
            run_both_multi({{gz, idx}},
                           {GroupKey::name(), GroupKey::field("args.s")},
                           {"name", "args.s"}, 0);
        }
        SUBCASE("distributed partials") {
            for (const Probe& p : probes) {
                const auto part = dftu_utils_test::ok(
                    view(p.gb).aggregate_partial().collect().get());
                CHECK(groups(dftu_utils_test::ok(view(p.gb).merge_partials(
                                 partial_views(part))),
                             p.cols) == p.want);
            }
        }
        SUBCASE("rollup: coarsened and same grain") {
            dftu_utils_test::ok(
                views::detail::scan::collect(
                    views::detail::scan::materialize(plan(probes[5].gb), 0, 0))
                    .collect()
                    .get());
            CHECK(groups(collect_engine_plan(plan(probes[0].gb)),
                         probes[0].cols) == probes[0].want);
            for (const Probe& p : probes) {
                dftu_utils_test::ok(
                    views::detail::scan::collect(
                        views::detail::scan::materialize(plan(p.gb), 0, 0))
                        .collect()
                        .get());
                CHECK(groups(collect_engine_plan(plan(p.gb)), p.cols) ==
                      p.want);
            }
        }
        SUBCASE("a transformed key keeps null") {
            GroupKey gk = GroupKey::field("args.s");
            gk.transform = GroupKey::Transform::Basename;
            CHECK(groups(dftu_utils_test::ok(view({gk}).collect().get()),
                         {"args.s"}) == probes[0].want);
        }
        SUBCASE("join matches null to null, never to \"\"") {
            const dataframe::DataFrame r = dftu_utils_test::ok(
                view({GroupKey::field("args.s")}).collect().get());
            const dataframe::DataFrame j =
                dftu_utils_test::ok(join_batches(r, r, 1, JoinType::Inner));
            REQUIRE(j.num_rows() == 3);
            Groups got;
            for (std::int64_t i = 0; i < j.num_rows(); ++i) {
                const auto& c = j.columns[0];
                got.emplace(Key{c.is_null(i) ? dstd::Optional<dstd::String>()
                                             : dstd::String(c.string_at(i))},
                            static_cast<std::int64_t>(bnum(j, i, "l_n")));
            }
            CHECK(got == probes[0].want);
        }
        SUBCASE("counters write a null key as JSON null") {
            StringSink sink;
            dftu_utils_test::ok(
                view({GroupKey::field("args.s")}).sink_counters(sink).get());
            const auto lines = sink.lines();
            REQUIRE(lines.size() == 3);
            CHECK(count_containing(lines, R"("args.s":null)") == 1);
            CHECK(count_containing(lines, R"("args.s":"")") == 1);
            CHECK(count_containing(lines, R"("args.s":"x")") == 1);
        }
    }
}
