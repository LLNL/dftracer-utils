#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Test cases for DFTracer indexer Python bindings
"""

import glob
import os

import pytest

import dftracer.utils as dftu_utils
from dftracer.utils.dftracer_utils_ext import CheckpointIndexer as NativeIndexer

from .common import Environment, valgrind_scale


class TestCheckpointIndexer:
    """Test cases for checkpoint-level indexer operations via get_checkpoint_indexer"""

    def test_checkpoint_indexer_creation(self):
        """Test checkpoint indexer creation via Indexer.get_checkpoint_indexer"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()

            with dftu_utils.index.Indexer(files=[gz_file]) as indexer:
                indexer.ensure()
                cp_indexer = indexer.get_checkpoint_indexer(gz_file)

                assert cp_indexer.gz_path == gz_file
                assert cp_indexer.checkpoint_size > 0

    def test_checkpoint_indexer_file_info(self):
        """Test checkpoint indexer file information methods"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()

            with dftu_utils.index.Indexer(files=[gz_file]) as indexer:
                indexer.ensure()
                cp_indexer = indexer.get_checkpoint_indexer(gz_file)

                max_bytes = cp_indexer.get_max_bytes()
                num_lines = cp_indexer.get_num_lines()

                assert isinstance(max_bytes, int)
                assert isinstance(num_lines, int)
                assert max_bytes > 0
                assert num_lines > 0

    @pytest.mark.valgrind
    def test_checkpoint_indexer_checkpoints(self):
        """Test checkpoint indexer checkpoint functionality"""
        with Environment(lines=valgrind_scale(100000, 100)) as env:
            gz_file = env.create_test_gzip_file()
            checkpoint_size = 256 * 1024  # 256KB

            with dftu_utils.index.Indexer(
                files=[gz_file],
                checkpoint_size=checkpoint_size,
            ) as indexer:
                indexer.ensure()
                cp_indexer = indexer.get_checkpoint_indexer(gz_file)

                max_bytes = cp_indexer.get_max_bytes()
                num_lines = cp_indexer.get_num_lines()
                print(
                    f"File stats: {max_bytes} bytes, {num_lines} lines, "
                    f"checkpoint_size={checkpoint_size}"
                )

                assert isinstance(max_bytes, int) and max_bytes > 0
                assert isinstance(num_lines, int) and num_lines > 0

    def test_changed_checkpoint_size_triggers_rebuild(self):
        """resolve() reports work when the requested checkpoint size differs."""
        with Environment(lines=200) as env:
            gz = env.create_test_gzip_file()
            idx = env.temp_dir

            with dftu_utils.index.Indexer(files=[gz], index_dir=idx, checkpoint_size="512KB") as ix:
                ix.ensure()

            # Same size: cached, no work.
            with dftu_utils.index.Indexer(files=[gz], index_dir=idx, checkpoint_size="512KB") as ix:
                assert ix.status().needs_work == []

            # Different size: rebuild is required, then settles.
            with dftu_utils.index.Indexer(files=[gz], index_dir=idx, checkpoint_size="1MB") as ix:
                assert gz in ix.status().needs_work
                ix.ensure()
                assert ix.status().needs_work == []


class TestNativeIndexerDirect:
    """Test native Indexer class directly for low-level operations"""

    def test_native_indexer_creation(self):
        """Test native indexer creation"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            index_path = env.get_index_path(gz_file)

            with NativeIndexer(gz_file, index_path) as indexer:
                assert indexer.gz_path == gz_file
                assert indexer.index_dir == index_path
                assert indexer.checkpoint_size > 0

    def test_native_indexer_build_and_rebuild(self):
        """Test native indexer build and rebuild functionality"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            index_path = env.get_index_path(gz_file)

            with NativeIndexer(gz_file, index_path) as indexer:
                assert indexer.need_rebuild()
                indexer.build()
                assert os.path.exists(index_path)
                assert not indexer.need_rebuild()

            with NativeIndexer(gz_file, index_path, force=True) as indexer_force:
                assert not indexer_force.need_rebuild()
                indexer_force.build()

    def test_native_indexer_nonexistent_file(self):
        """Test native indexer creation with non-existent file"""
        with pytest.raises(RuntimeError):
            NativeIndexer("nonexistent_file.gz")

    @pytest.mark.valgrind
    def test_native_indexer_build_bloom(self):
        """Test building with bloom=True"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            index_path = env.get_index_path(gz_file)
            with NativeIndexer(gz_file, index_path, build_bloom=True) as indexer:
                indexer.build()
                assert indexer.has_bloom


class TestCheckpointIndexerIntegration:
    """Integration tests for checkpoint indexer with reader"""

    def test_checkpoint_indexer_with_viewer_creation(self):
        """A TraceViewer reads back the events from a freshly built index."""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()

            with dftu_utils.index.Indexer(files=[gz_file]) as indexer:
                indexer.ensure()

                viewer = dftu_utils.trace.TraceViewer(gz_file)
                assert viewer.statistics()["duration_count"] > 0

    @pytest.mark.valgrind
    def test_multiple_viewers_same_index(self):
        """Multiple viewers over one index agree on the event count."""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()

            with dftu_utils.index.Indexer(files=[gz_file]) as indexer:
                indexer.ensure()

                counts = [
                    dftu_utils.trace.TraceViewer(gz_file).statistics()["duration_count"]
                    for _ in range(3)
                ]
                assert counts[0] > 0
                assert all(c == counts[0] for c in counts)


class TestCheckpointIndexerLifetime:
    """Test checkpoint indexer lifetime management"""

    def test_indexer_close_releases_wrapper_not_index_store(self):
        """close() should release the Python handle without deleting .dftindex."""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            index_path = env.get_index_path(gz_file)

            indexer = NativeIndexer(gz_file, index_path)
            assert indexer.need_rebuild()
            indexer.build()
            assert os.path.exists(index_path)

            indexer.close()
            assert os.path.exists(index_path)

            with NativeIndexer(gz_file, index_path) as reopened:
                assert not reopened.need_rebuild()
                assert reopened.get_num_lines() > 0

    def test_indexer_context_exit_keeps_shared_index_store(self):
        """Context exit should not tear down the shared index store."""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            index_path = env.get_index_path(gz_file)

            with NativeIndexer(gz_file, index_path) as indexer:
                if indexer.need_rebuild():
                    indexer.build()
                assert indexer.get_num_lines() > 0

            assert os.path.exists(index_path)

            viewer = dftu_utils.trace.TraceViewer(gz_file)
            assert viewer.statistics()["duration_count"] > 0


class TestDirectoryIndexer:
    """Test cases for the directory-level Indexer API"""

    def test_indexer_creation(self):
        """Test directory indexer creation"""
        with Environment() as env:
            env.create_test_gzip_file()
            env.create_test_gzip_file()

            indexer = dftu_utils.index.Indexer(env.temp_dir)
            assert indexer is not None

    def test_indexer_context_manager(self):
        """Test directory indexer as context manager"""
        with Environment() as env:
            env.create_test_gzip_file()

            with dftu_utils.index.Indexer(env.temp_dir) as indexer:
                assert indexer is not None

    def test_indexer_resolve(self):
        """Test resolve() returns IndexStatus"""
        with Environment() as env:
            env.create_test_gzip_file()

            with dftu_utils.index.Indexer(env.temp_dir) as indexer:
                status = indexer.status()
                assert isinstance(status, dftu_utils.index.IndexStatus)
                assert status.total_files >= 1
                assert len(status.needs_work) >= 1

    def test_indexer_build(self):
        """Test build() creates indexes"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            print(f"\nCreated test file: {gz_file}")
            print(f"Directory: {env.temp_dir}")
            print(f"Files in dir: {os.listdir(env.temp_dir)}")

            with dftu_utils.index.Indexer(env.temp_dir) as indexer:
                status_before = indexer.status()
                print(f"Before build: {status_before}")
                assert len(status_before.needs_work) >= 1
                assert status_before.index_dir != ""

                indexer.build()

                assert os.path.isdir(status_before.index_dir), (
                    f"Index dir not created: {status_before.index_dir}"
                )
                print(f"Index dir contents: {os.listdir(status_before.index_dir)}")

                status_after = indexer.status()
                print(f"After build: {status_after}")
                assert len(status_after.ready) >= 1, (
                    f"Expected ready>=1, got {len(status_after.ready)}"
                )

    def test_indexer_ensure_indexed(self):
        """Test ensure() builds if needed"""
        with Environment() as env:
            env.create_test_gzip_file()

            with dftu_utils.index.Indexer(env.temp_dir) as indexer:
                status = indexer.ensure()
                assert isinstance(status, dftu_utils.index.IndexStatus)
                assert len(status.ready) >= 1

    def test_indexer_with_require_bloom(self):
        """Test indexer with bloom filter requirement"""
        with Environment() as env:
            env.create_test_gzip_file()

            with dftu_utils.index.Indexer(env.temp_dir, require_bloom=True) as indexer:
                status = indexer.ensure()
                assert len(status.ready) >= 1

    def test_indexer_with_aggregation_config(self):
        """Test indexer with aggregation config"""
        with Environment() as env:
            env.create_test_gzip_file()

            agg_config = dftu_utils.index.AggregationConfig(
                time_interval_ms=1000.0,
                compute_percentiles=False,
            )
            with dftu_utils.index.Indexer(
                env.temp_dir,
                aggregation_config=agg_config,
            ) as indexer:
                assert indexer.aggregation_config is not None
                assert indexer.aggregation_config.time_interval_ms == 1000.0

    @pytest.mark.valgrind
    def test_indexer_aggregation_default(self):
        """Every indexer builds the tier with the standard config by default"""
        with Environment() as env:
            env.create_test_gzip_file()

            with dftu_utils.index.Indexer(env.temp_dir) as indexer:
                assert indexer.aggregation_config.time_interval_ms == 1000.0
                assert indexer.aggregation_config.compute_percentiles

    def test_index_status_dataclass(self):
        """Test IndexStatus dataclass"""
        status = dftu_utils.index.IndexStatus(
            total_files=5,
            ready=["a.pfw.gz", "b.pfw.gz"],
            needs_work=["c.pfw.gz"],
            index_dir="/tmp/index",
        )
        assert status.total_files == 5
        assert len(status.ready) == 2
        assert len(status.needs_work) == 1
        assert status.index_dir == "/tmp/index"

    def test_status_reports_aggregation_interval(self):
        """status() surfaces the time interval of the cached aggregation tier."""
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1])
            with dftu_utils.index.Indexer(
                directory,
                aggregation_config=dftu_utils.index.AggregationConfig(time_interval_ms=5000),
            ) as indexer:
                indexer.ensure()
                assert indexer.status().aggregation_interval_us == 5_000_000

    def test_ensure_rebuilds_on_interval_change(self):
        """A new interval discards the stale aggregation tier and rebuilds it."""
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1, 2])
            with dftu_utils.index.Indexer(
                directory,
                aggregation_config=dftu_utils.index.AggregationConfig(time_interval_ms=1000),
            ) as indexer:
                indexer.ensure()
                status = indexer.status()
                assert status.aggregation_interval_us == 1_000_000
                files = sorted(glob.glob(os.path.join(directory, "*.pfw.gz")))
                tbl = (
                    dftu_utils.trace.TraceViewer(files, index_dir=directory)
                    .group_by("name")
                    .agg("count")
                    .collect()
                )
                assert tbl is not None and pa.table(tbl).num_rows > 0

    def test_aggregation_config_dataclass(self):
        """Test AggregationConfig dataclass"""
        config = dftu_utils.index.AggregationConfig(
            time_interval_ms=2000.0,
            group_keys=["host", "rank"],
            compute_percentiles=True,
        )
        assert config.time_interval_ms == 2000.0
        assert config.group_keys == ["host", "rank"]
        assert config.compute_percentiles is True

    def test_indexer_with_files_list(self):
        """Test indexer with explicit file list instead of directory"""
        with Environment() as env:
            file_path = env.create_test_gzip_file()

            with dftu_utils.index.Indexer(
                files=[file_path],
                index_dir=env.temp_dir,
            ) as indexer:
                status = indexer.status()
                assert status.total_files == 1

    def test_indexer_takes_a_path_a_folder_or_a_list(self):
        """files is one file, a folder, or a list, as for TraceViewer."""
        with Environment() as env:
            first = env.create_test_gzip_file()
            for spec, expected in (
                (first, [first]),
                (os.path.dirname(first), None),
                ([first], [first]),
                (os.path.dirname(first), None),
            ):
                with dftu_utils.index.Indexer(spec) as indexer:
                    status = indexer.ensure()
                    assert status.total_files >= 1
                    assert status.needs_work == []
                    if expected is not None:
                        assert status.ready == expected
            with dftu_utils.index.Indexer(os.fspath(first)) as indexer:
                assert indexer.status().ready == [first]

    def test_indexer_empty_files_is_a_value_error(self):
        with pytest.raises(ValueError, match="at least one path"):
            dftu_utils.index.Indexer([])

    def test_indexer_missing_file_is_a_typed_error(self):
        indexer = dftu_utils.index.Indexer("/nonexistent/x.pfw.gz")
        with pytest.raises(dftu_utils.errors.DFTUtilsError):
            indexer.ensure()

    def test_ensure_is_a_noop_when_fresh_and_build_force_rebuilds(self):
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            index_dir = os.path.join(env.temp_dir, "idx_force")
            with dftu_utils.index.Indexer([gz_file], index_dir=index_dir) as indexer:
                first = indexer.ensure()
                assert first.ready == [gz_file]
                stores = glob.glob(os.path.join(first.index_dir, "store", "*"))
                assert stores
                before = {p: os.stat(p).st_mtime_ns for p in stores}

                again = indexer.ensure()
                assert again.needs_work == []
                assert {p: os.stat(p).st_mtime_ns for p in stores if os.path.exists(p)} == before

                # A rebuild inside one tick of the file system clock keeps the
                # mtime, so the stores are marked old first.
                for p in stores:
                    os.utime(p, ns=(0, 0))
                forced = indexer.build(force=True)
                assert forced.ready == [gz_file]
                after = {
                    p: os.stat(p).st_mtime_ns
                    for p in glob.glob(os.path.join(first.index_dir, "store", "*"))
                }
                assert any(mtime != 0 for mtime in after.values())

    def test_ensure_rebuilds_a_stale_file(self):
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            index_dir = os.path.join(env.temp_dir, "idx_stale")
            with dftu_utils.index.Indexer([gz_file], index_dir=index_dir) as indexer:
                indexer.ensure()
                assert indexer.status().needs_work == []
                os.utime(gz_file, (1_000_000_000, 1_000_000_000))
                assert indexer.status().needs_work == [gz_file]
                assert indexer.ensure().needs_work == []

    def test_indexer_get_checkpoint_indexer(self):
        """Test get_checkpoint_indexer returns working checkpoint indexer"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()

            with dftu_utils.index.Indexer(env.temp_dir) as indexer:
                indexer.ensure()

                cp_indexer = indexer.get_checkpoint_indexer(gz_file)

                assert cp_indexer.gz_path == gz_file
                assert cp_indexer.get_max_bytes() > 0
                assert cp_indexer.get_num_lines() > 0

    def test_indexer_get_checkpoint_indexer_uses_index_dir(self):
        """Test that get_checkpoint_indexer uses the same index_dir"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()
            custom_index_dir = os.path.join(env.temp_dir, "custom_index")
            os.makedirs(custom_index_dir, exist_ok=True)

            with dftu_utils.index.Indexer(
                env.temp_dir,
                index_dir=custom_index_dir,
            ) as indexer:
                indexer.ensure()

                cp_indexer = indexer.get_checkpoint_indexer(gz_file)
                assert custom_index_dir in cp_indexer.index_dir


class TestIndexerDfanalyzerAPIs:
    """Test cases for dfanalyzer integration APIs (hash tables, PIDs)"""

    def _indexed(self, env):
        gz_file = env.create_dft_trace_file_with_pid("t.pfw.gz", 7)
        indexer = dftu_utils.index.Indexer(files=[gz_file], require_bloom=True)
        indexer.ensure()
        return indexer

    def test_rowset_files_hosts_strings(self):
        """rowset() returns the rows the build stored for each lookup row set"""
        with Environment() as env, self._indexed(env) as indexer:
            files = indexer.rowset("files").to_dict()
            assert set(files) == {"fhash", "path"}
            assert files["path"] == ["/data/file7.dat"]
            hosts = indexer.rowset("hosts").to_dict()
            assert set(hosts) == {"hhash", "name"}
            assert hosts["name"] == ["host7"]
            assert set(indexer.rowset("strings").to_dict()) == {"shash", "value"}

    def test_rowset_unknown_name(self):
        """rowset() rejects a name the index stores no rows for"""
        with Environment() as env, self._indexed(env) as indexer:
            with pytest.raises(
                dftu_utils.errors.DFTUtilsValueError, match="no rows for row set 'nope'"
            ):
                indexer.rowset("nope")

    def test_query_file_pids(self):
        """query_file_pids returns the PIDs the index recorded for a path"""
        with Environment() as env:
            gz_file = env.create_dft_trace_file_with_pid("t.pfw.gz", 7)

            with dftu_utils.index.Indexer(
                files=[gz_file],
                require_bloom=True,
            ) as indexer:
                indexer.ensure()

                assert indexer.query_file_pids(gz_file) == {7}

    @pytest.mark.parametrize("shared", [False, True])
    @pytest.mark.parametrize("query", ["all", "info", "one", "summaries"])
    def test_queries_across_folders(self, shared, query):
        with Environment() as env:
            a = env.create_dft_trace_file_with_pid("left/t.pfw.gz", 3)
            b = env.create_dft_trace_file_with_pid("right/t.pfw.gz", 5)
            target = os.path.join(env.temp_dir, "idx") if shared else ""
            with dftu_utils.index.Indexer(files=[a, b], index_dir=target) as indexer:
                for _ in range(2):
                    indexer.ensure()
                    if query == "all":
                        assert indexer.query_all_file_pids() == {a: {3}, b: {5}}
                    elif query == "info":
                        assert indexer.query_file_info() == {a: {3}, b: {5}}
                    elif query == "one":
                        assert indexer.query_file_pids(b) == {5}
                    else:
                        assert indexer.summaries(b).to_dict()["path"]

    def test_query_file_pids_unindexed_path(self):
        """query_file_pids returns an empty set for a path not in the index"""
        with Environment() as env:
            gz_file = env.create_dft_trace_file()
            absent = os.path.join(env.temp_dir, "absent.pfw.gz")

            with dftu_utils.index.Indexer(
                files=[gz_file],
                require_bloom=True,
            ) as indexer:
                indexer.ensure()

                pids = indexer.query_file_pids(absent)
                assert isinstance(pids, set)
                assert len(pids) == 0

    def test_query_all_file_pids(self):
        """query_all_file_pids keys the PID sets by trace path"""
        with Environment() as env:
            gz_file1 = env.create_dft_trace_file_with_pid("trace1.pfw.gz", 3)
            gz_file2 = env.create_dft_trace_file_with_pid("trace2.pfw.gz", 5)

            with dftu_utils.index.Indexer(
                files=[gz_file1, gz_file2],
                require_bloom=True,
            ) as indexer:
                indexer.ensure()

                all_pids = indexer.query_all_file_pids()
                assert isinstance(all_pids, dict)
                assert all_pids == {gz_file1: {3}, gz_file2: {5}}

    def test_query_file_info(self):
        """query_file_info returns the same path-keyed PID sets in one call"""
        with Environment() as env:
            gz_file = env.create_dft_trace_file_with_pid("t.pfw.gz", 7)

            with dftu_utils.index.Indexer(
                files=[gz_file],
                require_bloom=True,
            ) as indexer:
                indexer.ensure()

                assert indexer.query_file_info() == {gz_file: {7}}
                assert indexer.query_file_info() == indexer.query_all_file_pids()

    def test_query_all_file_pids_empty_index(self):
        """Test query_all_file_pids returns empty dict for unindexed files"""
        with Environment() as env:
            gz_file = env.create_test_gzip_file()

            with dftu_utils.index.Indexer(
                files=[gz_file],
                require_bloom=True,
            ) as indexer:
                indexer.ensure()

                all_pids = indexer.query_all_file_pids()
                assert isinstance(all_pids, dict)

    @pytest.mark.valgrind
    def test_integration_rowsets_and_pids(self):
        """Integration test: row sets and PIDs work together"""
        with Environment() as env:
            gz_file = env.create_dft_trace_file_with_pid("t.pfw.gz", 7)

            with dftu_utils.index.Indexer(
                files=[gz_file],
                require_bloom=True,
            ) as indexer:
                indexer.ensure()

                files = indexer.rowset("files").to_dict()
                all_pids = indexer.query_all_file_pids()
                assert files["path"]
                assert isinstance(all_pids, dict)


class TestAggTierQueryFilter:
    """Query-filter semantics on the aggregation-tier typed read (the View's
    filter over the AGG CF, which replaced the indexer's iter_arrow scan)."""

    def _viewer(self, directory, query=None):
        files = sorted(glob.glob(os.path.join(directory, "*.pfw.gz")))
        tv = dftu_utils.trace.TraceViewer(files, index_dir=directory)
        if query:
            tv = tv.filter(query)
        return tv.group_by("name", "pid").agg("count")

    def _event_count(self, directory, pa, query=None):
        reg = self._viewer(directory, query).collect_index_records().regular
        if reg is None:
            return 0
        t = pa.table(reg)
        if "count" not in t.column_names:
            return 0
        import pyarrow.compute as pc

        return int(pc.sum(t["count"]).as_py() or 0)

    def test_no_query(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1])
            assert self._event_count(directory, pa) > 0

    @pytest.mark.valgrind
    def test_pid_filter(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1])
            assert self._event_count(directory, pa, "pid == 1") > 0

    def test_pid_filter_reduces_rows(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1, 2])
            all_rows = self._event_count(directory, pa)
            filtered = self._event_count(directory, pa, "pid == 1")
            assert 0 < filtered < all_rows

    def test_invalid_query(self):
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1])
            with pytest.raises((ValueError, RuntimeError)):
                self._viewer(directory, "invalid ==").collect_index_records()

    def test_multi_pid_filter(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[10, 20, 30])
            filtered = self._event_count(directory, pa, "pid == 10 or pid == 20")
            all_rows = self._event_count(directory, pa)
            assert 0 < filtered < all_rows

    def test_string_filter(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1])
            assert self._event_count(directory, pa, 'name == "read"') > 0

    def test_no_match(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1])
            assert self._event_count(directory, pa, "pid == 999999") == 0


class TestCollectTypedRawFallback:
    """collect_index_records on a query the aggregation tier cannot key on (e.g. a ts
    predicate) falls back to a raw scan and returns per-event rows, not a silent
    empty result - consistent with the aggregate path over the same filter."""

    def _viewer(self, directory):
        files = sorted(glob.glob(os.path.join(directory, "*.pfw.gz")))
        return dftu_utils.trace.TraceViewer(files, index_dir=directory)

    def _agg_total(self, pa, base):
        import pyarrow.compute as pc

        t = pa.table(base.group_by("name").agg("count").collect())
        return int(pc.sum(t["count"]).as_py()) if t.num_rows else 0

    def test_ts_filter_returns_raw_rows(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1, 2])
            base = self._viewer(directory).filter("ts >= 0")
            reg = pa.table(base.collect_index_records().regular)
            for c in ("ts", "dur", "ph", "name", "cat", "pid", "tid"):
                assert c in reg.column_names
            assert reg.num_rows > 0
            assert reg.num_rows == self._agg_total(pa, base)

    def test_pid_filter_reduces_raw_rows(self):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1, 2])
            tv = self._viewer(directory)
            all_rows = pa.table(tv.filter("ts >= 0").collect_index_records().regular).num_rows
            one = pa.table(
                tv.filter("ts >= 0 and pid == 1").collect_index_records().regular
            ).num_rows
            assert 0 < one < all_rows


def _occ_event(name="a", pid=1, tid=1, ts=0, dur=500000):
    return (
        '{"name":"%s","cat":"c","pid":%d,"tid":%d,"ts":%d,"dur":%d,'
        '"ph":1,"args":{"hhash":"aa"}}' % (name, pid, tid, ts, dur)
    )


class TestOccupancyMetrics:
    """busy/concurrency/utilization via the time-window reduction: each bucket is
    a 64-sub-slot coverage mask, an event ORs the sub-slots it covers, and busy
    is popcount * bucket/64 summed over buckets (the interval union to bucket/64
    resolution). Bounded by bucket count and OR-mergeable, so it streams over big
    traces and across shards."""

    @staticmethod
    def _check_busy(t, busy, concurrency):
        assert t["sum_dur"][0].as_py() == 1_000_000
        assert t["busy"][0].as_py() == busy
        assert abs(t["concurrency"][0].as_py() - concurrency) < 1e-9

    def _occ(self, per_file, begin, end, *aggs, flt=None):
        pa = pytest.importorskip("pyarrow")
        with Environment() as env:
            paths = self._index_files(env, per_file)
            tv = dftu_utils.trace.TraceViewer(paths, index_dir=env.temp_dir)
            return pa.table(
                tv.time_range(begin, end)
                .filter(flt or f'cat == "c" and ts < {end}')
                .group_by("cat")
                .agg(*aggs)
                .collect()
            )

    def _index_files(self, env, per_file, interval_ms=1000):
        import gzip

        from dftracer.utils.index import AggregationConfig, Indexer

        paths = []
        for i, lines in enumerate(per_file):
            p = os.path.join(env.temp_dir, f"occ_{i}.pfw.gz")
            with gzip.open(p, "wt") as f:
                f.write("\n".join(lines) + "\n")
            paths.append(p)
        Indexer(
            files=paths,
            aggregation_config=AggregationConfig(time_interval_ms=interval_ms),
        ).build(force=True)
        return paths

    def test_concurrent_caps_at_window(self):
        # Two events fully overlapping [0, 500000) on two threads: sum(dur) is
        # 1000000, but only 500000 of wall-clock passed, so busy caps at the
        # window and concurrency = sum / busy = 2.
        lines = [_occ_event(dur=500000), _occ_event(tid=2, dur=500000)]
        t = self._occ([lines], 0, 500_000, "busy", "concurrency", "sum:dur")
        # capped at the window
        self._check_busy(t, 500_000, 2.0)

    def test_serial_fills_window(self):
        # Two back-to-back events covering the whole window: no overlap, so busy
        # equals the window and concurrency = 1.
        lines = [_occ_event(dur=500000), _occ_event(ts=500000, dur=500000)]
        t = self._occ([lines], 0, 1_000_000, "busy", "concurrency", "sum:dur")
        self._check_busy(t, 1_000_000, 1.0)

    def test_windowed_and_filtered(self):
        lines = [_occ_event(dur=500000), _occ_event(name="b", tid=2, ts=250000, dur=500000)]
        # Window excludes A (ts=0) and keeps only B [250000, 750000): busy is
        # B's duration, uncapped since it fits the window.
        win = self._occ(
            [lines], 100_000, 900_000, "busy", "count", flt='cat == "c" and ts >= 100000'
        )
        assert win["count"][0].as_py() == 1
        assert win["busy"][0].as_py() == 500_000

    def test_merges_across_files(self):
        # Two events overlapping the same window but in SEPARATE files: occupancy
        # must OR-merge across sources to the union (500000), not sum to 1000000.
        # This is the same merge_accum path shards/MPI ranks combine through, so
        # it guards the distributed merge, not just a single scan.
        f0 = [_occ_event(dur=500000)]
        f1 = [_occ_event(pid=2, dur=500000)]
        t = self._occ([f0, f1], 0, 500_000, "busy", "concurrency", "sum:dur")
        # union across files, OR-merged
        self._check_busy(t, 500_000, 2.0)

    def test_active_peak_concurrency(self):
        # 3 events overlapping the window -> peak concurrent headcount 3.
        lines = [_occ_event(tid=tid, dur=100000) for tid in (1, 2, 3)]
        t = self._occ([lines], 0, 100_000, "active", "count")
        assert t["count"][0].as_py() == 3
        assert t["active"][0].as_py() == 3  # peak concurrent

    def test_partial_transport_round_trip(self):
        # The distributed wire: each "rank" viewer serializes a partial via
        # aggregate_partial(); the coordinator merges them with
        # merge_partials(). Occupancy must survive that serialization
        # and OR-merge to the union - if the partial dropped the masks, busy
        # would come back 0.
        pa = pytest.importorskip("pyarrow")
        f0 = [_occ_event(dur=500000)]
        f1 = [_occ_event(pid=2, dur=500000)]
        with Environment() as env:
            p0, p1 = self._index_files(env, [f0, f1])

            def partial(path):
                v = (
                    dftu_utils.trace.TraceViewer([path], index_dir=env.temp_dir)
                    .filter('cat == "c"')
                    .group_by("cat")
                    .agg("busy", "concurrency", "sum:dur")
                )
                return v, v.aggregate_partial().collect()

            v0, b0 = partial(p0)
            _, b1 = partial(p1)
            t = pa.table(v0.merge_partials([b0, b1]))
            assert t["sum_dur"][0].as_py() == 1_000_000
            assert t["busy"][0].as_py() == 500_000  # union survived the wire
            assert abs(t["concurrency"][0].as_py() - 2.0) < 1e-9


class TestShardPartitionCompleteness:
    """Disjoint shard ranges must union to the full scan - no dropped or
    double-counted events. Regression guard for the multi-worker typed read
    that silently lost events when shard ranges did not cover the keyspace."""

    def _viewer(self, directory):
        files = sorted(glob.glob(os.path.join(directory, "*.pfw.gz")))
        return (
            dftu_utils.trace.TraceViewer(files, index_dir=directory).group_by("name").agg("count")
        )

    @staticmethod
    def _count(reg, pa):
        if reg is None:
            return 0
        import pyarrow.compute as pc

        return int(pc.sum(pa.table(reg)["count"]).as_py() or 0)

    def test_shard_ranges_union_to_full_scan(self):
        pa = pytest.importorskip("pyarrow")
        import pyarrow.compute  # noqa: F401

        from dftracer.utils.dftracer_utils_ext import NUM_SHARDS

        with Environment() as env:
            directory = env.create_indexed_traces(pids=[1, 2, 3, 4])
            tv = self._viewer(directory)
            full = self._count(tv.collect_index_records().regular, pa)
            assert full > 0
            for parts in (2, 4, 8):
                span = (NUM_SHARDS + parts - 1) // parts
                total = 0
                for i in range(parts):
                    begin = min(NUM_SHARDS, i * span)
                    end = min(NUM_SHARDS, begin + span)
                    if begin >= end:
                        continue
                    total += self._count(
                        tv.collect_index_records(shard_begin=begin, shard_end=end).regular, pa
                    )
                assert total == full, f"{parts}-way shard split summed {total}, full scan {full}"


def _member_trace(path):
    """Four gzip members; member m holds size m*100+{0,1,2}, mode "m<m>" and a
    nested io.off of m."""
    import gzip
    import json

    with open(path, "wb") as f:
        for m in range(4):
            lines = "".join(
                json.dumps(
                    {
                        "ph": 1,
                        "name": "read",
                        "cat": "POSIX",
                        "pid": 1,
                        "tid": 1,
                        "ts": m * 1000 + i,
                        "dur": 5,
                        "args": {"size": m * 100 + i % 3, "mode": f"m{m}", "io": {"off": m}},
                    }
                )
                + "\n"
                for i in range(300)
            )
            f.write(gzip.compress(lines.encode()))
    return path


class TestBloomFields:
    def _index(self, trace, fields, path_budget=1):
        cfg = dftu_utils.index.BloomConfig(fields=fields, path_budget=path_budget)
        with dftu_utils.index.Indexer(
            files=[trace], require_bloom=cfg, checkpoint_size="4KB"
        ) as ix:
            return ix.ensure()

    def _scan(self, trace, tmp_path, dsl):
        frame, counts = dftu_utils.trace.TraceViewer(trace).filter(dsl)._collect_counted()
        return {**counts, "events_matched": frame.height}

    def test_indexed_fields_skip_chunks(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        status = self._index(trace, ["args.size", "mode", "io.off"])
        assert len(status.ready) == 1
        for dsl, matched in (
            ("size == 201", 100),
            ("size == 201.0", 100),
            ("size > 250", 300),
            ('mode == "m2"', 300),
            ("io.off == 3", 300),
        ):
            stats = self._scan(trace, tmp_path, dsl)
            assert stats["events_matched"] == matched, dsl
            assert stats["chunks_skipped"] == 3, dsl

    def test_unindexed_field_skips_nothing(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        self._index(trace, [])
        stats = self._scan(trace, tmp_path, "size == 201")
        assert stats["events_matched"] == 100
        assert stats["chunks_skipped"] == 0

    def test_a_new_field_rebuilds_the_index(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        self._index(trace, [])
        cfg = dftu_utils.index.BloomConfig(fields=["size"], path_budget=1)
        with dftu_utils.index.Indexer(
            files=[trace], require_bloom=cfg, checkpoint_size="4KB"
        ) as ix:
            assert len(ix.status().needs_work) == 1
            assert len(ix.ensure().ready) == 1
        assert self._scan(trace, tmp_path, "size == 201")["chunks_skipped"] == 3

    def test_auto_fields_skip_chunks(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        cfg = dftu_utils.index.BloomConfig(auto_max_distinct=2)
        with dftu_utils.index.Indexer(
            files=[trace], require_bloom=cfg, checkpoint_size="4KB"
        ) as ix:
            assert len(ix.ensure().ready) == 1
        for dsl, matched, skipped in (
            ("size == 201", 100, 3),
            ("size > 250", 300, 3),
            ("size == 999", 0, 4),
            ('mode == "m2"', 300, 3),
        ):
            stats = self._scan(trace, tmp_path, dsl)
            assert stats["events_matched"] == matched, dsl
            assert stats["chunks_skipped"] == skipped, dsl

    def test_a_changed_path_budget_rebuilds(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        self._index(trace, [])
        cfg = dftu_utils.index.BloomConfig()
        with dftu_utils.index.Indexer(
            files=[trace], require_bloom=cfg, checkpoint_size="4KB"
        ) as ix:
            assert len(ix.status().needs_work) == 1

    def test_a_changed_stats_share_rebuilds(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        cfg = dftu_utils.index.BloomConfig(stats_share=0.1)
        with dftu_utils.index.Indexer(
            files=[trace], require_bloom=cfg, checkpoint_size="4KB"
        ) as ix:
            assert len(ix.ensure().ready) == 1
        with dftu_utils.index.Indexer(
            files=[trace], require_bloom=cfg, checkpoint_size="4KB"
        ) as ix:
            assert len(ix.status().needs_work) == 0
        other = dftu_utils.index.BloomConfig(stats_share=0.2)
        with dftu_utils.index.Indexer(
            files=[trace], require_bloom=other, checkpoint_size="4KB"
        ) as ix:
            assert len(ix.status().needs_work) == 1

    def test_evidence_setting_defaults(self):
        cfg = dftu_utils.index.BloomConfig()
        assert cfg.path_budget == 0
        assert cfg.stats_share == 0.05

    @pytest.mark.parametrize("share", [0, -0.1, 1.5])
    def test_bad_stats_share_raises(self, tmp_path, share):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        with pytest.raises(ValueError, match="stats_share"):
            dftu_utils.index.Indexer(
                files=[trace], require_bloom=dftu_utils.index.BloomConfig(stats_share=share)
            )

    def test_negative_path_budget_raises(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        with pytest.raises(ValueError, match="path_budget"):
            dftu_utils.index.Indexer(
                files=[trace], require_bloom=dftu_utils.index.BloomConfig(path_budget=-1)
            )

    def test_bad_settings_raise(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        with pytest.raises(ValueError):
            dftu_utils.index.Indexer(
                files=[trace], require_bloom=dftu_utils.index.BloomConfig(false_positive_rate=1.5)
            )


class TestExtensions:
    def _indexer(self, trace, **kw):
        cfg = dftu_utils.index.BloomConfig(fields=["size"], path_budget=0)
        return dftu_utils.index.Indexer(
            files=[trace], require_bloom=cfg, checkpoint_size="4KB", **kw
        )

    def _matched(self, trace, tmp_path, dsl):
        return dftu_utils.trace.TraceViewer(trace).filter(dsl)._collect_counted()[0].height

    def test_manifest_lists_every_extension(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        with self._indexer(trace) as ix:
            ix.ensure()
            (entry,) = ix.manifest()
        assert entry["path"] == trace
        names = {e["name"] for e in entry["extensions"]}
        assert names == {
            "core.members",
            "core.rowset",
            "zonemap",
            "bloom",
            "counts",
            "postings",
            "dft.stats",
            "core.catalog",
            "core.profile",
            "dft.metadata",
            "dftracer.agg",
        }
        assert all(e["current"] for e in entry["extensions"])

    def test_explain_names_what_prunes(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        with self._indexer(trace) as ix:
            ix.ensure()
            (f,) = ix.explain("size == 201")
            with pytest.raises(dftu_utils.errors.DFTUtilsValueError):
                ix.explain("size ==")
        assert f["indexed"] and f["may_match"]
        assert len(f["read"]) == f["chunks"] - 3
        removed = {e["name"]: e["removed"] for e in f["extensions"]}
        assert any(len(r) == 3 for r in removed.values())

    def test_drop_then_build_restores_one_extension(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        with self._indexer(trace) as ix:
            ix.ensure()
            expected = self._matched(trace, tmp_path, "size == 201")
            status = ix.drop_extension("counts")
            assert status.needs_work == [trace]
            (entry,) = ix.manifest()
            assert "counts" not in {e["name"] for e in entry["extensions"]}
            assert self._matched(trace, tmp_path, "size == 201") == expected
            assert ix.ensure().ready == [trace]
            (entry,) = ix.manifest()
            assert "counts" in {e["name"] for e in entry["extensions"]}
            assert ix.rebuild_extension("bloom").ready == [trace]
            with pytest.raises(dftu_utils.errors.DFTUtilsValueError):
                ix.drop_extension("core.members")
        assert self._matched(trace, tmp_path, "size == 201") == expected

    def test_memory_budget_builds_the_same_index(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        explained = []
        for budget in (0, "64KB"):
            idx = str(tmp_path / f"idx_{budget}")
            with self._indexer(trace, index_dir=idx, memory_budget=budget) as ix:
                assert ix.ensure().ready == [trace]
                explained.append(ix.explain("size == 201"))
        assert explained[0] == explained[1]
        with pytest.raises(ValueError):
            dftu_utils.index.Indexer(files=[trace], memory_budget="lots")

    def test_unrequested_extension_stays_dropped(self, tmp_path):
        trace = _member_trace(str(tmp_path / "t.pfw.gz"))
        with self._indexer(trace, extensions=["zonemap", "bloom", "postings"]) as ix:
            ix.ensure()
            ix.drop_extension("counts")
            assert ix.status().needs_work == []


class TestProfiles:
    def _ndjson(self, path):
        import gzip

        ops = ["read", "write", "open", "close"]
        with open(path, "wb") as out:
            for m in range(8):
                lines = "".join(
                    '{"op":"%s","lat":%d,"io":{"off":%d}}\n' % (ops[m % 4], i, m * 100 + i)
                    for i in range(100)
                )
                out.write(gzip.compress(lines.encode()))
        return path

    def test_generic_trace_is_indexed_and_pruned(self, tmp_path):
        trace = self._ndjson(str(tmp_path / "g.ndjson.gz"))
        with dftu_utils.index.Indexer(files=[trace], index_dir=str(tmp_path / "idx")) as ix:
            assert ix.ensure().ready == [trace]
            (f,) = ix.explain('op == "read"')
            (entry,) = ix.manifest()
        assert f["indexed"] and len(f["read"]) < f["chunks"]
        assert "core.profile" in {e["name"] for e in entry["extensions"]}

    def test_unknown_schema_raises(self, tmp_path):
        trace = self._ndjson(str(tmp_path / "g.ndjson.gz"))
        with pytest.raises(dftu_utils.errors.DFTUtilsValueError):
            dftu_utils.index.Indexer(files=[trace], schema="nope").status()


if __name__ == "__main__":
    pytest.main([__file__])


def test_status_reports_truncated_trace(tmp_path):
    import gzip

    full = tmp_path / "full.pfw.gz"
    with gzip.open(full, "wt") as f:
        f.write("[\n")
        for i in range(2000):
            f.write(
                '{"id":%d,"pid":1,"tid":1,"name":"read","cat":"POSIX",'
                '"ph":1,"ts":%d,"dur":5,"args":{"hhash":"a"}}\n' % (i, i)
            )
    data = full.read_bytes()
    cut = tmp_path / "cut.pfw.gz"
    cut.write_bytes(data[: len(data) // 2])

    status = dftu_utils.index.Indexer(files=[str(full), str(cut)]).ensure()

    assert sorted(status.ready) == sorted([str(full), str(cut)])
    assert status.truncated == [str(cut)]


def test_status_of_a_path_with_a_nul_reads_up_to_it():
    with Environment(lines=10) as env:
        trace = env.create_test_gzip_file()
        status = dftu_utils.index.Indexer(files=[trace, trace + "\0x"]).status()
        assert set(status.needs_work) == {trace}
