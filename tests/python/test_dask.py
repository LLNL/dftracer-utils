#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
End-to-end Dask integration tests for  utilities
Tests combining indexer and reader functionality with Dask distributed computing
"""

import errno
import fcntl
import glob
import json
import os
import shutil
import subprocess
import sys
import threading
import time

import pytest

try:
    import dask
    import dask.dataframe as dd

    DASK_AVAILABLE = True
except ImportError:
    DASK_AVAILABLE = False

import dftracer.utils as dftu_utils
from dftracer.utils.dftracer_utils_ext import CheckpointIndexer as NativeIndexer

from .common import Environment, determine_index_path

ASSIGN_SNIPPET = """
import json
from dftracer.utils.dask import assign_files_by_pid

paths = ["/data/trace%d.pfw.gz" % i for i in range(8)]
out = assign_files_by_pid({p: set() for p in paths}, 4)
print(json.dumps({str(w): sorted(f) for w, f in out.items()}, sort_keys=True))
"""


def _assign_in_new_process():
    done = subprocess.run(
        [sys.executable, "-c", ASSIGN_SNIPPET],
        capture_output=True,
        check=True,
        text=True,
    )
    return json.loads(done.stdout)


def test_assign_files_by_pid_is_stable_across_processes():
    """Files with no PID land on the same worker in two separate processes"""
    first = _assign_in_new_process()
    second = _assign_in_new_process()
    assert first == second
    assigned = sorted(f for files in first.values() for f in files)
    assert assigned == ["/data/trace%d.pfw.gz" % i for i in range(8)]


def test_assign_files_by_pid_groups_by_majority_pid():
    """Files that share a majority PID land on the same worker"""
    from dftracer.utils.dask import assign_files_by_pid

    out = assign_files_by_pid({"/t/a.pfw.gz": {7}, "/t/b.pfw.gz": {7, 9}, "/t/c.pfw.gz": {9}}, 4)
    worker = {f: w for w, files in out.items() for f in files}
    assert sorted(worker) == ["/t/a.pfw.gz", "/t/b.pfw.gz", "/t/c.pfw.gz"]
    assert worker["/t/a.pfw.gz"] == worker["/t/b.pfw.gz"]


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDaskIntegration:
    """End-to-end tests with Dask distributed computing"""

    def test_dask_basic_import(self):
        """Test that Dask imports work correctly"""
        assert DASK_AVAILABLE
        assert hasattr(dask, "__version__")
        assert hasattr(dd, "DataFrame")

    def test_parallel_indexer_creation(self):
        """Test creating multiple indexers in parallel with Dask"""
        with Environment(lines=1000) as env:
            # Create multiple test files
            gz_files = []
            for i in range(3):
                gz_file = env.create_test_gzip_file(
                    os.path.join(f"file_{i}", f"test_{i}.pfw.gz"), bytes_per_line=512
                )
                gz_files.append(gz_file)

            def create_and_build_indexer(gz_file):
                """Helper function to create and build an indexer"""
                try:
                    with NativeIndexer(gz_file, checkpoint_size=256 * 1024) as indexer:
                        if indexer.need_rebuild():
                            indexer.build()
                        return {
                            "file": gz_file,
                            "max_bytes": indexer.get_max_bytes(),
                            "num_lines": indexer.get_num_lines(),
                            "success": True,
                        }
                except Exception as e:
                    return {"file": gz_file, "error": str(e), "success": False}

            # Use Dask delayed for parallel processing
            delayed_tasks = [
                dask.delayed(create_and_build_indexer)(gz_file) for gz_file in gz_files
            ]
            results = dask.compute(*delayed_tasks)

            # Verify all indexers were created successfully
            assert len(results) == 3
            for result in results:
                assert result["success"]
                assert result["max_bytes"] > 0
                assert result["num_lines"] > 0

                # Verify index store was created
                index_path = env.get_index_path(result["file"])
                assert os.path.exists(index_path)


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDirectoryIndexerWithDask:
    """Tests for the directory-level Indexer API with Dask."""

    def test_directory_indexer_indexes_all_files(self):
        """Test that directory-level Indexer indexes all files in a directory."""
        with Environment(lines=100) as env:
            # Create multiple test files in the same directory
            gz_files = []
            for i in range(3):
                gz_file = env.create_test_gzip_file(f"test_{i}.pfw.gz", bytes_per_line=256)
                gz_files.append(gz_file)

            # Use directory-level Indexer
            indexer = dftu_utils.index.Indexer(env.temp_dir)

            # Check status before build
            before = indexer.status()
            assert before.total_files == 3
            assert len(before.needs_work) == 3
            assert len(before.ready) == 0

            # Build indexes
            indexer.build()

            # Check status after build
            after = indexer.status()
            assert after.total_files == 3
            assert len(after.ready) == 3
            assert len(after.needs_work) == 0

    def test_directory_indexer_ensure_indexed_idempotent(self):
        """Test that ensure is idempotent - calling multiple times is safe."""
        with Environment(lines=50) as env:
            env.create_test_gzip_file()

            indexer = dftu_utils.index.Indexer(env.temp_dir)

            # First call builds the index
            status1 = indexer.ensure()
            assert len(status1.ready) == 1

            # Second call should find everything already indexed
            status2 = indexer.ensure()
            assert len(status2.ready) == 1
            assert len(status2.needs_work) == 0


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedIndex:
    """distributed_index builds one shard per worker and merges it into the root."""

    def _query(self, files, index_dir):
        table = (
            dftu_utils.trace.TraceViewer(files, index_dir=index_dir)
            .group_by("cat")
            .agg("count", "sum:dur")
            .collect()
            .to_dict()
        )
        return {k: sorted(v) for k, v in table.items()}

    def _assert_one_store_then_index_locally(self, env, files, index_path):
        assert os.path.isdir(os.path.join(index_path, "store"))
        assert not os.path.exists(os.path.join(index_path, "shards"))
        assert not os.path.exists(os.path.join(index_path, "shards.json"))

        local = determine_index_path(files[0], os.path.join(env.temp_dir, "local"))
        with dftu_utils.index.Indexer(files=files, index_dir=os.path.dirname(local)) as ix:
            ix.ensure()
        return os.path.dirname(local)

    def test_inline_build_merges_into_the_index_root(self):
        from dftracer.utils.dask import distributed_index

        with Environment(lines=100) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"g{k}", f"t{k}.pfw.gz")) for k in range(4)
            ]
            index_path = determine_index_path(files[0], env.temp_dir)
            result = distributed_index(files=files, index_dir=index_path)

            assert result["total_files"] == 4
            local_dir = self._assert_one_store_then_index_locally(env, files, index_path)
            assert self._query(files, index_path) == self._query(files, local_dir)

    def test_merges_worker_shards_into_the_index_root(self):
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import distributed_index
        from dftracer.utils.dftracer_utils_ext import Index

        with Environment(lines=100) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(4)
            ]
            index_path = determine_index_path(files[0], env.temp_dir)

            cluster = LocalCluster(processes=True, n_workers=2, threads_per_worker=1)
            client = Client(cluster)
            try:
                result = distributed_index(files=files, index_dir=index_path, client=client)
            finally:
                client.close()
                cluster.close()

            assert result["total_files"] == 4
            assert sum(result["per_worker"]) == 4
            # Every shard arrived, so the merge left one store and no bookkeeping.
            local_dir = self._assert_one_store_then_index_locally(env, files, index_path)

            with dftu_utils.index.Indexer(files=files, index_dir=env.temp_dir) as ix:
                status = ix.status()
            assert sorted(status.ready) == sorted(files)
            assert status.needs_work == []
            assert Index(index_path).find_stale_files(files)["stale"] is False
            assert self._query(files, index_path) == self._query(files, local_dir)


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedWriteTrace:
    """distributed_write_trace fans TraceViewer.export across dask workers."""

    def test_writes_reindexable_shards(self):
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import distributed_write_trace

        with Environment(lines=200) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(3)
            ]
            with dftu_utils.index.Indexer(files=files, index_dir=env.temp_dir) as ix:
                ix.ensure()

            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                out = os.path.join(env.temp_dir, "shards")
                res = distributed_write_trace(
                    files, out, index_dir=env.temp_dir, files_per_task=1, client=client
                )
                assert len(res["files"]) == 3
                # Each shard is a re-indexable .pfw.gz trace.
                reidx = os.path.join(env.temp_dir, "reidx")
                with dftu_utils.index.Indexer(files=res["files"], index_dir=reidx) as ix2:
                    ix2.ensure()
                total = sum(
                    dftu_utils.trace.TraceViewer(f, index_dir=reidx).statistics()["duration_count"]
                    for f in res["files"]
                )
                assert total > 0
            finally:
                client.close()
                cluster.close()


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDaskTraceViewer:
    """Distributed TraceViewer: collect via partials, cursor pages, write."""

    def _cluster_files(self, env):
        files = [env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(4)]
        with dftu_utils.index.Indexer(files=files, index_dir=env.temp_dir) as ix:
            ix.ensure()
        return files

    def test_collect_matches_single_node(self):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                dist = pa.table(
                    DaskTraceViewer(files, env.temp_dir, client=client)
                    .group_by("cat")
                    .agg("count", "mean:dur", "std:dur")
                    .collect()
                ).sort_by("cat")
                whole = pa.table(
                    TraceViewer(files, index_dir=env.temp_dir)
                    .group_by("cat")
                    .agg("count", "mean:dur", "std:dur")
                    .collect()
                ).sort_by("cat")
                assert dist.to_pandas().round(4).equals(whole.to_pandas().round(4))
            finally:
                client.close()
                cluster.close()

    def test_plan_order_is_free_and_limit_applies_to_merged_rows(self):
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                base = DaskTraceViewer(files, env.temp_dir, client=client)
                full = base.group_by("cat").agg("count", "busy:dur").resolution("1ms").collect()
                assert full.height > 1
                # Builders after limit still shape the scan; the limit trims the
                # merged result, not each shard.
                one = base.head(1).resolution("1ms").group_by("cat").agg("count", "busy:dur")
                assert one.collect().height == 1
            finally:
                client.close()
                cluster.close()

    def test_flamegraph_matches_single_node(self, tmp_path):
        import gzip
        import json

        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        # One file per pid so each (pid,tid) lane lives entirely on one shard.
        files = []
        for pid in (1, 2):
            p = str(tmp_path / f"p{pid}.pfw.gz")
            rows = [
                {"ph": 1, "name": n, "cat": "c", "pid": pid, "tid": 1, "ts": t, "dur": d}
                for n, t, d in [("A", 0, 100), ("B", 10, 30), ("C", 15, 10)]
            ]
            with gzip.open(p, "wt") as f:
                f.write("\n".join(json.dumps(r) for r in rows) + "\n")
            files.append(p)
        with dftu_utils.index.Indexer(files=files, index_dir=str(tmp_path)) as ix:
            ix.ensure()

        cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
        client = Client(cluster)
        try:
            dist = (
                DaskTraceViewer(files, str(tmp_path), client=client)
                .flamegraph()
                .to_arrow()
                .to_pydict()
            )
            whole = (
                TraceViewer(files, index_dir=str(tmp_path))
                .flamegraph()
                .collect()
                .to_arrow()
                .to_pydict()
            )

            def totals(d):
                return {n: d["total"][i] for i, n in enumerate(d["name"])}

            assert totals(dist) == totals(whole)
            # A folds across both pid lanes: 100 + 100.
            assert totals(dist)["A"] == 200
        finally:
            client.close()
            cluster.close()

    def test_materialize_row_view_distributed(self, tmp_path):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            mv_root = str(tmp_path / "mv")

            def full_count():
                tv = (
                    TraceViewer(files, index_dir=env.temp_dir)
                    .filter('cat == "STDIO"')
                    .views_root(mv_root)
                )
                return sum(pa.record_batch(c).num_rows for c in tv.stream(batch_size=128))

            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                base = full_count()
                assert base > 0

                # Each shard materializes its own subdir; coordinator writes one
                # manifest over the full base set.
                DaskTraceViewer(files, env.temp_dir, client=client, files_per_task=1).filter(
                    'cat == "STDIO"'
                ).views_root(mv_root).materialize()

                parts = [
                    f for _root, _dirs, fs in os.walk(mv_root) for f in fs if f.endswith(".pfw.gz")
                ]
                assert len(parts) >= 2, "expected one part per shard"

                # A matching full read returns the same events (served from parts).
                assert full_count() == base
            finally:
                client.close()
                cluster.close()

    def test_materialize_row_view_processes_share_one_view_root(self):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)

            def query():
                return TraceViewer(files, index_dir=env.temp_dir).filter('cat == "STDIO"')

            def rows():
                return sum(pa.record_batch(c).num_rows for c in query().stream(batch_size=128))

            def parts(views):
                return sorted(
                    os.path.join(r, f)
                    for r, _d, fs in os.walk(views)
                    for f in fs
                    if f.endswith(".pfw.gz")
                )

            cluster = LocalCluster(processes=True, n_workers=2, threads_per_worker=1)
            client = Client(cluster)
            try:
                base = rows()
                assert base > 0

                DaskTraceViewer(files, env.temp_dir, client=client, files_per_task=1).filter(
                    'cat == "STDIO"'
                ).materialize()

                views = os.path.join(env.temp_dir, ".dftindex", "views")
                slugs = os.listdir(views)
                assert len(slugs) == 1
                root = os.path.join(views, slugs[0])
                found = parts(views)
                assert len(found) >= 2
                for part in found:
                    rel = os.path.relpath(part, root).split(os.sep)
                    assert rel[0] == "parts" and rel[1].startswith("shard-")
                assert os.path.isdir(os.path.join(root, "store"))
                stray = [
                    r for r, ds, _f in os.walk(os.path.join(root, "parts")) if ".dftindex" in ds
                ]
                assert stray == []

                assert rows() == base
                assert parts(views) == found
            finally:
                client.close()
                cluster.close()

    @pytest.mark.parametrize("indexed", [False, True])
    def test_materialize_after_a_select_holds_whole_records(self, tmp_path, monkeypatch, indexed):
        import gzip

        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer
        from dftracer.utils.trace import TraceViewer

        # The package exports a class from the module of the same name.
        _viewer = sys.modules[DaskTraceViewer.__module__]

        def record(ts, size, **more):
            args = {"size": size, "k": 8, "pad": "p" * 200}
            return {
                **{"ph": 1, "name": "r", "cat": "POSIX", "pid": 1, "tid": 1, "ts": ts, "dur": 5},
                **{"k": 3, "args": args, **more},
            }

        # In each of two files: 25 events over 100, 24 of them over 120, and one
        # metadata record over both.
        files, records = [], []
        for n in range(2):
            rows = [
                record(1000 * n + i, 110 if i == 20 else 5 if i % 20 else 150) for i in range(500)
            ]
            rows.append(record(3, 500, ph=4, name="m", cat="dftracer"))
            path = tmp_path / f"d{n}" / "t.pfw.gz"
            path.parent.mkdir()
            with gzip.open(path, "wt") as f:
                f.write("".join(json.dumps(r) + "\n" for r in rows))
            files.append(str(path))
            records += [r for r in rows if r["args"]["size"] > 100]
        index_dir = str(tmp_path / "index")
        os.makedirs(index_dir)
        if indexed:
            with dftu_utils.index.Indexer(files=files, index_dir=index_dir) as ix:
                ix.ensure()
        views = str(tmp_path / "views")

        save_shard = _viewer._dv_materialize_shard_task

        def second_fails(files, index_dir, plan, out_dir, *rest):
            if os.path.basename(out_dir).startswith("shard-1"):
                raise OSError("no room")
            return save_shard(files, index_dir, plan, out_dir, *rest)

        def part_of(shard):
            (path,) = glob.glob(os.path.join(views, "*", "parts", f"shard-{shard}*", "*.gz"))
            return path

        def viewer(size):
            return (
                TraceViewer(files, index_dir=index_dir).views_root(views).filter(f"size > {size}")
            )

        with (
            LocalCluster(processes=False, n_workers=2, threads_per_worker=1) as cluster,
            Client(cluster, set_as_default=False) as client,
        ):
            query = viewer(100).phase("any")
            folder = query.materialize_dir()
            other = open(os.path.join(folder, ".lock"), "a")
            fcntl.flock(other, fcntl.LOCK_EX)

            # Another process that makes room for its views holds the lock.
            def remove():
                assert not query.mv_source()
                shutil.rmtree(folder)
                other.close()

            timer = threading.Timer(0.3, remove)
            timer.start()
            dask_viewer = DaskTraceViewer(files, index_dir, client=client).views_root(views)
            dask_viewer.filter("size > 100").materialize()
            timer.join()
            assert query.mv_source()

            # The first save left a cut manifest and two shards, the second lost
            # its part, the third one of two and the fourth half of one. The
            # others must not add rows again.
            for save, per_task in enumerate((1, 2, 1, 2, 2)):
                wide = DaskTraceViewer(files, index_dir, client=client, files_per_task=per_task)
                wide = wide.views_root(views).filter("size > 100")
                wide.select("ph", "name", "cat", "pid", "tid", "ts", "dur").materialize()
                if save == 0:
                    (view,) = os.listdir(views)
                    with open(os.path.join(views, view, "manifest"), "r+") as f:
                        f.truncate(20)
                if save == 1:
                    os.remove(part_of(0))
                    # One shard of the next save is done, as many as were saved.
                    with monkeypatch.context() as patch:
                        patch.setattr(_viewer, "_dv_materialize_shard_task", second_fails)
                        with pytest.raises(OSError, match="no room"):
                            DaskTraceViewer(files, index_dir, client=client).views_root(
                                views
                            ).filter("size > 100").materialize()
                    assert not viewer(120).mv_source()
                if save == 2:
                    os.remove(part_of(1))
                    assert not viewer(120).mv_source()
                if save == 3:
                    cut = part_of(0)
                    os.truncate(cut, os.path.getsize(cut) // 2)
                    assert not viewer(120).mv_source()
                    # A plugin keeps its store in the folder of a part.
                    store = os.path.join(views, view, "parts", "shard-1", "store")
                    os.makedirs(store)
            assert os.path.isdir(store)
            assert viewer(120).mv_source()

            # A part in a hidden folder, as a rank may name its own, is saved too.
            parts = os.path.join(views, view, "parts")
            shard, hidden = os.path.dirname(part_of(0)), os.path.join(parts, ".rank-0")
            os.rename(shard, hidden)
            # Links that cannot be followed are no parts, in any order of names.
            loops = [os.path.join(parts, name) for name in "0 1 2 3 a b c z .a .z".split()]
            for loop in loops:
                os.symlink(loop, loop)
            wide.materialize()
            assert os.path.isfile(os.path.join(hidden, "part.pfw.gz"))
            for loop in loops:
                os.remove(loop)
            os.rename(hidden, shard)

            # The next save leaves files that a folder of a rank only links to.
            away = str(tmp_path / "away")
            os.rename(shard, away)
            os.symlink(away, shard)
            os.remove(os.path.join(views, view, "manifest"))
            wide.materialize()
            assert not os.path.islink(shard)
            assert sorted(os.listdir(away)) == sorted(os.listdir(shard))

            # So does a save whose folder of parts is a link.
            all_away = str(tmp_path / "all_away")
            os.rename(parts, all_away)
            os.symlink(all_away, parts)
            os.remove(os.path.join(views, view, "manifest"))
            wide.materialize()
            assert not os.path.islink(parts)
            assert os.path.isfile(os.path.join(all_away, os.path.basename(shard), "part.pfw.gz"))

        saved = []
        for root, _dirs, names in os.walk(views):
            for name in names:
                if name.endswith(".pfw.gz"):
                    with gzip.open(os.path.join(root, name), "rt") as f:
                        saved += [json.loads(line) for line in f]
        assert len(records) == 52
        assert sorted(saved, key=json.dumps) == sorted(records, key=json.dumps)

        # The view serves each of these reads, with and without metadata.
        assert viewer(120).mv_source()
        assert viewer(100).phase("any").mv_source()
        # A save of the same query on one node finds this view.
        assert viewer(100).materialize()["events_scanned"] == 0
        assert len(os.listdir(views)) == 1

    def test_materialize_sees_a_second_write_in_one_second(self, tmp_path, monkeypatch):
        import gzip

        from dask import distributed
        from dask.distributed import Client, LocalCluster

        from dftracer.utils import TraceWriteOptions
        from dftracer.utils.dask import DaskTraceViewer, _viewer
        from dftracer.utils.trace import TraceViewer

        line = '{"ph":1,"name":"%s","cat":"c","pid":1,"tid":1,"ts":1,"dur":%d}\n'
        path = str(tmp_path / "t.pfw.gz")
        views = str(tmp_path / "views")
        with (
            LocalCluster(processes=False, n_workers=1, threads_per_worker=1) as cluster,
            Client(cluster, set_as_default=False) as client,
        ):
            for n, name in enumerate(("aaaa", "bbbb")):
                # Level 0, so both writes have one size.
                with gzip.open(path, "wt", compresslevel=0) as f:
                    f.write(line % (name, 2) + line % ("rest", 0) * 200)
                stamp = 1_700_000_000_000_000_000 + 1000 * (n + 1)
                os.utime(path, ns=(stamp, stamp))
                DaskTraceViewer([path], str(tmp_path), client=client).views_root(views).filter(
                    "dur > 1"
                ).materialize()
                query = TraceViewer([path], index_dir=str(tmp_path)).views_root(views)
                (part,) = query.filter("dur > 1").mv_source()
                with gzip.open(part, "rt") as f:
                    assert [json.loads(row)["name"] for row in f] == [name]

            # The trace is written once more after the save picked the folder of
            # a view that is not complete.
            view_lock = _viewer._view_lock
            old = os.path.dirname(os.path.dirname(os.path.dirname(part)))
            os.remove(os.path.join(old, "manifest"))
            busy = open(os.path.join(old, ".lock"), "a")

            def written_before(mv_dir):
                monkeypatch.setattr(_viewer, "_view_lock", view_lock)
                # Another save still holds the folder of the old trace.
                fcntl.flock(busy, fcntl.LOCK_EX)
                with gzip.open(path, "wt", compresslevel=0) as f:
                    f.write(line % ("cccc", 2) + line % ("rest", 0) * 200)
                return view_lock(mv_dir)

            monkeypatch.setattr(_viewer, "_view_lock", written_before)
            viewer = DaskTraceViewer([path], str(tmp_path), client=client).views_root(views)
            viewer.filter("dur > 1").materialize()
            busy.close()
            query = TraceViewer([path], index_dir=str(tmp_path)).views_root(views)
            (part,) = query.filter("dur > 1").mv_source()
            with gzip.open(part, "rt") as f:
                assert [json.loads(row)["name"] for row in f] == ["cccc"]

            # A saved view stays, as one of a save on one node does. Another
            # user can own its lock file.
            written = os.stat(part).st_mtime_ns
            folder = os.path.dirname(os.path.dirname(os.path.dirname(part)))
            os.chmod(os.path.join(folder, ".lock"), 0o444)
            viewer.filter("dur > 1").materialize()
            assert os.stat(part).st_mtime_ns == written
            viewer.filter("dur > 1").materialize(checkpoint_size="64KB")
            assert os.stat(part).st_mtime_ns == written
            for size in (-1, 1 << 64):
                with pytest.raises(ValueError, match="checkpoint_size"):
                    viewer.filter("dur > 1").materialize(checkpoint_size=size)

            # Another user left a save that is not complete.
            os.remove(os.path.join(folder, "manifest"))
            viewer.filter("dur > 1").materialize()
            assert os.path.exists(os.path.join(folder, "manifest"))
            os.remove(os.path.join(folder, "manifest"))

            # NFS locks only a file that is open to write.
            def refused(*args):
                raise OSError(errno.EBADF, "Bad file descriptor")

            with monkeypatch.context() as patch:
                patch.setattr(_viewer.fcntl, "flock", refused)
                with pytest.raises(PermissionError, match="lock"):
                    viewer.filter("dur > 1").materialize()
            viewer.filter("dur > 1").materialize()

            # The trace is written once more after the save picked the folder of
            # a view that is complete, or that another save completes.
            is_saved = _viewer._is_saved
            for name, looks in (("dddd", [True]), ("eeee", [False, True])):

                def written_after(reader, name=name, looks=looks):
                    if not looks.pop(0):
                        return False
                    monkeypatch.setattr(_viewer, "_is_saved", is_saved)
                    with gzip.open(path, "wt", compresslevel=0) as f:
                        f.write(line % (name, 2) + line % ("rest", 0) * 200)
                    return is_saved(reader)

                monkeypatch.setattr(_viewer, "_is_saved", written_after)
                viewer.filter("dur > 1").materialize()
                query = TraceViewer([path], index_dir=str(tmp_path)).views_root(views)
                (part,) = query.filter("dur > 1").mv_source()
                with gzip.open(part, "rt") as f:
                    assert [json.loads(row)["name"] for row in f] == [name]
            folder = os.path.dirname(os.path.dirname(os.path.dirname(part)))

            # With no locks, another save can remove a part of this one.
            other = str(tmp_path / "other.pfw.gz")
            shutil.copy(path, other)
            real_wait = distributed.wait

            def removes_a_part(futures):
                done = real_wait(futures)
                parts = glob.glob(os.path.join(views, "*", "parts", "shard-1*", "*.gz"))
                os.remove(max(parts, key=lambda part: os.stat(part).st_mtime_ns))
                return done

            def no_locks(*args):
                raise OSError(errno.ENOTSUP, "Operation not supported")

            def no_room(*args):
                raise OSError("no room")

            def beside_a_save_that_fails(futures):
                done = real_wait(futures)
                with monkeypatch.context() as patch:
                    patch.setattr(distributed, "wait", real_wait)
                    patch.setattr(_viewer, "_dv_materialize_shard_task", no_room)
                    with pytest.raises(OSError, match="no room"):
                        both.filter("dur > 2").materialize()
                return done

            both = DaskTraceViewer([path, other], str(tmp_path), client=client).views_root(views)
            with monkeypatch.context() as patch:
                patch.setattr(_viewer.fcntl, "flock", no_locks)
                patch.setattr(distributed, "wait", removes_a_part)
                with pytest.raises(RuntimeError, match="another save"):
                    both.filter("dur > 1").materialize()
            pair = TraceViewer([path, other], index_dir=str(tmp_path)).views_root(views)
            assert pair.filter("dur > 1").mv_source() == []
            both.filter("dur > 1").materialize()
            assert len(pair.filter("dur > 1").mv_source()) == 2
            with monkeypatch.context() as patch:
                patch.setattr(_viewer.fcntl, "flock", no_locks)
                patch.setattr(distributed, "wait", beside_a_save_that_fails)
                both.filter("dur > 2").materialize()
            sources = pair.filter("dur > 2").mv_source()
            assert len(sources) == 2
            files = [os.stat(source).st_ino for source in sources]
            both.filter("dur > 2").materialize()
            assert [os.stat(source).st_ino for source in sources] == files

            # A save of another layout ran while this one wrote.
            def beside_a_save_of_two_parts(futures):
                done = real_wait(futures)
                with monkeypatch.context() as patch:
                    patch.setattr(distributed, "wait", removes_a_part)
                    with pytest.raises(RuntimeError, match="another save"):
                        both.filter("dur > 0").materialize()
                return done

            whole = DaskTraceViewer([path, other], str(tmp_path), client=client, files_per_task=2)
            whole = whole.views_root(views).filter("dur > 0")
            with monkeypatch.context() as patch:
                patch.setattr(_viewer.fcntl, "flock", no_locks)
                patch.setattr(distributed, "wait", beside_a_save_of_two_parts)
                with pytest.raises(RuntimeError, match="another save"):
                    whole.materialize()
            assert not glob.glob(os.path.join(views, "dur-gt-0*", "manifest"))

            # A view that a caller saved with no metadata records.
            apart = str(tmp_path / "apart")
            plain = pair.views_root(apart).filter("dur > 1")
            saved = plain.materialize_dir()
            plain.sink_trace(
                os.path.join(saved, "parts", "part.pfw.gz"), options=TraceWriteOptions()
            )
            plain.register_materialized(saved)
            assert len(plain.mv_source()) == 1
            assert plain.phase("any").mv_source() == []
            every = both.views_root(apart).filter("dur > 1").phase("any")
            with monkeypatch.context() as patch:
                patch.setattr(_viewer, "_dv_materialize_shard_task", no_room)
                with pytest.raises(OSError, match="no room"):
                    every.materialize()
            assert len(plain.mv_source()) == 1
            every.materialize()
            assert len(plain.phase("any").mv_source()) == 2

            # A caller registered the view of the same trace under another name.
            alias = os.path.join(str(tmp_path), ".", os.path.basename(path))
            spelled = str(tmp_path / "spelled")
            by_alias = TraceViewer([alias], index_dir=str(tmp_path)).views_root(spelled)
            named = by_alias.filter("dur > 1")
            saved = named.materialize_dir()
            named.sink_trace(
                os.path.join(saved, "parts", "part.pfw.gz"), options=TraceWriteOptions()
            )
            query.views_root(spelled).filter("dur > 1").register_materialized(saved)
            assert named.mv_source() == []
            again = DaskTraceViewer([alias], str(tmp_path), client=client).views_root(spelled)
            again.filter("dur > 1").materialize()
            assert len(named.mv_source()) == 1

            # A glob names no trace of the view, and a save that fails keeps it.
            by_glob = os.path.join(str(tmp_path), ".", os.path.basename(path)[:-2] + "g?")
            wild = DaskTraceViewer([by_glob], str(tmp_path), client=client).views_root(spelled)
            wild.filter("dur > 1").materialize()
            (source,) = named.mv_source()
            written = os.stat(source).st_ino
            wild.filter("dur > 1").materialize()
            assert os.stat(source).st_ino == written
            query.views_root(spelled).filter("dur > 1").register_materialized(saved)
            wild.filter("dur > 1").materialize()
            assert len(named.mv_source()) == 1
            query.views_root(spelled).filter("dur > 1").register_materialized(saved)
            with monkeypatch.context() as patch:
                patch.setattr(_viewer, "_dv_materialize_shard_task", no_room)
                with pytest.raises(OSError, match="no room"):
                    again.filter("dur > 1").materialize()
            assert os.path.exists(os.path.join(saved, "manifest"))
            again.filter("dur > 1").materialize()

            # A caller registered a view of fewer rows in the folder.
            by_alias.filter("dur > 100").register_materialized(saved)
            assert named.mv_source() == []
            again.filter("dur > 1").materialize()
            assert len(named.mv_source()) == 1

            # A trace comes after the save took the traces of its glob.
            live = tmp_path / "live"
            os.mkdir(live)
            shutil.copy(path, live / "one.pfw.gz")
            grows = DaskTraceViewer([str(live / "*.gz")], str(tmp_path), client=client)
            grows = grows.views_root(str(tmp_path / "grown")).filter("dur > 1")
            task = _viewer._dv_materialize_shard_task

            def after_a_new_trace(*args):
                shutil.copy(path, live / "two.pfw.gz")
                return task(*args)

            with monkeypatch.context() as patch:
                patch.setattr(_viewer, "_dv_materialize_shard_task", after_a_new_trace)
                with pytest.raises(RuntimeError, match="came or went"):
                    grows.materialize()
            one = TraceViewer([str(live / "one.pfw.gz")], index_dir=str(tmp_path))
            assert one.views_root(str(tmp_path / "grown")).filter("dur > 1").mv_source() == []
            grows.materialize()
            both_live = TraceViewer([str(live / "*.gz")], index_dir=str(tmp_path))
            both_live = both_live.views_root(str(tmp_path / "grown")).filter("dur > 1")
            assert both_live.collect().height == 2
            assert len(both_live.mv_source()) == 1

            # A saved view that a save takes counts as used now.
            old = time.time() - 1000
            used = os.path.join(saved, "last_used")
            for name in ("manifest", "last_used"):
                if os.path.exists(os.path.join(saved, name)):
                    os.utime(os.path.join(saved, name), (old, old))
            again.filter("dur > 1").materialize()
            assert os.stat(used).st_mtime > old + 500

            # A trace that is gone is an error, and the view of the others stays.
            gone = DaskTraceViewer(
                [alias, str(tmp_path / "gone.pfw.gz")], str(tmp_path), client=client
            )
            with pytest.raises(dftu_utils.errors.DFTUtilsNotFoundError, match="gone"):
                gone.views_root(spelled).filter("dur > 1").materialize()
            assert len(named.mv_source()) == 1

            # A name of a trace that is no UTF-8. macOS makes no such file.
            odd = tmp_path / "odd"
            os.mkdir(odd)
            try:
                shutil.copy(path, os.fsencode(odd) + b"/rank-\xff.pfw.gz")
            except OSError:
                assert sys.platform == "darwin"
            else:
                odd_views = str(tmp_path / "odd_views")
                every = DaskTraceViewer([str(odd)], str(tmp_path), client=client)
                every = every.views_root(odd_views)
                every.materialize()
                plain = TraceViewer([str(odd)], str(tmp_path)).views_root(odd_views)
                parts = plain.mv_source()
                assert parts
                written = [os.stat(part).st_ino for part in parts]
                plain.materialize()
                every.materialize()
                assert [os.stat(part).st_ino for part in plain.mv_source()] == written

            # The folders of a tree have no index in common.
            tree = tmp_path / "tree"
            for sub in ("a", "b"):
                os.makedirs(tree / sub)
                shutil.copy(path, tree / sub / f"{sub}.pfw.gz")
            roots = [str(tree / "a"), str(tree / "b" / "*.gz")]
            nested = DaskTraceViewer(roots, client=client).views_root(f"{tmp_path}/nested//")
            nested.filter("dur > 1").materialize()
            sources = TraceViewer(roots).views_root(str(tmp_path / "nested"))
            sources = sources.filter("dur > 1").mv_source()
            written = [os.stat(source).st_ino for source in sources]
            assert len(written) == 2
            nested.filter("dur > 1").materialize()
            assert [os.stat(source).st_ino for source in sources] == written

            # Another user left a manifest that only they can read.
            os.chmod(os.path.join(saved, "manifest"), 0)
            again.filter("dur > 1").materialize()
            assert len(named.mv_source()) == 1

            # A folder of another user with no lock file is an error, not a wait.
            if os.geteuid() != 0:
                theirs = again.filter("dur > 2")
                folder_of = by_alias.filter("dur > 2").materialize_dir()
                with monkeypatch.context() as patch:
                    patch.setattr(_viewer, "time", None)  # it must not sleep
                    os.chmod(folder_of, 0o555)
                    try:
                        with pytest.raises(PermissionError):
                            theirs.materialize()
                    finally:
                        os.chmod(folder_of, 0o755)

            # A view that is larger than the cache goes, which is no error.
            with monkeypatch.context() as patch:
                patch.setenv("DFTRACER_UTILS_CACHE_MAX_BYTES", "1")
                both.views_root(str(tmp_path / "small")).filter("dur > 1").materialize()
            assert not glob.glob(str(tmp_path / "small" / "*" / "manifest"))

            # Another process removes the folder before the save locks it.
            def removed_before(mv_dir):
                monkeypatch.setattr(_viewer, "_view_lock", view_lock)
                shutil.rmtree(mv_dir)
                return view_lock(mv_dir)

            os.remove(os.path.join(folder, "manifest"))
            monkeypatch.setattr(_viewer, "_view_lock", removed_before)
            viewer.filter("dur > 1").materialize()
            assert os.path.exists(part)

            # A trace deeper in the folder of a shard is no part of the view.
            backup = os.path.join(os.path.dirname(part), "backup")
            os.mkdir(backup)
            shutil.copy(part, backup)
            os.remove(os.path.join(folder, "manifest"))
            viewer.filter("dur > 1").materialize()
            assert query.filter("dur > 1").mv_source() == [part]

            # A part that cannot be removed would add its rows to the next save.
            os.remove(os.path.join(folder, "manifest"))
            os.mkdir(os.path.join(folder, "parts", "shard-7"))
            shutil.copy(part, os.path.join(folder, "parts", "shard-7"))
            with monkeypatch.context() as patch:
                remove = os.remove

                def refuse(path):
                    if path.endswith(".pfw.gz"):
                        raise PermissionError(path)
                    remove(path)

                patch.setattr(os, "remove", refuse)
                with pytest.raises(PermissionError):
                    DaskTraceViewer([path], str(tmp_path), client=client).views_root(views).filter(
                        "dur > 1"
                    ).materialize()
            assert not os.path.exists(os.path.join(folder, "manifest"))

    def test_pages_cover_all_events_once(self, tmp_path):
        import gzip

        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer

        # Disjoint, globally-unique ts per file so cursor paging has no ties.
        files = []
        for k in range(4):
            p = str(tmp_path / f"t{k}.pfw.gz")
            with gzip.open(p, "wt") as f:
                for i in range(250):
                    f.write(
                        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,'
                        '"ts":%d,"dur":%d,"args":{}}\n' % (1000 + k * 1000 + i, 10 + i)
                    )
            files.append(p)
        with dftu_utils.index.Indexer(files=files, index_dir=str(tmp_path)) as ix:
            ix.ensure()

        cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
        client = Client(cluster)
        try:
            dv = DaskTraceViewer(files, str(tmp_path), client=client).select("ts", "dur")
            seen = []
            for tbl in dv.pages(page_size=97):
                seen.extend(tbl.column("ts").to_pylist())
            assert len(seen) == 1000  # all events, once
            assert len(set(seen)) == 1000  # no page overlap
        finally:
            client.close()
            cluster.close()

    def test_collect_cache_matches_and_reuses(self, tmp_path):
        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer

        with Environment(lines=200) as env:
            files = self._cluster_files(env)
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:

                def agg():
                    return (
                        DaskTraceViewer(files, env.temp_dir, client=client)
                        .rollup_root(str(tmp_path / "vc"))
                        .group_by("cat")
                        .agg("count", "mean:dur")
                    )

                plain = pa.table(agg().collect()).sort_by("cat")
                assert agg().reconstruct_if_cached() is None  # cold
                agg().materialize()  # build the rollup MV
                warm = agg().reconstruct_if_cached()
                assert warm is not None  # read it back, no scan
                assert (
                    pa.table(warm)
                    .sort_by("cat")
                    .to_pandas()
                    .round(6)
                    .equals(plain.to_pandas().round(6))
                )
            finally:
                client.close()
                cluster.close()

    def test_cache_terminals_gated_to_aggregation(self):
        from dftracer.utils.dask import DaskAggregatedTraceViewer, DaskTraceViewer

        with Environment(lines=50) as env:
            files = self._cluster_files(env)
            base = DaskTraceViewer(files, env.temp_dir)
            # Raw viewer has no cache terminals; group_by promotes to the type
            # that does.
            assert not hasattr(base, "reconstruct_if_cached")
            assert not hasattr(base.select("ts"), "reconstruct_if_cached")
            assert isinstance(base.group_by("cat"), DaskAggregatedTraceViewer)
            assert isinstance(base.agg("count"), DaskAggregatedTraceViewer)
            # An aggregated viewer stays aggregated through further ops.
            assert isinstance(base.group_by("cat").time_range(0, 1), DaskAggregatedTraceViewer)


def _native_row_count(records):
    assert isinstance(records.regular, dftu_utils.DataFrame)
    return len(records.regular)


def _index_records_row_count(records):
    tables = (records.regular, records.aggregated, records.counters)
    return sum(t.num_rows for t in tables)


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestIndexRecordFutures:
    """DaskTraceViewer.index_record_futures: one ungathered future per worker."""

    @staticmethod
    def _rows(table):
        return sorted((r["name"], r["pid"], r["count"]) for r in table.to_pylist())

    def test_futures_cover_the_local_index_records_read(self):
        import time

        import pyarrow as pa
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import DaskTraceViewer, ProgressAggregator

        with Environment(lines=300) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(3)
            ]
            with dftu_utils.index.Indexer(
                files=files,
                index_dir=env.temp_dir,
                aggregation_config=dftu_utils.index.AggregationConfig(time_interval_ms=1000),
            ) as ix:
                ix.ensure()
            local = pa.table(
                dftu_utils.trace.TraceViewer(files, index_dir=env.temp_dir)
                .group_by("name", "pid")
                .agg("count")
                .collect_index_records()
                .regular
            )
            cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
            client = Client(cluster)
            try:
                dv = (
                    DaskTraceViewer(files, env.temp_dir, client=client)
                    .group_by("name", "pid")
                    .agg("count")
                )
                futures = dv.index_record_futures()
                assert len(futures) == 2
                parts = client.gather(futures)
                regular = pa.concat_tables(
                    [p.regular for p in parts],
                    promote_options="permissive",
                )
                assert self._rows(regular) == self._rows(local)
                assert self._rows(dv.collect_index_records().regular) == self._rows(local)
                native = client.gather(dv.index_record_futures(native=True))
                assert all(isinstance(p.regular, dftu_utils.DataFrame) for p in native)
                assert self._rows(
                    pa.concat_tables(
                        [p.regular.to_arrow() for p in native], promote_options="permissive"
                    )
                ) == self._rows(local)
                sizes = client.gather(
                    dv.index_record_futures(map_fn=_native_row_count, native=True)
                )
                assert sum(sizes) == sum(len(p.regular) for p in native)

                seen = []
                with ProgressAggregator(
                    client, lambda done, total, phase: seen.append((phase, done, total))
                ):
                    counts = client.gather(
                        dv.index_record_futures(
                            map_fn=_index_records_row_count, progress="index records read"
                        )
                    )
                    deadline = time.monotonic() + 10
                    while not seen and time.monotonic() < deadline:
                        time.sleep(0.05)
                assert sum(counts) == sum(_index_records_row_count(p) for p in parts)
                assert seen and {phase for phase, _, _ in seen} == {"index records read"}
                assert seen[-1][1] <= seen[-1][2]
            finally:
                client.close()
                cluster.close()


if __name__ == "__main__":
    pytest.main([__file__])
