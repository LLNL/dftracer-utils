# SPDX-License-Identifier: MIT
"""Tests for the distributed-build path producing a unified-shape index.

Covers per-file AGG markers, ensure no-op after build, and end-to-end
correctness vs a serial single-node build.
"""

import contextlib
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

import pytest

try:
    import dask  # noqa: F401

    DASK_AVAILABLE = True
except ImportError:
    DASK_AVAILABLE = False

from dftracer.utils.dask import distributed_index
from dftracer.utils.index import (
    AggregationConfig,
    Indexer,
    close_index_root,
    consolidate_shard_set,
    discard_shard_set,
    write_shard_set,
)
from dftracer.utils.trace import TraceViewer

from .common import Environment

AGG_CFG = AggregationConfig(time_interval_ms=5000)


def _agg_event_count(files, index_dir):
    """Total aggregated event count read from the index via the View tier."""
    import pyarrow as pa
    import pyarrow.compute as pc

    tbl = TraceViewer(files, index_dir=index_dir).group_by("name").agg("count").collect()
    return int(pc.sum(pa.table(tbl)["count"]).as_py() or 0)


def _serial_event_count(env, files):
    serial_dir = os.path.join(env.temp_dir, "idx_serial")
    os.makedirs(serial_dir, exist_ok=True)
    Indexer(
        files=files,
        index_dir=serial_dir,
        aggregation_config=AGG_CFG,
    ).build(force=True)
    return _agg_event_count(files, serial_dir)


def _build_distributed(env, pids, num_events=100):
    files = [env.create_dft_trace_file_with_pid(f"trace_p{p}.pfw.gz", p, num_events) for p in pids]
    index_dir = os.path.join(env.temp_dir, "idx")
    os.makedirs(index_dir, exist_ok=True)
    index_path = os.path.join(index_dir, ".dftindex")
    result = distributed_index(
        files=files,
        index_dir=index_path,
        client=None,
        aggregation_config=AGG_CFG,
    )
    return files, index_path, result


def test_batch_without_destination_builds_each_folder(tmp_path, monkeypatch):
    from dftracer.utils.dftracer_utils_ext import build_index_batch

    monkeypatch.chdir(tmp_path)
    with Environment(lines=20) as env:
        files = [env.create_dft_trace_file_with_pid(f"g{p}/a.pfw.gz", p) for p in (1, 2)]
        build_index_batch(files, "", aggregation_config=AGG_CFG)
        assert not (tmp_path / ".dftindex").exists()
        for path in files:
            with Indexer(files=[path], aggregation_config=AGG_CFG) as ix:
                assert len(ix.status().ready) == 1


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedIndexUnified:
    def test_dotted_destination(self):
        with Environment(lines=20) as env:
            files = [env.create_dft_trace_file_with_pid(f"g{p}/a.pfw.gz", p) for p in (1, 2)]
            dest = os.path.join(env.temp_dir, "cache.v1")
            for _ in range(2):
                distributed_index(files=files, index_dir=dest)
                assert os.path.isdir(os.path.join(dest, ".dftindex", "store"))
                assert not os.path.exists(os.path.join(env.temp_dir, ".dftindex"))

    def test_no_manifest_left_behind(self):
        with Environment(lines=50) as env:
            _, index_path, _ = _build_distributed(env, pids=[1, 2])
            manifest_path = os.path.join(index_path, "agg_manifest.json")
            assert not os.path.exists(manifest_path), (
                "distributed_index should produce a unified-shape index"
            )

    @pytest.mark.valgrind
    def test_aggregation_matches_serial(self):
        """Distributed build's aggregation data must equal a serial build."""
        with Environment(lines=200) as env:
            files_dist, dist_index_path, _ = _build_distributed(env, pids=[1, 2])

            uni_index_dir = os.path.join(env.temp_dir, "idx_uni")
            os.makedirs(uni_index_dir, exist_ok=True)
            uni_indexer = Indexer(
                files=files_dist,
                index_dir=uni_index_dir,
                aggregation_config=AGG_CFG,
            )
            uni_indexer.build(force=True)

            uni_count = _agg_event_count(files_dist, uni_index_dir)
            dist_count = _agg_event_count(files_dist, os.path.dirname(dist_index_path))
            assert uni_count == dist_count, (
                f"event count mismatch: unified={uni_count} distributed={dist_count}"
            )
            assert uni_count > 0

    @pytest.mark.serial
    def test_ensure_is_noop_after_distributed_build(self):
        import time as _time

        with Environment(lines=150) as env:
            files, index_path, _ = _build_distributed(env, pids=[1, 2, 3])

            t0 = _time.monotonic()
            indexer = Indexer(
                files=files,
                index_dir=os.path.dirname(index_path),
                require_checkpoint=True,
                require_bloom=True,
                aggregation_config=AGG_CFG,
            )
            status = indexer.ensure()
            elapsed = _time.monotonic() - t0

            assert status.total_files == len(files)
            assert len(status.ready) == len(files), (
                f"post-distributed ensure wants to rebuild "
                f"{len(status.needs_work)} files (markers missing?)"
            )
            assert len(status.needs_work) == 0
            assert elapsed < 5.0, (
                f"ensure took {elapsed:.2f}s on a {len(files)}-file "
                "distributed index; likely re-running the build"
            )


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedWithDask:
    def test_multi_worker_with_local_cluster(self):
        from dask.distributed import Client, LocalCluster

        with (
            LocalCluster(
                n_workers=2, threads_per_worker=1, dashboard_address=None, processes=True
            ) as cluster,
            Client(cluster) as client,
        ):
            with Environment(lines=40) as env:
                pids = [1, 2, 3, 4]
                files = [
                    env.create_dft_trace_file_with_pid(f"trace_p{p}.pfw.gz", p, 40) for p in pids
                ]
                index_dir = os.path.join(env.temp_dir, "idx")
                os.makedirs(index_dir, exist_ok=True)
                index_path = os.path.join(index_dir, ".dftindex")
                result = distributed_index(
                    files=files,
                    index_dir=index_path,
                    client=client,
                    aggregation_config=AGG_CFG,
                )
                assert result["total_files"] == len(files)
                assert not os.path.exists(os.path.join(index_path, "agg_manifest.json"))

                # The coordinator process reads back what the worker processes
                # wrote, and it matches a serial build.
                status = Indexer(
                    files=files,
                    index_dir=index_dir,
                    require_checkpoint=True,
                    require_bloom=True,
                    aggregation_config=AGG_CFG,
                ).ensure()
                assert len(status.ready) == len(files)
                assert len(status.needs_work) == 0

                serial_count = _serial_event_count(env, files)
                assert serial_count > 0
                assert _agg_event_count(files, index_dir) == serial_count


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedWholeFiles:
    def test_a_multi_member_file_keeps_every_event(self):
        """A file larger than its share of the work is built whole by one
        worker, so no member of it is left out of the index."""
        from dask.distributed import Client, LocalCluster

        with (
            LocalCluster(
                n_workers=2, threads_per_worker=1, dashboard_address=None, processes=True
            ) as cluster,
            Client(cluster) as client,
        ):
            with Environment(lines=40) as env:
                parts = [
                    env.create_dft_trace_file_with_pid(f"part{i}.pfw.gz", 1, 400) for i in range(4)
                ]
                big = os.path.join(env.temp_dir, "big.pfw.gz")
                with open(big, "wb") as out:
                    for part in parts:
                        with open(part, "rb") as member:
                            out.write(member.read())
                for part in parts:
                    os.remove(part)
                small = env.create_dft_trace_file_with_pid("small.pfw.gz", 2, 5)
                files = [big, small]

                index_dir = os.path.join(env.temp_dir, "idx")
                os.makedirs(index_dir, exist_ok=True)
                result = distributed_index(
                    files=files,
                    index_dir=os.path.join(index_dir, ".dftindex"),
                    client=client,
                    aggregation_config=AGG_CFG,
                )
                assert sorted(result["per_worker"]) == [1, 1]

                serial_count = _serial_event_count(env, files)
                assert serial_count > 1600
                assert _agg_event_count(files, index_dir) == serial_count


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestDistributedIndexIdempotent:
    """distributed_index skips the parse fan-out for already-indexed files."""

    def _run(self, files, index_path, **kw):
        return distributed_index(
            files=files,
            index_dir=index_path,
            client=None,
            aggregation_config=AGG_CFG,
            **kw,
        )

    def _setup(self, env, pids):
        files = [env.create_dft_trace_file_with_pid(f"t{p}.pfw.gz", p, 100) for p in pids]
        index_path = os.path.join(env.temp_dir, ".dftindex")
        return files, index_path

    def test_warm_call_skips_reparse(self):
        with Environment(lines=50) as env:
            files, index_path = self._setup(env, [1, 2])
            cold = self._run(files, index_path)
            assert sum(cold["per_worker"]) == 2
            warm = self._run(files, index_path)
            assert warm["per_worker"] == []
            assert warm["total_files"] == 2

    def test_partial_builds_only_new_file(self):
        with Environment(lines=50) as env:
            files, index_path = self._setup(env, [1, 2])
            self._run(files, index_path)
            files.append(env.create_dft_trace_file_with_pid("t3.pfw.gz", 3, 100))
            part = self._run(files, index_path)
            assert part["total_files"] == 3
            assert sum(part["per_worker"]) == 1

    def test_force_reparses_all(self):
        with Environment(lines=50) as env:
            files, index_path = self._setup(env, [1, 2])
            self._run(files, index_path)
            forced = self._run(files, index_path, force=True)
            assert sum(forced["per_worker"]) == 2


QUERY_SNIPPET = """
import sys
from dftracer.utils.trace import TraceViewer

TraceViewer([sys.argv[1]], index_dir=sys.argv[2]).unique("cat").collect()
"""


def _totals(files, index_dir):
    table = (
        TraceViewer(files, index_dir=index_dir)
        .group_by("name", "pid")
        .agg("count", "sum:dur")
        .collect()
        .to_dict()
    )
    return sorted(zip(*(table[k] for k in sorted(table))))


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestMergeIntoFilledRoot:
    """A shard is the newer build, so it wins over what its root held."""

    def _files(self, env, pids):
        return [env.create_dft_trace_file_with_pid(f"m{p}.pfw.gz", p, 60) for p in pids]

    def _check(self, env, files, index_path, config=AGG_CFG):
        assert os.path.isdir(os.path.join(index_path, "store"))
        assert not os.path.exists(os.path.join(index_path, "shards"))
        assert not os.path.exists(os.path.join(index_path, "shards.json"))
        status = Indexer(
            files=files,
            index_dir=index_path,
            require_checkpoint=True,
            require_bloom=True,
            aggregation_config=config,
        ).status()
        assert status.needs_work == []
        serial = os.path.join(env.temp_dir, "serial")
        Indexer(files=files, index_dir=serial, aggregation_config=config).build(force=True)
        got = _totals(files, index_path)
        assert len(got) > 0
        assert got == _totals(files, serial)

    @pytest.mark.parametrize("other_process", [False, True])
    def test_a_query_indexed_the_file_first(self, other_process):
        with Environment(lines=60) as env:
            files = self._files(env, [1])
            index_path = os.path.join(env.temp_dir, ".dftindex")
            if other_process:
                subprocess.run(
                    [sys.executable, "-c", QUERY_SNIPPET, files[0], index_path], check=True
                )
            else:
                TraceViewer(files, index_dir=index_path).unique("cat").collect()
            assert os.path.isdir(os.path.join(index_path, "store"))
            distributed_index(files=files, index_dir=index_path, aggregation_config=AGG_CFG)
            self._check(env, files, index_path)

    def test_another_interval_replaces_the_first(self):
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            index_path = os.path.join(env.temp_dir, ".dftindex")
            coarse = AggregationConfig(time_interval_ms=10000)
            for config in (AggregationConfig(time_interval_ms=1000), coarse):
                distributed_index(files=files, index_dir=index_path, aggregation_config=config)
            self._check(env, files, index_path, coarse)

    def test_a_weaker_config_keeps_the_stored_one(self):
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            index_path = os.path.join(env.temp_dir, ".dftindex")
            weaker = AggregationConfig(time_interval_ms=5000, compute_percentiles=False)
            for paths, config in ((files[:1], AGG_CFG), (files, weaker)):
                distributed_index(files=paths, index_dir=index_path, aggregation_config=config)
            self._check(env, files, index_path)

    def test_new_files_join_an_index_that_a_query_built(self):
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2, 3])
            index_path = os.path.join(env.temp_dir, ".dftindex")
            subprocess.run([sys.executable, "-c", QUERY_SNIPPET, files[0], index_path], check=True)
            distributed_index(files=files[:2], index_dir=index_path, aggregation_config=AGG_CFG)
            distributed_index(files=files, index_dir=index_path, aggregation_config=AGG_CFG)
            self._check(env, files, index_path)

    @pytest.mark.parametrize("workers", [1, 2, 4])
    def test_worker_processes_fill_and_refill_a_root(self, workers):
        from dask.distributed import Client, LocalCluster

        with (
            LocalCluster(
                n_workers=workers, threads_per_worker=1, dashboard_address=None, processes=True
            ) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1, 2, 3, 4, 5])
            index_path = os.path.join(env.temp_dir, ".dftindex")
            TraceViewer(files[:1], index_dir=index_path).unique("cat").collect()
            for paths, config in (
                (files[:3], AGG_CFG),
                (files, AGG_CFG),
                (files, AggregationConfig(time_interval_ms=10000)),
            ):
                distributed_index(
                    files=paths, index_dir=index_path, client=client, aggregation_config=config
                )
                self._check(env, paths, index_path, config)


@contextlib.contextmanager
def _merge_after(monkeypatch, change):
    """Calls ``change(shard_dirs)`` between the manifest of a call and its
    merge, and gives the list of the shards of that call."""
    from dftracer.utils.dask import _index

    consolidate = _index.consolidate_shard_set
    shards = []

    def change_and_merge(index_dir, shard_dirs):
        if not shard_dirs:
            return consolidate(index_dir, shard_dirs)
        write_shard_set(index_dir, shard_dirs)
        shards.extend(shard_dirs)
        change(shard_dirs)
        return consolidate(index_dir)

    with monkeypatch.context() as patch:
        patch.setattr(_index, "consolidate_shard_set", change_and_merge)
        yield shards


@contextlib.contextmanager
def _broken_shard(monkeypatch, n):
    """Puts a plain file in the place of the store of shard ``n`` once the
    shards are written, so the merge fails there. Undone at the end."""
    hidden = []

    def break_store(shard_dirs):
        store = os.path.join(shard_dirs[n], "store")
        os.rename(store, store + ".held")
        with open(store, "w") as f:
            f.write("not a store")
        hidden.append(store)

    with _merge_after(monkeypatch, break_store) as shards:
        yield shards
    assert len(hidden) == 1
    os.remove(hidden[0])
    os.rename(hidden[0] + ".held", hidden[0])


def _shards_left(root):
    return os.path.exists(os.path.join(root, "shards.json")), os.path.exists(
        os.path.join(root, "shards")
    )


def _missing(files, index_dir):
    return Indexer(
        files=files,
        index_dir=index_dir,
        require_checkpoint=True,
        require_bloom=True,
        aggregation_config=AGG_CFG,
    ).status()


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestFailedMerge:
    """The next call after a failed merge finishes it, or drops it by force."""

    def _files(self, env, pids):
        return [env.create_dft_trace_file_with_pid(f"f{p}.pfw.gz", p, 60) for p in pids]

    @pytest.mark.parametrize("nested", [False, True])
    def test_the_next_call_finishes_the_merge(self, monkeypatch, nested):
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            index_dir = os.path.join(env.temp_dir, "idx")
            root = os.path.join(index_dir, ".dftindex")
            if nested:
                index_dir = root
            with _broken_shard(monkeypatch, 0), pytest.raises(Exception):
                distributed_index(files=files, index_dir=index_dir, aggregation_config=AGG_CFG)
            assert _shards_left(root) == (True, True)
            again = distributed_index(files=files, index_dir=index_dir, aggregation_config=AGG_CFG)
            assert again["per_worker"] == []
            assert _shards_left(root) == (False, False)
            assert _missing(files, index_dir).needs_work == []
            assert _agg_event_count(files, index_dir) == _serial_event_count(env, files)

    def test_a_half_merged_set_is_finished(self, monkeypatch):
        from dask.distributed import Client, LocalCluster

        with (
            LocalCluster(
                n_workers=2, threads_per_worker=1, dashboard_address=None, processes=True
            ) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            TraceViewer(files, index_dir=root).unique("cat").collect()

            def build():
                return distributed_index(
                    files=files, index_dir=root, client=client, aggregation_config=AGG_CFG
                )

            with _broken_shard(monkeypatch, 1) as shards, pytest.raises(Exception):
                build()
            assert len(shards) == 2
            assert not os.path.exists(os.path.join(shards[0], "store"))
            assert _shards_left(root) == (True, True)
            assert build()["per_worker"] == []
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == []
            assert _agg_event_count(files, root) == _serial_event_count(env, files)

    @pytest.mark.skipif(
        hasattr(os, "geteuid") and os.geteuid() == 0, reason="root ignores folder permissions"
    )
    def test_a_copied_set_that_did_not_move_is_finished(self, monkeypatch):
        """The root shows the files of the shard after the copy, so the files
        alone do not tell that the merge is open."""
        with Environment(lines=60) as env:
            files = self._files(env, [1])
            root = os.path.join(env.temp_dir, ".dftindex")
            TraceViewer(files, index_dir=root).unique("cat").collect()

            def lock_store(shard_dirs):
                os.chmod(os.path.join(shard_dirs[0], "store"), 0o555)

            with _merge_after(monkeypatch, lock_store) as shards, pytest.raises(Exception):
                distributed_index(files=files, index_dir=root, aggregation_config=AGG_CFG)
            os.chmod(os.path.join(shards[0], "store"), 0o755)
            assert _shards_left(root) == (True, True)
            distributed_index(files=files, index_dir=root, aggregation_config=AGG_CFG)
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == []
            assert _agg_event_count(files, root) == _serial_event_count(env, files)

    def test_force_leaves_out_the_old_shards(self, monkeypatch):
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            with _broken_shard(monkeypatch, 0), pytest.raises(Exception):
                distributed_index(files=files, index_dir=root, aggregation_config=AGG_CFG)
            forced = distributed_index(
                files=files[:1], index_dir=root, force=True, aggregation_config=AGG_CFG
            )
            assert sum(forced["per_worker"]) == 1
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == [files[1]]


@contextlib.contextmanager
def _time_limit(seconds):
    """Fail the test when its body runs longer, such as in a wait with no end."""

    def stop(signum, frame):
        pytest.fail(f"still running after {seconds} s")

    before = signal.signal(signal.SIGALRM, stop)
    signal.alarm(seconds)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, before)


def _files_of(files, *names):
    """Whether a build of ``files`` holds one of ``names``."""
    return any(os.path.basename(f) in names for f in files)


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
class TestOneCallOwnsItsShards:
    def _files(self, env, pids):
        return [env.create_dft_trace_file_with_pid(f"o{p}.pfw.gz", p, 60) for p in pids]

    def _leave_pending(self, monkeypatch, files, root):
        """The manifest and the shards of a call whose merge failed."""
        with _broken_shard(monkeypatch, 0), pytest.raises(Exception):
            distributed_index(files=files, index_dir=root, aggregation_config=AGG_CFG)
        assert _shards_left(root) == (True, True)

    def test_a_failed_build_waits_for_its_siblings_and_leaves_nothing(self, monkeypatch):
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import _index

        build = _index.build_index_batch
        failed, ended = threading.Event(), threading.Event()

        def build_or_fail(files, *args, **kwargs):
            if _files_of(files, "o1.pfw.gz"):
                failed.set()
                raise RuntimeError("boom")
            assert failed.wait(30)
            time.sleep(0.5)
            build(files, *args, **kwargs)
            ended.set()

        with (
            LocalCluster(
                n_workers=2, threads_per_worker=1, dashboard_address=None, processes=False
            ) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1, 2, 3])
            root = os.path.join(env.temp_dir, ".dftindex")
            with monkeypatch.context() as patch:
                patch.setattr(_index, "build_index_batch", build_or_fail)
                with pytest.raises(RuntimeError, match="boom"):
                    distributed_index(
                        files=files[:2], index_dir=root, client=client, aggregation_config=AGG_CFG
                    )
                assert ended.is_set()
            assert _shards_left(root) == (False, False)
            again = distributed_index(
                files=files[2:], index_dir=root, client=client, aggregation_config=AGG_CFG
            )
            assert sum(again["per_worker"]) == 1
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == files[:2]

    def test_a_worker_that_is_killed_does_not_stop_the_call(self):
        """The first worker dies with its store open. Another one builds its
        shard again, in a folder of its own."""
        from dask.distributed import Client, LocalCluster

        with (
            LocalCluster(
                n_workers=2, threads_per_worker=1, dashboard_address=None, processes=True
            ) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            killed = os.path.join(env.temp_dir, "killed")

            def kill_the_first():
                from dftracer.utils.dask import _index

                build = _index.build_index_batch

                def build_and_die(*args, **kwargs):
                    build(*args, **kwargs)
                    try:
                        os.close(os.open(killed, os.O_CREAT | os.O_EXCL))
                    except FileExistsError:
                        return
                    os.kill(os.getpid(), signal.SIGKILL)

                _index.build_index_batch = build_and_die

            client.run(kill_the_first)
            with _time_limit(60):
                distributed_index(
                    files=files, index_dir=root, client=client, aggregation_config=AGG_CFG
                )
            assert os.path.exists(killed)
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == []
            assert _agg_event_count(files, root) == _serial_event_count(env, files)

    def test_a_client_with_no_worker_left_raises(self, monkeypatch):
        from dask.distributed import Client, LocalCluster

        monkeypatch.setenv("DFTRACER_UTILS_DASK_WORKER_TIMEOUT", "2")
        with (
            LocalCluster(
                n_workers=1, threads_per_worker=1, dashboard_address=None, processes=True
            ) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1])
            root = os.path.join(env.temp_dir, ".dftindex")
            started = os.path.join(env.temp_dir, "started")

            def never_end():
                from dftracer.utils.dask import _index

                def build(*args, **kwargs):
                    open(started, "w").close()
                    time.sleep(600)

                _index.build_index_batch = build

            def stop_the_worker():
                while not os.path.exists(started):
                    time.sleep(0.05)
                cluster.sync(cluster.workers[0].close, timeout=1)

            client.run(never_end)
            stopper = threading.Thread(target=stop_the_worker)
            stopper.start()
            with _time_limit(60), pytest.raises(TimeoutError, match="no Dask worker"):
                distributed_index(
                    files=files, index_dir=root, client=client, aggregation_config=AGG_CFG
                )
            stopper.join()
            # A lost worker may still write there, so the next call removes it.
            assert len(os.listdir(os.path.join(root, "shards"))) == 1
            assert consolidate_shard_set(root, []) == 0
            assert _shards_left(root) == (False, False)

    def test_a_worker_that_is_lost_after_its_task_ended_raises(self, monkeypatch):
        """The result goes with the worker, and no other worker can make it again."""
        from dask.distributed import Client, Future, LocalCluster, wait

        monkeypatch.setenv("DFTRACER_UTILS_DASK_WORKER_TIMEOUT", "2")
        with (
            LocalCluster(
                n_workers=1, threads_per_worker=1, dashboard_address=None, processes=True
            ) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            lost = []

            def lose_the_worker(futures):
                if not lost:
                    wait(futures)
                    lost.append(cluster.sync(cluster.workers[0].close, timeout=1))

            result, gather = Future.result, Client.gather

            def lose_and_result(future, *args, **kwargs):
                lose_the_worker([future])
                return result(future, *args, **kwargs)

            def lose_and_gather(owner, futures, *args, **kwargs):
                lose_the_worker(futures)
                return gather(owner, futures, *args, **kwargs)

            root = os.path.join(env.temp_dir, ".dftindex")
            with monkeypatch.context() as patch:
                patch.setattr(Future, "result", lose_and_result)
                patch.setattr(Client, "gather", lose_and_gather)
                with _time_limit(40), pytest.raises(TimeoutError, match="no Dask worker"):
                    distributed_index(files=self._files(env, [1]), index_dir=root, client=client)
            assert lost
            assert consolidate_shard_set(root, []) == 0
            assert _shards_left(root) == (False, False)

    def test_only_the_caller_of_an_inline_build_knows_that_no_task_writes(self, monkeypatch):
        """A task that raises a TimeoutError of its own ended as any other one."""
        from dask.distributed import Client, LocalCluster

        from dftracer.utils.dask import _index

        discard = _index.discard_shard_run
        ended = []

        def discard_run(root, run_dir, writers_ended):
            ended.append(writers_ended)
            discard(root, run_dir, writers_ended)

        def fail(*args, **kwargs):
            raise TimeoutError("mine")

        monkeypatch.setattr(_index, "discard_shard_run", discard_run)
        monkeypatch.setattr(_index, "build_index_batch", fail)
        with (
            LocalCluster(
                n_workers=1, threads_per_worker=1, dashboard_address=None, processes=False
            ) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1])
            root = os.path.join(env.temp_dir, ".dftindex")
            for given in (None, client):
                with _time_limit(40), pytest.raises(TimeoutError, match="mine"):
                    distributed_index(files=files, index_dir=root, client=given)
                assert _shards_left(root) == (False, False)
            assert ended == [True, False]

    def test_the_lock_of_the_call_is_closed_before_its_folder_goes(self, monkeypatch):
        """NFS keeps the name of an open file, so the folder would stay."""
        from dftracer.utils.dask import _index

        held = []
        start, discard = _index._start_shard_run, _index._discard_run

        def start_run(root):
            run_dir, lock = start(root)
            held.append((lock, os.fstat(lock).st_ino))
            return run_dir, lock

        def discard_run(root, run_dir):
            lock, inode = held.pop()
            with contextlib.suppress(OSError):
                assert os.fstat(lock).st_ino != inode
            discard(root, run_dir)

        monkeypatch.setattr(_index, "_start_shard_run", start_run)
        monkeypatch.setattr(_index, "_discard_run", discard_run)
        with Environment(lines=60) as env:
            root = os.path.join(env.temp_dir, ".dftindex")
            distributed_index(files=self._files(env, [1]), index_dir=root)
            assert held == []
            assert _shards_left(root) == (False, False)

    def test_a_client_that_is_not_the_default_one(self):
        from dask.distributed import Client, LocalCluster

        with (
            LocalCluster(
                n_workers=2, threads_per_worker=1, dashboard_address=None, processes=False
            ) as cluster,
            Client(cluster, set_as_default=False) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            distributed_index(
                files=files, index_dir=root, client=client, aggregation_config=AGG_CFG
            )
            assert _missing(files, root).needs_work == []

    def test_a_merge_that_never_starts_leaves_nothing(self, monkeypatch):
        """The pending merge of another call fails, so no manifest names the
        shards of this call."""
        from dftracer.utils.dask import _index

        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            build = _index.build_index_batch
            pending = os.path.join(root, "shards", "run-other", "0")

            def build_and_leave_pending(*args, **kwargs):
                build(*args, **kwargs)
                build([files[1]], pending, aggregation_config=AGG_CFG)
                close_index_root(pending)
                write_shard_set(root, [pending])
                store = os.path.join(pending, "store")
                os.rename(store, store + ".held")
                with open(store, "w") as f:
                    f.write("not a store")

            with monkeypatch.context() as patch:
                patch.setattr(_index, "build_index_batch", build_and_leave_pending)
                with pytest.raises(Exception):
                    distributed_index(files=files[:1], index_dir=root, aggregation_config=AGG_CFG)
            assert os.listdir(os.path.join(root, "shards")) == ["run-other"]
            os.remove(os.path.join(pending, "store"))
            os.rename(os.path.join(pending, "store.held"), os.path.join(pending, "store"))
            assert consolidate_shard_set(root, []) == 1
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == files[:1]

    def test_two_calls_at_once_index_every_file(self, monkeypatch):
        from dftracer.utils.dask import _index

        build = _index.build_index_batch
        both = threading.Barrier(2, timeout=60)

        def build_together(*args, **kwargs):
            both.wait()
            build(*args, **kwargs)
            both.wait()

        monkeypatch.setattr(_index, "build_index_batch", build_together)
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2, 3, 4])
            root = os.path.join(env.temp_dir, ".dftindex")
            errors = []

            def call(paths):
                try:
                    distributed_index(files=paths, index_dir=root, aggregation_config=AGG_CFG)
                except Exception as error:
                    errors.append(error)

            calls = [threading.Thread(target=call, args=(p,)) for p in (files[:2], files[2:])]
            for one in calls:
                one.start()
            for one in calls:
                one.join()
            assert errors == []
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == []
            assert _agg_event_count(files, root) == _serial_event_count(env, files)

    def test_a_call_ends_while_another_process_still_builds(self):
        other = """
import sys
from dftracer.utils.dask import _index, distributed_index
from dftracer.utils.index import AggregationConfig

build = _index.build_index_batch

def build_and_hold(*args, **kwargs):
    build(*args, **kwargs)
    print("built", flush=True)
    sys.stdin.readline()

_index.build_index_batch = build_and_hold
config = AggregationConfig(time_interval_ms=5000)
distributed_index(files=sys.argv[2:], index_dir=sys.argv[1], aggregation_config=config)
"""
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2, 3])
            root = os.path.join(env.temp_dir, ".dftindex")
            with subprocess.Popen(
                [sys.executable, "-c", other, root, *files[:2]],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            ) as child:
                assert child.stdin is not None and child.stdout is not None
                assert child.stdout.readline() == "built\n"
                distributed_index(files=files[2:], index_dir=root, aggregation_config=AGG_CFG)
                assert _missing(files, root).needs_work == files[:2]
                child.stdin.write("\n")
            assert child.returncode == 0
            assert _shards_left(root) == (False, False)
            # The held index looks for the files of another process once a second.
            time.sleep(1.2)
            assert _missing(files, root).needs_work == []
            assert _agg_event_count(files, root) == _serial_event_count(env, files)

    def test_the_next_call_removes_the_run_of_a_killed_call(self):
        other = """
import sys
from dftracer.utils.dask import _index, distributed_index

build = _index.build_index_batch

def build_and_hold(*args, **kwargs):
    build(*args, **kwargs)
    print("built", flush=True)
    sys.stdin.readline()

_index.build_index_batch = build_and_hold
distributed_index(files=sys.argv[2:], index_dir=sys.argv[1])
"""
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2, 3])
            root = os.path.join(env.temp_dir, ".dftindex")
            shards = os.path.join(root, "shards")

            def build(paths):
                distributed_index(files=paths, index_dir=root, aggregation_config=AGG_CFG)

            with subprocess.Popen(
                [sys.executable, "-c", other, root, files[0]],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            ) as child:
                assert child.stdout is not None
                assert child.stdout.readline() == "built\n"
                left = os.listdir(shards)
                assert len(left) == 1
                build(files[1:2])
                assert os.listdir(shards) == left
                child.kill()
            build(files[1:])
            assert _shards_left(root) == (False, False)
            build(files)
            assert _missing(files, root).needs_work == []

    def test_a_task_that_starts_after_its_run_is_gone_fails(self):
        from dftracer.utils.dask import _index

        with Environment(lines=60) as env:
            files = self._files(env, [1])
            run = os.path.join(env.temp_dir, ".dftindex", "shards", "run-gone")
            with pytest.raises(Exception, match="run-gone"):
                _index._build_index_task(
                    files, "worker_0", os.path.join(run, "0"), 1 << 20, None, False, 1, run_dir=run
                )
            assert not os.path.exists(run)

    def test_a_task_does_not_make_the_folder_of_its_run_again(self, monkeypatch):
        from dftracer.utils.dask import _index

        hold = _index._hold_shard_run

        def hold_and_lose(run_dir):
            lock = hold(run_dir)
            shutil.rmtree(run_dir)
            return lock

        monkeypatch.setattr(_index, "_hold_shard_run", hold_and_lose)
        with Environment(lines=60) as env:
            root = os.path.join(env.temp_dir, ".dftindex")
            run, lock = _index._start_shard_run(root)
            os.close(lock)
            with pytest.raises(FileNotFoundError):
                _index._build_index_task(
                    self._files(env, [1]),
                    "worker_0",
                    os.path.join(run, "0"),
                    1 << 20,
                    None,
                    False,
                    1,
                    run_dir=run,
                )
            assert not os.path.exists(run)

    def test_a_pending_merge_needs_no_input_file(self, monkeypatch):
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            self._leave_pending(monkeypatch, files, root)
            missing = os.path.join(env.temp_dir, "missing.pfw.gz")
            with pytest.raises(FileNotFoundError):
                distributed_index(files=[missing], index_dir=root, aggregation_config=AGG_CFG)
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == []

    def test_a_pending_merge_needs_no_worker(self, monkeypatch):
        from dask.distributed import Client, LocalCluster

        monkeypatch.setenv("DFTRACER_UTILS_DASK_WORKER_TIMEOUT", "0")
        with (
            LocalCluster(n_workers=0, dashboard_address=None, processes=False) as cluster,
            Client(cluster) as client,
            Environment(lines=60) as env,
        ):
            files = self._files(env, [1, 2, 3])
            root = os.path.join(env.temp_dir, ".dftindex")
            self._leave_pending(monkeypatch, files[:2], root)

            def build(paths):
                return distributed_index(
                    files=paths, index_dir=root, client=client, aggregation_config=AGG_CFG
                )

            assert build(files[:2])["per_worker"] == []
            assert _shards_left(root) == (False, False)
            with pytest.raises(TimeoutError):
                build(files)
            assert _shards_left(root) == (False, False)

    def test_a_pending_merge_keeps_its_own_config(self, monkeypatch):
        """The call that finishes a merge fails in its own build, so only the
        config of the shards may stay in the index."""
        from dftracer.utils.dask import _index

        def fail(*args, **kwargs):
            raise RuntimeError("boom")

        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            self._leave_pending(monkeypatch, files, root)
            other = AggregationConfig(time_interval_ms=10000)
            with monkeypatch.context() as patch:
                patch.setattr(_index, "build_index_batch", fail)
                with pytest.raises(RuntimeError, match="boom"):
                    distributed_index(files=files, index_dir=root, aggregation_config=other)
            assert _shards_left(root) == (False, False)
            assert _missing(files, root).needs_work == []
            again = distributed_index(files=files, index_dir=root, aggregation_config=AGG_CFG)
            assert again["per_worker"] == []
            rebuilt = distributed_index(files=files, index_dir=root, aggregation_config=other)
            assert sum(rebuilt["per_worker"]) == 2
            assert _agg_event_count(files, root) == _serial_event_count(env, files)

    def test_force_leaves_the_shards_of_a_running_call(self, monkeypatch):
        with Environment(lines=60) as env:
            files = self._files(env, [1, 2])
            root = os.path.join(env.temp_dir, ".dftindex")
            self._leave_pending(monkeypatch, files, root)
            running = os.path.join(root, "shards", "run-other", "0")
            os.makedirs(running)
            distributed_index(
                files=files[:1], index_dir=root, force=True, aggregation_config=AGG_CFG
            )
            assert _shards_left(root) == (False, True)
            assert os.listdir(os.path.join(root, "shards")) == ["run-other"]
            assert os.path.isdir(running)


def test_a_task_whose_build_failed_closes_its_shard():
    builder = """
import sys
from dftracer.utils.dask._index import _build_index_task

good, missing, shard = sys.argv[1:]
try:
    _build_index_task([good, missing], "worker_0", shard, 1 << 20, None, False, 1)
except Exception as error:
    print("failed", "missing.pfw.gz" in str(error), flush=True)
sys.stdin.readline()
"""
    with Environment(lines=60) as env:
        trace = env.create_dft_trace_file_with_pid("s.pfw.gz", 1, 60)
        root = os.path.join(env.temp_dir, ".dftindex")
        shard = os.path.join(root, "shards", "0")
        missing = os.path.join(env.temp_dir, "missing.pfw.gz")
        with subprocess.Popen(
            [sys.executable, "-c", builder, trace, missing, shard],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as child:
            assert child.stdin is not None and child.stdout is not None
            assert child.stdout.readline() == "failed True\n"
            # The builder still runs, as a Dask worker does.
            write_shard_set(root, [shard])
            assert consolidate_shard_set(root) == 1
            child.stdin.write("\n")
        assert child.returncode == 0
        assert _agg_event_count([trace], root) == 60


def test_discard_shard_set_without_a_set_is_no_error(tmp_path):
    discard_shard_set(str(tmp_path / ".dftindex"))
    assert not (tmp_path / ".dftindex").exists()


def test_a_shard_open_in_another_process_is_refused_until_it_closes():
    builder = """
import sys
from dftracer.utils.dftracer_utils_ext import build_index_batch
from dftracer.utils.index import close_index_root

build_index_batch([sys.argv[1]], sys.argv[2])
print("built", flush=True)
sys.stdin.readline()
close_index_root(sys.argv[2])
print("closed", flush=True)
sys.stdin.readline()
"""
    with Environment(lines=60) as env:
        trace = env.create_dft_trace_file_with_pid("s.pfw.gz", 1, 60)
        root = os.path.join(env.temp_dir, ".dftindex")
        shard = os.path.join(root, "shards", "0")
        with subprocess.Popen(
            [sys.executable, "-c", builder, trace, shard],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as child:
            assert child.stdin is not None and child.stdout is not None
            assert child.stdout.readline() == "built\n"
            write_shard_set(root, [shard])
            with pytest.raises(Exception, match="is not closed"):
                consolidate_shard_set(root)
            assert os.path.isdir(shard)
            child.stdin.write("\n")
            child.stdin.flush()
            assert child.stdout.readline() == "closed\n"
            assert consolidate_shard_set(root) == 1
            child.stdin.write("\n")
        assert child.returncode == 0
        assert not os.path.exists(shard)
        assert _agg_event_count([trace], root) == 60


def test_close_index_root_without_a_store_is_no_error(tmp_path):
    close_index_root(str(tmp_path / ".dftindex"))
    assert not (tmp_path / ".dftindex" / "store").exists()


class TestStoreSeesOtherProcesses:
    def test_long_lived_process_sees_another_process_write(self):
        import subprocess
        import sys
        import textwrap
        import time

        with Environment(lines=50) as env:
            first = env.create_dft_trace_file_with_pid("a.pfw.gz", 1, 100)
            second = env.create_dft_trace_file_with_pid("b.pfw.gz", 2, 100)
            index_dir = os.path.join(env.temp_dir, "idx")
            os.makedirs(index_dir, exist_ok=True)

            def status(files):
                return Indexer(
                    files=files,
                    index_dir=index_dir,
                    require_checkpoint=True,
                    require_bloom=True,
                ).status()

            Indexer(
                files=[first], index_dir=index_dir, require_checkpoint=True, require_bloom=True
            ).ensure()
            # This process now holds the index, and sees the second file as new.
            assert second in status([first, second]).needs_work

            child = textwrap.dedent(
                f"""
                from dftracer.utils.index import Indexer
                Indexer(files=[{second!r}], index_dir={index_dir!r},
                        require_checkpoint=True, require_bloom=True).ensure()
                """
            )
            subprocess.run([sys.executable, "-c", child], check=True)

            # Past the check interval the held index sees the other process's
            # file without a refresh() call.
            time.sleep(1.2)
            assert status([first, second]).needs_work == []
