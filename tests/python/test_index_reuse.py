# SPDX-License-Identifier: MIT
"""An index path reused in one process: delete and rebuild, new aggregation
config, two trace dirs on one index dir, and the dask build."""

import gzip
import os
import shutil
import subprocess
import sys
import time

import pyarrow as pa
import pytest

try:
    import dask  # noqa: F401

    DASK_AVAILABLE = True
except ImportError:
    DASK_AVAILABLE = False

import dftracer.utils.dftracer_utils_ext as ext
from dftracer.utils.index import AggregationConfig, Indexer
from dftracer.utils.trace import TraceViewer

from .common import Environment

NAMES = {
    "A": (["read", "write", "open"], 1),
    "B": (["zeta", "alpha", "beta", "gamma"], 2),
}


def _write_trace(path, names, pid, count=40):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt") as out:
        out.write(
            f'{{"name":"HH","ph":4,"pid":{pid},"tid":1,"args":{{"name":"host","value":"hh"}}}}\n'
        )
        out.write(
            f'{{"name":"FH","ph":4,"pid":{pid},"tid":1,"args":{{"name":"/d/f","value":"ff"}}}}\n'
        )
        for i in range(count):
            out.write(
                f'{{"name":"{names[i % len(names)]}","cat":"POSIX","pid":{pid},"tid":1,'
                f'"ts":{1000000 + i * 1000},"dur":{100 + i},"ph":1,'
                f'"args":{{"ret":{i},"hhash":"hh","fhash":"ff"}}}}\n'
            )


def _typed(files, index_dir):
    table = pa.table(
        TraceViewer(files, index_dir=index_dir)
        .group_by("name", "pid")
        .agg("count")
        .collect_index_records()
        .regular
    )
    return sorted((row["name"], row["pid"], row["count"]) for row in table.to_pylist())


def _expected(kind, count=40):
    names, pid = NAMES[kind]
    seen = {}
    for i in range(count):
        seen[names[i % len(names)]] = seen.get(names[i % len(names)], 0) + 1
    return sorted((name, str(pid), n) for name, n in seen.items())


def _build(files, index_dir, interval_ms=None, **config):
    kwargs = {}
    if interval_ms is not None or config:
        kwargs["aggregation_config"] = AggregationConfig(
            **({"time_interval_ms": interval_ms} if interval_ms is not None else {}), **config
        )
    with Indexer(files=files, index_dir=index_dir, **kwargs) as indexer:
        indexer.ensure()
        return indexer.status(), indexer.rowset("files").to_dict()["path"]


@pytest.mark.parametrize("how", ["idx", "all"])
def test_delete_and_rebuild_at_one_path(how):
    with Environment(lines=10) as env:
        root = os.path.join(env.temp_dir, "t")
        os.makedirs(root)
        trace = os.path.join(root, "a.pfw.gz")
        for kind, interval_ms in zip("ABAABBA", (None, None, None, 5, None, None, None)):
            if how == "all":
                shutil.rmtree(root)
                os.makedirs(root)
            else:
                shutil.rmtree(os.path.join(root, ".dftindex"), ignore_errors=True)
            _write_trace(trace, *NAMES[kind])
            _, paths = _build([trace], root, interval_ms)
            assert paths == ["/d/f"]
            assert [tuple(r) for r in _typed([trace], root)] == [tuple(r) for r in _expected(kind)]


def test_new_aggregation_config_at_the_same_path_is_seen():
    with Environment(lines=10) as env:
        root = os.path.join(env.temp_dir, "t")
        trace = os.path.join(root, "a.pfw.gz")
        _write_trace(trace, *NAMES["A"], count=200)
        for interval_ms in (5, 50, 5, 50):
            status, _ = _build([trace], root, interval_ms)
            assert status.aggregation_interval_us == interval_ms * 1000
            with Indexer(
                files=[trace],
                index_dir=root,
                aggregation_config=AggregationConfig(time_interval_ms=interval_ms),
            ) as indexer:
                assert indexer.status().aggregation_interval_us == interval_ms * 1000
            counts = {name: n for name, _, n in _typed([trace], root)}
            assert sum(counts.values()) == 200


def _private_expected(files, env, name):
    """The answer of an index of its own, which no other dir shares."""
    return _typed(files, os.path.join(env.temp_dir, name))


def test_two_trace_dirs_share_one_index_dir():
    with Environment(lines=10) as env:
        index_dir = os.path.join(env.temp_dir, "shared")
        left = os.path.join(env.temp_dir, "left", "a.pfw.gz")
        right = os.path.join(env.temp_dir, "right", "b.pfw.gz")
        _write_trace(left, *NAMES["A"])
        _write_trace(right, *NAMES["B"])
        _build([left], os.path.join(env.temp_dir, "own_left"))
        _build([right], os.path.join(env.temp_dir, "own_right"))
        alone = {
            "left": _private_expected([left], env, "own_left"),
            "right": _private_expected([right], env, "own_right"),
        }
        assert alone["left"] == _expected("A")
        assert alone["right"] == _expected("B")
        for order in ([left, right], [right, left], [left, right]):
            for how in ("one call per dir", "one call for both"):
                shutil.rmtree(index_dir, ignore_errors=True)
                if how == "one call per dir":
                    for trace in order:
                        _build([trace], index_dir)
                else:
                    _build(order, index_dir)
                assert _typed([left], index_dir) == alone["left"], how
                assert _typed([right], index_dir) == alone["right"], how
                assert _typed(order, index_dir) == sorted(_expected("A") + _expected("B")), how


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
def test_dask_build_delete_and_rebuild():
    from dask.distributed import Client, LocalCluster

    from dftracer.utils.dask import DaskTraceViewer, distributed_index

    with Environment(lines=10) as env:
        index_dir = os.path.join(env.temp_dir, "idx")
        index_path = os.path.join(index_dir, ".dftindex")
        traces = [os.path.join(env.temp_dir, f"t{k}", "a.pfw.gz") for k in range(2)]
        cluster = LocalCluster(processes=False, n_workers=2, threads_per_worker=2)
        client = Client(cluster)
        try:
            for kind in "ABA":
                shutil.rmtree(index_dir, ignore_errors=True)
                os.makedirs(index_dir)
                for trace in traces:
                    _write_trace(trace, *NAMES[kind])
                distributed_index(traces, index_dir=index_path, client=client)
                table = pa.table(
                    DaskTraceViewer(traces, index_dir, client=client)
                    .group_by("name", "pid")
                    .agg("count")
                    .collect_index_records()
                    .regular
                )
                got = sorted((r["name"], r["pid"], r["count"]) for r in table.to_pylist())
                assert got == sorted((n, p, 2 * c) for n, p, c in _expected(kind))
        finally:
            client.close()
            cluster.close()


# Closing a store waits for the pool. The one worker here waits for the GIL to
# return from a progress callback, so a call that keeps the GIL never ends.
_CLOSE_DURING_PROGRESS = """
import faulthandler, os, shutil, sys, threading, time
faulthandler.dump_traceback_later(60, exit=True)
import dftracer.utils.dftracer_utils_ext as ext
from dftracer.utils.store import Store

how, base, old, other = sys.argv[1:]
root = os.path.join(base, "root")
index = os.path.join(root, ".dftindex")
ext.build_index_batch([old], root)
stores = []
if how == "store":
    stores.append(Store.open(os.path.join(base, "kv")))
    with stores[0].batch(stores[0].namespace("n"), None) as batch:
        batch.put(b"k", b"v")
    del batch
elif how == "shards":
    ext.write_shard_set(root + "2", [index])
elif how in ("discard", "discard_run"):
    run = os.path.join(index, "shards", "run-1")
    ext.build_index_batch([old], os.path.join(run, "0"))
    if how == "discard":
        ext.write_shard_set(root, [os.path.join(run, "0")])
elif how in ("duql", "explain"):
    view = ext.TraceViewer([old], root)
    analyze = f'explain analyze from "{old}" | where dur > 100 | select name'
else:
    shutil.rmtree(root)
calls = {
    "build": lambda: ext.build_index_batch([old], root),
    "index": lambda: ext.Index(index),
    "lines": lambda: ext.CheckpointIndexer(old, index).get_num_lines(),
    "bloom": lambda: ext.CheckpointIndexer(old, index).has_bloom,
    "shards": lambda: ext.consolidate_shard_set(root + "2"),
    "discard": lambda: ext.discard_shard_set(root),
    "discard_run": lambda: ext.discard_shard_run(root, run),
    "store": stores.clear,
    "duql": lambda: view.duql(analyze, {}),
    "explain": lambda: view.explain_duql(analyze, {}),
}
inside, calling = threading.Event(), threading.Event()


def progress(done, total):
    inside.set()
    calling.wait(30)
    time.sleep(0.3)


builder = threading.Thread(
    target=ext.build_index_batch,
    args=([other], os.path.join(base, "other")),
    kwargs={"progress": progress},
)
builder.start()
assert inside.wait(30)
calling.set()
try:
    calls[how]()
except RuntimeError as error:
    assert how == "lines", error
builder.join()
"""


@pytest.mark.parametrize(
    "how",
    [
        "build",
        "index",
        "lines",
        "bloom",
        "shards",
        "discard",
        "discard_run",
        "store",
        "duql",
        "explain",
    ],
)
def test_closing_a_store_lets_a_progress_callback_run(how, tmp_path):
    traces = [str(tmp_path / name / "a.pfw.gz") for name in ("old", "new")]
    for trace in traces:
        _write_trace(trace, *NAMES["A"])
    run = subprocess.run(
        [sys.executable, "-c", _CLOSE_DURING_PROGRESS, how, str(tmp_path), *traces],
        env={**os.environ, "DFTRACER_UTILS_THREADS": "1"},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert run.returncode == 0, run.stderr


def test_an_index_or_a_store_is_initialized_once(tmp_path):
    for native in (ext.Index, ext.Store):
        made = native(str(tmp_path / native.__name__))
        with pytest.raises(TypeError, match="already initialized"):
            made.__init__(str(tmp_path / "again"))
        assert not (tmp_path / "again").exists()
        made.find_stale_files([]) if native is ext.Index else made.namespace("n")


def test_changed_trace_is_read_as_it_is_now_and_a_fresh_index_answers_typed():
    with Environment(lines=10) as env:
        index_dir = os.path.join(env.temp_dir, "idx")
        trace = os.path.join(env.temp_dir, "t", "a.pfw.gz")
        _write_trace(trace, *NAMES["A"])
        _build([trace], index_dir)
        # What a DFAnalyzer-style call reads on a fresh index.
        viewer = (
            TraceViewer([trace], index_dir=index_dir)
            .group_by("name", "pid")
            .time_bucket(1000)
            .agg("count")
        )
        records = viewer.collect_index_records(0, 0)
        assert sum(pa.table(records.regular)["count"].to_pylist()) == 40
        assert viewer.collect_index_records(0, 8) is not None

        # The trace changes: the next view reads the new content.
        time.sleep(1.1)
        _write_trace(trace, *NAMES["B"], count=60)
        assert _typed([trace], index_dir) == _expected("B", 60)


@pytest.mark.parametrize(
    "config",
    [{"interval_ms": 5}, {"compute_percentiles": False}, {"group_by_file": False}],
    ids=["interval", "no_percentiles", "no_file_key"],
)
def test_rewritten_trace_keeps_the_custom_config_and_the_other_dirs_tier(config):
    interval_ms = config.get("interval_ms")
    config = {k: v for k, v in config.items() if k != "interval_ms"}
    with Environment(lines=10) as env:
        index_dir = os.path.join(env.temp_dir, "idx")
        left = os.path.join(env.temp_dir, "left", "a.pfw.gz")
        right = os.path.join(env.temp_dir, "right", "b.pfw.gz")
        _write_trace(left, *NAMES["A"], count=200)
        _write_trace(right, *NAMES["B"], count=200)
        _build([left, right], index_dir, interval_ms=interval_ms, **config)

        time.sleep(1.1)
        _write_trace(left, *NAMES["B"], count=60)
        # The freshness rebuild of the left trace runs through a view.
        assert _typed([left], index_dir) == _expected("B", 60)
        assert _typed([right], index_dir) == _expected("B", 200)
        assert _typed([left, right], index_dir) == sorted(
            (n, p, c + d) for (n, p, c), (_, _, d) in zip(_expected("B", 60), _expected("B", 200))
        )
        if interval_ms is not None:
            with Indexer(files=[left, right], index_dir=index_dir) as indexer:
                assert indexer.status().aggregation_interval_us == interval_ms * 1000
