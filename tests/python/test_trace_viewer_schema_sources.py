# SPDX-License-Identifier: MIT
# Every schema call of a trace viewer lists the same args columns on a fresh
# index built with no bloom tier, before any tv.columns call: the build writes
# the path catalog they all read.
import gzip
import json
import os

import dftracer.utils as dftu_utils
from dftracer.utils import col
from dftracer.utils.trace import TraceViewer

from .common import Environment

ARGS = {"size": 10, "rate": 1.5, "fname": "a.dat", "level": 3, "op": "read"}


def _rows():
    rows = []
    for i in range(40):
        args = {k: v for j, (k, v) in enumerate(ARGS.items()) if (i + j) % 2 == 0}
        rows.append(
            {
                "ph": "X",
                "name": "read",
                "cat": "POSIX",
                "pid": 1,
                "tid": 1,
                "ts": i,
                "dur": 2,
                "args": args,
            }
        )
    return rows


def _no_bloom_trace(env):
    path = os.path.join(env.temp_dir, "nobloom.pfw.gz")
    with gzip.open(path, "wt") as f:
        f.write("\n".join(json.dumps(r) for r in _rows()) + "\n")
    with dftu_utils.index.Indexer(files=[path], build_bloom=False) as indexer:
        indexer.ensure()
        manifest = indexer.manifest()
    return path, manifest


def _args(names):
    return {n for n in names if n.startswith("args.")}


def test_no_bloom_build_writes_the_path_catalog():
    with Environment() as env:
        _, manifest = _no_bloom_trace(env)
        (entry,) = manifest
        exts = {e["name"]: e for e in entry["extensions"]}
        assert "bloom" not in exts or not exts["bloom"]["ready"]
        assert exts["core.catalog"]["ready"]
        assert exts["core.catalog"]["current"]


def test_every_schema_call_lists_the_args_of_a_fresh_no_bloom_index():
    want = {f"args.{k}" for k in ARGS}
    with Environment() as env:
        path, _ = _no_bloom_trace(env)

        def fresh():
            return TraceViewer(path)

        def filtered():
            return fresh().filter(col("dur") > 0)

        # Each call on its own viewer, the lazy ones first, all before any
        # tv.columns call.
        calls = {
            "lazy": lambda: fresh().lazy().schema,
            "filtered_lazy": lambda: filtered().lazy().collect_schema(),
            "collect_schema": lambda: fresh().collect_schema(),
            "schema": lambda: fresh().schema,
            "filtered": lambda: filtered().schema,
        }
        for name, call in calls.items():
            assert _args(call()) == want, name
        tv = fresh()
        assert len(tv.dtypes) == len(tv.schema)
        info = fresh().column_info()
        assert all(k in info for k in ARGS)
        assert _args(fresh().columns) == want


def _member(path, args):
    row = {"ph": "X", "name": "read", "cat": "POSIX", "pid": 1, "tid": 1, "ts": 0, "dur": 2}
    with gzip.open(path, "at") as f:
        f.write("\n".join(json.dumps({**row, "ts": i, "args": args}) for i in range(20)) + "\n")


def test_a_viewer_lists_the_args_an_append_added_after_its_columns_call():
    with Environment() as env:
        path = os.path.join(env.temp_dir, "grows.pfw.gz")
        _member(path, {"old_only": 1})
        tv = TraceViewer(path)
        assert _args(tv.columns) == {"args.old_only"}
        _member(path, {"new_only": 2})
        with dftu_utils.index.Indexer(files=[path], build_bloom=False) as indexer:
            indexer.ensure()
        # The same viewer reads the index, which now lists both.
        assert _args(tv.columns) == {"args.old_only", "args.new_only"}
        info = tv.column_info()
        assert "old_only" in info
        assert "new_only" in info


def test_a_viewer_shows_the_type_an_append_widened():
    with Environment() as env:
        path = os.path.join(env.temp_dir, "widens.pfw.gz")
        _member(path, {"v": 1})
        tv = TraceViewer(path)
        before = tv.schema["args.v"]
        dtypes_before = tv.dtypes
        _member(path, {"v": 1.5})
        with dftu_utils.index.Indexer(files=[path], build_bloom=False) as indexer:
            indexer.ensure()
        fresh = TraceViewer(path)
        # The append widened the type, with the same names.
        assert fresh.schema["args.v"] != before
        assert list(fresh.schema) == list(tv.schema)
        assert tv.schema == fresh.schema
        assert tv.dtypes == fresh.dtypes
        assert tv.dtypes != dtypes_before
