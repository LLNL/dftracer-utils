# SPDX-License-Identifier: MIT
"""``head``, ``slice`` and ``tail`` over a trace scan take the rows in file and
row order, as on one thread, however many threads scan it and however many
scan units it has."""

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import dftracer.utils as dftu

FILES = 4
ROWS = 6000

_CHILD = r"""
import json, sys
import dftracer.utils as dftu
index = sys.argv[1]
paths = sys.argv[2:]
def L():
    return dftu.trace.TraceViewer(paths, index_dir=index).lazy().select("args.k")
def LN():
    return dftu.trace.TraceViewer(paths, index_dir=index).lazy().select("args.k", "name")
def lookup():
    return dftu.DataFrame({"name": ["read"], "label": ["io"]}).lazy()
def F():
    return dftu.DataFrame({"args.k": [-1]}).lazy()
total = len(L().collect())
def ks(p):
    return p.collect()["args.k"].to_list()
out = {
    "head": ks(L().head(10)),
    "slice": ks(L().slice(5, 3000)),
    "tail": ks(L().tail(7)),
    "filtered_head": ks(L().filter(dftu.col("args.k") > 5).head(5)),
    "agg": L().head(2500).group_by([]).agg("first:args.k", "last:args.k").collect().to_dicts(),
    "drop_nulls_head": ks(L().drop_nulls().head(10)),
    "drop_nulls_slice": ks(L().drop_nulls().slice(5, 3000)),
    "drop_nans_tail": ks(L().drop_nans().tail(7)),
    "inner_head": ks(LN().join(lookup(), on="name").head(10)),
    "semi_head": ks(LN().join(lookup(), on="name", how="semi").head(10)),
    "drop_nulls_head_sum": L().drop_nulls().head(100).group_by([]).agg("sum:args.k").collect().to_dicts(),
    "concat_head": ks(L().concat(L()).head(10)),
    "concat_slice": ks(L().concat(L()).slice(5, 3000)),
    "concat_tail": ks(L().concat(L()).tail(7)),
    "concat_dn_head": ks(L().concat(L()).drop_nulls().head(10)),
    "filter_expr_head": ks(L().filter(dftu.col("args.k") % 2 == 0).head(5)),
    "nested_head": ks(L().concat(L().concat(L())).head(10)),
    "nested_slice": ks(L().concat(L().concat(L())).slice(2 * total + 2, 10)),
    "nested_tail": ks(L().concat(L().concat(L())).tail(5)),
    "nested_frame_tail": ks(F().concat(F().concat(L())).tail(4)),
    "nested_frame_left_slice": ks(F().concat(L().concat(F())).slice(1, 4)),
    "nested_three_tail": ks(L().concat(L().concat(L().concat(L()))).tail(4)),
}
heads, tails = dftu.collect_all([L().head(3), L().tail(3)])
out["collect_all_head"] = heads["args.k"].to_list()
out["collect_all_tail"] = tails["args.k"].to_list()
print(json.dumps(out))
"""


def _write(path: Path, first: int) -> None:
    with gzip.open(path, "wt") as o:
        o.write("[\n")
        for i in range(ROWS):
            row = {"id": i, "name": "read", "cat": "POSIX", "pid": 1, "tid": 1, "ph": "X"}
            row.update(ts=i + 1, dur=1, args={"k": first + i})
            o.write(json.dumps(row) + "\n")


@pytest.fixture(scope="module")
def paths(tmp_path_factory: pytest.TempPathFactory) -> list[str]:
    d = tmp_path_factory.mktemp("sliceorder")
    index = d / "idx"
    index.mkdir()
    out = []
    for n in range(FILES):
        p = d / ("f%d.pfw.gz" % n)
        _write(p, n * ROWS)
        out.append(str(p))
    # Small checkpoints make several scan units of each file.
    with dftu.index.Indexer(out, index_dir=str(index), checkpoint_size="64KB") as indexer:
        indexer.build()
    return out


@pytest.mark.parametrize("threads", ["1", "4", "8"])
def test_a_slice_takes_the_rows_in_scan_order(paths: list[str], threads: str) -> None:
    total = FILES * ROWS
    want = {
        "head": list(range(10)),
        "slice": list(range(5, 3005)),
        "tail": list(range(total - 7, total)),
        "filtered_head": [6, 7, 8, 9, 10],
        "agg": [{"first_args.k": 0, "last_args.k": 2499}],
        "drop_nulls_head": list(range(10)),
        "drop_nulls_slice": list(range(5, 3005)),
        "drop_nans_tail": list(range(total - 7, total)),
        "inner_head": list(range(10)),
        "semi_head": list(range(10)),
        "drop_nulls_head_sum": [{"sum_args.k": sum(range(100))}],
        "concat_head": list(range(10)),
        "concat_slice": list(range(5, 3005)),
        "concat_tail": list(range(total - 7, total)),
        "concat_dn_head": list(range(10)),
        "filter_expr_head": [0, 2, 4, 6, 8],
        "nested_head": list(range(10)),
        "nested_slice": list(range(2, 12)),
        "nested_tail": list(range(total - 5, total)),
        "nested_frame_tail": list(range(total - 4, total)),
        "nested_frame_left_slice": [0, 1, 2, 3],
        "nested_three_tail": list(range(total - 4, total)),
        "collect_all_head": [0, 1, 2],
        "collect_all_tail": [total - 3, total - 2, total - 1],
    }
    for run in range(4):
        got = subprocess.run(
            [sys.executable, "-c", _CHILD, str(Path(paths[0]).parent / "idx"), *paths],
            env=dict(os.environ, DFTRACER_UTILS_THREADS=threads),
            capture_output=True,
            text=True,
            check=True,
        )
        assert json.loads(got.stdout.strip().splitlines()[-1]) == want, (threads, run)
