# SPDX-License-Identifier: MIT
"""A slice after a right or outer join over trace scans takes the rows in
order, as on one thread: the right rows with no left match come in the order
of the right plan's file and rows, however many threads scan it."""

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import dftracer.utils as dftu

ROWS = 3000

_CHILD = r"""
import json, sys
import dftracer.utils as dftu
index, f0, f1 = sys.argv[1], sys.argv[2], sys.argv[3]

def left():
    return dftu.trace.TraceViewer([f0], index_dir=index).lazy().select("name", "args.k")

def right():
    return dftu.trace.TraceViewer([f1], index_dir=index).lazy().select("name", "dur")

def column(p):
    d = p.collect()
    return d["dur"].to_list() if "dur" in d.names else d["args.k"].to_list()

def joined(how):
    return left().join(right(), on="name", how=how)

out = {
    "outer_slice": column(joined("outer").slice(3002, 5)),
    "outer_head": column(joined("outer").head(3005))[-5:],
    "outer_tail": column(joined("outer").tail(5)),
    "right_slice": column(joined("right").slice(2, 5)),
    "right_head": column(joined("right").head(7))[-5:],
    "right_tail": column(joined("right").tail(5)),
}
print(json.dumps(out))
"""


def _write(path: Path, first: int, name: str) -> None:
    with gzip.open(path, "wt") as o:
        o.write("[\n")
        for i in range(ROWS):
            row = {"id": i, "name": name, "cat": "POSIX", "pid": 1, "tid": 1, "ph": "X"}
            row.update(ts=i + 1, dur=first + i, args={"k": first + i})
            o.write(json.dumps(row) + "\n")


@pytest.fixture(scope="module")
def files(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, Path]:
    d = tmp_path_factory.mktemp("joinorder")
    index = d / "idx"
    index.mkdir()
    f0, f1 = d / "f0.pfw.gz", d / "f1.pfw.gz"
    _write(f0, 0, "read")
    _write(f1, 100000, "write")
    with dftu.index.Indexer([str(f0), str(f1)], index_dir=str(index), checkpoint_size="16KB") as ix:
        ix.build()
    return f0, f1, index


@pytest.mark.parametrize("threads", ["1", "4", "8"])
def test_a_slice_after_a_right_or_outer_join_takes_the_right_rows_in_order(
    files: tuple[Path, Path, Path], threads: str
) -> None:
    f0, f1, index = files
    # The right side holds every row of the "write" file and none matches the
    # left's "read" rows: a right join gives the right rows only, an outer
    # join the left rows first.
    want = {
        "outer_slice": list(range(100002, 100007)),
        "outer_head": list(range(100000, 100005)),
        "outer_tail": list(range(102995, 103000)),
        "right_slice": list(range(100002, 100007)),
        "right_head": list(range(100002, 100007)),
        "right_tail": list(range(102995, 103000)),
    }
    for run in range(3):
        got = subprocess.run(
            [sys.executable, "-c", _CHILD, str(index), str(f0), str(f1)],
            env=dict(os.environ, DFTRACER_UTILS_THREADS=threads),
            capture_output=True,
            text=True,
            check=True,
        )
        assert json.loads(got.stdout.strip().splitlines()[-1]) == want, (threads, run)
