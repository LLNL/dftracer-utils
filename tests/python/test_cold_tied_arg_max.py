# SPDX-License-Identifier: MIT
"""A tied ``argmax`` over an arg takes the earliest file on a cold scan, as it
does once the index exists, also when files of two index roots alternate."""

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

# (index root, file number, score of every row): the scores of files 1 and 2
# tie, and the files of root A come before and after the file of root B.
FILES = [("a", 0, 1), ("b", 1, 5), ("a", 2, 5)]

_CHILD = r"""
import json, sys
import dftracer.utils as dftu
paths = sys.argv[1:]
out = []
for _ in range(2):
    viewer = dftu.trace.TraceViewer(paths)
    out.append(viewer.group_by("name").agg("argmax:args.k:args.score").collect().to_dicts())
print(json.dumps(out))
"""


def _write(path: Path, k: int, score: int) -> None:
    with gzip.open(path, "wt") as o:
        o.write("[\n")
        for i in range(3):
            row = {"id": i, "name": "read", "cat": "c", "pid": 1, "tid": 1, "ph": "X"}
            row.update(ts=i + 1, dur=1, args={"k": k, "score": score})
            o.write(json.dumps(row) + "\n")


@pytest.mark.parametrize("threads", ["1", "8"])
def test_a_tied_arg_max_takes_the_earliest_file_cold_and_indexed(
    tmp_path: Path, threads: str
) -> None:
    paths = []
    for root, k, score in FILES:
        d = tmp_path / root
        d.mkdir(exist_ok=True)
        paths.append(str(d / ("f%d.pfw.gz" % k)))
        _write(Path(paths[-1]), k, score)
    got = subprocess.run(
        [sys.executable, "-c", _CHILD, *paths],
        env=dict(os.environ, DFTRACER_UTILS_THREADS=threads),
        capture_output=True,
        text=True,
        check=True,
    )
    cold, indexed = json.loads(got.stdout.strip().splitlines()[-1])
    want: list[dict[str, Any]] = [{"name": "read", "argmax_args.k": "1"}]
    assert indexed == want
    assert cold == want
