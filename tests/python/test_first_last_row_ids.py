# SPDX-License-Identifier: MIT
"""``first`` and ``last`` over a trace in many files give the same rows on
every run, whichever lazy ops sit between the scan and the group-by."""

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

ROWS = 4000
ORDER = [5, 0, 9, 3, 7, 1, 8, 2, 6, 4]

_CHILD = r"""
import json, sys
import dftracer.utils as dftu
from dftracer.utils import col
paths = sys.argv[1:]
def L():
    return dftu.trace.TraceViewer(paths).lazy().select("name", "args.k")
def G(p):
    return p.group_by("name").agg(
        col("args.k").first().alias("f"), col("args.k").last().alias("l"))
def look():
    return dftu.DataFrame({"name": ["read"], "label": ["io"]}).lazy()
cases = {
    "plain": lambda: G(L()),
    "drop_nulls": lambda: G(L().drop_nulls()),
    "drop_nans": lambda: G(L().drop_nans()),
    "concat_self": lambda: G(L().concat(L())),
    "concat_empty": lambda: G(L().concat(L().filter(col("args.k") < 0))),
    "join_lookup": lambda: G(L().join(look(), on="name")),
    "join_self": lambda: G(L()).join(G(L()), on="name"),
}
out = {}
for name, make in cases.items():
    out[name] = make().collect().to_dicts()
print(json.dumps(out))
"""


def _write(path: Path, f: int) -> None:
    with gzip.open(path, "wt") as o:
        o.write("[\n")
        for i in range(ROWS):
            row = {"id": i, "name": "read", "cat": "POSIX", "pid": 1, "tid": 1, "ph": "X"}
            row.update(ts=i + 1, dur=1, args={"k": 1000 * f + i, "g": 1})
            o.write(json.dumps(row) + "\n")


@pytest.fixture(scope="module")
def paths(tmp_path_factory: pytest.TempPathFactory) -> list[str]:
    d = tmp_path_factory.mktemp("rowids")
    out = []
    for n, f in enumerate(ORDER):
        p = d / ("p%d.pfw.gz" % n)
        _write(p, f)
        out.append(str(p))
    return out


def _run(paths: list[str], threads: str) -> dict[str, Any]:
    got = subprocess.run(
        [sys.executable, "-c", _CHILD, *paths],
        env=dict(os.environ, DFTRACER_UTILS_THREADS=threads),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(got.stdout.strip().splitlines()[-1])


def test_first_and_last_do_not_change_between_runs(paths: list[str]) -> None:
    want = {"name": "read", "f": 1000 * ORDER[0], "l": 1000 * ORDER[-1] + ROWS - 1}
    for run in range(6):
        got = _run(paths, "8")
        for name, rows in got.items():
            if name == "join_self":
                keep = {k: v for k, v in rows[0].items() if not k.endswith("_right")}
                right = {k[:-6]: v for k, v in rows[0].items() if k.endswith("_right")}
                assert keep == want and right == {"f": want["f"], "l": want["l"]}, (run, name)
            else:
                assert rows == [want], (run, name)
