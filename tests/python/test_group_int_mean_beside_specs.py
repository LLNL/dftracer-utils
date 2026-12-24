# SPDX-License-Identifier: MIT
"""An integer mean is the exact quotient of the integer sum and the count,
alone and beside any other spec, for any thread count and any way a plan runs.

Long frames take the group-id route (the rows are past the count where it
starts). It adds the integers exactly when no partial sum can pass 2^53 and
leaves the mean to the drivers otherwise, which add them exactly too.

The values of the frame are 2^63 - 1, 11 and -(2^63 - 1) in one group: the
float64 sum of them is 0, the integer sum is 11.
"""

import functools
import json
import os
import subprocess
import sys

import numpy as np
import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

from .test_owned_arguments import BATCHES, _runs, _snap_frame  # noqa: E402

ROWS = 200_000
VALGRIND = bool(os.environ.get("DFTRACER_UTILS_VALGRIND"))
# Batches of one row take minutes a case there, so only a short frame has them.
SIZES = {ROWS: (0, 4096), 2_000: (1,)} if VALGRIND else {ROWS: BATCHES}
BIG = 2**63 - 1

KEYS = {
    "int": ["k"],
    "text": ["s"],
    "two": ["k", "s"],
}

# Beside a mean of integers: what the drivers fold, what the group-id route
# folds itself, and a mean alone.
EXACT = [
    ["mean:i", "sum:i"],
    ["mean:i", "min:i"],
    ["mean:i", "max:i"],
    ["mean:i", "first:i"],
    ["mean:i", "last:i"],
    ["mean:i", "count_valid:i"],
    ["mean:i", "sum:i", "sum:f"],
    ["mean:i", "sum:f", "first:f"],
    ["mean:i", "sum:f", "min:j"],
    ["mean:i", "std:j"],
    ["sum:i", "mean:i"],
    ["mean:i"],
    ["mean:i", "sum:f"],
    ["mean:i", "mean:f"],
    ["mean:i", "mean:j"],
    ["mean:i", "count"],
]
if VALGRIND:
    EXACT = EXACT[::5]


def _values(rows: int) -> list:
    return [BIG, 11, -BIG] + [0] * (rows - 3)


@functools.cache
def _frame(rows: int) -> DataFrame:
    rng = np.random.default_rng(5)
    return DataFrame.from_arrow(
        pa.table(
            {
                "k": pa.array([0] * rows, pa.int64()),
                "s": pa.array(["a"] * rows),
                "i": pa.array(_values(rows), pa.int64()),
                "j": pa.array(rng.integers(-5, 5, rows), pa.int64()),
                "f": pa.array(rng.random(rows)),
            }
        )
    )


def _mean_of(snap):
    assert snap[0] == "ok", snap
    rows = snap[2]
    assert len(rows) == 1, rows
    return rows[0]["mean_i"]


def _run_all(eager, keys, specs, batches):
    out = [("eager", _snap_frame(lambda: eager.group_by(keys, *specs)))]
    plan = eager.lazy().group_by(keys, *specs)
    out.extend(_runs(plan, batches))
    return out


@pytest.mark.parametrize("key", sorted(KEYS))
@pytest.mark.parametrize("specs", EXACT, ids=lambda s: ",".join(s))
def test_an_integer_mean_is_exact_beside_any_spec(key, specs):
    for rows, batches in SIZES.items():
        for how, got in _run_all(_frame(rows), KEYS[key], specs, batches):
            assert _mean_of(got) == 11 / rows, (how, got)


WIDTHS = ["int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64"]
if VALGRIND:
    WIDTHS = ["int8", "uint64"]
WIDTH_SHAPES = [
    ["mean:v", "sum:v"],
    ["mean:v", "min:v", "max:v"],
    ["mean:v", "first:v", "last:v"],
    ["mean:v", "count_valid:v"],
    ["mean:v", "sum:w", "min:v"],
    ["sum:v", "mean:v", "std:w"],
]


@functools.cache
def _wide_frame(width, rows):
    """Values over the whole range of the type, and the exact mean of each group."""
    rng = np.random.default_rng(len(width) + ord(width[0]))
    info = np.iinfo(width)
    v = rng.integers(info.min, info.max, rows, dtype=width, endpoint=True)
    nulls = rng.random(rows) < 0.05
    k = rng.integers(0, 5, rows)
    table = pa.table({"k": k, "v": pa.array(v, mask=nulls), "w": rng.random(rows)})
    want = {}
    for g in range(5):
        kept = [int(x) for x in v[(k == g) & ~nulls]]
        want[g] = sum(kept) / len(kept)
    return DataFrame.from_arrow(table), want


@pytest.mark.parametrize("width", WIDTHS)
@pytest.mark.parametrize("specs", WIDTH_SHAPES, ids=lambda s: ",".join(s))
def test_an_integer_mean_of_each_width_beside_other_specs_is_exact(width, specs):
    for rows, batches in SIZES.items():
        frame, want = _wide_frame(width, rows)
        for how, got in _run_all(frame, ["k"], specs, batches):
            assert got[0] == "ok", (how, got)
            assert {r["k"]: r["mean_v"] for r in got[2]} == want, (how, width)


_THREADS = """
import json
import pyarrow as pa
from dftracer.utils import DataFrame
rows = 200000
big = 2**63 - 1
vals = [big, 11, -big] + [0] * (rows - 3)
f = DataFrame.from_arrow(
    pa.table({"k": pa.array([0] * rows, pa.int64()), "i": pa.array(vals, pa.int64()), "x": pa.array([0.5] * rows)})
).lazy()
out = []
for specs in (["mean:i", "sum:i"], ["mean:i", "min:i", "sum:x"], ["mean:i", "sum:x"], ["mean:i"]):
    got = f.group_by(["k"], *specs).collect().to_dicts()[0]
    out.append(float.hex(got["mean_i"]))
print(json.dumps(out))
"""


def test_an_integer_mean_has_the_same_bits_for_any_thread_count():
    runs = []
    for threads in ("1", "4"):
        env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
        done = subprocess.run(
            [sys.executable, "-c", _THREADS],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        runs.append(json.loads(done.stdout.strip().splitlines()[-1]))
    assert runs[0] == runs[1]
    assert runs[0] == [float.hex(11 / ROWS)] * 4
