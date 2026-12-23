# SPDX-License-Identifier: MIT
"""A keyed group-by with an integer sum beside a float sum gives, for each spec,
the result that the spec gives alone, for every key shape and every other
spec in the call, over long frames (the rows are past the count where the
group-id route starts).

The integer sum, the counts, the minimum, the maximum and the first and last
cells are exact on every route. A float sum or mean adds the rows with plain
adds in an order each route fixes, so the mixed call agrees with the lone one
to within 1e-12 of the group's sum of magnitudes, and a route gives the same
bits on every run and for any thread count.
"""

import functools
import json
import math
import os
import random
import struct
import subprocess
import sys

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 200_000

KEYS = [["small"], ["name"], ["name", "small"], ["nk"]]

SHAPES = [
    ["sum:i", "sum:f"],
    ["sum:i", "sum:f", "sum:fn"],
    ["sum:i", "sum:j", "sum:f"],
    ["sum:i", "sum:f", "min:fn"],
    ["sum:i", "sum:f", "max:i", "min:j"],
    ["sum:i", "mean:f", "count"],
    ["sum:i", "sum:f", "count_valid:fn", "count"],
    ["sum:i", "sum:f", "first:f", "last:fn"],
    ["mean:i", "sum:f", "sum:j"],
]


@functools.cache
def _table(seed: int = 11) -> pa.Table:
    rng = random.Random(seed)
    names = [f"call_{i:03d}" for i in range(60)]
    cols: dict = {c: [] for c in ("name", "small", "nk", "i", "j", "f", "fn")}
    for r in range(ROWS):
        cols["name"].append(rng.choice(names))
        cols["small"].append(rng.randrange(-20, 30))
        cols["nk"].append(None if r % 53 == 7 else rng.randrange(9))
        cols["i"].append(None if r % 43 == 8 else rng.randrange(-(10**6), 10**6))
        cols["j"].append(rng.randrange(-5, 5))
        f = rng.gauss(0.0, 1e3)
        cols["f"].append(f)
        if r % 31 == 4:
            cols["fn"].append(None)
        elif r % 37 == 5:
            cols["fn"].append(math.nan)
        elif r % 41 == 6:
            cols["fn"].append(-0.0)
        else:
            cols["fn"].append(f)
    types = {"small": pa.int64(), "nk": pa.int64(), "i": pa.int64(), "j": pa.int64()}
    return pa.table({c: pa.array(v, types.get(c)) for c, v in cols.items()})


@pytest.fixture(scope="module")
def frame():
    return DataFrame.from_arrow(_table()).lazy()


def _cell(x):
    if isinstance(x, float):
        return struct.pack("<d", math.nan if math.isnan(x) else x)
    return x


def _rows(frame, keys, specs):
    got = frame.group_by(keys, *specs).collect().to_arrow().to_pydict()
    rows = {}
    for r in range(len(got[keys[0]])):
        k = tuple(got[c][r] for c in keys)
        rows[k] = {c: v[r] for c, v in got.items() if c not in keys}
    return rows


FLOAT_COLUMNS = ("f", "fn")


@functools.cache
def _magnitudes(keys: tuple):
    """Per key tuple and float column: the sum of the magnitudes of the cells and their count."""
    cols = _table().to_pydict()
    out = {}
    for r in range(ROWS):
        cell = out.setdefault(tuple(cols[c][r] for c in keys), {c: [0.0, 0] for c in FLOAT_COLUMNS})
        for c in FLOAT_COLUMNS:
            x = cols[c][r]
            if x is None:
                continue
            cell[c][1] += 1
            if not math.isnan(x):
                cell[c][0] += abs(x)
    return out


def _agrees(name, got, want, magnitudes):
    """Exact bits, but for the sum or mean of a float column: within 1e-12 of the magnitudes."""
    op, _, column = name.partition("_")
    if column not in FLOAT_COLUMNS or op not in ("sum", "mean"):
        return _cell(got) == _cell(want)
    if got is None or want is None:
        return got is want
    if math.isnan(want):
        return math.isnan(got)
    total, count = magnitudes[column]
    scale = total if op == "sum" else total / max(count, 1)
    return abs(got - want) <= 1e-12 * scale


@pytest.mark.parametrize("keys", KEYS, ids=lambda k: "+".join(k))
@pytest.mark.parametrize("shape", SHAPES, ids=lambda s: ",".join(s))
def test_a_spec_gives_the_same_result_beside_other_specs_as_alone(frame, keys, shape):
    together = _rows(frame, keys, shape)
    magnitudes = _magnitudes(tuple(keys))
    for spec in shape:
        alone = _rows(frame, keys, [spec])
        assert set(alone) == set(together), spec
        for k, cells in alone.items():
            for name, want in cells.items():
                assert _agrees(name, together[k][name], want, magnitudes[k]), (k, spec, name)


_BITS = """
import json
from dftracer.utils import DataFrame
sys_path = {here!r}
import sys
sys.path.insert(0, sys_path)
from test_group_mixed_sums import _table
f = DataFrame.from_arrow(_table()).lazy()
out = f.group_by(["name"], "sum:i", "sum:f", "mean:fn").collect().to_arrow().to_pydict()
print(json.dumps([out["sum_i"], [float.hex(x) for x in out["sum_f"]], [repr(x) for x in out["mean_fn"]]]))
"""


def test_a_mixed_call_has_the_same_bits_for_any_thread_count():
    here = os.path.dirname(os.path.abspath(__file__))
    runs = []
    for threads in ("1", "4"):
        env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
        done = subprocess.run(
            [sys.executable, "-c", _BITS.format(here=here)],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        runs.append(json.loads(done.stdout.strip().splitlines()[-1]))
    assert runs[0] == runs[1]
