# SPDX-License-Identifier: MIT
"""A float or decimal column beside a Float64 column whose sums overflow keeps its own sum.

A Float64 sum that a partial can pass the largest double on is added in two parts, the
cells under a limit and the others scaled by 2^-64. Only a Float64 column is split, so a
Float32, Float16 or Decimal column beside it must be left as it is: its sum and mean are
the ones of its own cells, for every route, key, null, NaN and inf.

========================  =========================================================
what                      test
========================  =========================================================
every route and key       test_a_column_beside_an_overflowing_float64_keeps_its_sum_and_mean
group_by_dynamic          test_a_window_beside_an_overflowing_float64_keeps_its_sum_and_mean
========================  =========================================================
"""

import math
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame

ROWS = 4000
GROUPS = 40
F32_MAX = 3.4028234663852886e38
TYPES = ["float32", "float16", "decimal128", "decimal256"]
ROUTES = ["eager", "collect(0)", "collect(16)", "collect(4096)", "stream(1000)", "spill"]
SPECS = ("sum:v", "sum:t", "mean:t", "min:t", "max:t")


def _groups():
    return (np.arange(ROWS, dtype=np.int64) * 7919) % GROUPS


def _overflowing(g):
    v = np.full(ROWS, 2.5)
    for group, cells in {
        0: [1e308, 1e308, -1e308, -1e308, 1.0],
        1: [1e308] * 4,
        2: [1.7e308, 1e308, -1e308, -1e308],
    }.items():
        at = np.flatnonzero(g == group)
        v[at] = 0.0
        v[at[: len(cells)]] = cells
    return v


def _cells(kind, g):
    """The column (an Arrow array) and its cells as Python floats, None for a null."""
    rng = np.random.default_rng(11)
    if kind in ("float32", "float16"):
        dtype = np.float32 if kind == "float32" else np.float16
        top = float(np.finfo(dtype).max)
        v = (rng.random(ROWS) * 100).astype(dtype)
        v[g == 0] = dtype(top * 0.9)
        v[g == 1] = dtype(-top * 0.9)
        v[np.flatnonzero(g == 3)[0]] = np.nan
        v[np.flatnonzero(g == 4)[0]] = np.inf
        v[np.flatnonzero(g == 5)[0]] = np.inf
        v[np.flatnonzero(g == 5)[1]] = -np.inf
        null = np.zeros(ROWS, dtype=bool)
        null[np.flatnonzero(g == 6)[::2]] = True
        arrow = pa.float32() if kind == "float32" else pa.float16()
        return pa.array(v, mask=null, type=arrow), [
            None if null[i] else float(v[i]) for i in range(ROWS)
        ]
    scale = 10**13 if kind == "decimal128" else 10**20
    cells = []
    for i in range(ROWS):
        if g[i] == 0:
            cells.append(Decimal(scale))
        elif g[i] == 6 and i % 3 == 0:
            cells.append(None)
        else:
            cells.append(Decimal(int(rng.integers(0, 10000))) / 100)
    arrow = pa.decimal128(18, 2) if kind == "decimal128" else pa.decimal256(40, 2)
    return pa.array(cells, type=arrow), [None if c is None else float(c) for c in cells]


def _exact(cells):
    """(count, sum, sum of magnitudes) of the valid cells; the sum is NaN or inf as the cells make it."""
    valid = [c for c in cells if c is not None]
    magnitude = sum(abs(c) for c in valid if math.isfinite(c))
    if any(math.isnan(c) for c in valid) or (math.inf in valid and -math.inf in valid):
        return len(valid), math.nan, magnitude
    if math.inf in valid or -math.inf in valid:
        return len(valid), math.inf if math.inf in valid else -math.inf, magnitude
    return len(valid), math.fsum(valid), magnitude


def _agrees(got, want, magnitude, count, kind, mean):
    if want is None or count == 0:
        return got is None or math.isnan(got)
    if math.isnan(want):
        return math.isnan(got)
    if mean:
        want, magnitude = want / count, magnitude / count
    elif kind in ("float32", "float16") and abs(want) > F32_MAX:
        want = math.copysign(math.inf, want)
    if math.isinf(want):
        return got == want
    rel = {"float32": 1e-6, "float16": 2e-3}.get(kind, 1e-12)
    return math.isfinite(got) and abs(got - want) <= rel * magnitude + 1e-300


def _stream(plan, batch):
    return [row for frame in plan.stream(batch) for row in frame.to_dicts()]


def _key(name, g):
    if name == "int":
        return pa.array(g, type=pa.int64())
    if name == "spaced":
        return pa.array(g * 100003, type=pa.int64())
    if name == "short":
        return pa.array([f"k{x:03d}" for x in g], type=pa.string())
    return pa.array([f"a_key_longer_than_sixteen_bytes_{x:03d}" for x in g], type=pa.string())


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("key", ["int", "spaced", "short", "long"])
@pytest.mark.parametrize("kind", TYPES)
def test_a_column_beside_an_overflowing_float64_keeps_its_sum_and_mean(kind, key, route):
    g = _groups()
    arrow, cells = _cells(kind, g)
    keys = _key(key, g)
    f = DataFrame.from_arrow(pa.table({"k": keys, "v": pa.array(_overflowing(g)), "t": arrow}))
    plan = f.lazy().group_by("k", *SPECS)
    runs = {
        "eager": lambda: f.group_by("k", *SPECS).to_dicts(),
        "collect(0)": lambda: plan.collect(0).to_dicts(),
        "collect(16)": lambda: plan.collect(16).to_dicts(),
        "collect(4096)": lambda: plan.collect(4096).to_dicts(),
        "stream(1000)": lambda: _stream(plan, 1000),
        "spill": lambda: plan.memory_budget(65536).collect(4096).to_dicts(),
    }
    rows = {r["k"]: r for r in runs[route]()}
    key_of = keys.to_pylist()
    per_group = {}
    for i in range(ROWS):
        per_group.setdefault(key_of[i], []).append(cells[i])
    assert len(rows) == GROUPS
    for kv, group_cells in per_group.items():
        count, want, magnitude = _exact(group_cells)
        r = rows[kv]
        assert _agrees(r["sum_t"], want, magnitude, count, kind, False), (kv, r["sum_t"], want)
        assert _agrees(r["mean_t"], want, magnitude, count, kind, True), (kv, r["mean_t"], want)
    # The Float64 column beside it still follows the overflow ruling.
    assert math.isfinite(rows[key_of[int(np.flatnonzero(g == 0)[0])]]["sum_v"])
    assert rows[key_of[int(np.flatnonzero(g == 1)[0])]]["sum_v"] == math.inf


@pytest.mark.parametrize("route", ["eager", "collect(0)", "collect(4096)", "stream(1000)"])
@pytest.mark.parametrize("kind", TYPES)
def test_a_window_beside_an_overflowing_float64_keeps_its_sum_and_mean(kind, route):
    g = _groups()
    arrow, cells = _cells(kind, g)
    every = 1000
    t = np.arange(ROWS, dtype=np.int64)
    v = np.full(ROWS, 2.5)
    v[0:5] = [1e308, 1e308, -1e308, -1e308, 1.0]
    v[every : every + 2] = [1e308, 1e308]
    f = DataFrame.from_arrow(pa.table({"t": pa.array(t), "v": pa.array(v), "x": arrow}))
    aggs = ["sum:v", "sum:x", "mean:x"]
    plan = f.lazy().group_by_dynamic("t", every=every, aggs=aggs)
    runs = {
        "eager": lambda: f.group_by_dynamic("t", every=every, aggs=aggs).to_dicts(),
        "collect(0)": lambda: plan.collect(0).to_dicts(),
        "collect(4096)": lambda: plan.collect(4096).to_dicts(),
        "stream(1000)": lambda: _stream(plan, 1000),
    }
    rows = {r["t"]: r for r in runs[route]()}
    assert sorted(rows) == [0, 1000, 2000, 3000]
    for start in rows:
        count, want, magnitude = _exact(cells[start : start + every])
        assert _agrees(rows[start]["sum_x"], want, magnitude, count, kind, False), (
            start,
            rows[start]["sum_x"],
            want,
        )
        assert _agrees(rows[start]["mean_x"], want, magnitude, count, kind, True), (
            start,
            rows[start]["mean_x"],
            want,
        )
    assert rows[every]["sum_v"] == math.inf
