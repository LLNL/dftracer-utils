# SPDX-License-Identifier: MIT
"""A negative Decimal128 or Decimal256 cell keeps its sign in every group-by route.

A decimal is two's complement: a small negative value has its high words all set,
so its double is the high words times a power of two plus the low word, two big
terms that cancel. Each route must give the sums, means, minimums and maximums of
the cells, against an exact reference, for every key and frame size.
"""

import math
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame

from .common import UNDER_VALGRIND

GROUPS = 40
TYPES = {"decimal128": pa.decimal128(18, 2), "decimal256": pa.decimal256(40, 2)}
ROUTES = ["eager", "collect(0)", "collect(16)", "collect(4096)", "stream(1000)", "spill"]
SPECS = ("sum:t", "mean:t", "min:t", "max:t")


def _cells(rows):
    rng = np.random.default_rng(23)
    cells = []
    for i in range(rows):
        if i % 11 == 0:
            cells.append(None)
        else:
            cells.append(Decimal(int(rng.integers(-100000, 100000))) / 100)
    return cells


def _key(name, g):
    if name == "int":
        return pa.array(g, type=pa.int64())
    if name == "spaced":
        return pa.array(g * 100003, type=pa.int64())
    if name == "short":
        return pa.array([f"k{x:03d}" for x in g], type=pa.string())
    return pa.array([f"a_key_longer_than_sixteen_bytes_{x:03d}" for x in g], type=pa.string())


def _close(got, want):
    return math.isclose(got, want, rel_tol=1e-12, abs_tol=1e-9)


def _stream(plan, batch):
    return [row for frame in plan.stream(batch) for row in frame.to_dicts()]


@pytest.mark.parametrize("rows", [4000] if UNDER_VALGRIND else [4000, 300000])
@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("key", ["int", "spaced", "short", "long"])
@pytest.mark.parametrize("kind", sorted(TYPES))
def test_a_negative_decimal_keeps_its_sign_in_every_route(kind, key, route, rows):
    g = (np.arange(rows, dtype=np.int64) * 7919) % GROUPS
    cells = _cells(rows)
    keys = _key(key, g)
    f = DataFrame.from_arrow(pa.table({"k": keys, "t": pa.array(cells, type=TYPES[kind])}))
    plan = f.lazy().group_by("k", *SPECS)
    runs = {
        "eager": lambda: f.group_by("k", *SPECS).to_dicts(),
        "collect(0)": lambda: plan.collect(0).to_dicts(),
        "collect(16)": lambda: plan.collect(16).to_dicts(),
        "collect(4096)": lambda: plan.collect(4096).to_dicts(),
        "stream(1000)": lambda: _stream(plan, 1000),
        "spill": lambda: plan.memory_budget(65536).collect(4096).to_dicts(),
    }
    got = {r["k"]: r for r in runs[route]()}
    per_group = {}
    for kv, c in zip(keys.to_pylist(), cells):
        if c is not None:
            per_group.setdefault(kv, []).append(c)
    assert len(got) == GROUPS
    for kv, group_cells in per_group.items():
        r = got[kv]
        exact = sum(group_cells)
        assert _close(r["sum_t"], float(exact)), (kv, r["sum_t"], exact)
        assert _close(r["mean_t"], float(exact / len(group_cells))), (kv, r["mean_t"])
        assert r["min_t"] == float(min(group_cells)), (kv, r["min_t"])
        assert r["max_t"] == float(max(group_cells)), (kv, r["max_t"])


@pytest.mark.parametrize("kind", sorted(TYPES))
def test_a_negative_decimal_keeps_its_sign_in_a_window_and_a_column_sum(kind):
    rows = 4000
    cells = _cells(rows)
    t = np.arange(rows, dtype=np.int64)
    f = DataFrame.from_arrow(pa.table({"t": pa.array(t), "x": pa.array(cells, type=TYPES[kind])}))
    out = {
        r["t"]: r for r in f.group_by_dynamic("t", every=1000, aggs=["sum:x", "min:x"]).to_dicts()
    }
    for start in range(0, rows, 1000):
        window = [c for c in cells[start : start + 1000] if c is not None]
        assert _close(out[start]["sum_x"], float(sum(window)))
        assert out[start]["min_x"] == float(min(window))
    valid = [c for c in cells if c is not None]
    assert _close(f["x"].sum(), float(sum(valid)))
    assert f["x"].min() == float(min(valid))
