# SPDX-License-Identifier: MIT
"""A float sum or mean of finite cells is not inf where the rows in order are not.

A group-by adds partial sums (a chunk's, a lane's, a block's), and a partial can
pass the largest double where the sum of the rows in order does not: 1e308 twice,
then -1e308 twice. The sum of such a column is what ``math.fsum`` gives, for the
keys, specs and splits of every route; a cell that does overflow, or holds an inf
or a NaN, stays inf or NaN.

========================  =========================================================
what                      test
========================  =========================================================
every route and split     test_a_float_sum_that_a_partial_overflows_is_the_sum_of_the_rows
a sum that overflows      test_a_sum_that_overflows_stays_inf
an inf or a NaN cell      test_an_inf_or_a_nan_cell_still_gives_inf_or_nan
the other groups          test_a_group_that_overflows_leaves_the_other_groups_as_they_are
a stream                  test_a_streamed_float_sum_that_a_partial_overflows_is_the_sum_of_the_rows
the edge of the max       test_a_sum_at_the_edge_of_the_max_is_the_max_or_inf
========================  =========================================================
"""

import math

import numpy as np
import pytest

from dftracer.utils import DataFrame, col, collect_all

from .common import UNDER_VALGRIND

INF = float("inf")


def _frame(n, split, key):
    v = np.zeros(n)
    v[0] = -1e308
    v[split : split + 3] = [1e308, 1e308, -1e308]
    assert math.fsum(v) == 0.0
    k = np.zeros(n, dtype=np.int64) if key == "int" else np.repeat("a", n)
    return DataFrame({"k": k, "v": v, "x": np.ones(n)})


SPECS = {
    "sum": ("sum:v",),
    "sum_mean": ("sum:v", "mean:v"),
    "sum_mean_min": ("sum:v", "mean:v", "min:v"),
}
SHAPES = [
    (70000, 32768),
    (131072, 32768),
    (131072, 65536),
    (131072, 65535),
    (300000, 32768),
    (300000, 150000),
]
STREAM_SHAPES = [(70000, 32768), (131072, 65535), (300000, 150000)]
EDGE_ROWS = [4, 70000, 300000]
if UNDER_VALGRIND:
    SHAPES, STREAM_SHAPES, EDGE_ROWS = SHAPES[:1], STREAM_SHAPES[:1], EDGE_ROWS[:2]


def _routes(f, spec):
    plan = f.lazy().group_by("k", *spec)
    kept = f.lazy().filter(col("x") > 0.5).group_by("k", *spec)
    return {
        "eager": lambda: f.group_by("k", *spec),
        "collect(0)": lambda: plan.collect(0),
        "kept": lambda: kept.collect(0),
    }


@pytest.mark.parametrize("spec", SPECS)
@pytest.mark.parametrize("key", ["int", "text"])
@pytest.mark.parametrize(("n", "split"), SHAPES)
def test_a_float_sum_that_a_partial_overflows_is_the_sum_of_the_rows(n, split, key, spec):
    f = _frame(n, split, key)
    for how, run in _routes(f, SPECS[spec]).items():
        out = run()
        assert out["sum_v"].to_list() == [0.0], how
        if "mean_v" in out.columns:
            assert out["mean_v"].to_list() == [0.0], how


@pytest.mark.parametrize("key", ["int", "text"])
def test_a_sum_that_overflows_stays_inf(key):
    n = 131072
    v = np.zeros(n)
    v[[0, 32768, 65536, 100000]] = [1e308, 1e308, 1e308, -1e308]
    k = np.zeros(n, dtype=np.int64) if key == "int" else np.repeat("a", n)
    f = DataFrame({"k": k, "v": v, "x": np.ones(n)})
    # The sum of the rows in order is inf at the second cell, and 1e308 + 1e308
    # + 1e308 - 1e308 is not a double.
    for how, run in _routes(f, SPECS["sum_mean"]).items():
        out = run()
        assert out["sum_v"].to_list() == [INF], how


@pytest.mark.parametrize("cell", [INF, -INF, float("nan")])
@pytest.mark.parametrize("key", ["int", "text"])
def test_an_inf_or_a_nan_cell_still_gives_inf_or_nan(key, cell):
    n = 131072
    v = np.zeros(n)
    v[0] = -1e308
    v[32768:32771] = [1e308, 1e308, -1e308]
    v[100000] = cell
    k = np.zeros(n, dtype=np.int64) if key == "int" else np.repeat("a", n)
    f = DataFrame({"k": k, "v": v, "x": np.ones(n)})
    for how, run in _routes(f, SPECS["sum_mean"]).items():
        got = run()["sum_v"].to_list()[0]
        assert math.isnan(got) if cell != cell else got == cell, how


@pytest.mark.parametrize("key", ["int", "text"])
def test_a_group_that_overflows_leaves_the_other_groups_as_they_are(key):
    n = 131072
    groups = np.arange(n) % 3
    v = np.full(n, 1e-300)
    v[groups == 1] = 0.0
    v[1] = -1e308
    v[1 + 3 * 10923 : 1 + 3 * 10926 : 3] = [1e308, 1e308, -1e308]
    k = groups if key == "int" else np.array(["a", "b", "c"])[groups]
    f = DataFrame({"k": k, "v": v, "x": np.ones(n)})
    want = {g: math.fsum(v[groups == g]) for g in range(3)}
    assert want[1] == 0.0
    for how, out in {
        "eager": f.group_by("k", "sum:v", "mean:v"),
        "collect(0)": f.lazy().group_by("k", "sum:v", "mean:v").collect(0),
    }.items():
        assert out.num_rows == 3, how
        for row in out.to_dicts():
            g = row["k"] if key == "int" else "abc".index(row["k"])
            assert row["sum_v"] == pytest.approx(want[g], rel=1e-9, abs=0.0), how
            assert row["mean_v"] == pytest.approx(
                want[g] / (n // 3 + (g < n % 3)), rel=1e-9, abs=0.0
            ), how


BATCHES = (1, 64, 4096, 32768, 131072)


def _stream_frame(plan, batch):
    rows = [row for frame in plan.stream(batch) for row in frame.to_dicts()]
    return DataFrame({name: [row[name] for row in rows] for name in rows[0]})


def _stream_routes(f, spec):
    plan = f.lazy().group_by("k", *spec)
    routes = {f"collect({b})": (lambda b=b: plan.collect(b)) for b in BATCHES}
    routes.update({f"stream({b})": (lambda b=b: _stream_frame(plan, b)) for b in (1, 4096)})
    routes["async"] = lambda: plan.collect_async().get()
    routes["collect_all"] = lambda: collect_all([plan])[0]
    return routes


@pytest.mark.parametrize("spec", ["sum", "sum_mean"])
@pytest.mark.parametrize("key", ["int", "text"])
@pytest.mark.parametrize(("n", "split"), STREAM_SHAPES)
def test_a_streamed_float_sum_that_a_partial_overflows_is_the_sum_of_the_rows(n, split, key, spec):
    f = _frame(n, split, key)
    for how, run in _stream_routes(f, SPECS[spec]).items():
        out = run()
        assert out["sum_v"].to_list() == [0.0], how
        if "mean_v" in out.columns:
            assert out["mean_v"].to_list() == [0.0], how


@pytest.mark.parametrize("cell", [INF, -INF, float("nan")])
def test_a_streamed_inf_or_nan_cell_still_gives_inf_or_nan(cell):
    n = 131072
    v = np.zeros(n)
    v[0] = -1e308
    v[32768:32771] = [1e308, 1e308, -1e308]
    v[100000] = cell
    f = DataFrame({"k": np.zeros(n, dtype=np.int64), "v": v, "x": np.ones(n)})
    for how, run in _stream_routes(f, SPECS["sum_mean"]).items():
        got = run()["sum_v"].to_list()[0]
        assert math.isnan(got) if cell != cell else got == cell, how


MAX = float(np.finfo(np.float64).max)
HALF_MAX = math.ldexp(1.0, 1023)
BOUNDARY = [MAX, HALF_MAX, -HALF_MAX / 2, -HALF_MAX / 2]
ORDERS = [(0, 1, 2, 3), (1, 2, 3, 0), (3, 1, 0, 2), (2, 3, 0, 1), (1, 0, 2, 3), (0, 2, 1, 3)]


@pytest.mark.parametrize("key", ["int", "text"])
@pytest.mark.parametrize("n", EDGE_ROWS)
@pytest.mark.parametrize("order", ORDERS)
def test_a_sum_at_the_edge_of_the_max_is_the_max_or_inf(n, order, key):
    # The cells add up to the largest double exactly; a partial that rounds at the
    # edge may give inf, as a plain add does, and nothing else: no NaN, no other
    # sum, and a mean that stays finite and close to the max over the rows.
    v = np.zeros(n)
    spots = (0, 1, 2, 3) if n == 4 else (0, n // 3 + 1, 2 * n // 3 + 2, n - 1)
    for cell, at in zip(order, spots):
        v[at] = BOUNDARY[cell]
    k = np.zeros(n, dtype=np.int64) if key == "int" else np.repeat("a", n)
    f = DataFrame({"k": k, "v": v, "x": np.ones(n)})
    spec = SPECS["sum_mean"]
    routes = {**_routes(f, spec), **_stream_routes(f, spec)}
    for how, run in routes.items():
        out = run()
        total = out["sum_v"].to_list()[0]
        assert total == MAX or total == INF, how
        mean = out["mean_v"].to_list()[0]
        assert math.isfinite(mean), how
        parts = [abs(c) / n for c in BOUNDARY]
        assert abs(mean - MAX / n) <= 1e-12 * sum(parts), how
