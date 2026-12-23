# SPDX-License-Identifier: MIT
"""A group-by of columns with any mix of sum, mean, min and max gives each group its cells.

The fold keeps the tables of the groups in locals while it adds rows, and takes
them again after a group is added (the tables may move when they grow). Keys that
show late and out of order, after a long stretch of two hot keys, over integer,
unsigned and float columns, must give every group the count, sum, mean, minimum
and maximum of its own rows, whether the frame is folded whole or in chunks.
"""

import numpy as np
import pytest

from dftracer.utils import DataFrame

ROWS = 60_000
SPECS = ["count", "sum:a", "mean:a", "min:a", "max:a", "sum:b", "min:b", "max:b", "sum:c", "max:c"]


def _frame():
    rng = np.random.default_rng(11)
    k = (np.arange(ROWS) % 2).astype(np.int64)
    late = np.arange(30_000, ROWS, 7)
    k[late] = 2 + rng.permutation(len(late))
    a = rng.integers(-1000, 1000, ROWS).astype(np.int64)
    b = rng.random(ROWS) * 100.0 - 50.0
    c = rng.integers(0, 1 << 40, ROWS).astype(np.uint64)
    return k, a, b, c, DataFrame({"k": k, "a": a, "b": b, "c": c})


def _want(k, a, b, c):
    order = np.argsort(k, kind="stable")
    ks = k[order]
    start = np.flatnonzero(np.r_[True, ks[1:] != ks[:-1]])
    want = {"k": ks[start], "count": np.diff(np.r_[start, len(ks)])}
    for name, col in (("a", a), ("b", b), ("c", c)):
        cs = col[order]
        want["sum_" + name] = np.add.reduceat(cs, start)
        want["min_" + name] = np.minimum.reduceat(cs, start)
        want["max_" + name] = np.maximum.reduceat(cs, start)
    want["mean_a"] = want["sum_a"] / want["count"]
    return want


def _check(out, want, how):
    got_k = np.array(out["k"].to_list())
    order = np.argsort(got_k)
    assert got_k[order].tolist() == want["k"].tolist(), how
    for name in ("count", "sum_a", "min_a", "max_a", "min_b", "max_b", "sum_c", "max_c"):
        got = np.array(out[name].to_list())[order]
        assert got.tolist() == want[name].tolist(), (how, name)
    for name in ("mean_a", "sum_b"):
        got = np.array(out[name].to_list(), dtype=np.float64)[order]
        assert np.allclose(got, want[name], rtol=1e-9, atol=1e-9), (how, name)


def test_every_group_keeps_its_own_cells_whichever_way_the_frame_is_folded():
    k, a, b, c, f = _frame()
    want = _want(k, a, b, c)
    plan = f.lazy().group_by("k", *SPECS)
    routes = {
        "eager": lambda: f.group_by("k", *SPECS),
        "collect(0)": lambda: plan.collect(0),
        "collect(1)": lambda: plan.collect(1),
        "collect(4096)": lambda: plan.collect(4096),
    }
    for how, run in routes.items():
        _check(run(), want, how)


@pytest.mark.parametrize("specs", [("min:a", "max:a"), ("sum:a", "min:b"), ("mean:b", "max:b")])
def test_a_pair_of_reducers_on_one_or_two_columns_keeps_each_cell(specs):
    k, a, b, _, f = _frame()
    order = np.argsort(k, kind="stable")
    ks = k[order]
    start = np.flatnonzero(np.r_[True, ks[1:] != ks[:-1]])
    out = f.group_by("k", *specs)
    got_k = np.array(out["k"].to_list())
    by = np.argsort(got_k)
    assert got_k[by].tolist() == ks[start].tolist()
    for spec in specs:
        op, col = spec.split(":")
        cs = (a if col == "a" else b)[order]
        if op == "min":
            ref = np.minimum.reduceat(cs, start)
        elif op == "max":
            ref = np.maximum.reduceat(cs, start)
        elif op == "sum":
            ref = np.add.reduceat(cs, start)
        else:
            ref = np.add.reduceat(cs, start) / np.diff(np.r_[start, len(ks)])
        got = np.array(out[f"{op}_{col}"].to_list(), dtype=np.float64)[by]
        assert np.allclose(got, ref, rtol=1e-9, atol=1e-9), spec
