# SPDX-License-Identifier: MIT
"""A lazy group-by with few groups over a frame of 65537 to 131071 rows gives
each group's float sum and mean to 1e-12 of the group's total magnitude,
whichever driver takes it, an integer sum is exact through a transient
overflow, and the result does not change with the number of specs."""

import math

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, collect_all


def _values(rng: np.random.Generator, rows: int) -> np.ndarray:
    v = rng.standard_normal(rows) * 10.0 ** rng.integers(-8, 9, rows)
    v[rng.integers(0, rows, 20)] = -0.0
    return v


def _bits(a) -> np.ndarray:
    return np.ascontiguousarray(np.asarray(a, dtype=np.float64)).view(np.int64)


def _close(got: float, cells: np.ndarray) -> bool:
    """got is the sum of the cells to 1e-12 of the sum of their magnitudes."""
    return abs(got - math.fsum(cells.tolist())) <= 1e-12 * float(np.abs(cells).sum())


@pytest.mark.parametrize("rows", [30_000, 70_000, 131_071])
@pytest.mark.parametrize("groups", [1, 2, 100, 3000])
@pytest.mark.parametrize("key", ["int", "text"])
def test_float_sum_and_mean_are_close_to_the_exact_sum(rows: int, groups: int, key: str) -> None:
    rng = np.random.default_rng(rows + groups)
    k = rng.integers(0, groups, rows)
    keys = k if key == "int" else np.array([f"key{x:05d}" for x in range(groups)])[k]
    v = _values(rng, rows)
    plan = (
        DataFrame.from_arrow(pa.table({"k": keys, "v": v}))
        .lazy()
        .group_by(["k"], "sum:v", "mean:v")
    )
    order = list(dict.fromkeys(keys.tolist()))
    indices = pd.Series(v).groupby(keys, sort=False).indices
    sums = np.array([math.fsum(v[indices[g]].tolist()) for g in order])
    counts = np.array([len(indices[g]) for g in order])
    scale = np.array([np.abs(v[indices[g]]).sum() for g in order])
    # Whole or batched, every read is within 1e-12 of the exact sum.
    for out in (
        plan.collect(),
        plan.collect(0),
        plan.collect(1),
        plan.collect(4096),
        collect_all([plan])[0],
        plan.collect_async().get(),
    ):
        got = out.to_pandas()
        assert got["k"].tolist() == order
        assert np.all(np.abs(got["sum_v"].to_numpy() - sums) <= 1e-12 * scale)
        assert np.all(np.abs(got["mean_v"].to_numpy() - sums / counts) <= 1e-12 * scale / counts)


@pytest.mark.parametrize("groups", [2, 100])
def test_the_result_does_not_change_with_the_number_of_specs(groups: int) -> None:
    rows = 100_000
    rng = np.random.default_rng(groups)
    cols = {f"c{i}": _values(rng, rows) for i in range(6)}
    cols["k"] = rng.integers(0, groups, rows)
    plan = DataFrame.from_arrow(pa.table(cols)).lazy()
    narrow = plan.group_by(["k"], "sum:c0", "mean:c0").collect().to_pandas()
    wide = (
        plan.group_by(["k"], *[f"{op}:c{i}" for i in range(6) for op in ("sum", "mean")])
        .collect()
        .to_pandas()
    )
    assert narrow["k"].tolist() == wide["k"].tolist()
    for name in ("sum_c0", "mean_c0"):
        assert np.array_equal(_bits(narrow[name]), _bits(wide[name]))


@pytest.mark.parametrize("rows", [30_000, 100_000])
@pytest.mark.parametrize("big", [False, True])
def test_integer_sum_is_exact_when_the_running_sum_passes_the_range(rows: int, big: bool) -> None:
    # The first group's cells go +a, +a, -a, -a ...: 2a does not fit in int64
    # but every total after two cells does.
    a = 6 * 10**18 if big else 6
    rng = np.random.default_rng(rows)
    k = rng.integers(0, 2, rows)
    v = rng.integers(-1000, 1000, rows).astype(np.int64)
    first = np.flatnonzero(k == 0)
    v[first] = np.where(np.arange(first.size) % 4 < 2, a, -a)
    out = (
        DataFrame.from_arrow(pa.table({"k": k, "v": v}))
        .lazy()
        .group_by(["k"], "sum:v", "mean:v", "count:v")
        .collect()
        .to_pandas()
    )
    order = list(dict.fromkeys(k.tolist()))
    assert out["k"].tolist() == order
    for row, g in enumerate(order):
        cells = [int(x) for x in v[k == g]]
        assert out["sum_v"][row] == sum(cells)
        assert out["count_v"][row] == len(cells)
        assert out["mean_v"][row] == pytest.approx(sum(cells) / len(cells), rel=1e-12, abs=1e-12)


def test_a_gathered_frame_keeps_each_groups_first_row() -> None:
    rows = 100_000
    rng = np.random.default_rng(9)
    k = rng.integers(0, 7, rows)
    v = rng.random(rows)
    keep = rng.random(rows) < 0.6
    f = DataFrame.from_arrow(pa.table({"k": k, "v": v, "keep": keep}))
    from dftracer.utils import col

    got = f.lazy().filter(col("keep")).group_by(["k"], "sum:v", "mean:v").collect().to_pandas()
    want = (
        pd.DataFrame({"k": k[keep], "v": v[keep]})
        .groupby("k", sort=False)["v"]
        .agg(["sum", "mean"])
    )
    assert got["k"].tolist() == want.index.tolist()
    assert np.allclose(got["sum_v"], want["sum"], rtol=1e-12)
    assert np.allclose(got["mean_v"], want["mean"], rtol=1e-12)


@pytest.mark.parametrize("rows", [30_000, 70_000])
def test_a_non_finite_cell_makes_its_groups_sum_non_finite_and_leaves_the_rest_exact(
    rows: int,
) -> None:
    rng = np.random.default_rng(rows)
    k = rng.integers(0, 4, rows)
    v = _values(rng, rows)
    v[np.flatnonzero(k == 0)[5]] = np.inf
    v[np.flatnonzero(k == 1)[7]] = np.nan
    v[np.flatnonzero(k == 2)[9]] = -np.inf
    v[np.flatnonzero(k == 2)[11]] = np.inf
    out = (
        DataFrame.from_arrow(pa.table({"k": k, "v": v}))
        .lazy()
        .group_by(["k"], "sum:v", "mean:v")
        .collect()
    )
    got = out.to_pandas()
    order = list(dict.fromkeys(k.tolist()))
    assert got["k"].tolist() == order
    for row, g in enumerate(order):
        cells = v[k == g]
        have = got["sum_v"][row]
        if np.isfinite(cells).all():
            assert _close(have, cells)
        elif np.isnan(cells).any() or (np.isposinf(cells).any() and np.isneginf(cells).any()):
            assert np.isnan(have)
        else:
            assert have == cells.sum()


@pytest.mark.parametrize("rows", [30_000, 100_000])
@pytest.mark.parametrize("groups", [2, 100, 3000])
@pytest.mark.parametrize("wide", [False, True])
def test_several_summed_columns_each_fold_as_one_column_does(
    rows: int, groups: int, wide: bool
) -> None:
    rng = np.random.default_rng(rows + groups)
    k = rng.integers(0, groups, rows)
    f1 = _values(rng, rows)
    f2 = _values(rng, rows)
    big = rng.integers(-1000, 1000, rows).astype(np.int64)
    # Group 0's cells go +a, +a, -a, -a: 2a does not fit in int64, but the total does.
    first = np.flatnonzero(k == 0)
    first = first[: first.size // 4 * 4]
    big[first] = np.where(np.arange(first.size) % 4 < 2, 6 * 10**18, -6 * 10**18)
    small = rng.integers(-1000, 1000, rows).astype(np.int64)
    specs = ["sum:big", "sum:f1", "mean:f2", "sum:small"]
    if wide:
        specs += ["mean:big", "sum:f2", "mean:f1", "mean:small"]
    plan = (
        DataFrame.from_arrow(pa.table({"k": k, "big": big, "f1": f1, "f2": f2, "small": small}))
        .lazy()
        .group_by(["k"], *specs)
    )
    order = list(dict.fromkeys(k.tolist()))
    indices = pd.Series(k).groupby(k, sort=False).indices
    for out in (plan.collect(), plan.collect(0), collect_all([plan])[0]):
        got = out.to_pandas().to_dict("list")
        assert got["k"] == order
        for row, g in enumerate(order):
            at = indices[g]
            n = len(at)
            assert got["sum_big"][row] == sum(int(x) for x in big[at])
            assert got["sum_small"][row] == int(small[at].sum())
            assert _close(got["sum_f1"][row], f1[at])
            assert _close(got["mean_f2"][row] * n, f2[at])
            if wide:
                assert _close(got["sum_f2"][row], f2[at])
                assert _close(got["mean_f1"][row] * n, f1[at])
                assert got["mean_small"][row] == pytest.approx(
                    int(small[at].sum()) / n, rel=1e-12, abs=1e-12
                )
