# SPDX-License-Identifier: MIT
"""Reductions and scans at the limits of a type give the pandas numbers: 64-bit
integers whose sum wraps, integers past 2**53, Bool columns, infinities, NaN."""

import math

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame, Series, col

I64 = np.iinfo(np.int64)
U64 = np.iinfo(np.uint64)
T = 1700000000000000000
INF = math.inf
NAN = math.nan


def _pair(values, dtype):
    x = np.array(values, dtype=dtype)
    return Series.from_numpy(x), pd.Series(x)


def _same(got, want):
    got = [NAN if v is None else v for v in got]
    np.testing.assert_array_equal(np.array(got, dtype=float), np.array(want, dtype=float))


@pytest.mark.parametrize(
    ("values", "dtype"),
    [
        ([I64.max] * 3, np.int64),
        ([I64.min] * 2, np.int64),
        ([T] * 20, np.int64),
        ([U64.max, U64.max], np.uint64),
    ],
)
def test_mean_of_a_sum_past_64_bits(values, dtype):
    s, p = _pair(values, dtype)
    assert s.mean() == p.mean()
    f = DataFrame({"k": [1] * len(values), "v": s})
    assert f.lazy().select(col("v").mean().alias("v")).collect()["v"].to_list() == [p.mean()]
    assert f.group_by("k").mean()["v"].to_list() == [p.mean()]


@pytest.mark.parametrize("n", [1, 2, 65_537, 200_003])
@pytest.mark.parametrize("dtype", [np.int64, np.uint64])
def test_mean_of_random_wide_integers_is_exact(n, dtype):
    info = np.iinfo(dtype)
    cells = np.random.default_rng(n).integers(info.min, info.max, n, dtype, endpoint=True)
    # Python divides two integers of any size and rounds once.
    assert Series.from_numpy(cells).mean() == sum(cells.tolist()) / n
    rows = [None if i % 3 == 1 else v for i, v in enumerate(cells.tolist())]
    kept = [v for v in rows if v is not None]
    assert Series(rows, dtype=str(np.dtype(dtype))).mean() == sum(kept) / len(kept)


@pytest.mark.parametrize("values", [[True, False, True], [False, True], [True, True], [True], []])
def test_bool_spread_and_product(values):
    s, p = _pair(values, bool)
    for name in ("std", "var", "sem", "skew"):
        want = getattr(p, name)()
        got = getattr(s, name)()
        assert (NAN if got is None else got) == pytest.approx(want, nan_ok=True), name
    assert s.product() == p.prod()


@pytest.mark.parametrize("method", ["average", "min", "max", "dense", "first"])
@pytest.mark.parametrize("ascending", [True, False])
def test_rank_of_integers_past_2_53(method, ascending):
    ours = "ordinal" if method == "first" else method
    rng = np.random.default_rng(3)
    for base, dtype in ((T, np.int64), (I64.min, np.int64), (U64.max - 40, np.uint64)):
        s, p = _pair([base + int(d) for d in rng.integers(0, 40, 200)], dtype)
        want = p.rank(method=method, ascending=ascending).tolist()
        assert s.rank(ours, descending=not ascending).to_list() == want
        f = DataFrame({"k": [1] * len(p), "v": s})
        assert f.group_by("k").rank(method=method, ascending=ascending)["v"].to_list() == want


@pytest.mark.parametrize("q", [0.0, 0.25, 0.5, 0.75, 1.0])
def test_quantile_of_integers_at_the_limits(q):
    for values, dtype in (
        ([I64.max, I64.max - 1, I64.max - 4096, I64.max - 9, I64.max], np.int64),
        ([I64.min, I64.min + 1, I64.min + 4096, I64.min + 9, I64.min], np.int64),
        ([U64.max, U64.max - 1, U64.max - 8192, 7, 0], np.uint64),
    ):
        s, _ = _pair(values, dtype)
        # Five values put each of these quantiles on a row.
        assert s.quantile(q) == float(sorted(values)[int(q * 4)])


@pytest.mark.parametrize("dtype", [np.float64, np.float32, np.float16])
@pytest.mark.parametrize("op", ["cummax", "cummin"])
@pytest.mark.parametrize(
    "values",
    [
        [-INF, -INF, 1, 2],
        [INF, INF, 2, 1],
        [-INF],
        [INF],
        [NAN, 1, 2, 1],
        [NAN, -INF, 1],
        [1, NAN, 3, NAN, 2, NAN],
        [NAN, NAN],
    ],
)
def test_running_extreme_of_infinity_and_nan(values, op, dtype):
    s, p = _pair(values, dtype)
    # A NaN after the first number repeats the extreme, as in Polars; pandas keeps it.
    want = getattr(p, op)().astype(np.float64).ffill()
    _same(getattr(s, op)().to_list(), want)
    f = DataFrame({"v": s}).lazy().with_columns(getattr(col("v"), op)().alias("v"))
    _same(f.collect()["v"].to_list(), want)


def test_expanding_extreme_repeats_the_last_value_over_nan():
    s, p = _pair([2, NAN, 1, 3, NAN], np.float64)
    _same(s.expanding().min().to_list(), p.expanding().min())
    _same(s.expanding().max().to_list(), p.expanding().max())
