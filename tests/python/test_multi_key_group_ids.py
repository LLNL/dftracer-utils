#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A group-by over several keys of a long frame, where the pairs of key ids
are numbered in parallel parts, gives the groups pandas gives, in first-seen
order, with each group's Float64 sum to 1e-12 of its magnitude and its row
count."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, Series

ROWS = 600_000  # past the row count the parallel pair numbering starts at


def _frame(distinct: int, nulls: bool) -> pd.DataFrame:
    rng = np.random.default_rng(distinct)
    a = rng.integers(0, 100, ROWS)
    names = np.array([f"id{x:07d}" for x in range(distinct)], dtype=object)
    b = names[rng.integers(0, distinct, ROWS)]
    c = rng.integers(0, distinct, ROWS)
    v = rng.standard_normal(ROWS) * 10.0 ** rng.integers(-6, 7, ROWS)
    f = pd.DataFrame({"a": a, "b": b, "c": c, "v": v})
    if nulls:
        f.loc[rng.integers(0, ROWS, 500), "b"] = None
        f.loc[rng.integers(0, ROWS, 500), "v"] = np.nan
    return f


def _keys(index: pd.Index) -> list:
    # pandas 2 can give pd.NA for a null key, which no == compares.
    return [
        index.get_level_values(i).to_numpy(dtype=object, na_value=None).tolist()
        for i in range(index.nlevels)
    ]


def _bits(x: np.ndarray) -> np.ndarray:
    return np.asarray(x, dtype=np.float64).view(np.int64)


def _sums_close(got, want, p: pd.DataFrame, keys, **by) -> None:
    """Each group's sum is within 1e-12 of the sum of its cells' magnitudes."""
    scale = p.assign(mag=p["v"].abs()).groupby(keys, sort=False, **by)["mag"].sum().to_numpy()
    gap = np.abs(np.asarray(got, dtype=np.float64) - np.asarray(want, dtype=np.float64))
    assert np.all(gap <= 1e-12 * scale)


@pytest.mark.parametrize("distinct", [5_000, 300_000])
@pytest.mark.parametrize("nulls", [False, True])
def test_sum_and_size_by_three_keys_match_pandas(distinct: int, nulls: bool) -> None:
    p = _frame(distinct, nulls)
    want = p.groupby(["a", "b", "c"], sort=False, dropna=False).agg(s=("v", "sum"), n=("v", "size"))
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .groupby(["a", "b", "c"], sort=False, dropna=False)
        .agg(s=("v", "sum"), n=("v", "size"))
        .to_pandas()
    )
    assert len(got) == len(want)
    assert _keys(got.index) == _keys(want.index)
    _sums_close(got["s"], want["s"], p, ["a", "b", "c"], dropna=False)
    assert got["n"].tolist() == want["n"].tolist()


def test_sum_alone_by_keys_that_split_every_row_matches_pandas() -> None:
    p = _frame(300_000, False)
    p["d"] = np.arange(ROWS)[::-1]
    want = p.groupby(["b", "a", "d"], sort=False)["v"].sum()
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .groupby(["b", "a", "d"], sort=False)["v"]
        .sum()
        .to_pandas()
    )
    assert _keys(got.index) == _keys(want.index)
    _sums_close(got, want, p, ["b", "a", "d"])


@pytest.mark.parametrize("long_tail", [False, True])
def test_text_key_of_many_short_values_groups_in_first_seen_order(long_tail: bool) -> None:
    # Many distinct short values take the split by hash; a longer value
    # late in the column sends the whole column back to the plain route.
    p = _frame(300_000, True)
    if long_tail:
        p.loc[ROWS - 7, "b"] = "a value longer than sixteen bytes"
    want = p.groupby("b", sort=False, dropna=False).agg(s=("v", "sum"), n=("v", "size"))
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .groupby("b", sort=False, dropna=False)
        .agg(s=("v", "sum"), n=("v", "size"))
        .to_pandas()
    )
    assert _keys(got.index) == _keys(want.index)
    _sums_close(got["s"], want["s"], p, "b", dropna=False)
    assert got["n"].tolist() == want["n"].tolist()


def test_row_numbers_of_two_keys_follow_first_seen_order() -> None:
    # The numbering unstack uses: the pairs of a long frame, numbered on
    # every thread, still take their numbers in the order rows first show
    # them, and each number's first row is that pair's first row.
    from dftracer.utils import dftracer_utils_ext as _ext

    rng = np.random.default_rng(11)
    a = rng.integers(0, 300, ROWS)
    b = rng.integers(0, 300, ROWS)
    ids, first = _ext._number_rows([Series.from_numpy(a), Series.from_numpy(b)], False)
    codes, _ = pd.factorize(pd.MultiIndex.from_arrays([a, b]))
    assert ids.to_numpy().tolist() == codes.tolist()
    want_first = np.unique(codes, return_index=True)[1]
    assert first.to_numpy().tolist() == want_first.tolist()


@pytest.mark.parametrize("dropna", [False, True])
def test_mean_and_size_by_five_keys_match_pandas(dropna: bool) -> None:
    # Two keys whose pairs outnumber the rows but still repeat, so the next
    # two keys join one 128-bit pass and split them; the fifth key then
    # combines with that result.
    p = _frame(800, True)
    rng = np.random.default_rng(5)
    p["d"] = rng.integers(0, 50, ROWS)
    p["e"] = rng.integers(-3, 3, ROWS)
    p["i"] = rng.integers(-(10**6), 10**6, ROWS)
    keys = ["b", "c", "d", "e", "a"]
    want = p.groupby(keys, sort=False, dropna=dropna).agg(m=("i", "mean"), n=("i", "size"))
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .groupby(keys, sort=False, dropna=dropna)
        .agg(m=("i", "mean"), n=("i", "size"))
        .to_pandas()
    )
    assert len(got) == len(want)
    assert _keys(got.index) == _keys(want.index)
    assert np.array_equal(_bits(got["m"]), _bits(want["m"]))
    assert got["n"].tolist() == want["n"].tolist()


def test_drop_duplicates_of_two_keys_keeps_the_first_rows() -> None:
    # The rows of a long frame, numbered by key pair on every thread, keep
    # each pair's first row in row order.
    rng = np.random.default_rng(13)
    names = np.array([f"id{x:05d}" for x in range(2_000)], dtype=object)
    p = pd.DataFrame(
        {
            "a": rng.integers(0, 2_000, ROWS),
            "b": names[rng.integers(0, 2_000, ROWS)],
            "v": np.arange(ROWS),
        }
    )
    want = p.drop_duplicates(["a", "b"])
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .drop_duplicates(["a", "b"])
        .to_pandas()
    )
    assert got["v"].tolist() == want["v"].tolist()
