#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Integer means by an integer key of a short range, read from the key itself,
match pandas to 1e-12: with nulls, through a filter, next to a Float64 mean and
with values too big for the exact integer sum, where the mean divides the exact
integer sum and pandas' float sum rounds."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame

ROWS = 400_000  # past the row count the range route starts at


def _frame(kind: str) -> pd.DataFrame:
    rng = np.random.default_rng(7)
    p = pd.DataFrame(
        {
            # Key 50 never shows: a gap in the range.
            "k": np.where((k := rng.integers(1, 101, ROWS)) == 50, 51, k),
            "a": rng.integers(1, 6, ROWS).astype(np.int8),
            "b": rng.integers(-(10**6), 10**6, ROWS),
            "x": np.round(rng.random(ROWS) * 100, 6),
        }
    )
    if kind == "nulls":
        p["b"] = pd.array(p["b"], dtype="Int64")
        p.loc[rng.integers(0, ROWS, 500), "b"] = pd.NA
    if kind == "huge":
        p["b"] = rng.integers(2**61, 2**62, ROWS)
    return p


@pytest.mark.parametrize("kind", ["plain", "nulls", "huge"])
@pytest.mark.parametrize("with_float", [False, True])
@pytest.mark.parametrize("filtered", [False, True])
def test_int_means_by_short_key_match_pandas(kind: str, with_float: bool, filtered: bool) -> None:
    p = _frame(kind)
    aggs = {"a": "mean", "b": "mean"}
    if with_float:
        aggs["x"] = "mean"
    f = DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
    if filtered:
        f = f[f["x"] > 30.0]
        p = p[p["x"] > 30.0]
    want = p.groupby("k", sort=False).agg(aggs)
    got = f.groupby("k", sort=False).agg(aggs).to_pandas()
    assert list(got.index) == list(want.index)
    for c in aggs:
        np.testing.assert_allclose(got[c], want[c], rtol=1e-12, atol=1e-9, err_msg=c)


@pytest.mark.parametrize("filtered", [False, True])
def test_int_means_with_a_null_key_and_huge_unsigned_values_match_pandas(filtered: bool) -> None:
    # A null key shows up before some present keys and stays its own group;
    # UInt64 values above 2^63 pass the exact integer sum.
    rng = np.random.default_rng(17)
    k = pd.array(rng.integers(1, 101, ROWS), dtype="Int64")
    k[3] = pd.NA
    k[rng.integers(0, ROWS, 300)] = pd.NA
    p = pd.DataFrame(
        {
            "k": k,
            "u": rng.integers(2**63, 2**64 - 1, ROWS, dtype=np.uint64),
            "a": rng.integers(1, 6, ROWS),
            "x": rng.random(ROWS),
        }
    )
    f = DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
    if filtered:
        f = f[f["x"] > 0.3]
        p = p[p["x"] > 0.3]
    aggs = {"u": "mean", "a": "mean"}
    want = p.groupby("k", sort=False, dropna=False).agg(aggs)
    got = f.groupby("k", sort=False, dropna=False).agg(aggs).to_pandas()
    sizes = p.groupby("k", sort=False, dropna=False).agg(n=("a", "size"), m=("a", "mean"))
    got_sizes = (
        f.groupby("k", sort=False, dropna=False).agg(n=("a", "size"), m=("a", "mean")).to_pandas()
    )
    assert got_sizes["n"].tolist() == sizes["n"].tolist()
    np.testing.assert_allclose(got_sizes["m"], sizes["m"], rtol=1e-12, atol=1e-9)
    assert len(got) == len(want)
    assert [None if pd.isna(x) else x for x in got.index] == [
        None if pd.isna(x) else x for x in want.index
    ]
    for c in aggs:
        np.testing.assert_allclose(got[c], want[c], rtol=1e-12, atol=1e-9, err_msg=c)


@pytest.mark.parametrize("huge", [False, True])
def test_int_means_by_a_wide_key_range_match_pandas(huge: bool) -> None:
    # Keys over thousands of values make the per-part sum tables large, so
    # the magnitudes are checked first: small values pass, huge ones fall back.
    rows = 600_000
    rng = np.random.default_rng(23)
    p = pd.DataFrame(
        {
            "k": rng.integers(0, 5_000, rows),
            "b": rng.integers(2**62, 2**63 - 1, rows) if huge else rng.integers(-1000, 1000, rows),
        }
    )
    want = p.groupby("k", sort=False).agg({"b": "mean"})
    got = (
        DataFrame.from_arrow(pa.Table.from_pandas(p, preserve_index=False))
        .groupby("k", sort=False)
        .agg({"b": "mean"})
        .to_pandas()
    )
    assert list(got.index) == list(want.index)
    np.testing.assert_allclose(got["b"], want["b"], rtol=1e-12, atol=1e-9)
