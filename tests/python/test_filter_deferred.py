#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A frame filter that keeps a large share of a large frame hands out
selection views over the kept rows. What the caller sees is the same as a
copy: plain Arrow types, results equal to pandas (a float sum to rounding), and
a frame over NumPy memory that the caller may still write is copied, as
before."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, Series

N = 1 << 17
SELECTION = 3
VIEW = 4


def _table() -> pa.Table:
    rng = np.random.default_rng(7)
    return pa.table(
        {
            "k": pa.array(rng.integers(0, 50, N)),
            "v": pa.array(rng.standard_normal(N) * 1e6),
            "f": pa.array(rng.standard_normal(N).astype(np.float32)),
            "s": pa.array([f"t{i % 97}" for i in range(N)]),
            "n": pa.array([None if i % 11 == 0 else i for i in range(N)], pa.int64()),
        }
    )


def _keep(table: pa.Table, share: int) -> np.ndarray:
    return np.arange(table.num_rows) % share != 0


def _arrow(frame: DataFrame) -> pa.Table:
    """The frame's columns as Arrow, without the kept row labels."""
    table = frame.to_arrow()
    return table.drop_columns([c for c in table.column_names if c.startswith("__index")])


def test_a_filter_keeping_most_rows_returns_views_with_plain_arrow_types() -> None:
    table = _table()
    mask = _keep(table, 2)
    got = DataFrame.from_arrow(table)[Series.from_numpy(mask)]
    assert got["v"].encoding == SELECTION
    out = _arrow(got)
    assert out.schema == table.schema
    assert out.to_pydict() == table.filter(pa.array(mask)).to_pydict()


def test_a_filter_keeping_few_rows_copies() -> None:
    table = _table()
    mask = ~_keep(table, 8)
    got = DataFrame.from_arrow(table)[Series.from_numpy(mask)]
    assert got["v"].encoding != SELECTION
    assert _arrow(got).to_pydict() == table.filter(pa.array(mask)).to_pydict()


def test_a_series_filter_exports_its_plain_type() -> None:
    s = Series.from_arrow(pa.array([1.0, 2.0, 3.0, 4.0]))
    out = s[s > 2].to_arrow()
    assert out.type == pa.float64()
    assert out.to_pylist() == [3.0, 4.0]


def test_an_int64_dictionary_keeps_its_type() -> None:
    idx = pa.array([2, 0, 1, 2], pa.int64())
    arr = pa.DictionaryArray.from_arrays(idx, pa.array(["x", "y", "z"]))
    out = Series.from_arrow(arr).to_arrow()
    assert out.type == arr.type
    assert out.to_pylist() == arr.to_pylist()
    s = Series.from_arrow(arr)
    assert s[1:3].to_arrow().type == arr.type
    assert s[Series.from_numpy(idx.to_numpy() > 0)].to_arrow().type == arr.type


def test_a_frame_over_numpy_memory_does_not_see_later_writes() -> None:
    values = np.arange(N, dtype=np.float64)
    frame = DataFrame.from_numpy({"v": values}, columns=["v"])
    got = frame[Series.from_numpy(np.arange(N) % 2 == 1)]
    assert got["v"].encoding != SELECTION
    values[:] = -1.0
    assert got["v"].to_numpy()[:3].tolist() == [1.0, 3.0, 5.0]


def test_group_by_on_a_filtered_frame_matches_pandas_to_rounding() -> None:
    table = _table()
    mask = _keep(table, 3)
    got = (
        DataFrame.from_arrow(table)[Series.from_numpy(mask)]
        .groupby("k")[["v", "f"]]
        .sum()
        .to_pandas()
        .sort_index()
    )
    kept = table.to_pandas()[mask]
    want = kept.groupby("k")[["v", "f"]].sum().sort_index()
    scale = (
        kept.assign(v=kept["v"].abs(), f=kept["f"].abs().astype(np.float64))
        .groupby("k")[["v", "f"]]
        .sum()
        .sort_index()
    )
    assert np.all(np.abs(got["v"].to_numpy() - want["v"].to_numpy()) <= 1e-12 * scale["v"])
    # A Float32 cell adds in double and rounds once; pandas rounds each add.
    gap = np.abs(got["f"].to_numpy().astype(np.float64) - want["f"].to_numpy().astype(np.float64))
    assert np.all(gap <= 1e-6 * scale["f"])


@pytest.mark.parametrize("op", ["sum", "mean", "min", "max", "count"])
def test_reductions_of_a_filtered_frame_match_pandas(op: str) -> None:
    table = _table()
    mask = _keep(table, 4)
    got = getattr(DataFrame.from_arrow(table)[Series.from_numpy(mask)]["n"], op)()
    want = getattr(table.to_pandas()[mask]["n"], op)()
    assert got == want


def test_a_filter_of_a_filtered_frame_composes() -> None:
    table = _table()
    first = _keep(table, 2)
    frame = DataFrame.from_arrow(table)[Series.from_numpy(first)]
    second = np.arange(len(frame)) % 3 != 0
    got = _arrow(frame[Series.from_numpy(second)])
    want = table.filter(pa.array(first)).filter(pa.array(second))
    assert got.schema == want.schema
    assert got.to_pydict() == want.to_pydict()


def test_a_filter_of_a_small_slice_copies() -> None:
    big = pa.table({"v": pa.array(np.arange(4 * N, dtype=np.float64))})
    part = DataFrame.from_arrow(big).head(N)
    got = part[Series.from_numpy(np.arange(N) % 2 == 0)]
    assert got["v"].encoding != SELECTION
    assert got["v"].to_numpy()[:3].tolist() == [0.0, 2.0, 4.0]


@pytest.mark.parametrize("op", ["sum", "mean", "median"])
def test_group_by_with_null_keys_and_values_on_a_filtered_frame(op: str) -> None:
    # Enough kept rows for the route that groups by row ids.
    rows = 1 << 19
    rng = np.random.default_rng(3)
    table = pa.table(
        {
            "k": pa.array(rng.integers(0, 40, rows), mask=np.arange(rows) % 13 == 0),
            "v": pa.array(rng.standard_normal(rows), mask=np.arange(rows) % 7 == 0),
        }
    )
    mask = np.arange(rows) % 3 != 0
    frame = DataFrame.from_arrow(table)[Series.from_numpy(mask)]
    assert frame["k"].encoding == SELECTION
    assert frame["v"].encoding == SELECTION
    got = getattr(frame.groupby("k", dropna=False, sort=False)["v"], op)().to_pandas()
    kept = table.to_pandas()[mask]
    want = getattr(kept.groupby("k", dropna=False, sort=False)["v"], op)()

    def labels(index: pd.Index) -> list[float | None]:
        return [None if pd.isna(x) else float(x) for x in index]

    assert labels(got.index) == labels(want.index)
    if op == "median":
        assert got.to_numpy().tobytes() == want.to_numpy().tobytes()
        return
    by = kept.assign(a=kept["v"].abs()).groupby("k", dropna=False, sort=False)["a"]
    scale = by.sum().to_numpy()
    if op == "mean":
        scale = scale / np.maximum(by.count().to_numpy(), 1)
    assert np.all(np.abs(got.to_numpy() - want.to_numpy()) <= 1e-12 * scale)


def test_a_pickled_frame_over_numpy_memory_does_not_see_later_writes() -> None:
    import pickle

    values = np.arange(N, dtype=np.float64)
    frame = DataFrame.from_numpy({"v": values}, columns=["v"])
    buffers: list[pickle.PickleBuffer] = []
    back = pickle.loads(
        pickle.dumps(frame, protocol=5, buffer_callback=buffers.append), buffers=buffers
    )
    got = back[Series.from_numpy(np.arange(N) % 2 == 1)]
    assert got["v"].encoding != SELECTION
    values[:] = -1.0
    assert got["v"].to_numpy()[:3].tolist() == [1.0, 3.0, 5.0]


def test_hash_partition_of_a_filtered_frame() -> None:
    table = _table()
    mask = _keep(table, 2)
    frame = DataFrame.from_arrow(table)[Series.from_numpy(mask)]
    assert frame["k"].encoding == SELECTION
    parts = frame.hash_partition("k", 4)
    plain = DataFrame.from_arrow(table.filter(pa.array(mask)))
    want = plain.hash_partition("k", 4)
    assert [len(p) for p in parts] == [len(p) for p in want]
    for p, w in zip(parts, want):
        assert _arrow(p).to_pydict() == _arrow(w).to_pydict()


@pytest.mark.parametrize("kind", [pa.string(), pa.string_view()])
def test_a_filtered_text_column_is_a_view_and_keeps_its_type(kind: pa.DataType) -> None:
    words = [None if i % 17 == 0 else f"path/to/file_{i % 997:04d}.dat" for i in range(N)]
    table = pa.table({"s": pa.array(words, kind), "v": pa.array(np.arange(N, dtype=np.float64))})
    mask = _keep(table, 2)
    kept = [w for w, m in zip(words, mask) if m]
    frame = DataFrame.from_arrow(table)
    got = frame[Series.from_numpy(mask)]
    if frame["s"].encoding == VIEW:
        assert got["s"].encoding == SELECTION
    out = _arrow(got)
    assert out.schema == table.schema
    assert out["s"].to_pylist() == kept
    assert got["s"].null_count == sum(w is None for w in kept)
    assert got["s"].to_arrow().to_pylist() == kept


def test_group_by_a_filtered_text_key_equals_the_copied_frame() -> None:
    table = _table()
    mask = _keep(table, 3)
    view = DataFrame.from_arrow(table)[Series.from_numpy(mask)]
    copy = DataFrame.from_arrow(table.filter(pa.array(mask)))
    assert view["s"].encoding == SELECTION
    got = view.groupby("s")["v"].sum().to_pandas()
    want = copy.groupby("s")["v"].sum().to_pandas()
    assert got.index.tolist() == want.index.tolist()
    assert got.to_numpy().tobytes() == want.to_numpy().tobytes()


def test_a_slice_and_a_second_filter_of_a_filtered_text_view() -> None:
    words = [None if i % 17 == 0 else f"w{i % 997}" for i in range(N)]
    table = pa.table({"s": pa.array(words, pa.string_view())})
    first = _keep(table, 2)
    frame = DataFrame.from_arrow(table)[Series.from_numpy(first)]
    kept = [w for w, m in zip(words, first) if m]
    part = frame["s"][100:200]
    assert part.to_arrow().type == pa.string_view()
    assert part.to_arrow().to_pylist() == kept[100:200]
    second = np.arange(len(kept)) % 3 != 0
    again = frame[Series.from_numpy(second)]
    assert _arrow(again)["s"].to_pylist() == [w for w, m in zip(kept, second) if m]


@pytest.mark.parametrize("op", ["sum", "median"])
def test_group_by_two_keys_on_a_large_filtered_frame_equals_the_copied_frame(op: str) -> None:
    rows = 1 << 19
    rng = np.random.default_rng(5)
    table = pa.table(
        {
            "a": pa.array(rng.integers(0, 30, rows), mask=np.arange(rows) % 11 == 0),
            "b": pa.array(rng.integers(0, 7, rows, dtype=np.int32)),
            "v": pa.array(rng.standard_normal(rows), mask=np.arange(rows) % 5 == 0),
        }
    )
    mask = np.arange(rows) % 3 != 0
    view = DataFrame.from_arrow(table)[Series.from_numpy(mask)]
    copy = DataFrame.from_arrow(table.filter(pa.array(mask)))
    assert view["a"].encoding == SELECTION
    got = getattr(view.groupby(["a", "b"], dropna=False, sort=False)["v"], op)().to_pandas()
    want = getattr(copy.groupby(["a", "b"], dropna=False, sort=False)["v"], op)().to_pandas()
    assert got.index.tolist() == want.index.tolist() or str(got.index) == str(want.index)
    assert got.to_numpy().tobytes() == want.to_numpy().tobytes()


def test_a_join_on_a_filtered_text_key_equals_the_copied_frame() -> None:
    table = _table()
    mask = _keep(table, 2)
    right = DataFrame.from_arrow(
        pa.table({"s": pa.array([f"t{i}" for i in range(0, 97, 2)]), "w": pa.array(range(49))})
    )
    view = DataFrame.from_arrow(table)[Series.from_numpy(mask)]
    copy = DataFrame.from_arrow(table.filter(pa.array(mask)))
    assert view["s"].encoding == SELECTION
    got = _arrow(view.merge(right, on="s"))
    want = _arrow(copy.merge(right, on="s"))
    assert got.schema == want.schema
    assert got.to_pydict() == want.to_pydict()
