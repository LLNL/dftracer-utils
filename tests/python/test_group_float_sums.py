#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""A Float64 group sum and mean add with plain adds, in an order fixed by the
frame, through every key form the row-id driver takes: they agree with pandas
to 1e-12 of the group's total magnitude, not to the bit, and the same input
gives the same bits on every run and every thread count."""

import json
import math
import os
import subprocess
import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, col

ROWS = 400_000
REL = 1e-12


def _values(rng: np.random.Generator) -> np.ndarray:
    v = rng.standard_normal(ROWS) * 10.0 ** rng.integers(-8, 9, ROWS)
    v[rng.integers(0, ROWS, 50)] = -0.0
    return v


def _close(got, want, scale) -> None:
    """|got - want| <= REL * scale, where scale is the group's sum of |cell|."""
    g = np.asarray(got, dtype=np.float64)
    w = np.asarray(want, dtype=np.float64)
    s = np.asarray(scale, dtype=np.float64)
    assert g.shape == w.shape
    assert np.all(np.abs(g - w) <= REL * s), float(np.max(np.abs(g - w) / np.maximum(s, 1e-300)))


@pytest.mark.parametrize("groups", [1, 7, 1000, 50_000])
@pytest.mark.parametrize("key", ["int", "text"])
def test_sum_and_mean_match_pandas_to_rounding(groups: int, key: str) -> None:
    rng = np.random.default_rng(groups)
    k = rng.integers(0, groups, ROWS)
    keys = k if key == "int" else np.array([f"key{x:06d}" for x in k])
    v = _values(rng)
    ours = DataFrame.from_arrow(pa.table({"k": keys, "v": v}))
    frame = pd.DataFrame({"k": keys, "v": v})
    want = frame.groupby("k")["v"].agg(["sum", "mean"])
    scale = frame.assign(a=np.abs(v)).groupby("k")["a"].sum()
    got = ours.groupby("k")["v"].agg(["sum", "mean"]).to_pandas()
    assert list(got.index) == list(want.index)
    counts = frame.groupby("k")["v"].count().to_numpy()
    _close(got["sum"], want["sum"], scale)
    _close(got["mean"], want["mean"], scale / counts)


def test_nulls_count_out_of_the_mean_and_an_empty_group_sums_to_zero() -> None:
    rng = np.random.default_rng(3)
    k = np.repeat(np.arange(4), ROWS // 4)
    v = pa.array(_values(rng), mask=(k == 3) | (rng.random(ROWS) < 0.1))
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v}))
    out = ours.lazy().group_by(["k"], "sum:v", "mean:v").collect().to_arrow().to_pydict()
    p = pd.DataFrame({"k": k, "v": v.to_numpy(zero_copy_only=False)})
    want = p.groupby("k")["v"].agg(["sum", "mean"])
    assert out["sum_v"][3] == 0.0 and out["mean_v"][3] is None
    for g in range(3):
        assert out["sum_v"][g] == pytest.approx(want["sum"][g], rel=1e-14)
        assert out["mean_v"][g] == pytest.approx(want["mean"][g], rel=1e-14)


_LAZY_SUMS = """
import json
import numpy as np, pyarrow as pa
from dftracer.utils import DataFrame, col
rng = np.random.default_rng(5)
rows = 1_200_000
k = rng.integers(0, 3000, rows)
v = rng.standard_normal(rows) * 10.0 ** rng.integers(-8, 9, rows)
w = rng.random(rows)
if TEXT_KEY:
    k = np.char.add("p", k.astype(str))
frame = DataFrame.from_arrow(pa.table({"k": k, "v": v, "w": w}))
out = frame.lazy()
if FILTERED:
    out = out.filter(col("w") < 0.5)
out = out.group_by(["k"], "sum:v", "mean:v").collect().to_arrow().to_pydict()
print(json.dumps([out["k"], [x.hex() for x in out["sum_v"]], [x.hex() for x in out["mean_v"]]]))
"""


def _run_lazy_sums(threads: str, filtered: bool, text_key: bool) -> list:
    env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
    done = subprocess.run(
        [sys.executable, "-c", f"FILTERED = {filtered}\nTEXT_KEY = {text_key}\n" + _LAZY_SUMS],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(done.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("text_key", [False, True])
@pytest.mark.parametrize("filtered", [False, True])
def test_lazy_float_sums_have_the_same_bits_on_every_run_and_thread_count(
    filtered: bool, text_key: bool
) -> None:
    # Two runs at one thread count, and a run at another: the same bits.
    runs = [
        _run_lazy_sums("4", filtered, text_key),
        _run_lazy_sums("4", filtered, text_key),
        _run_lazy_sums("1", filtered, text_key),
    ]
    assert runs[0] == runs[1]
    assert runs[0] == runs[2]


@pytest.mark.parametrize("rows", [60_000, 200_000, 1_000_000])
@pytest.mark.parametrize("groups", [2, 100, 10_000])
def test_a_repeated_float_group_sum_gives_the_same_bits(rows: int, groups: int) -> None:
    rng = np.random.default_rng(rows + groups)
    k = rng.integers(0, groups, rows)
    v = rng.standard_normal(rows) * 10.0 ** rng.integers(-8, 9, rows)
    frame = DataFrame.from_arrow(pa.table({"k": k, "v": v}))

    def bits() -> tuple:
        eager = frame.groupby("k")["v"].agg(["sum", "mean"]).to_pandas()
        lazy = frame.lazy().group_by(["k"], "sum:v", "mean:v").collect().to_pandas()
        return (
            eager.index.tolist(),
            eager["sum"].to_numpy().tobytes(),
            eager["mean"].to_numpy().tobytes(),
            lazy["sum_v"].to_numpy().tobytes(),
            lazy["mean_v"].to_numpy().tobytes(),
        )

    first = bits()
    for _ in range(3):
        assert bits() == first


@pytest.mark.parametrize("route", ["eager", "lazy", "lazy_batch"])
@pytest.mark.parametrize(
    "rows,groups",
    [(40_000, 2), (200_000, 100), (1_000_000, 10_000)],
)
def test_cancelling_cells_keep_the_sum_within_the_rounding_bound(
    route: str, rows: int, groups: int
) -> None:
    # Each group's rows come in threes: +1e12, a small cell, -1e12. The big cells
    # cancel exactly, so the exact sum is the sum of the small cells, which
    # math.fsum gives. Plain adds round each small cell once to the ulp of the
    # running sum, which no route lets pass 4e12 in a chunk, a lane or a group's
    # block; the chunk, lane and block sums merge at most 256 times, each at most
    # 64e12. So the error of a group of `cells` cells is at most
    # (cells * 4e12 + 256 * 64e12) * 2^-53.
    rng = np.random.default_rng(rows + groups)
    triples = rows // 3
    rows = triples * 3
    keys = np.repeat(rng.integers(0, groups, triples), 3)
    cells = np.empty(rows)
    cells[0::3] = 1e12
    cells[1::3] = rng.random(triples)
    cells[2::3] = -1e12
    frame = DataFrame.from_arrow(pa.table({"k": keys, "v": cells}))
    if route == "eager":
        got = frame.groupby("k")["v"].agg(["sum", "mean"]).to_pandas()
        sums, means = got["sum"], got["mean"]
    else:
        plan = frame.lazy().group_by(["k"], "sum:v", "mean:v")
        out = (plan.collect() if route == "lazy" else plan.collect(4096)).to_pandas()
        out = out.set_index("k")
        sums, means = out["sum_v"], out["mean_v"]
    for g in np.unique(keys):
        at = cells[keys == g]
        exact = math.fsum(at.tolist())
        bound = (at.size * 4e12 + 256 * 64e12) * 2.0**-53
        assert abs(sums[g] - exact) <= bound, (g, sums[g], exact, bound)
        assert abs(means[g] - exact / at.size) <= bound / at.size


@pytest.mark.parametrize("groups", [2, 100, 10_000])
def test_whole_number_floats_and_integers_sum_exactly(groups: int) -> None:
    # Whole numbers below 2^53 add exactly in any order, so every route agrees
    # with the exact sum to the bit, and an integer sum is exact too.
    rows = 600_000
    rng = np.random.default_rng(groups)
    k = rng.integers(0, groups, rows)
    whole = rng.integers(-(10**6), 10**6, rows)
    frame = DataFrame.from_arrow(pa.table({"k": k, "f": whole.astype(np.float64), "i": whole}))
    want = pd.DataFrame({"k": k, "f": whole, "i": whole}).groupby("k")[["f", "i"]].sum()
    eager = frame.groupby("k")[["f", "i"]].sum().to_pandas().sort_index()
    lazy = frame.lazy().group_by(["k"], "sum:f", "sum:i").collect().to_pandas().set_index("k")
    lazy = lazy.sort_index()
    assert eager["f"].to_numpy().tobytes() == want["f"].to_numpy().astype(np.float64).tobytes()
    assert lazy["sum_f"].to_numpy().tobytes() == want["f"].to_numpy().astype(np.float64).tobytes()
    assert eager["i"].tolist() == want["i"].tolist()
    assert lazy["sum_i"].tolist() == want["i"].tolist()


@pytest.mark.parametrize("scale", [5, 1 << 50])
@pytest.mark.parametrize("dtype", [np.int64, np.int32, np.uint16])
def test_integer_means_are_the_exact_integer_sum_over_the_count(scale: int, dtype: type) -> None:
    # Values near 2^50 pass 2^53 in a group: the mean still divides the exact
    # integer sum and rounds once, as the drivers add integers exactly.
    rng = np.random.default_rng(scale % 97)
    top = min(scale, np.iinfo(dtype).max)
    v = rng.integers(-top if np.issubdtype(dtype, np.signedinteger) else 0, top, ROWS)
    v = v.astype(dtype)
    k = rng.integers(0, 100, ROWS)
    nulls = rng.random(ROWS) < 0.05
    ours = DataFrame.from_arrow(
        pa.table({"k": k, "v": pa.array(v, mask=nulls), "f": rng.random(ROWS)})
    )
    kept = ~nulls
    isum = pd.Series(v[kept].astype(np.int64)).groupby(k[kept]).sum()
    cnt = pd.Series(v[kept]).groupby(k[kept]).count()
    want = np.array([int(s) / int(c) for s, c in zip(isum, cnt)])
    got = ours.groupby("k").agg({"v": "mean", "f": "mean"}).to_pandas()["v"]
    assert list(got.index) == list(isum.index)
    assert got.to_numpy().tobytes() == want.tobytes()


@pytest.mark.parametrize(
    "dtype,top",
    [
        (np.int8, 127),
        (np.uint64, 1 << 20),
        # The exact sum's bound is the largest magnitude times the rows:
        # 2^53 / ROWS just fits, twice that takes the drivers' integer sum.
        (np.int64, (1 << 53) // ROWS),
        (np.int64, 2 * ((1 << 53) // ROWS)),
        (np.uint64, 2 * ((1 << 53) // ROWS)),
    ],
)
def test_integer_means_equal_the_exact_mean_of_the_integer_column(dtype: type, top: int) -> None:
    rng = np.random.default_rng(top % 1009)
    low = -top if np.issubdtype(dtype, np.signedinteger) else 0
    v = rng.integers(low, top, ROWS, endpoint=True).astype(dtype)
    k = rng.integers(0, 37, ROWS)
    isum = pd.Series(v.astype(np.int64)).groupby(k).sum()
    cnt = pd.Series(v).groupby(k).count()
    want = np.array([int(s) / int(c) for s, c in zip(isum, cnt)])
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v, "f": rng.random(ROWS)}))
    got = ours.groupby("k").agg({"v": "mean", "f": "mean"}).to_pandas()["v"]
    assert list(got.index) == list(isum.index)
    assert got.to_numpy().tobytes() == want.tobytes()


def _group_scale(p: pd.DataFrame, **by) -> pd.DataFrame:
    return p.assign(av=p["v"].abs(), aw=p["w"].abs()).groupby("k", **by)[["av", "aw"]].sum()


# More rows than one block of the blocked fold (1 << 20), so groups carry
# their sums across blocks and some groups first show up in a later block.
LONG = (1 << 21) + 12_345


@pytest.mark.parametrize("dtype", [np.int64, np.int32, np.int16])
@pytest.mark.parametrize("dropna", [False, True])
@pytest.mark.parametrize("filtered", [False, True])
def test_long_int_key_sums_match_pandas_in_first_seen_order(
    filtered: bool, dropna: bool, dtype: type
) -> None:
    rng = np.random.default_rng(11)
    k = rng.integers(0, 3000, LONG)
    # Ids that only the last block holds, past the others and below them.
    k[-5000:] = rng.integers(-40, -1, 5000)
    k[-100:] = 5000
    k = k.astype(dtype)
    v = _values(np.random.default_rng(12)).repeat(LONG // ROWS + 1)[:LONG]
    w = rng.standard_normal(LONG)
    key_null = rng.random(LONG) < 0.01
    val_null = rng.random(LONG) < 0.05
    t = pa.table(
        {
            "k": pa.array(k, mask=key_null),
            "v": pa.array(v, mask=val_null),
            "w": w,
            "keep": rng.random(LONG) < 0.7,
        }
    )
    p = t.to_pandas()
    ours = DataFrame.from_arrow(t)
    if filtered:
        ours = ours[ours["keep"]]
        p = p[p["keep"]]
    for sort in (True, False):
        got = (
            ours.groupby("k", sort=sort, dropna=dropna)[["v", "w"]].agg(["sum", "mean"]).to_pandas()
        )
        want = p.groupby("k", sort=sort, dropna=dropna)[["v", "w"]].agg(["sum", "mean"])
        assert list(got.index.astype("float64")) == pytest.approx(
            list(want.index.astype("float64")), nan_ok=True
        )
        scale = _group_scale(p, sort=sort, dropna=dropna)
        counts = p.groupby("k", sort=sort, dropna=dropna)[["v", "w"]].count()
        for name, agg in want.columns:
            s = scale["av" if name == "v" else "aw"].to_numpy()
            if agg == "mean":
                s = s / np.maximum(counts[name].to_numpy(), 1)
            _close(
                got[f"{name}_{agg}"].to_numpy(dtype=np.float64, na_value=np.nan),
                want[(name, agg)],
                s,
            )


@pytest.mark.parametrize("key", ["text", "int_mean"])
def test_long_id_buffer_route_matches_pandas(key: str) -> None:
    # The id-buffer route of the blocked fold over more than one block: a
    # text key, and an integer mean too large for the exact integer sum.
    rng = np.random.default_rng(21)
    k = rng.integers(0, 2000, LONG)
    k[-300:] = 2500
    if key == "text":
        keys = np.array([f"key{x:05d}" for x in range(2501)])[k]
        v = rng.standard_normal(LONG) * 1e6
    else:
        keys = k
        v = rng.integers(-(1 << 50), 1 << 50, LONG)
    t = pa.table({"k": keys, "v": v})
    p = t.to_pandas()
    want = p.groupby("k", sort=False)["v"].agg(["sum", "mean"])
    got = DataFrame.from_arrow(t).groupby("k", sort=False)["v"].agg(["sum", "mean"]).to_pandas()
    assert list(got.index) == list(want.index)
    scale = p.assign(a=p["v"].abs().astype(np.float64)).groupby("k", sort=False)["a"].sum()
    counts = p.groupby("k", sort=False)["v"].count().to_numpy()
    cols = ["mean"] if key == "int_mean" else ["sum", "mean"]
    for name in cols:
        _close(got[name], want[name], scale if name == "sum" else scale / counts)


@pytest.mark.parametrize("rows", [1000, 30_000, 100_000])
def test_a_lone_float_sum_of_a_short_frame_matches_pandas_to_rounding(rows: int) -> None:
    # One summed column takes its own fast fold, apart from the shared one.
    rng = np.random.default_rng(rows)
    k = rng.integers(0, 50, rows)
    v = rng.standard_normal(rows) * 1e6
    v[rng.integers(0, rows, 5)] = -0.0
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v}))
    frame = pd.DataFrame({"k": k, "v": v})
    want = frame.groupby("k")["v"].sum().to_numpy()
    scale = frame.assign(a=np.abs(v)).groupby("k")["a"].sum().to_numpy()
    got = ours.groupby("k")["v"].sum().to_pandas().sort_index().to_numpy()
    lazy = ours.lazy().group_by("k", "sum:v").collect().to_pandas().sort_values("k")
    _close(got, want, scale)
    _close(lazy["sum_v"].to_numpy(), want, scale)


@pytest.mark.parametrize("rows", [1000, 30_000, 100_000, 300_000])
def test_a_group_of_negative_zeros_sums_to_positive_zero(rows: int) -> None:
    # A float sum starts from 0.0, so the sum of -0.0 cells is +0.0, as pandas'.
    rng = np.random.default_rng(rows)
    k = rng.integers(0, 50, rows)
    v = rng.standard_normal(rows)
    k[:3] = 99
    v[:3] = -0.0
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v}))
    eager = ours.groupby("k")["v"].sum().to_pandas()
    lazy = ours.lazy().group_by("k", "sum:v").collect().to_pandas().set_index("k")["sum_v"]
    for got in (eager[99], lazy[99]):
        assert got == 0.0 and math.copysign(1.0, got) == 1.0


@pytest.mark.parametrize("rows", [1000, 30_000, 100_000, 300_000])
@pytest.mark.parametrize(
    "specs", [("sum:v", "min:v"), ("mean:v", "max:v"), ("sum:v", "mean:v", "min:v", "max:v")]
)
def test_a_group_of_negative_zeros_sums_to_positive_zero_beside_other_specs(
    rows: int, specs: tuple
) -> None:
    # The sum and the mean read +0.0 whichever route the other specs pick.
    rng = np.random.default_rng(rows)
    k = rng.integers(0, 50, rows)
    v = rng.standard_normal(rows)
    k[:3] = 99
    v[:3] = -0.0
    ours = DataFrame.from_arrow(pa.table({"k": k, "v": v}))
    for batch in (None, 4096):
        out = (
            ours.lazy()
            .group_by("k", *specs)
            .collect(*(() if batch is None else (batch,)))
            .to_pandas()
        )
        row = out[out["k"] == 99].iloc[0]
        for name in ("sum_v", "mean_v"):
            if name in out.columns:
                assert row[name] == 0.0 and math.copysign(1.0, row[name]) == 1.0, (name, batch)


def test_a_lazy_filter_into_a_chunked_sum_reads_the_kept_rows() -> None:
    # A filter keeping a fifth of the rows hands the sum row-list views.
    rng = np.random.default_rng(11)
    rows = 2_000_000
    k = rng.integers(0, 500, rows)
    v = rng.standard_normal(rows)
    w = rng.random(rows)
    nulls = rng.random(rows) < 0.05
    table = pa.table({"k": k, "v": pa.array(v, mask=nulls), "w": w})
    out = (
        DataFrame.from_arrow(table)
        .lazy()
        .filter(col("w") < 0.2)
        .group_by(["k"], "sum:v", "mean:v")
        .collect()
        .to_pandas()
        .sort_values("k")
    )
    keep = w < 0.2
    p = pd.DataFrame({"k": k[keep], "v": np.where(nulls, np.nan, v)[keep]})
    want = p.groupby("k")["v"].agg(["sum", "mean"])
    assert out["k"].tolist() == want.index.tolist()
    np.testing.assert_allclose(
        out["sum_v"].to_numpy(), want["sum"].to_numpy(), rtol=1e-12, atol=1e-12
    )
    np.testing.assert_allclose(
        out["mean_v"].to_numpy(), want["mean"].to_numpy(), rtol=1e-12, atol=1e-12
    )


def test_a_lazy_filter_into_a_sum_matches_the_filter_first() -> None:
    # The filter runs inside the fold, whose chunks split all rows, so the
    # sums match a filter first to rounding, not to the bit.
    rng = np.random.default_rng(3)
    rows = 1 << 21
    k = rng.integers(0, 40, rows)
    v = rng.standard_normal(rows)
    w = rng.random(rows)
    nulls = rng.random(rows) < 0.05
    frame = DataFrame.from_arrow(pa.table({"k": k, "v": pa.array(v, mask=nulls), "w": w}))
    fused = frame.lazy().filter(col("w") < 0.6).group_by(["k"], "sum:v", "mean:v").collect()
    first = frame.lazy().filter(col("w") < 0.6).collect()
    split = first.lazy().group_by(["k"], "sum:v", "mean:v").collect()
    a = fused.to_arrow().to_pydict()
    b = split.to_arrow().to_pydict()
    assert a["k"] == b["k"]
    for name in ("sum_v", "mean_v"):
        np.testing.assert_allclose(a[name], b[name], rtol=1e-12, atol=1e-12)
