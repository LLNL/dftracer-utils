# SPDX-License-Identifier: MIT
"""Exact group quantiles over a long frame (each row gets a group id, the
values are grouped in one buffer and each group's ranks are selected) give
what pandas gives, for every key shape: text, short and long, ints of a short
or wide range, two keys, null keys and null or NaN values."""

import math
import random
import statistics

import pytest

pd = pytest.importorskip("pandas")
pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, col  # noqa: E402

ROWS = 200_000  # past the row count the grouped-buffer path starts at
_PANDAS_3 = int(pd.__version__.split(".")[0]) >= 3
_PYARROW_18 = int(pa.__version__.split(".")[0]) >= 18


def _frame(seed: int = 3) -> tuple[pd.DataFrame, list]:
    rng = random.Random(seed)
    names = [f"call_{i:03d}" for i in range(120)]
    longs = [f"a_rather_long_function_name_{i}" for i in range(40)]
    rows = []
    for i in range(ROWS):
        v = rng.gauss(100.0, 30.0)
        rows.append(
            {
                "name": None if i % 97 == 3 else rng.choice(names),
                "long": rng.choice(longs),
                "small": rng.randrange(-20, 30),
                "wide": rng.randrange(0, 1 << 40) if i % 2 else rng.choice([7, 1 << 39]),
                "id5": rng.randrange(50),
                "v": None if i % 89 == 1 else (math.nan if i % 101 == 2 else v),
                "w": rng.randrange(1000),
            }
        )
    df = pd.DataFrame(rows)
    df["small"] = df["small"].astype("int64")
    # pandas reads None and NaN alike and copies attrs on each group-by.
    return df, [r["v"] for r in rows]


@pytest.fixture(scope="module")
def frames():
    pdf, raw = _frame()
    # from_pandas=False keeps a NaN a NaN; pandas reads both as missing.
    table = pa.table(
        {
            c: pa.array(raw, pa.float64())
            if c == "v"
            else pa.array(pdf[c].tolist(), from_pandas=True)
            for c in pdf.columns
        }
    )
    return pdf, DataFrame.from_arrow(table), raw


def _plain(got: DataFrame) -> pd.DataFrame:
    g = got.to_pandas()
    return g.reset_index() if any(n is not None for n in g.index.names) else g


def _compare(got: DataFrame, want: pd.DataFrame, keys: list, cols: list) -> None:
    g = _plain(got).sort_values(keys).reset_index(drop=True)
    w = want.reset_index().sort_values(keys).reset_index(drop=True)
    assert len(g) == len(w)
    for k in keys:
        assert g[k].tolist() == w[k].tolist(), k
    for c in cols:
        for a, b in zip(g[c].tolist(), w[c].tolist()):
            if b is None or (isinstance(b, float) and math.isnan(b)):
                assert a is None or math.isnan(a)
            else:
                assert a == b or a == pytest.approx(b, rel=1e-12, abs=0.0), c


def _median_nan_last(vals: list) -> float:
    # The engine ranks a NaN above every number (pandas skips it).
    nums = sorted(x for x in vals if not math.isnan(x))
    ranked = nums + [math.nan] * (len(vals) - len(nums))
    lo, hi = (len(ranked) - 1) // 2, len(ranked) // 2
    return (ranked[lo] + ranked[hi]) / 2


@pytest.mark.parametrize(
    "key", [["name"], ["long"], ["small"], ["wide"], ["small", "id5"], ["name", "wide"]]
)
def test_median_by_key_matches_pandas(frames, key):
    pdf, ours, raw = frames
    got = ours.groupby(key)[["v", "w"]].median()
    want = pdf.groupby(key)[["w"]].median()
    _compare(got, want, key, ["w"])
    # v holds NaN: each group against the NaN-last rule.
    g = _plain(got)
    by: dict = {}
    keys = pdf[key]
    for k, v, keep in zip(keys.itertuples(index=False, name=None), raw, keys.notna().all(axis=1)):
        if keep and v is not None:
            by.setdefault(k, []).append(v)
    for row, m in zip(g[key].itertuples(index=False, name=None), g["v"].tolist()):
        if row not in by:  # no present value: a null median
            assert m is None or math.isnan(m)
            continue
        want_m = _median_nan_last(by[row])
        assert m == want_m or m == pytest.approx(want_m, rel=1e-12, nan_ok=True)


@pytest.mark.parametrize("interp", ["linear", "lower", "higher", "nearest", "midpoint"])
@pytest.mark.parametrize("q", [0.0, 0.1, 0.5, 0.999, 1.0])
def test_quantile_forms_match_pandas(frames, q, interp):
    if interp == "nearest" and not _PANDAS_3:
        # Series.quantile and numpy agree with pandas 3 here.
        pytest.skip("pandas 2 group-bys pick another row for a half rank of nearest")
    pdf, ours, _ = frames
    got = ours.groupby("small")[["w"]].quantile(q, interp)
    want = pdf.groupby("small")[["w"]].quantile(q, interpolation=interp)
    _compare(got, want, ["small"], ["w"])


def test_median_with_other_aggregates_matches_pandas(frames):
    pdf, ours, _ = frames
    got = ours.groupby(["small", "id5"], sort=False).agg({"w": ["median", "std", "sum"]})
    want = pdf.groupby(["small", "id5"], sort=False).agg({"w": ["median", "std", "sum"]})
    g = _plain(got).sort_values(["small", "id5"]).reset_index(drop=True)
    w = want.reset_index().sort_values(["small", "id5"]).reset_index(drop=True)
    w.columns = [
        c if isinstance(c, str) else ("_".join(x for x in c if x) or c[0]) for c in w.columns
    ]
    assert len(g) == len(w)
    for ga, wa in zip(g.columns, w.columns):
        assert g[ga].tolist() == pytest.approx(w[wa].tolist(), rel=1e-9, nan_ok=True), (ga, wa)


@pytest.mark.parametrize("rows", [1000, ROWS])
def test_lazy_median_groups_in_first_seen_order(frames, rows):
    # 1000 rows take the row-by-row driver, ROWS the grouped buffer: both
    # give the groups in first-seen order and the same medians.
    pdf, ours, _ = frames
    part = ours.head(rows)
    got = part.lazy().group_by("name").agg(col("w").median().alias("m")).collect()
    names = [None if isinstance(k, float) else k for k in pdf["name"].head(rows).tolist()]
    ws = pdf["w"].head(rows).tolist()
    by: dict = {}
    for k, w in zip(names, ws):
        by.setdefault(k, []).append(w)
    # The lazy group_by leaves the null key out on both paths.
    assert None not in got["name"].to_list()
    want_keys = [k for k in by if k is not None]
    assert got["name"].to_list() == want_keys
    for k, m in zip(got["name"].to_list(), got["m"].to_list()):
        assert m == statistics.median(by[k])


@pytest.mark.parametrize(
    "t",
    [
        pa.int8(),
        pa.int32(),
        pa.uint16(),
        pa.int64(),
        pa.string(),
        pytest.param(
            pa.string_view(),
            marks=pytest.mark.skipif(
                not _PYARROW_18, reason="pyarrow 17 builds no string_view array"
            ),
        ),
        pa.large_string(),
    ],
)
def test_key_type_does_not_depend_on_the_row_count(t):
    types = set()
    for n in (1000, ROWS):
        ks = [str(i % 7) if "str" in str(t) else i % 7 for i in range(n)]
        f = DataFrame.from_arrow(
            # pyarrow 21 crashes exporting a cast to string_view of short strings
            pa.table({"k": pa.array(ks, t), "v": [float(i) for i in range(n)]})
        )
        for out in (f.groupby("k")[["v"]].median(), f.groupby("k").agg({"v": ["median", "sum"]})):
            types.add(str(_plain(out)["k"].dtype))
    assert len(types) == 1, types


@pytest.mark.parametrize("rows", [1000, ROWS])
def test_group_corr_matches_numpy(frames, rows):
    # 1000 rows take the row-by-row driver, ROWS the grouped buffer.
    import numpy as np

    pdf, ours, raw = frames
    part = ours.head(rows)
    got = part.lazy().group_by("small").agg(col("w").corr(col("v")).alias("r")).collect()
    pairs: dict = {}
    for k, v, w in zip(pdf["small"].head(rows), raw[:rows], pdf["w"].head(rows)):
        if v is not None:
            pairs.setdefault(k, []).append((v, w))
    for k, r in zip(got["small"].to_list(), got["r"].to_list()):
        g = pairs.get(k, [])
        # Fewer than two pairs, or a NaN (no spread to read), give 0.
        if len(g) < 2 or any(math.isnan(v) for v, _ in g):
            assert r == 0.0
            continue
        want = np.corrcoef([v for v, _ in g], [w for _, w in g])[0, 1]
        assert r == pytest.approx(want, rel=1e-9, abs=1e-12)


@pytest.mark.parametrize(
    "tx,ty",
    [
        (pa.int32(), pa.int32()),
        (pa.int64(), pa.int64()),
        (pa.float64(), pa.float64()),
        (pa.int64(), pa.float64()),
    ],
)
def test_group_corr_of_two_columns_with_nulls(tx, ty):
    # Two columns of one type take the per-chunk co-moments, two types the
    # grouped buffer. Each column has its own nulls.
    import numpy as np

    rng = random.Random(9)
    n = ROWS
    k = [i % 5 for i in range(n)]
    x = [None if i % 41 == 0 else rng.randrange(-1000, 1000) for i in range(n)]
    y = [
        None if i % 37 == 0 else (x[i] if x[i] is not None else 0) * 3 + rng.randrange(-50, 50)
        for i in range(n)
    ]
    f = DataFrame.from_arrow(
        pa.table({"k": k, "x": pa.array(x).cast(tx), "y": pa.array(y).cast(ty)})
    )
    got = f.lazy().group_by("k").agg(col("y").corr(col("x")).alias("r")).collect()
    assert len(got) == 5
    for key, r in zip(got["k"].to_list(), got["r"].to_list()):
        pairs = [
            (a, b) for kk, a, b in zip(k, x, y) if kk == key and a is not None and b is not None
        ]
        want = np.corrcoef([a for a, _ in pairs], [b for _, b in pairs])[0, 1]
        assert r == pytest.approx(want, rel=1e-9)
