# SPDX-License-Identifier: MIT
"""The pandas surface added as compositions of engine ops (the frame, Series
and group-by mixins), each value checked against pandas 2.x on the same
data."""

import math
import textwrap
from datetime import datetime, timedelta

import pytest

pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")

from dftracer.utils import DataFrame, Series, col  # noqa: E402
from dftracer.utils.errors import DFTUtilsValueError  # noqa: E402

# Current pandas spellings of the names newer pandas deprecates; ours stay as aliases.
_PANDAS_DT_NAMES = {
    "weekday": "day_of_week",
    "dayofweek": "day_of_week",
    "dayofyear": "day_of_year",
    "daysinmonth": "days_in_month",
}

# include_groups= landed in pandas 2.2; before it, apply() forwards the keyword
# to the function.
_PG_APPLY_KW = (
    {"include_groups": False}
    if tuple(int(p) for p in pd.__version__.split(".")[:2]) >= (2, 2)
    else {}
)


def _pa_chunked(series):
    """The pyarrow-backed array of an arrow-dtype pandas Series; pandas renamed
    the attribute in 2.1."""
    arr = series.array
    return getattr(arr, "_pa_array", None) or arr._data


def _d(frame):
    return frame.to_arrow().to_pydict()


def _clean(values):
    return [None if (isinstance(v, float) and math.isnan(v)) or v is pd.NA else v for v in values]


def _frame():
    return DataFrame({"a": [1, 2, None, 4], "b": [1.5, -2.5, 3.5, 4.0], "s": ["x", "y", "x", "z"]})


def _close(a, b):
    if a is None or b is None or isinstance(a, (str, bool)) or isinstance(b, (str, bool)):
        return a == b
    return a == pytest.approx(b)


def _same_bool(ours, ref, cols=None):
    got = _d(ours)
    for c in cols or got:
        assert [bool(v) for v in got[c]] == ref[c].tolist(), c


def _same(ours, ref, cols=None):
    got = _d(ours)
    for c in cols or got:
        mine, theirs = _clean(got[c]), _clean(ref[c].tolist())
        assert len(mine) == len(theirs), c
        assert all(_close(a, b) for a, b in zip(mine, theirs)), (c, mine, theirs)


def test_frame_arithmetic_and_comparisons():
    df = _frame()
    p = df.to_pandas().astype({"a": "float64"})
    num = p[["a", "b"]]
    _same(df + 1, num + 1)
    _same(df * 2, num * 2)
    _same(df - df, num - num)
    _same(1 - df, 1 - num)
    _same(df.add(Series([10, 20, 30, 40])), num.add(pd.Series([10, 20, 30, 40]), axis=0))
    _same(df.div(2), num.div(2))
    _same(df.rdiv(2), num.rdiv(2))
    _same(-df, -num)
    # A comparison against a null is null here (polars / SQL); pandas says
    # False.
    _same_bool(df.eq(1), p.eq(1), ["a", "b"])
    assert _d(df.eq("x"))["s"] == p.eq("x")["s"].tolist()
    assert _d(df.ne("x"))["a"] == [True] * 4
    _same_bool(df.select("a", "b").gt(2), num.gt(2))
    _same_bool(df.le(df), num.le(num))
    with pytest.raises(TypeError):  # as pandas: str > int
        df.gt(2)
    with pytest.raises(TypeError):
        df.add("x")
    with pytest.raises(ValueError, match="rows"):
        df.add(Series([1, 2]))


def test_frame_column_transforms():
    df = _frame()
    p = df.to_pandas()
    num = p[["a", "b"]]
    _same(df.abs(), num.abs(), ["a", "b"])
    _same(df.round(), num.round(), ["a", "b"])
    _same(df.clip(0, 3), num.clip(0, 3), ["a", "b"])
    _same(df.cumsum(), num.cumsum(), ["a", "b"])
    _same(df.cummax(), num.cummax(), ["a", "b"])
    _same(df.cummin(), num.cummin(), ["a", "b"])
    _same(df.diff(), num.diff(), ["a", "b"])
    _same(df.pct_change(), num.pct_change(fill_method=None), ["a", "b"])
    _same(df.shift(1), p.shift(1))
    _same(df.shift(-1), p.shift(-1))
    _same(df.rank(), num.rank(), ["a", "b"])
    _same(df.isna(), p.isna())
    _same(df.notna(), p.notna())
    assert df.isnull().equals(df.isna()) and df.notnull().equals(df.notna())
    _same(df.where(df["b"] > 0, -1), num.where(p["b"] > 0, -1), ["a", "b"])
    _same(df.mask(df["b"] > 0, -1), num.mask(p["b"] > 0, -1), ["a", "b"])
    _same(df.replace(1, 100), p.replace(1, 100), ["a", "b"])
    assert _d(df.replace("x", "X"))["s"] == p.replace("x", "X")["s"].tolist()
    assert _d(df.applymap(lambda v: v))["a"] == [1, 2, None, 4]
    assert _d(df.transform("abs"))["b"] == num.transform("abs")["b"].tolist()
    assert _d(df.select("a", "b").transform(lambda s: s * 0))["a"] == [0, 0, None, 0]


def test_frame_reductions_match_pandas():
    df = _frame()
    p = df.to_pandas()
    num = p[["a", "b"]]
    assert _d(df.nunique()) == {"a": [3], "b": [4], "s": [3]}
    assert _d(df.prod())["b"] == pytest.approx([num.prod()["b"]])
    assert _d(df.sem())["b"] == pytest.approx([num.sem()["b"]])
    assert _d(df.sem())["a"] == pytest.approx([num.sem()["a"]])
    assert _d(df.idxmax()) == {"a": [3], "b": [3]}
    assert _d(df.idxmin()) == {"a": [0], "b": [1]}
    assert _d(df.set_index("s").idxmax())["b"] == ["z"]
    assert _d(df.any()) == {"a": [True], "b": [True]}
    assert _d(DataFrame({"z": [0, 0]}).any()) == {"z": [False]}
    assert _d(DataFrame({"z": [1, 0]}).all()) == {"z": [False]}
    assert _d(df.mode())["b"] == [num.mode()["b"][0]]
    corr = _d(df.corr())
    ref = num.corr()
    assert corr["column"] == ["a", "b"]
    assert corr["b"] == pytest.approx(ref["b"].tolist())
    cov = _d(df.cov())
    assert cov["a"] == pytest.approx(num.cov()["a"].tolist())
    assert _d(df.median())["b"] == [num.median()["b"]]
    assert _d(df.quantile(0.5))["b"] == [num.quantile(0.5)["b"]]
    vc = df.value_counts(["s"])
    assert (vc.index.to_list(), vc.to_list()) == (["x", "y", "z"], [2, 1, 1])
    assert df.value_counts().to_list() == [1, 1, 1]  # the null row is dropped


def test_frame_conveniences():
    df = _frame()
    p = df.to_pandas()
    assert df.empty is False and df.head(0).empty is True
    assert df.ndim == 2 and df.size == 12 and df.values.shape == (4, 3)
    assert df.to_numpy().shape == (4, 3)
    t = _d(df.T)
    assert t["column"] == ["a", "b", "s"] and t["0"] == ["1", "1.5", "x"] and t["2"][0] is None
    assert _d(DataFrame({"a": [1, 2]}).T) == {"column": ["a"], "0": [1], "1": [2]}
    assert [n for n, _ in df.items()] == ["a", "b", "s"]
    label, row = list(df.iterrows())[1]
    assert label == 1 and row["b"] == -2.5 and row.s == "y"
    tup = list(df.itertuples())[0]
    assert tup.Index == 0 and tup.a == 1 and tup.s == "x"
    assert df.to_records()[1] == (2, -2.5, "y")
    assert list(df.set_index("s").itertuples())[0].Index == "x"
    assert df.add_prefix("p_").columns == ["p_a", "p_b", "p_s"]
    assert df.add_suffix("_x").columns == ["a_x", "b_x", "s_x"]
    assert df.set_axis(["x", "y", "z"]).columns == ["x", "y", "z"]
    with pytest.raises(ValueError):
        df.set_axis(["x"])
    assert df.equals(df.copy()) and not df.equals(df.head(2))
    assert df.copy().set_index("a").index_names() == ["a"]
    assert df.select("a").squeeze().to_list() == [1, 2, None, 4]
    assert DataFrame({"a": [7]}).squeeze() == 7
    assert df.select_dtypes("number").columns == ["a", "b"]
    assert df.select_dtypes(include=["string"]).columns == ["s"]
    assert df.select_dtypes(exclude="number").columns == ["s"]
    assert _d(df.set_index("s").xs("x"))["a"] == [1, None]
    assert _d(df.truncate(1, 2))["a"] == [2, None]
    assert df.first_valid_index() == 0 and df.last_valid_index() == 3
    assert DataFrame({"a": pa.array([None, None], pa.int64())}).first_valid_index() is None
    assert _d(df.sort_index(ascending=False))["a"] == [4, None, 2, 1]
    assert _d(df.set_index("b").sort_index())["b"] == [-2.5, 1.5, 3.5, 4.0]
    usage = df.memory_usage()
    assert usage.index.to_list() == ["Index", *df.columns] and usage["a"] > 0
    assert df.memory_usage(index=False, deep=True).index.to_list() == df.columns
    assert _d(df.combine_first(DataFrame({"a": [9, 9, 9, 9]})))["a"] == [1, 2, 9, 4]
    d2 = df.copy()
    d2.update(DataFrame({"a": [None, 7, 8, None]}))
    assert d2["a"].to_list() == [1, 7, 8, 4]
    assert df.select("a", "b").fillna(0).dot(Series([1, 1, 1, 1])).to_list() == [7.0, 6.5]
    assert _d(DataFrame.from_records([{"a": 1, "b": 2}, {"a": 3}])) == {"a": [1, 3], "b": [2, None]}
    assert _d(DataFrame.from_records([(1, 2), (3, 4)], columns=["a", "b"])) == {
        "a": [1, 3],
        "b": [2, 4],
    }
    assert df.to_csv().startswith("a,b,s\n1,1.5,x")
    assert '"a"' in df.to_json() and "1.5" in df.to_string()
    assert (
        df.pipe(len) == 4
        and df.get("nope", "d") == "d"
        and df.get("a").to_list() == [1, 2, None, 4]
    )
    c = df.copy()
    assert c.pop("s").to_list() == ["x", "y", "x", "z"] and c.columns == ["a", "b"]
    c.insert(0, "z", 0)
    assert c.columns == ["z", "a", "b"] and c["z"].to_list() == [0, 0, 0, 0]
    with pytest.raises(ValueError):
        c.insert(0, "z", 1)
    assert p.shape == (4, 3)


def test_series_surface_matches_pandas():
    s = Series([3, 1, None, 3, 2])
    p = s.to_pandas()
    assert s.between(1, 2).to_list() == [False, True, None, False, True]
    assert s.between(1, 3, "neither").to_list() == [False, False, None, False, True]
    assert s.between(1, 3, "left").to_list() == [False, True, None, False, True]
    with pytest.raises(ValueError):
        s.between(1, 2, "sideways")
    assert s.drop_duplicates().to_list() == [None if pd.isna(v) else v for v in p.drop_duplicates()]
    assert s.duplicated().to_list() == p.duplicated().tolist()
    assert s.duplicated("last").to_list() == p.duplicated("last").tolist()
    assert s.duplicated(False).to_list() == p.duplicated(False).tolist()
    assert Series([1, 2, 3]).is_monotonic_increasing and not s.is_monotonic_increasing
    assert Series([3, 2]).is_monotonic_decreasing
    assert s.hasnans and not Series([1]).hasnans
    assert s.ndim == 1 and not s.empty and s.head(0).empty and s.nbytes > 0 and s.name is None
    assert s.values.shape == (5,) and len(s.array) == 5
    assert Series([7]).item() == 7
    with pytest.raises(ValueError):
        s.item()
    assert list(s.items())[:2] == [(0, 3), (1, 1)] and s.keys() == [0, 1, 2, 3, 4]
    # The positions are the labels, so -1 is no label, as pandas.
    assert s.get(1) == 1 and s.get(-1) is None and s.get(9, "d") == "d"
    assert s.copy().to_list() == s.to_list() and s.pipe(len) == 5
    codes, uniques = s.factorize()
    assert uniques.to_list() == [1, 2, 3] and codes.to_list() == [2, 0, -1, 2, 1]
    assert Series([1, 2]).repeat(2).to_list() == [1, 1, 2, 2]
    with pytest.raises(ValueError):
        Series([1]).repeat(-1)
    assert (
        s.replace(3, 0).to_list()
        == p.replace(3, 0).tolist()[:2] + [None] + p.replace(3, 0).tolist()[3:]
    )
    assert Series(["a", "b"]).replace("a", "z").to_list() == ["z", "b"]
    # an old value the column type cannot hold matches nothing, as in pandas;
    # a replacement it cannot hold raises
    assert Series(["a"]).replace(1, 2).to_list() == ["a"]
    with pytest.raises(TypeError):
        Series(["a"]).replace("a", 2)
    assert _d(s.to_frame("v")) == {"v": [3, 1, None, 3, 2]}
    assert s.to_dict() == {0: 3, 1: 1, 2: None, 3: 3, 4: 2}
    assert _d(s.reset_index()) == {"index": [0, 1, 2, 3, 4], "0": [3, 1, None, 3, 2]}
    assert s.reset_index(drop=True).to_list() == s.to_list()
    assert s.truncate(1, 3).to_list() == [1, None, 3] and s.truncate(after=0).to_list() == [3]
    assert s.first_valid_index() == 0 and s.last_valid_index() == 4
    assert Series([None, 1]).first_valid_index() == 1

    a = Series([1.0, 2.0, 3.0, 4.0])
    b = Series([2.0, 4.0, 5.0, 9.0])
    assert a.corr(b) == pytest.approx(a.to_pandas().corr(b.to_pandas()))
    assert a.cov(b) == pytest.approx(a.to_pandas().cov(b.to_pandas()))
    desc = _d(a.describe())
    ref = a.to_pandas().describe()
    assert desc["statistic"] == list(ref.index)
    assert desc["value"] == pytest.approx(ref.tolist())
    assert a.agg("sum") == 10.0
    assert _d(a.agg(["sum", "mean"])) == {"statistic": ["sum", "mean"], "value": [10.0, 2.5]}
    assert a.transform("abs").to_list() == [1.0, 2.0, 3.0, 4.0]
    assert a.transform(lambda x: x * 2).to_list() == [2.0, 4.0, 6.0, 8.0]
    assert a.divide(2).to_list() == [0.5, 1.0, 1.5, 2.0]
    assert a.multiply(2).to_list() == a.rmul(2).to_list() == [2.0, 4.0, 6.0, 8.0]
    assert a.subtract(1).to_list() == [0.0, 1.0, 2.0, 3.0]
    assert a.radd(1).to_list() == [2.0, 3.0, 4.0, 5.0]
    assert a.rsub(10).to_list() == [9.0, 8.0, 7.0, 6.0]
    assert a.rdiv(1).to_list() == pytest.approx([1.0, 0.5, 1 / 3, 0.25])
    assert (1 / a).to_list() == pytest.approx([1.0, 0.5, 1 / 3, 0.25])
    assert a.case_when([(a > 3, 0), (a > 1, -1)]).to_list() == [1.0, -1.0, -1.0, 0.0]
    assert _d(s.groupby(Series(["x", "y", "x", "y", "x"])).sum()) == {
        "key": ["x", "y"],
        "value": [5, 4],
    }
    assert Series(["a-b", "c"]).str.split("-").explode().to_list() == ["a", "b", "c"]

    assert a.iloc[1] == 2.0 and a.iloc[-1] == 4.0 and a.iat[0] == 1.0 and a.at[2] == 3.0
    assert a.iloc[1:3].to_list() == [2.0, 3.0] and a.iloc[[0, 3]].to_list() == [1.0, 4.0]
    assert a.loc[a > 2].to_list() == [3.0, 4.0] and a.iloc[::2].to_list() == [1.0, 3.0]
    with pytest.raises(IndexError):
        a.iloc[9]
    with pytest.raises(TypeError, match="immutable"):
        a.iloc[0] = 1
    assert a.to_csv().startswith("0\n1.0")
    assert "1.0" in a.to_json() and "2.0" in a.to_string()


def test_groupby_surface_matches_pandas():
    df = DataFrame(
        {"k": ["x", "y", "x", "y", "x"], "a": [3, 1, None, 2, 3], "b": [1.0, 5.0, 2.0, 5.0, 0.5]}
    )
    g = df.group_by("k")
    pg = df.to_pandas().groupby("k")
    assert g.ngroups == pg.ngroups == 2
    assert g.groups == {k: list(v) for k, v in pg.groups.items()}
    assert g.indices == g.groups
    assert _d(g.get_group("y")) == {"k": ["y", "y"], "a": [1, 2], "b": [5.0, 5.0]}
    assert _d(df.group_by(["k", "a"]).get_group(("x", 3)))["b"] == [1.0, 0.5]
    assert g.pipe(lambda x: x.ngroups) == 2
    assert _d(g.nunique()) == {"k": ["x", "y"], "a": [1, 2], "b": [3, 1]}
    assert _d(g.sem())["b"] == pytest.approx(pg.sem()["b"].tolist())
    assert _d(g.sem())["a"] == pytest.approx(pg.sem()["a"].tolist())
    assert _d(g.any())["a"] == pg.any()["a"].tolist()
    assert _d(df.with_column("a", df["a"].fillna(0)).group_by("k").all())["a"] == [False, True]
    assert _d(g.idxmax()) == {"k": ["x", "y"], "a": [0, 3], "b": [2, 1]}
    assert _d(g.idxmin()) == {"k": ["x", "y"], "a": [0, 1], "b": [4, 1]}
    assert _d(g.idxmax())["b"] == pg.idxmax()["b"].tolist()
    assert _d(df.with_row_index("r").set_index("r").group_by("k").idxmax())["b"] == [2, 1]
    ohlc = _d(g.ohlc())
    ref = pg.ohlc()
    for c in ("a", "b"):
        for part in ("open", "high", "low", "close"):
            assert ohlc[f"{c}_{part}"] == ref[(c, part)].tolist(), (c, part)
    desc = _d(g.describe())
    ref = pg.describe()
    for c in ("a", "b"):
        for part in ("count", "mean", "std", "min", "max"):
            assert desc[f"{c}_{part}"] == pytest.approx(ref[(c, part)].tolist()), (c, part)
    vc = _d(g.value_counts())
    assert vc == {
        "k": ["x", "x", "y", "y"],
        "a": [3, 3, 1, 2],
        "b": [1.0, 0.5, 5.0, 5.0],
        "count": [1, 1, 1, 1],
    }
    assert _d(g.transform("mean")) == {c: pg.transform("mean")[c].tolist() for c in ("a", "b")}
    assert _d(g.transform("sum"))["a"] == pg.transform("sum")["a"].tolist()
    assert _d(g.transform("count"))["b"] == pg.transform("count")["b"].tolist()
    assert _d(df.group_by().transform("mean"))["b"] == [2.7] * 5

    # Lazy: the same, streaming.
    lg = df.lazy().group_by("k")
    for name in ("nunique", "sem", "any", "all", "ohlc", "describe", "value_counts"):
        assert _d(getattr(lg, name)().collect()) == _d(getattr(g, name)()), name
    assert _d(lg.transform("mean").collect()) == _d(g.transform("mean"))
    assert _d(lg.get_group("y").collect()) == _d(g.get_group("y"))
    assert lg.pipe(lambda x: x.keys) == ["k"]
    assert _d(lg.idxmax().collect()) == _d(g.idxmax())
    assert _d(lg.idxmin().collect()) == _d(g.idxmin())
    # A two-column aggregate and a parameter through the streaming spec.
    assert _d(lg.agg(col("b").corr(col("a")).alias("r")).collect()) == _d(
        g.agg(col("b").corr(col("a")).alias("r"))
    )
    assert _d(lg.agg(col("a").quantile(0.5).alias("q")).collect()).keys() == {"k", "q"}
    with pytest.raises(ValueError, match="no keys"):
        df.lazy().group_by().transform("mean")


def test_floordiv_mod_pow_ffill_bfill_match_python_and_pandas():
    s = Series([7, -7, None, 5])
    p = s.to_pandas()
    assert (s // 2).to_list() == [3, -4, None, 2]
    assert _clean(p.floordiv(2).tolist()) == [3.0, -4.0, None, 2.0]
    assert (s % 3).to_list() == [1, 2, None, 2]
    assert (s // -2).to_list() == [-4, 3, None, -3]  # floor toward -inf, as Python
    assert (s % -3).to_list() == [-2, -1, None, -1]  # the divisor's sign, as Python
    assert (s**2).to_list() == [49, 49, None, 25]
    with pytest.raises(ValueError, match="negative integer powers"):
        2**s  # as numpy and pandas
    assert (100 // s).to_list() == [14, -15, None, 20]
    # An integer zero divisor gives 0, as numpy and pandas' nullable arrays do.
    assert (s // 0).to_list() == [0, 0, None, 0] and (s % 0).to_list() == [0, 0, None, 0]
    assert (
        s.floordiv(2).to_list() == (s // 2).to_list()
        and s.rfloordiv(100).to_list() == (100 // s).to_list()
    )
    assert s.mod(3).to_list() == (s % 3).to_list() and s.rmod(100).to_list() == (100 % s).to_list()
    assert s.pow(2).to_list() == (s**2).to_list()
    assert s.abs().rpow(2).to_list() == (2 ** s.abs()).to_list()
    q, r = s.divmod(3)
    assert q.to_list() == [2, -3, None, 1] and r.to_list() == [1, 2, None, 2]
    f = Series([7.5, -7.5, 2.0])
    assert (f // 2).to_list() == [3.0, -4.0, 1.0] and (f % 2).to_list() == [1.5, 0.5, 0.0]
    assert (f**0.5).to_list()[0] == pytest.approx(7.5**0.5)
    # A float floor division by zero is inf, as numpy and pandas give.
    assert (f // Series([2.0, 2.0, 0.0])).to_list() == [3.0, -4.0, math.inf]
    assert (s // Series([2, 2, 2, 2])).to_list() == [3, -4, None, 2]
    with pytest.raises(ValueError, match="negative integer powers"):
        Series([2, 3]) ** Series([3, -1])
    assert (Series([1, 4]) ** 0.5).to_list() == [1.0, 2.0]
    with pytest.raises(TypeError):
        Series(["a"]) // 2

    assert s.ffill().to_list() == [7, -7, -7, 5] and s.pad().to_list() == s.ffill().to_list()
    assert s.bfill().to_list() == [7, -7, 5, 5] and s.backfill().to_list() == s.bfill().to_list()
    assert Series([None, None, 1, None]).ffill().to_list() == [None, None, 1, 1]
    assert Series([None, None, 1, None]).bfill().to_list() == [1, 1, 1, None]
    assert Series(["a", None, "b"]).ffill().to_list() == ["a", "a", "b"]
    assert Series([1, 2]).ffill().to_list() == [1, 2]
    df = DataFrame({"a": [7, -7, None, 5], "b": [1.5, 2.5, None, 4.0], "s": ["x", None, "y", None]})
    pdf = df.to_pandas()
    assert _d(df // 2) == {"a": [3, -4, None, 2], "b": [0.0, 1.0, None, 2.0]}
    assert _d(df % 3)["b"] == [1.5, 2.5, None, 1.0]
    assert _d(df**2)["a"] == [49, 49, None, 25]
    assert _d(df.rfloordiv(100))["a"] == [14, -15, None, 20]
    assert _d(df.ffill()) == {c: _clean(pdf.ffill()[c].tolist()) for c in ("a", "b", "s")}
    assert _d(df.bfill()) == {c: _clean(pdf.bfill()[c].tolist()) for c in ("a", "b", "s")}

    # The running scans keep a null null (pandas), rather than carrying.
    n = Series([1, 2, None, 4])
    assert n.cumsum().to_list() == [1, 3, None, 7]
    assert n.cummax().to_list() == [1, 2, None, 4]
    assert n.cummin().to_list() == [1, 1, None, 1]
    assert n.cumprod().to_list() == [1, 2, None, 8]
    # String -> number: whole-row numbers parse, anything else is null.
    assert Series(["12", " 3 ", "x", None, "4.5"]).astype("int64").to_list() == [
        12,
        3,
        None,
        None,
        None,
    ]
    assert Series(["12", "4.5", "x"]).astype("float64").to_list() == [12.0, 4.5, None]
    assert Series(["7"]).astype("int32").to_list() == [7]
    # True division: two integers give floats, as pandas / polars.
    assert (Series([1, 2, 3]) / 2).to_list() == [0.5, 1.0, 1.5]
    assert (Series([1, 2]) / Series([2, 2])).to_list() == [0.5, 1.0]
    assert Series([1, 2]).div(2).to_list() == [0.5, 1.0]


def test_str_batch_matches_pandas():
    vals = ["hello world", "Foo Bar", "ab1", "  ", "", None, "ABC", "a-b-a"]
    s = Series(vals)
    p = s.to_pandas()

    def same(ours, theirs):
        got = ours.to_list()
        exp = [None if (not isinstance(v, list) and pd.isna(v)) else v for v in theirs.tolist()]
        # A null input has a null answer here; pandas 3's string dtype answers
        # False to a predicate on a missing value, pandas 2 NA.
        exp = [None if v is None else e for v, e in zip(vals, exp)]
        assert got == exp

    def both(name, *args, **kwargs):
        same(getattr(s.str, name)(*args, **kwargs), getattr(p.str, name)(*args, **kwargs))

    both("capitalize")
    both("title")
    both("swapcase")
    both("casefold")
    for m in (
        "isalnum",
        "isalpha",
        "isdigit",
        "isdecimal",
        "isnumeric",
        "isspace",
        "islower",
        "isupper",
        "istitle",
    ):
        same(getattr(s.str, m)(), getattr(p.str, m)())
    both("count", "a")
    both("count", "")
    both("rfind", "a")
    both("removeprefix", "he")
    both("removesuffix", "a")
    both("repeat", 2)
    both("repeat", 0)
    for width in (6, 7, 8):
        both("center", width, "*")
    both("ljust", 5, ".")
    both("rjust", 5, ".")
    same(s.str.cat(s, sep="|"), p.str.cat(p, sep="|"))
    same(s.str.cat("!"), p.str.cat(["!"] * len(p)))
    assert s.str.cat(sep=",") == p.str.cat(sep=",")
    both("findall", "[a-z]+")
    for part in range(3):
        same(s.str.partition("-")[str(part)], p.str.partition("-")[part])
        same(s.str.rpartition("-")[str(part)], p.str.rpartition("-")[part])
    assert s.str.partition("-", expand=False).to_list()[7] == ["a", "-", "b-a"]
    same(s.str.split("-").str.join("+"), p.str.split("-").str.join("+"))
    both("get", 0)
    both("get", 20)
    same(s.str.split("-").str.get(1), p.str.split("-").str.get(1))
    same(s.str.split("-").str.get(-1), p.str.split("-").str.get(-1))
    both("slice_replace", 1, 3, "X")
    both("slice_replace", 2, None, "X")
    both("rsplit", "-")
    same(Series(["ab", "cab"]).str.index("b"), pd.Series(["ab", "cab"]).str.index("b"))
    same(Series(["ab", "bab"]).str.rindex("b"), pd.Series(["ab", "bab"]).str.rindex("b"))
    with pytest.raises(ValueError):
        s.str.index("zz")
    same(s.str.get(-1), p.str.get(-1))
    with pytest.raises(ValueError):
        s.str.findall("(")
    with pytest.raises(DFTUtilsValueError):
        Series([1, 2]).str.count("a")
    dummies = p.str.get_dummies("-").to_dict("list")
    dummies.pop("", None)  # pandas 3 emits a column for the empty token
    assert _d(s.str.get_dummies("-")) == dummies
    # The kernels behind the accessor, by their engine names.
    assert s.str_case(1).to_list() == s.str.title().to_list()
    assert s.str_is(7).to_list() == s.str.isupper().to_list()
    with pytest.raises(ValueError):
        s.str_case(9)


def test_dt_accessor_matches_pandas():
    # The epoch, a 2023 instant, one before the epoch, 2000-02-29, 2024-02-29,
    # the last microsecond of day 0, 2024-03-31 23:59:59.
    us = [
        0,
        1_700_000_000_123_456,
        -1,
        951_782_400_000_000,
        1_709_164_800_000_000,
        86_399_999_999,
        1_711_929_599_000_000,
    ]
    s = Series(us)
    p = pd.to_datetime(pd.Series(us), unit="us").astype("datetime64[ns]")
    for name in (
        "year",
        "month",
        "day",
        "hour",
        "minute",
        "second",
        "microsecond",
        "nanosecond",
        "dayofweek",
        "weekday",
        "day_of_week",
        "dayofyear",
        "day_of_year",
        "quarter",
        "is_leap_year",
        "days_in_month",
        "daysinmonth",
        "is_month_start",
        "is_month_end",
        "is_year_start",
        "is_year_end",
        "is_quarter_start",
        "is_quarter_end",
    ):
        ref_name = _PANDAS_DT_NAMES.get(name, name)
        assert getattr(s.dt, name).to_list() == getattr(p.dt, ref_name).tolist(), name
    iso = _d(s.dt.isocalendar())
    ref = p.dt.isocalendar()
    assert iso == {c: ref[c].tolist() for c in ("year", "week", "day")}
    for freq, pfreq in (("1h", "h"), ("5min", "5min"), ("1d", "D"), ("30s", "30s")):
        assert s.dt.floor(freq).to_list() == (p.dt.floor(pfreq).astype("int64") // 1000).tolist(), (
            freq
        )
        assert s.dt.ceil(freq).to_list() == (p.dt.ceil(pfreq).astype("int64") // 1000).tolist(), (
            freq
        )
        assert s.dt.round(freq).to_list() == (p.dt.round(pfreq).astype("int64") // 1000).tolist(), (
            freq
        )
    assert s.dt.normalize().to_list() == (p.dt.normalize().astype("int64") // 1000).tolist()
    # Half to even, as pandas.
    halves = Series([2_500_000, 7_500_000, 12_500_000])
    assert halves.dt.round("5s").to_list() == [0, 10_000_000, 10_000_000]
    # Another unit on an Int64 column, and a null.
    assert Series([90]).dt("s").minute.to_list() == [1]
    assert Series([1500]).dt("ms").total_seconds().to_list() == [1.5]
    assert Series([1_500_000, None]).dt.total_seconds().to_list() == [1.5, None]
    assert Series([None, 0]).dt.year.to_list() == [None, 1970]
    with pytest.raises(ValueError):
        s.dt("weeks")
    with pytest.raises(DFTUtilsValueError):
        Series(["x"]).dt.year
    with pytest.raises(ValueError):
        s.dt.floor("1ns")  # not a whole number of the column's unit

    # Typed columns bring their own unit.
    ts = Series.from_arrow(pa.array(pd.to_datetime([0, 1_700_000_000_123_456_789], unit="ns")))
    pts = pd.to_datetime(pd.Series([0, 1_700_000_000_123_456_789]), unit="ns")
    assert ts.dt.nanosecond.to_list() == pts.dt.nanosecond.tolist() == [0, 789]
    assert ts.dt.microsecond.to_list() == pts.dt.microsecond.tolist()
    assert ts.dt.floor("1h").to_list() == pts.dt.floor("h").tolist()
    assert ts.dt.floor("1h").dtype == ts.dtype
    assert ts.astype("int64").to_list() == [0, 1_700_000_000_123_456_789]
    dates = Series.from_arrow(pa.array([0, 19000], pa.date32()))
    assert dates.dt.day.to_list() == pd.to_datetime(pd.Series([0, 19000]), unit="D").dt.day.tolist()
    with pytest.raises(DFTUtilsValueError):
        dates.dt.floor("1d")  # a date has no sub-day instant to round
    dur = Series.from_arrow(pa.array([1_500_000, 90_000_000], pa.duration("us")))
    assert dur.dt.total_seconds().to_list() == [1.5, 90.0]
    assert dur.dt.minute.to_list() == [0, 1]
    # The kernels behind the accessor, by their engine names.
    assert s.dt_part(0).to_list() == s.dt.year.to_list()
    assert s.dt_round(3_600_000_000, 0).to_list() == s.dt.floor("1h").to_list()
    with pytest.raises(ValueError):
        s.dt_part(99)


EPOCH = datetime(1970, 1, 1)


def test_dt_strftime_matches_pandas():
    us = [
        0,
        -86_400_000_000 - 1,
        -2_208_988_800_000_000,
        951_782_400_000_000,
        1_709_164_800_000_123,
        1_704_067_199_999_999,
        1_735_603_200_000_000,
        1_700_000_000_123_456,
        1_719_835_261_000_000,
        43_200_000_000,
        None,
    ]
    s = Series(us)
    vals = [None if v is None else v for v in us]
    p = pd.to_datetime(pd.Series(vals), unit="us")
    for fmt in (
        "%Y",
        "%y",
        "%m",
        "%d",
        "%H",
        "%I",
        "%M",
        "%S",
        "%f",
        "%j",
        "%a",
        "%A",
        "%b",
        "%B",
        "%p",
        "%F",
        "%T",
        "%%",
        "%Y-%m-%d %H:%M:%S.%f",
        "%A %d %B %Y %I:%M %p",
    ):
        got = s.dt.strftime(fmt).to_list()
        if "%f" in fmt:
            # pandas before 2.1 rounds %f through a float; datetime is exact.
            want = [
                None if v is None else (EPOCH + timedelta(microseconds=v)).strftime(fmt) for v in us
            ]
        else:
            want = [None if pd.isna(v) else v for v in p.dt.strftime(fmt)]
        assert got == want, fmt
    got = s.dt.strftime("%s").to_list()
    assert got == [None if v is None else str(v // 1_000_000) for v in us]
    pz = p.dt.tz_localize("UTC")
    for fmt in ("%z", "%Z", "%Y%z %Z"):
        got = s.dt.strftime(fmt).to_list()
        want = [None if pd.isna(v) else v for v in pz.dt.strftime(fmt)]
        assert got == want, fmt
    with pytest.raises(ValueError):
        s.dt.strftime("%Q")
    with pytest.raises(ValueError, match="%Q"):
        s.dt_format("%Q")


def test_dt_format_unit_codes():
    secs = 1_700_000_000
    for code, scale in ((0, 1), (1, 1000), (2, 1_000_000), (3, 1_000_000_000)):
        out = Series([secs * scale, None]).dt_format("%Y-%m-%d %H:%M:%S", code).to_list()
        assert out == ["2023-11-14 22:13:20", None], code
    with pytest.raises(ValueError):
        Series([0]).dt_format("%Y", 9)


def test_groupby_apply_and_filter_trace_into_the_engine(caplog):
    import logging

    df = DataFrame({"k": ["x", "y", "x", "y", "x"], "v": [3, 1, 5, 2, 3], "n": [1, 1, 2, 1, 1]})
    g = df.group_by("k")
    pg = df.to_pandas().groupby("k")
    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        # An aggregate: one group-by, keys + value.
        assert _d(g.apply(lambda grp: grp["v"].sum())) == {"k": ["x", "y"], "value": [11, 3]}
        assert (
            _d(g.apply(lambda grp: grp["v"].sum()))["value"]
            == pg.apply(lambda grp: grp["v"].sum(), **_PG_APPLY_KW).tolist()
        )
        # Arithmetic over aggregates.
        ratio = g.apply(lambda grp: grp["v"].sum() / grp["n"].sum())
        assert _d(ratio) == {"k": ["x", "y"], "value": [2.75, 1.5]}
        assert _d(g.apply(lambda grp: grp.size() * 2))["value"] == [6, 4]
        # A row expression over aggregates: one value per input row.
        centered = g.apply(lambda grp: grp["v"] - grp["v"].mean())
        assert isinstance(centered, Series)
        assert centered.to_list() == pytest.approx([-2 / 3, -0.5, 4 / 3, 0.5, -2 / 3])
        assert g.apply(lambda grp: grp.v * 2).to_list() == [6, 2, 10, 4, 6]
        # filter: a condition over aggregates.
        assert _d(g.filter(lambda grp: grp["v"].sum() > 5)) == _d(df.filter(df["k"].str_eq("x")))
        assert _d(g.filter(lambda grp: grp["v"].sum() > 5)) == pg.filter(
            lambda grp: grp["v"].sum() > 5
        ).to_dict("list")
        assert _d(g.filter(lambda grp: grp["v"].mean() > grp["n"].mean() * 2))["v"] == [3, 5, 3]
        assert _d(g.filter(lambda grp: grp.size() >= 3))["k"] == ["x", "x", "x"]
        assert _d(g.filter(lambda grp: grp["v"].sum() > 100)) == {"k": [], "v": [], "n": []}
        assert _d(df.group_by().apply(lambda grp: grp["v"].sum() / grp["n"].sum())) == {
            "value": [14 / 6]
        }
    assert caplog.records == []
    with pytest.raises(TypeError, match="condition over aggregates"):
        g.filter(lambda grp: grp["v"] > 2)
    with pytest.raises(TypeError, match="reduce every column"):
        g.filter(lambda grp: (grp["v"] - grp["v"].mean()) > 0)
    with pytest.raises(KeyError):
        g.apply(lambda grp: grp["nope"].sum())

    # The Python tier: a body the trace cannot follow, with the warning.
    def first_if_big(grp):
        return grp["v"].to_list()[0] if len(grp) > 2 else -1

    with caplog.at_level(logging.WARNING, logger="dftracer.utils"):
        assert _d(g.apply(first_if_big)) == {"k": ["x", "y"], "value": [3, -1]}
        assert _d(g.filter(lambda grp: len(grp) > 2))["v"] == [3, 5, 3]
        assert _d(g.apply(lambda grp: grp.head(1))) == {"k": ["x", "y"], "v": [3, 1], "n": [1, 1]}
        assert g.apply(lambda grp: grp["v"].sort_values()).to_list() == [3, 3, 5, 1, 2]
    messages = [r.getMessage() for r in caplog.records]
    assert len(messages) == 4
    assert messages[0].startswith("GroupBy.apply: 'first_if_big' could not be traced")
    assert messages[1].startswith("GroupBy.filter: '<lambda>'")
    assert all("per group" in m for m in messages)

    # Lazy: the traced forms as plan steps; no Python tier.
    lg = df.lazy().group_by("k")
    assert _d(lg.apply(lambda grp: grp["v"].sum() / grp["n"].sum()).collect()) == _d(ratio)
    assert _d(lg.apply(lambda grp: grp["v"] - grp["v"].mean()).collect())["value"] == pytest.approx(
        centered.to_list()
    )
    assert _d(lg.apply(lambda grp: grp.v * 2).collect()) == {"value": [6, 2, 10, 4, 6]}
    assert _d(lg.filter(lambda grp: grp["v"].sum() > 5).collect()) == _d(
        g.filter(lambda grp: grp["v"].sum() > 5)
    )
    with pytest.raises(TypeError, match="could not be traced"):
        lg.apply(first_if_big)


def test_datetime_index_methods_match_pandas():
    us = 1_000_000
    ts = [0, 30 * us, 60 * us, 45_000 * us, 45_030 * us, 86_430 * us, 172_800 * us]
    stamps = pd.to_datetime(ts, unit="us").astype("datetime64[us]")
    p = pd.DataFrame({"v": list(range(7))}, index=pd.Index(stamps, name="ts"))
    df = DataFrame.from_pandas(p)
    assert _d(df.at_time("00:00:30"))["v"] == p.at_time("00:00:30")["v"].tolist() == [1, 5]
    assert _d(df.at_time("12:30"))["v"] == p.at_time("12:30")["v"].tolist()
    assert (
        _d(df.between_time("00:00:10", "12:30"))["v"]
        == p.between_time("00:00:10", "12:30")["v"].tolist()
    )
    for inclusive in ("both", "neither", "left", "right"):
        assert (
            _d(df.between_time("00:00:30", "00:01:00", inclusive))["v"]
            == p.between_time("00:00:30", "00:01:00", inclusive=inclusive)["v"].tolist()
        ), inclusive
    # An end before the start wraps past midnight.
    assert (
        _d(df.between_time("12:30", "00:00:30"))["v"]
        == p.between_time("12:30", "00:00:30")["v"].tolist()
    )
    assert _d(df.first("1min"))["v"] == [0, 1]
    assert _d(df.last("1D"))["v"] == [5, 6]
    with pytest.raises(ValueError):
        df.at_time("25:00")
    with pytest.raises(TypeError):
        df.reset_index().at_time("00:00")  # no index

    ps = pd.DataFrame(
        {"v": [1.0, 2.0, 3.0]},
        index=pd.Index(pd.to_datetime([0, 2 * us, 3 * us], unit="us").astype("datetime64[us]")),
    )
    small = DataFrame.from_pandas(ps)
    assert _d(small.asfreq("1s"))["v"] == [1.0, None, 2.0, 3.0]
    assert (
        _d(small.asfreq("1s", method="ffill"))["v"] == ps.asfreq("1s", method="ffill")["v"].tolist()
    )
    assert (
        _d(small.asfreq("1s", method="bfill"))["v"] == ps.asfreq("1s", method="bfill")["v"].tolist()
    )
    assert _d(small.asfreq("1s", fill_value=0))["v"] == ps.asfreq("1s", fill_value=0)["v"].tolist()
    assert small.asfreq("1s").index_names() == small.index_names()
    with pytest.raises(ValueError, match="duplicate"):
        DataFrame.from_pandas(
            pd.DataFrame({"v": [1, 2]}, index=pd.to_datetime([0, 0], unit="us"))
        ).asfreq("1s")
    assert small.asfreq("1s")[small.index_names()[0]].dtype == small[small.index_names()[0]].dtype
    assert _d(small.first("2s"))["v"] == [1.0]
    assert _d(small.at_time("00:00:02"))["v"] == [2.0]


def test_groupby_fills_rolling_take_sample_resample_match_pandas():
    df = DataFrame(
        {
            "k": ["x", "y", "x", "x", "y", "x"],
            "v": [None, 1.0, 2.0, None, 4.0, 5.0],
            "n": [1, 2, 3, 4, 5, 6],
        }
    )
    p = df.to_pandas()
    g, pg = df.group_by("k"), p.groupby("k")
    lg = df.lazy().group_by("k")

    _same(g.ffill(), pg.ffill())
    _same(g.bfill(), pg.bfill())
    _same(lg.ffill().collect(), pg.ffill())
    _same(lg.bfill().collect(), pg.bfill())

    def rolled(kind, *args):
        out = getattr(pg.rolling(2), kind)(*args)
        return out.reset_index(level=0, drop=True).sort_index()

    for kind in ("sum", "mean", "min", "max"):
        _same(getattr(g.rolling(2), kind)(), rolled(kind))
        _same(getattr(lg.rolling(2), kind)().collect(), rolled(kind))
    for kind in ("var", "std", "median"):
        _same(getattr(g.rolling(2), kind)(), rolled(kind))
    _same(g.rolling(2).quantile(0.5), rolled("quantile", 0.5))
    _same(g.rolling(1).sum(), p[["v", "n"]])
    with pytest.raises(ValueError):
        g.rolling(0)
    with pytest.raises(TypeError, match="eager"):
        lg.rolling(2).std()

    # take / nth by list: the rows at those positions per group, input order.
    taken = pg.take([0, -1]).reset_index(level=0, drop=True).sort_index()
    _same(g.take([0, -1]), taken, ["v", "n"])
    _same(lg.take([0, -1]).collect(), taken, ["v", "n"])
    _same(g.nth([0, 1]), pg.nth([0, 1]))
    _same(lg.nth([0, 1]).collect(), pg.nth([0, 1]))
    assert _d(g.take([0, 0])) == _d(g.nth(0))
    assert len(g.take([])) == 0

    # sample: n rows per group (fewer for a smaller group), deterministic by
    # seed, in input order; the lazy plan picks the same rows.
    one = g.sample(2)
    assert _d(one)["k"] == ["x", "y", "x", "y"]
    assert _d(one)["n"] == sorted(_d(one)["n"])
    assert _d(lg.sample(2).collect()) == _d(one)
    assert _d(g.sample(2, seed=3)) != _d(one)
    assert _d(g.sample(2, random_state=3)) == _d(g.sample(2, seed=3))
    assert _d(g.sample(9))["n"] == [1, 2, 3, 4, 5, 6]
    assert [len(grp) for _, grp in g.sample(1).to_pandas().groupby("k")] == [1, 1]

    # resample within each group: keys + time bucket, one group_by.
    us = 1_000_000
    t = DataFrame(
        {
            "k": ["a", "b", "a", "a", "b"],
            "ts": [0, us, 2 * us, 3 * us, 9 * us],
            "v": [1, 2, 3, 4, 5],
        }
    ).set_index("ts")
    pt = pd.DataFrame(
        {"k": ["a", "b", "a", "a", "b"], "v": [1, 2, 3, 4, 5]},
        index=pd.to_datetime([0, us, 2 * us, 3 * us, 9 * us], unit="us"),
    )
    ref = pt.groupby("k").resample("2s")["v"].sum()
    ref = ref[ref != 0]  # an empty bucket is not emitted
    got = t.group_by("k").resample("2s").sum()
    assert _d(got) == {"k": ["a", "a", "b", "b"], "ts": [0, 2 * us, 0, 8 * us], "v": [1, 7, 2, 5]}
    assert _d(got)["v"] == ref.tolist()
    assert [int(ts.timestamp() * us) for _, ts in ref.index] == _d(got)["ts"]
    assert got.index_names() == ["k", "ts"]
    assert _d(t.group_by("k").resample("2s").size())["size"] == [1, 2, 1, 1]
    assert _d(t.group_by("k").resample("2s").agg(vmax=("v", "max")))["vmax"] == [1, 4, 2, 5]
    assert _d(t.group_by("k").resample(2 * us).sum()) == _d(got)
    lazy = t.reset_index().lazy().group_by("k").resample("2s", on="ts").sum().collect()
    assert _d(lazy) == _d(got)
    with pytest.raises(ValueError, match="group key"):
        t.group_by("k").resample("2s", on="k")
    with pytest.raises(KeyError):
        t.group_by("k").resample("2s", on="nope")
    typed = DataFrame({"k": t["k"], "ts": pa.array(pt.index), "v": t["v"]}).set_index("ts")
    assert _d(typed.group_by("k").resample("2s").sum())["v"] == [1, 7, 2, 5]


def test_tz_localize_and_tz_convert_match_pandas():
    us = 1_000_000
    ticks = [0, 3600 * us, 90_000 * us]
    s = Series(pa.array(pd.to_datetime(ticks, unit="us").astype("datetime64[ns]")))
    ps = pd.Series(pd.to_datetime(ticks, unit="us")).astype("datetime64[ns]")
    assert s.dt.tz is None
    utc = s.dt.tz_localize("UTC")
    assert utc.dt.tz == "UTC"
    assert str(utc.to_arrow().type) == "timestamp[ns, tz=UTC]"
    assert utc.to_pandas().equals(ps.dt.tz_localize("UTC"))
    # tz_convert keeps the instants and changes the zone the type carries.
    tokyo = utc.dt.tz_convert("Asia/Tokyo")
    assert tokyo.dt.tz == "Asia/Tokyo"
    assert tokyo.astype("int64").to_list() == utc.astype("int64").to_list()
    assert tokyo.to_pandas().equals(ps.dt.tz_localize("UTC").dt.tz_convert("Asia/Tokyo"))
    assert tokyo.to_pandas().dt.hour.tolist() == [9, 10, 10]
    # The .dt parts read the wall time of the zone.
    assert tokyo.dt.hour.to_list() == [9, 10, 10]
    assert utc.dt.hour.to_list() == [0, 1, 1]
    assert tokyo.dt.tz_convert(None).dt.tz is None
    assert utc.dt.tz_localize(None).dt.tz is None
    assert utc.dt.tz_localize(None).astype("int64").to_list() == [t * 1000 for t in ticks]
    tokyo_wall = s.dt.tz_localize("Asia/Tokyo")
    assert tokyo_wall.to_pandas().equals(ps.dt.tz_localize("Asia/Tokyo"))
    assert tokyo_wall.astype("int64").to_list() == [
        (t - 9 * 3600 * 1_000_000) * 1000 for t in ticks
    ]
    with pytest.raises(TypeError, match="(?i)already"):
        utc.dt.tz_localize("UTC")
    with pytest.raises(TypeError, match="naive"):
        s.dt.tz_convert("UTC")
    with pytest.raises(DFTUtilsValueError):
        Series([1, 2]).dt.tz_localize("UTC")

    df = DataFrame({"ts": s, "v": [1, 2, 3]}).set_index("ts")
    paris = df.tz_localize("UTC").tz_convert("Europe/Paris")
    assert paris["ts"].dt.tz == "Europe/Paris"
    assert paris.index_names() == ["ts"]
    assert _d(paris)["v"] == [1, 2, 3]
    pdf = pd.DataFrame({"v": [1, 2, 3]}, index=pd.to_datetime(ticks, unit="us"))
    assert (
        paris.to_pandas().index.tolist()
        == pdf.tz_localize("UTC").tz_convert("Europe/Paris").index.tolist()
    )
    with pytest.raises(TypeError):
        df.reset_index().tz_localize("UTC")  # no Timestamp index


def test_groupby_cumprod_wraps_integers_like_pandas():
    np = pytest.importorskip("numpy")
    big = 2**63 - 1
    k = [1, 1, 1, 2, 2, 2]
    i = [2**40, 2**40, 3, big, 2, 2]
    u = [2**32 + 1, 2**32 + 1, 3, 2**63, 2, 2]
    f = [1e200, 1e200, 3.0, 2.0, 3.0, 4.0]
    df = DataFrame(
        {
            "k": k,
            "i": Series.from_numpy(np.array(i, dtype=np.int64)),
            "u": Series.from_numpy(np.array(u, dtype=np.uint64)),
            "f": f,
        }
    )
    p = pd.DataFrame(
        {
            "k": k,
            "i": np.array(i, dtype=np.int64),
            "u": np.array(u, dtype=np.uint64),
            "f": f,
        }
    )
    want = p.groupby("k").cumprod()
    assert str(want["i"].dtype) == "int64" and str(want["u"].dtype) == "uint64"
    for got in (df.group_by("k").cumprod(), df.lazy().group_by("k").cumprod().collect()):
        out = _d(got)
        for c in ("i", "u", "f"):
            assert out[c] == want[c].tolist(), c
        assert [str(got.to_pandas()[c].dtype) for c in ("i", "u", "f")] == [
            "int64",
            "uint64",
            "float64",
        ]


def test_groupby_prod_cumprod_median_quantile_match_pandas():
    df = DataFrame(
        {
            "k": ["x", "y", "x", "x", "y", "x"],
            "v": [None, 1.0, 2.0, None, 4.0, 5.0],
            "n": [1, 2, 3, 4, 5, 6],
        }
    )
    p = df.to_pandas()
    g, pg, lg = df.group_by("k"), p.groupby("k"), df.lazy().group_by("k")
    _same(g.prod(), pg.prod(), ["v", "n"])
    _same(lg.prod().collect(), pg.prod(), ["v", "n"])
    _same(g.cumprod(), pg.cumprod())
    _same(lg.cumprod().collect(), pg.cumprod())
    assert _d(df.agg(v=("v", "prod")))["v"] == [40.0]
    # Exact quantiles, linear interpolation, one group_by per column.
    _same(g.median(), pg.median(), ["v", "n"])
    _same(lg.median().collect(), pg.median(), ["v", "n"])
    for q in (0.0, 0.3, 0.5, 0.9, 1.0):
        _same(g.quantile(q), pg.quantile(q), ["v", "n"])
        _same(lg.quantile(q).collect(), pg.quantile(q), ["v", "n"])
    _same(df.group_by().median(), p[["v", "n"]].median().to_frame().T)
    _same(df.group_by().quantile(0.3), p[["v", "n"]].quantile(0.3).to_frame().T)
    # A group with no present value keeps a null row, as pandas.
    holes = DataFrame({"k": ["x", "y"], "v": [None, 2.0]})
    assert _d(holes.group_by("k").median()) == {"k": ["x", "y"], "v": [None, 2.0]}
    with pytest.raises(ValueError):
        g.quantile(1.5)
    # The pandas name is the exact median, as the method gives.
    assert _d(g.agg("median")) == _d(g.median())
    with pytest.raises(ValueError, match="needs its level"):
        g.agg("quantile")
    # describe now carries the exact quartiles.
    ours = _d(g.describe())
    theirs = pg.describe()
    for c in ("v", "n"):
        for stat in ("count", "mean", "std", "min", "25%", "50%", "75%", "max"):
            assert _clean(ours[f"{c}_{stat}"]) == pytest.approx(theirs[(c, stat)].tolist()), (
                c,
                stat,
            )


def test_frame_and_series_windows_match_pandas():
    df = DataFrame({"a": [1.0, None, 3.0, 6.0, 2.0], "b": [2, 4, 1, 3, 5], "s": list("abcde")})
    p = df.to_pandas()[["a", "b"]]
    # rolling: a window holding a null is null (min_periods = window).
    for stat in ("sum", "mean", "min", "max", "var", "std", "median"):
        _same(getattr(df.rolling(2), stat)(), getattr(p.rolling(2), stat)())
    _same(df.rolling(3).quantile(0.3), p.rolling(3).quantile(0.3))
    assert df.rolling(2).sum().columns == ["a", "b"]
    # expanding: a null row repeats the previous value.
    for stat in ("sum", "mean", "min", "max", "count", "var", "std"):
        _same(getattr(df.expanding(), stat)(), getattr(p.expanding(), stat)())
        _same(
            DataFrame({"a": getattr(df["a"].expanding(), stat)()}),
            getattr(p["a"].expanding(), stat)().to_frame(),
        )
    # ewm: pandas adjust=True, a null row repeats and decays the weights.
    for kw in ({"alpha": 0.5}, {"span": 3}, {"com": 2}, {"halflife": 2}):
        _same(df.ewm(**kw).mean(), p.ewm(**kw).mean())
        _same(df.ewm(**kw).std(), p.ewm(**kw).std())
        _same(DataFrame({"a": df["a"].ewm(**kw).mean()}), p["a"].ewm(**kw).mean().to_frame())
    with pytest.raises(ValueError, match="exactly one"):
        df.ewm(alpha=0.5, span=3)
    with pytest.raises(ValueError):
        df.ewm()
    # sqrt / log keep a null a null.
    assert Series([None, 4.0]).sqrt().to_list() == [None, 2.0]
    assert Series([None, 1.0]).log().to_list() == [None, 0.0]


def test_last_pandas_names_match_pandas():
    q = DataFrame({"a": [1, 2, None], "b": [1.0, 5.0, 3.0], "s": ["x", "y", "z"]})
    o = DataFrame({"a": [1, 3, None], "b": [1.0, 5.0, 4.0], "s": ["x", "y", "q"]})
    pq, po = q.to_pandas(), o.to_pandas()
    _same_bool(q.isin([1, "x"]), pq.isin([1, "x"]))
    _same_bool(q.isin({"a": [2], "s": ["z"]}), pq.isin({"a": [2], "s": ["z"]}))
    _same_bool(q.isin(Series([5.0, 3.0])), pq.isin([5.0, 3.0]))
    _same(q.select("a", "b").combine(o, lambda x, y: x + y), (pq[["a", "b"]] + po[["a", "b"]]))
    assert _d(q.compare(o)) == {
        "row": [1, 2, 2],
        "column": ["a", "b", "s"],
        "self": ["2", "3.0", "z"],
        "other": ["3", "4.0", "q"],
    }
    assert _d(q.compare(q)) == {"row": [], "column": [], "self": [], "other": []}
    _same(q.corrwith(o), pq.corrwith(po, numeric_only=True).to_frame().T)
    text = q.info()
    assert text.startswith("DataFrame: 3 rows, 3 columns") and "a: int64, 2 present" in text
    assert list(q.set_index("a").rename_axis("idx").schema)[0] == "idx"
    assert q.set_index("a").rename_axis("idx").columns == ["b", "s"]
    assert q.set_index("a").rename_axis("idx").index_names() == ["idx"]
    named = q.rename_axis("idx")  # no index yet: the positions, under the name
    assert named.index_names() == ["idx"] and named.to_pandas().index.tolist() == [0, 1, 2]
    _same(q.kurt(), pq.kurtosis(numeric_only=True).to_frame().T)
    assert _d(q.select("a", "b").swapaxes()) == _d(q.select("a", "b").T)

    s = Series([1.0, None, 3.0, None, 5.0])
    ps = pd.Series([1.0, None, 3.0, None, 5.0])
    assert s.asof(3) == ps.asof(3) == 3.0
    assert s.asof(0) == 1.0
    with pytest.raises(IndexError):
        s.asof(9)
    assert math.isnan(s.autocorr(1)) and math.isnan(ps.autocorr(1))
    two = Series([1.0, 2.0, 4.0, 8.0])
    assert two.autocorr(1) == pytest.approx(pd.Series([1.0, 2.0, 4.0, 8.0]).autocorr(1))
    assert (
        s.combine_first(Series([9.0] * 5)).to_list()
        == ps.combine_first(pd.Series([9.0] * 5)).tolist()
    )
    patch = Series([None, 7.0, None, None, None])
    assert s.update(patch).to_list() == [1.0, 7.0, 3.0, None, 5.0]
    assert s.drop([0, 4]).to_list() == [None, 3.0, None]
    assert s.drop(2).to_list() == [1.0, None, None, 5.0]
    with pytest.raises(KeyError):
        s.drop(9)
    assert s.equals(Series([1.0, None, 3.0, None, 5.0]))
    assert not s.equals(Series([1, 2, 3, 4, 5]))
    assert not s.equals(Series([1.0, None, 3.0]))
    with pytest.raises(TypeError):
        s.pop(0)
    assert s.sem() == pytest.approx(ps.sem())
    assert math.isnan(Series([None, 1.0]).sem())
    assert s.xs(2) == 3.0
    assert s.sort_index().to_list() == s.to_list()
    assert s.sort_index(ascending=False).to_list() == s.to_list()[::-1]
    assert s.memory_usage() == s.nbytes

    # GroupBy: expanding, ewm, corr, cov.
    df = DataFrame(
        {
            "k": ["x", "y", "x", "x", "y", "x"],
            "v": [None, 1.0, 2.0, None, 4.0, 5.0],
            "n": [1, 2, 3, 4, 5, 6],
        }
    )
    p = df.to_pandas()
    g, pg = df.group_by("k"), p.groupby("k")

    def per_row(frame):
        return frame.reset_index(level=0, drop=True).sort_index()

    for stat in ("sum", "mean", "min", "max", "count", "var", "std"):
        _same(getattr(g.expanding(), stat)(), per_row(getattr(pg.expanding(), stat)()))
    _same(g.ewm(alpha=0.5).mean(), per_row(pg.ewm(alpha=0.5).mean()))
    _same(g.ewm(span=3).std(), per_row(pg.ewm(span=3).std()))
    corr = _d(g.corr())
    assert corr["k"] == ["x"] * 4 + ["y"] * 4 and corr["a"] == ["n", "n", "v", "v"] * 2
    for k, a, b, value in zip(corr["k"], corr["a"], corr["b"], corr["value"]):
        assert value == pytest.approx(pg.corr().loc[(k, a), b])
    cov = _d(g.cov())
    for k, a, b, value in zip(cov["k"], cov["a"], cov["b"], cov["value"]):
        assert value == pytest.approx(pg.cov().loc[(k, a), b])


def test_group_by_null_keys_and_view_columns():
    # A null key: dropped as pandas by default, its own group with dropna=False.
    g = DataFrame({"k": ["a", None, "a", ""], "y": [1.0, 3.0, 5.0, 7.0]})
    assert _d(g.group_by("k").sum()) == {"k": ["a", ""], "y": [6.0, 7.0]}
    assert g.to_pandas().groupby("k").sum().reset_index().to_dict("list") == _d(
        g.groupby("k").sum()
    )
    assert _d(g.group_by("k", dropna=False).sum()) == {"k": ["a", None, ""], "y": [6.0, 3.0, 7.0]}
    assert _d(g.lazy().group_by("k").size().collect()) == {"k": ["a", ""], "size": [2, 1]}
    assert _d(g.lazy().group_by("k", dropna=False).size().collect()) == {
        "k": ["a", None, ""],
        "size": [2, 1, 1],
    }
    f = DataFrame({"x": [1.0, None, 1.0, 0.0], "y": [1.0, 3.0, 5.0, 7.0]})
    assert _d(f.group_by("x", dropna=False).sum()) == {"x": [1.0, None, 0.0], "y": [6.0, 3.0, 7.0]}
    assert _d(f.group_by(["x"], dropna=False).size())["size"] == [2, 1, 1]
    assert _d(f.group_by("x").apply(lambda grp: grp["y"].sum())) == {
        "x": [1.0, 0.0],
        "value": [6.0, 7.0],
    }
    # A filter's result is a view; the group-by reads it as any column.
    v = Series([1.0, None, 3.0, None]).filter(Series([True, True, False, False]))
    frame = DataFrame({"x": v, "y": Series([1.0, 3.0])})
    assert _d(frame.group_by().agg(sx=("x", "sum"), sy=("y", "sum"))) == {"sx": [1.0], "sy": [4.0]}
    assert _d(frame.group_by("x", dropna=False).sum()) == {"x": [1.0, None], "y": [1.0, 3.0]}


def test_to_pandas_arrow_shares_buffers():
    df = DataFrame(
        {"a": list(range(1000)), "b": [float(i) for i in range(1000)], "s": ["x"] * 1000}
    )
    default = df.to_pandas()
    # pandas 3 gives its string dtype where pandas 2 gave object.
    assert [str(t) for t in default.dtypes][:2] == ["int64", "float64"]
    assert str(default.dtypes.iloc[2]) in ("object", "str")
    shared = df.to_pandas(arrow=True)
    assert [str(t) for t in shared.dtypes] == [
        "int64[pyarrow]",
        "double[pyarrow]",
        "string[pyarrow]",
    ]
    ours = df.to_arrow().column("a").chunks[0].buffers()[1].address
    assert _pa_chunked(shared["a"]).chunks[0].buffers()[1].address == ours
    assert default["a"].to_numpy().ctypes.data != ours
    assert shared["a"].tolist() == default["a"].tolist()
    one = df["b"].to_pandas(arrow=True)
    assert str(one.dtype) == "double[pyarrow]" and one.tolist() == default["b"].tolist()


def test_groupby_column_selection_and_series_key_match_pandas():
    df = DataFrame(
        {"k": ["x", "y", "x", "y", "x"], "a": [3, 1, 4, 2, 3], "b": [1.0, 5.0, 2.0, 5.0, 0.5]}
    )
    pdf = df.to_pandas()
    # groupby(k)["b"].agg([...]): the outputs by aggregate name, as pandas.
    ours = _d(df.groupby("k")["b"].agg(["sum", "mean"]))
    ref = pdf.groupby("k")["b"].agg(["sum", "mean"])
    assert ours == {"k": ["x", "y"], "sum": ref["sum"].tolist(), "mean": ref["mean"].tolist()}
    one = df.groupby("k")["b"].sum()
    assert one.name == "b" and one.index.to_list() == ["x", "y"]
    assert one.to_list() == pdf.groupby("k")["b"].sum().tolist()
    kept = df.groupby("k")[["a"]].agg("max")
    assert list(kept.columns) == ["a"] and kept.index_names() == ["k"]
    # A Series key: the group column is named `key`, groups sorted as pandas.
    ours = _d(df.groupby(df["a"] // 2)["b"].agg(["count", "sum"]))
    ref = pdf.groupby(pdf["a"] // 2)["b"].agg(["count", "sum"])
    assert ours["key"] == [0, 1, 2]
    assert dict(zip(ours["key"], ours["count"])) == ref["count"].to_dict()
    assert dict(zip(ours["key"], ours["sum"])) == ref["sum"].to_dict()
    # A non-name is simply not in the frame.
    assert (df["a"] in df) is False


def test_frame_repr_small():
    df = DataFrame({"a": [1, 22, None], "f": [1.5, 2.25, None], "s": ["x", "yy", None]})
    assert repr(df) == (
        "      a     f     s\n0     1  1.50     x\n1    22  2.25    yy\n2  None   NaN  None"
    )
    assert str(df) == repr(df)


def test_frame_repr_floats_follow_pandas_notation():
    big = DataFrame({"a": [150870205377.018188, 1.0]})
    assert repr(big) == "              a\n0  1.508702e+11\n1  1.000000e+00"
    tiny = DataFrame({"a": [1e-05, 2.0]})
    assert repr(tiny) == "         a\n0  0.00001\n1  2.00000"
    finer = DataFrame({"a": [1e-07, 2.0]})
    assert repr(finer) == "              a\n0  1.000000e-07\n1  2.000000e+00"


def test_frame_html_matches_repr_cells():
    df = DataFrame({"a": [1, 22], "s": ["<x>", None]})
    out = df._repr_html_()
    assert out.startswith('<table border="1" class="dataframe">')
    assert "<th></th><th>a</th><th>s</th>" in out
    assert "<tr><th>0</th><td>1</td><td>&lt;x&gt;</td></tr>" in out
    assert "<tr><th>1</th><td>22</td><td>None</td></tr>" in out
    assert "rows x" not in out


def test_frame_html_cuts_rows_like_repr():
    df = DataFrame({"a": list(range(100))})
    out = df._repr_html_()
    assert out.count("<tr>") == 11
    assert "<td>...</td>" in out
    assert out.endswith("<p>100 rows x 1 columns</p>")


def test_frame_html_empty_shows_columns():
    df = DataFrame({"a": [1, 2]}).head(0)
    assert df._repr_html_() == "<pre>Empty DataFrame\nColumns: [a]\nIndex: []</pre>"


def test_frame_repr_empty_shows_columns():
    df = DataFrame({"a": [1, 2], "b": ["x", "y"]}).head(0)
    assert repr(df) == "Empty DataFrame\nColumns: [a, b]\nIndex: []"


def test_frame_repr_long_cuts_rows():
    n = 100
    df = DataFrame({"a": list(range(n)), "b": [float(i) for i in range(n)]})
    lines = repr(df).split("\n")
    assert lines[0].split() == ["a", "b"]
    assert [ln.split()[0] for ln in lines[1:12]] == [
        "0", "1", "2", "3", "4", "...", "95", "96", "97", "98", "99",
    ]  # fmt: skip
    assert lines[-1] == "[100 rows x 2 columns]"
    assert len(lines) == 14


def test_frame_repr_exactly_sixty_rows_is_whole():
    df = DataFrame({"a": list(range(60))})
    out = repr(df)
    assert "..." not in out and "rows x" not in out
    assert len(out.split("\n")) == 61


def test_series_repr():
    s = Series.from_list([1, 22, 3])
    assert repr(s) == "0     1\n1    22\n2     3\ndtype: int64"
    long = repr(Series.from_list(list(range(100))))
    lines = long.split("\n")
    assert lines[5].split() == ["...", "..."]
    assert lines[-1] == "Length: 100, dtype: int64"
    assert len(lines) == 12


def _sort_frame():
    return DataFrame(
        {
            "app": ["b", "a", "b", None, "a", "c"],
            "n": [3, 1, 3, 9, 2, 1],
            "v": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
        }
    )


def test_groupby_sorts_by_default():
    df = _sort_frame()
    gb = df.groupby("app")
    assert gb.size().index.to_list() == ["a", "b", "c"]
    assert gb.size().to_list() == [2, 2, 1]
    assert gb.sum()["v"].to_list() == [7.0, 4.0, 6.0]
    assert gb.agg(total=("v", "sum"))["app"].to_list() == ["a", "b", "c"]
    assert gb.median()["app"].to_list() == ["a", "b", "c"]
    keep = df.groupby("app", dropna=False).size()
    assert keep.index.to_list() == ["a", "b", "c", None]


def test_groupby_sorts_numeric_and_composite_keys():
    df = _sort_frame()
    out = df.groupby(["app", "n"]).size().reset_index()
    assert list(zip(out["app"].to_list(), out["n"].to_list())) == [
        ("a", 1),
        ("a", 2),
        ("b", 3),
        ("c", 1),
    ]
    assert df.groupby("n").sum()["n"].to_list() == [1, 2, 3, 9]
    assert df.groupby("n").agg(total=("v", "sum"))["n"].to_list() == [1, 2, 3, 9]


def test_groupby_sort_false_keeps_engine_order():
    df = _sort_frame()
    expected = df.group_by("app").size()
    assert df.groupby("app", sort=False).size().index.to_list() == expected["app"].to_list()
    assert df.groupby("app", sort=False).sum()["app"].to_list() == expected["app"].to_list()
    assert df.group_by("app").size()["app"].to_list() == expected["app"].to_list()


def test_groupby_median_of_an_empty_frame_keeps_its_columns():
    df = DataFrame.from_dict({"k": [1, 1, 2], "v": [1.0, 3.0, 5.0]})
    empty = df[df["k"] == 9]
    out = empty.groupby("k").median()
    assert out.shape == (0, 2)
    assert out.columns == ["k", "v"]
    assert empty.groupby("k").quantile(0.9).shape == (0, 2)


def test_expression_takes_the_pandas_names():
    from dftracer.utils import col

    df = DataFrame.from_dict({"a": ["MPI_x", "ab", None], "n": [1, 5, 3]})
    same = [
        (col("n").isin([1, 3]), col("n").is_in([1, 3])),
        (col("a").startswith("MPI_"), col("a").starts_with("MPI_")),
        (col("a").str.startswith("MPI_"), col("a").str.starts_with("MPI_")),
        (col("a").str.endswith("b"), col("a").str.ends_with("b")),
        (col("n").between(2, 5), col("n").is_between(2, 5)),
        (col("a").isnull(), col("a").is_null()),
        (col("a").notnull(), col("a").is_not_null()),
    ]
    for pandas_name, polars_name in same:
        assert df.filter(pandas_name).to_dict() == df.filter(polars_name).to_dict()
    out = df.with_columns(
        u=col("a").str.upper(),
        k=col("a").str.len(),
        c=col("n").cumsum(),
        f=col("n").astype("float64"),
    )
    assert out["u"].to_list() == ["MPI_X", "AB", None]
    assert out["k"].to_list() == [5, 2, None]
    assert out["c"].to_list() == [1, 6, 9]
    assert out["f"].to_list() == [1.0, 5.0, 3.0]


def test_series_round_with_decimals_matches_numpy():
    import numpy as np

    rng = np.random.default_rng(4)
    xs = list(rng.uniform(-1e4, 1e4, 5000)) + [2.675, 1.005, 0.125, -0.125, 2.5]
    s = DataFrame.from_dict({"x": xs})["x"]
    for d in [-2, -1, 0, 1, 2, 3]:
        assert s.round(d).to_list() == np.round(np.array(xs), d).tolist()
    i = DataFrame.from_dict({"i": [1, 25, 35, 149, -151]})
    assert i["i"].round(-1).to_list() == [0, 20, 40, 150, -150]
    assert i["i"].round(2).to_list() == [1, 25, 35, 149, -151]
    assert i.round(-1)["i"].dtype == i["i"].dtype


def test_pivot_table_takes_several_keys_and_a_median():
    import numpy as np

    pd = pytest.importorskip("pandas")
    rng = np.random.default_rng(5)
    rows = {
        "s": list(rng.choice(["x", "y", "z"], 300)),
        "n": [int(v) for v in rng.choice([1, 2, 4], 300)],
        "p": [int(v) for v in rng.choice([1, 2, 8], 300)],
        "v": list(rng.random(300)),
    }
    df, pdf = DataFrame.from_dict(rows), pd.DataFrame(rows)
    for agg in ["median", "mean", "count", "first"]:
        got = df.pivot_table(values="v", index=["s", "n"], columns="p", aggfunc=agg).to_pandas()
        want = pdf.pivot_table(values="v", index=["s", "n"], columns="p", aggfunc=agg).reset_index()
        assert [str(c) for c in got.columns] == [str(c) for c in want.columns]
        assert got[["s", "n"]].values.tolist() == want[["s", "n"]].values.tolist()
        assert np.allclose(
            got.iloc[:, 2:].astype(float).values,
            want.iloc[:, 2:].astype(float).values,
            equal_nan=True,
        )


def test_duplicated_matches_pandas():
    rows = {"k": [1, 2, 1, None, 2, None, 1], "s": ["a", "b", "a", "c", "x", "c", "a"]}
    df, pdf = DataFrame.from_dict(rows), pd.DataFrame(rows)
    for keep in ["first", "last", False]:
        assert df.duplicated(keep=keep).to_list() == pdf.duplicated(keep=keep).tolist()
        assert df.duplicated("k", keep=keep).to_list() == pdf.duplicated("k", keep=keep).tolist()
        got = df.with_columns(d=col("k").duplicated(keep=keep))["d"].to_list()
        assert got == pdf["k"].duplicated(keep=keep).tolist()


def test_over_keeps_rows_with_a_null_key():
    df = DataFrame.from_dict({"k": ["a", None, "a", None, "b"], "v": [1, 2, 3, 4, 5]})
    exprs = {
        "s": col("v").sum().over("k"),
        "c": col("v").cum_sum().over("k"),
        "n": col("v").cum_count().over("k"),
        "m": (col("v") * 2).max().over("k"),
    }
    want = {"s": [4, 6, 4, 6, 5], "c": [1, 2, 4, 6, 5], "n": [1, 1, 2, 2, 1], "m": [6, 8, 6, 8, 10]}
    eager = df.with_columns(**exprs)
    lazy = df.lazy().with_columns(**exprs).collect()
    for name, values in want.items():
        assert eager[name].to_list() == values
        assert lazy[name].to_list() == values


def test_isascii_matches_python():
    v = ["abc", "café", "", None]
    s = DataFrame.from_dict({"a": v})["a"]
    want = [None if x is None else x.isascii() for x in v]
    assert s.str.isascii().to_list() == want
    assert (
        DataFrame.from_dict({"a": v}).with_columns(b=col("a").str.isascii())["b"].to_list() == want
    )


def test_encode_and_decode_round_trip_utf8():
    v = ["ab", "é", "", None]
    df = DataFrame.from_dict({"a": v})
    b = df["a"].str.encode("utf-8")
    assert b.to_list() == [None if x is None else x.encode() for x in v]
    assert b.str.decode("utf-8").to_list() == v
    out = df.with_columns(e=col("a").str.encode()).with_columns(d=col("e").str.decode())
    assert out["e"].to_list() == b.to_list()
    assert out["d"].to_list() == v
    bad = DataFrame.from_dict({"b": [b"ok", b"\xff\xfe", None]})["b"]
    assert bad.str.decode(errors="null").to_list() == ["ok", None, None]
    with pytest.raises(ValueError, match="not valid utf-8"):
        bad.str.decode()
    with pytest.raises(ValueError, match="only utf-8"):
        df["a"].str.encode("latin-1")


def test_extractall_matches_pandas():
    v = ["a1b22", None, "xyz", "c333"]
    s = DataFrame.from_dict({"a": v})["a"]
    for pat in [r"([a-z])(\d+)", r"(?P<letter>[a-z])(?P<num>\d+)?"]:
        got = s.str.extractall(pat).to_pandas()
        want = pd.Series(v).str.extractall(pat).reset_index()
        want.columns = ["row", "match"] + [str(c) for c in want.columns[2:]]
        assert got.columns.tolist() == want.columns.tolist()
        assert got[["row", "match"]].values.tolist() == want[["row", "match"]].values.tolist()
        for c in want.columns[2:]:
            assert _clean(got[c].tolist()) == _clean(want[c].tolist())
    none = DataFrame.from_dict({"a": ["xyz", None]})["a"].str.extractall(r"(\d)")
    assert none.shape == (0, 3)
    with pytest.raises(ValueError, match="no capture group"):
        s.str.extractall(r"\d")


_UNICODE_ROWS = [
    "café au lait",
    "café",
    "ﬁnal ﬂow ﬃx",
    "ＡＢＣ １２３",
    "가나다 가",
    "Å angstrom Å Å",
    "x² + y³ = ½",
    "ạ̇ and ạ̇",
    "plain ascii",
    "",
    None,
]


def _same_on_every_path(rows, op, want):
    assert op(Series.from_list(rows)).to_list() == want
    df = DataFrame.from_dict({"a": rows})
    assert df.with_columns(b=op(col("a")))["b"].to_list() == want
    assert df.lazy().with_columns(b=op(col("a"))).collect()["b"].to_list() == want


@pytest.mark.parametrize("form", ["NFC", "NFKC", "NFD", "NFKD"])
def test_str_normalize_matches_pandas(form):
    want = _clean(pd.Series(_UNICODE_ROWS).str.normalize(form).tolist())
    _same_on_every_path(_UNICODE_ROWS, lambda x: x.str.normalize(form), want)


def test_str_normalize_rejects_a_bad_form():
    s = Series.from_list(["a"])
    with pytest.raises(ValueError):
        s.str.normalize("NFX")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        col("a").str.normalize("nfc")  # type: ignore[arg-type]


def _translate_rows():
    return [
        "hello world",
        "café € 5",
        "ééé",
        "",
        None,
        "tab\there\nnew",
        "\U0001f600 smile \U0001f600",
        "aAbB",
    ]


_TRANSLATE_TABLES = [
    {ord("l"): None, ord("o"): "0", ord("w"): "vv"},
    {"l": None, "o": "0", "w": "vv"},
    {"é": "e", "€": "EUR", "5": None, ord("a"): 65},
    {0x1F600: ":)", ord("\t"): "    ", ord("\n"): None},
    {ord("a"): "", ord("A"): None, ord("b"): "éé"},
    {},
]


@pytest.mark.parametrize("table", _TRANSLATE_TABLES)
def test_str_translate_matches_pandas(table):
    rows = _translate_rows()
    ref = {(ord(k) if isinstance(k, str) else k): v for k, v in table.items()}
    want = _clean(pd.Series(rows).str.translate(ref).tolist())
    _same_on_every_path(rows, lambda x: x.str.translate(table), want)


def test_str_translate_rejects_a_bad_table():
    s = Series.from_list(["abc"])
    with pytest.raises(ValueError):
        s.str.translate({"ab": "x"})
    with pytest.raises(ValueError):
        s.str.translate({"a": "x", 97: "y"})
    with pytest.raises(TypeError):
        s.str.translate({"a": 1.5})  # type: ignore[dict-item]
    with pytest.raises(ValueError):
        col("a").str.translate({"ab": "x"})


def _wrap_corpus():
    import random

    rng = random.Random(20261012)
    words = [
        "a",
        "an",
        "the",
        "quick",
        "brown",
        "supercalifragilistic",
        "goof-ball",
        "well-known-fact",
        "-b",
        "x--y",
        "end--",
        "--start",
        "a-b-c-d",
        "dash-",
        "pneumonoultramicroscopic",
        "foo.bar",
        "e-mail",
        "-",
        "--",
        "---",
        "a--",
        "1-2-3",
        "ab-cd--ef",
    ]
    seps = [" ", " ", " ", "  ", "\t", "\n", " \n ", "\r", "\x0b", "\x0c"]
    rows = []
    for _ in range(80):
        n = rng.randrange(0, 14)
        text = ""
        for i in range(n):
            text += rng.choice(words)
            if i < n - 1 or rng.random() < 0.3:
                text += rng.choice(seps)
        if rng.random() < 0.15:
            text = rng.choice(seps) + text
        rows.append(text)
    rows += ["", "   ", "\t\t", "a", " a ", "x" * 80, "ab" * 40 + " " + "-".join(["q"] * 20)]
    rows.insert(5, None)
    return rows


_WRAP_VARIANTS = [
    {},
    {"expand_tabs": False},
    {"replace_whitespace": False},
    {"expand_tabs": False, "replace_whitespace": False},
    {"drop_whitespace": False},
    {"break_long_words": False},
    {"break_on_hyphens": False},
    {"break_long_words": False, "break_on_hyphens": False, "drop_whitespace": False},
]


# CPython 3.13.10 and 3.14.1 stopped putting an empty piece of a long word on
# a full line; pandas wraps with the host textwrap, and str.wrap follows the
# newer rule.
_WRAP_AS_HOST = pytest.mark.skipif(
    textwrap.wrap(" abc", 1) != ["a", "b", "c"],
    reason="the host textwrap predates CPython 3.13.10 and 3.14.1",
)


@_WRAP_AS_HOST
@pytest.mark.parametrize("opts", _WRAP_VARIANTS, ids=lambda o: ",".join(o) or "default")
def test_str_wrap_matches_pandas(opts):
    rows = _wrap_corpus()
    s = Series.from_list(rows)
    ps = pd.Series(rows)
    for width in range(1, 31):
        want = _clean(ps.str.wrap(width, **opts).tolist())
        assert s.str.wrap(width, **opts).to_list() == want, (width, opts)


@_WRAP_AS_HOST
def test_str_wrap_expression_matches_pandas():
    rows = _wrap_corpus()
    df = DataFrame.from_dict({"a": rows})
    for width, opts in [
        (7, {}),
        (12, {"break_on_hyphens": False}),
        (20, {"drop_whitespace": False}),
    ]:
        want = _clean(pd.Series(rows).str.wrap(width, **opts).tolist())
        assert df.with_columns(b=col("a").str.wrap(width, **opts))["b"].to_list() == want
        lazy = df.lazy().with_columns(b=col("a").str.wrap(width, **opts)).collect()
        assert lazy["b"].to_list() == want


def test_str_wrap_rejects_a_bad_width():
    for width in (0, -1):
        with pytest.raises(ValueError):
            Series.from_list(["a b"]).str.wrap(width)
        with pytest.raises(ValueError):
            col("a").str.wrap(width)


def test_sketch_quantile_matches_duql_merge(tmp_path):
    import gzip
    import random

    from dftracer.utils.trace import TraceViewer

    trace = str(tmp_path / "t.pfw.gz")
    rng = random.Random(3)
    with gzip.open(trace, "wt") as f:
        for i in range(3000):
            f.write(
                '{"ph":1,"name":"%s","cat":"c","pid":%d,"tid":1,"ts":%d,"dur":%d,"args":{}}\n'
                % ("abc"[i % 3], i % 7, i, rng.randint(1, 10**6))
            )
    tv = TraceViewer(trace, str(tmp_path / "idx"))
    parts = tv.duql("group name, pid { s = sketch(dur) }").collect()
    want = tv.duql(
        "group name, pid { s = sketch(dur) }"
        " | group name { q50 = quantile(merge(s), 0.5), q99 = quantile(merge(s), 0.99) }"
        " | sort name"
    ).collect()
    aggs = {"q50": col("s").sketch_quantile(0.5), "q99": col("s").sketch_quantile(0.99)}
    eager = parts.groupby("name", as_index=False).agg(**aggs)
    lazy = parts.lazy().group_by("name").agg(**aggs).sort("name").collect()
    assert eager.to_dict() == want.to_dict()
    assert lazy.to_dict() == want.to_dict()
    bad = DataFrame.from_dict({"k": [1, 1, 2], "s": [None, "not a sketch", None]})
    assert bad.groupby("k").agg(q=col("s").sketch_quantile(0.5))["q"].to_list() == [None, None]
    with pytest.raises(ValueError, match="q must be in"):
        col("s").sketch_quantile(1.5)
