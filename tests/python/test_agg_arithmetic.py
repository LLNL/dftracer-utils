# SPDX-License-Identifier: MIT
"""``group_by(...).agg`` over arithmetic on aggregates, eager and lazy,
against polars."""

import math
from typing import Any, Callable, Dict, List

import pytest

from dftracer.utils import DataFrame, col

pl = pytest.importorskip("polars")

# Group 3 has one row, group 4 has no value of "a" and "i" at all.
DATA: Dict[str, List[Any]] = {
    "k": [1, 1, 1, 2, 2, 2, 3, 4, 4],
    "g": [0, 0, 1, 0, 1, 1, 0, 0, 0],
    "a": [1.0, 2.0, None, 3.0, 5.0, 4.0, 6.0, None, None],
    "b": [4.0, None, 7.0, 2.5, 1.0, 8.0, 0.0, 1.0, 3.0],
    "i": [3, 1, None, 4, 1, 5, 9, None, None],
    "j": [2, 7, 1, None, 2, 8, 1, 2, 3],
}

Case = Callable[[Any], Any]

CASES: Dict[str, Case] = {
    "sub": lambda c: c("a").max() - c("b").min(),
    "add": lambda c: c("a").sum() + c("b").mean(),
    "mul": lambda c: c("i").sum() * c("j").max(),
    "div_float": lambda c: c("a").sum() / c("b").sum(),
    "div_int": lambda c: c("i").sum() / c("j").sum(),
    "div_zero": lambda c: c("j").sum() / (c("j").min() - c("j").min()),
    "agg_add_lit": lambda c: c("a").max() + 1,
    "lit_add_agg": lambda c: 1 + c("a").max(),
    "agg_sub_lit": lambda c: c("i").max() - 2,
    "lit_sub_agg": lambda c: 10 - c("i").max(),
    "agg_mul_lit": lambda c: c("a").min() * 2.5,
    "lit_mul_agg": lambda c: 3 * c("i").min(),
    "agg_div_lit": lambda c: c("i").sum() / 4,
    "lit_div_agg": lambda c: 100 / c("a").sum(),
    "pow_float": lambda c: c("a").mean() ** 2,
    "pow_int": lambda c: c("i").max() ** 2,
    "pow_zero": lambda c: c("a").max() ** 0,
    "lit_pow": lambda c: 2.0 ** c("a").min(),
    "agg_pow_agg": lambda c: c("b").max() ** c("a").min(),
    "agg_pow_expr": lambda c: c("a").max() ** (c("b").min() - 1),
    "expr_pow_agg": lambda c: (c("a").max() - 1) ** c("b").min(),
    "neg_agg": lambda c: -c("a").max(),
    "neg_expr": lambda c: -(c("i").max() - c("j").min()),
    "expr_add_agg": lambda c: (c("a").max() - c("a").min()) + c("b").max(),
    "agg_sub_expr": lambda c: c("b").max() - (c("a").max() * 2),
    "nested": lambda c: (c("a").max() - c("b").min()) / c("a").count(),
    "same_agg_twice": lambda c: c("a").max() / c("a").max(),
    "computed_value": lambda c: (c("a") * 2).max() - c("a").min(),
}


def _ours() -> DataFrame:
    return DataFrame(DATA)


def _same(got: Any, want: Any, keys: List[str]) -> None:
    left = pl.DataFrame(got.to_dict())
    assert left.columns == want.columns
    a, b = left.sort(keys).to_dict(as_series=False), want.sort(keys).to_dict(as_series=False)
    for name in want.columns:
        assert len(a[name]) == len(b[name]), name
        for x, y in zip(a[name], b[name]):
            if y is None:
                assert x is None, (name, a[name], b[name])
            elif isinstance(y, float):
                assert isinstance(x, float), (name, a[name], b[name])
                assert (math.isnan(x) and math.isnan(y)) or x == pytest.approx(y, rel=1e-9), (
                    name,
                    a[name],
                    b[name],
                )
            else:
                assert type(x) is type(y) and x == y, (name, a[name], b[name])


@pytest.mark.parametrize("name", list(CASES))
def test_eager_matches_polars(name: str) -> None:
    make = CASES[name]
    got = _ours().group_by("k").agg(make(col).alias("r"))
    want = pl.DataFrame(DATA).group_by("k").agg(make(pl.col).alias("r"))
    _same(got, want, ["k"])


@pytest.mark.parametrize("name", list(CASES))
def test_lazy_matches_polars(name: str) -> None:
    make = CASES[name]
    got = _ours().lazy().group_by("k").agg(make(col).alias("r")).collect()
    want = pl.DataFrame(DATA).group_by("k").agg(make(pl.col).alias("r"))
    _same(got, want, ["k"])


@pytest.mark.parametrize("lazy", [False, True])
def test_corr_squared_over_two_keys(lazy: bool) -> None:
    data: Dict[str, List[Any]] = {
        "id2": [1] * 5 + [1] * 4 + [2] * 4 + [3],
        "id4": [1] * 5 + [2] * 4 + [1] * 4 + [1],
        "v1": [1, 2, None, 4, 5, 3, 1, 4, 1, 9, 2, 6, 5, 3],
        "v2": [2, 1, 4, None, 9, 2, 7, 1, 8, 2, 8, 1, 8, 4],
    }
    frame = DataFrame(data)
    expr = (col("v1").corr(col("v2")) ** 2).alias("r2")
    got = (
        frame.lazy().group_by(["id2", "id4"]).agg(expr).collect()
        if lazy
        else frame.group_by(["id2", "id4"]).agg(expr)
    )
    want = pl.DataFrame(data).group_by("id2", "id4").agg((pl.corr("v1", "v2") ** 2).alias("r2"))
    single = (pl.col("id2") == 3) & (pl.col("id4") == 1)
    rows = pl.DataFrame(got.to_dict())
    others = DataFrame(rows.filter(~single).to_dict(as_series=False))
    _same(others, want.filter(~single), ["id2", "id4"])
    # The corr aggregate of this engine gives 0.0 for a one-row group, where
    # polars gives NaN.
    assert rows.filter(single)["r2"].to_list() == [0.0]


def _mixed(c: Any) -> List[Any]:
    return [
        c("a").sum().alias("s"),
        (c("a").max() - c("b").min()).alias("r"),
        c("b").max().alias("m"),
        (c("a").max() * c("j").sum()).alias("t"),
    ]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("form", ["positional", "list", "keyword"])
def test_computed_beside_plain_keeps_the_argument_order(lazy: bool, form: str) -> None:
    def run(frame: Any, c: Any) -> Any:
        items = _mixed(c)
        grouped = frame.group_by("k")
        if form == "positional":
            return grouped.agg(*items)
        if form == "list":
            return grouped.agg(items)
        return grouped.agg(
            s=c("a").sum(),
            r=c("a").max() - c("b").min(),
            m=c("b").max(),
            t=c("a").max() * c("j").sum(),
        )

    frame = _ours()
    got = run(frame.lazy(), col).collect() if lazy else run(frame, col)
    _same(got, run(pl.DataFrame(DATA), pl.col), ["k"])


@pytest.mark.parametrize("lazy", [False, True])
def test_whole_frame_as_one_group(lazy: bool) -> None:
    frame = _ours()
    expr = ((col("a").max() - col("b").min()) / col("a").count()).alias("r")
    got = frame.lazy().group_by([]).agg(expr).collect() if lazy else frame.group_by([]).agg(expr)
    want = pl.DataFrame(DATA).select(
        ((pl.col("a").max() - pl.col("b").min()) / pl.col("a").count()).alias("r")
    )
    assert got.columns == ["r"]
    assert got["r"].to_list() == pytest.approx(want["r"].to_list())


@pytest.mark.parametrize("lazy", [False, True])
def test_empty_input(lazy: bool) -> None:
    frame = _ours().head(0)
    expr = (col("a").max() ** 2 - col("b").min()).alias("r")
    got = frame.lazy().group_by("k").agg(expr).collect() if lazy else frame.group_by("k").agg(expr)
    assert got.columns == ["k", "r"] and len(got) == 0


def test_pandas_groupby_keeps_the_keys_as_the_index() -> None:
    expr = (col("a").max() - col("b").min()).alias("r")
    got = _ours().groupby("k").agg(expr)
    plain = _ours().groupby("k").agg(col("a").max().alias("r"))
    assert got.columns == plain.columns
    assert got.index_names() == plain.index_names()
    assert got.reset_index()["k"].to_list() == [1, 2, 3, 4]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize(
    "make,error,match",
    [
        (lambda: col("a").max() - col("b").min(), TypeError, "alias"),
        (lambda: (col("a") - col("b").min()).alias("r"), TypeError, "outside an aggregate"),
        (lambda: (col("a") ** col("b").min()).alias("r"), TypeError, "outside an aggregate"),
        (lambda: (col("a") * 2).alias("r"), TypeError, "no aggregate"),
        (lambda: (col("a").max() - 1).cum_sum().alias("r"), TypeError, "cumsum"),
        (lambda: (col("a").max() - 1).alias("k"), ValueError, "k"),
        (
            lambda: [col("a").sum().alias("r"), (col("a").max() - 1).alias("r")],
            ValueError,
            "'r'",
        ),
        (
            lambda: [(col("a").max() - 1).alias("r"), (col("a").min() - 1).alias("r")],
            ValueError,
            "'r'",
        ),
    ],
)
def test_refused(lazy: bool, make: Callable[[], Any], error: type, match: str) -> None:
    frame = _ours()
    grouped = frame.lazy().group_by("k") if lazy else frame.group_by("k")
    items = make()
    with pytest.raises(error, match=match):
        grouped.agg(*(items if isinstance(items, list) else [items]))


@pytest.mark.parametrize("lazy", [False, True])
def test_negation_of_a_row_expression(lazy: bool) -> None:
    frame = _ours()
    named = (-(col("a") - col("b"))).alias("r")
    got = frame.lazy().select(named).collect() if lazy else frame.select(named)
    want = pl.DataFrame(DATA).select((-(pl.col("a") - pl.col("b"))).alias("r"))
    assert got["r"].to_list() == want["r"].to_list()


@pytest.mark.parametrize("lazy", [False, True])
def test_negation_of_a_duration_aggregate(lazy: bool) -> None:
    pytest.importorskip("pyarrow")
    data = pl.DataFrame({"k": [1, 1, 2], "d": pl.Series([5, 9, None], dtype=pl.Duration("us"))})
    frame = DataFrame.from_arrow(data.to_arrow())
    expr = (-col("d").max()).alias("r")
    got = frame.lazy().group_by("k").agg(expr).collect() if lazy else frame.group_by("k").agg(expr)
    want = data.group_by("k").agg((-pl.col("d").max()).alias("r"))
    _same(got, want, ["k"])


def test_lazy_computed_value_matches_eager() -> None:
    expr = ((col("a") * 2).max() - 1).alias("r")
    got = _ours().lazy().group_by("k").agg(expr).collect()
    want = _ours().group_by("k").agg(expr)
    assert got.columns == want.columns == ["k", "r"]
    assert got.sort_by("k").to_dict() == want.sort_by("k").to_dict()
