# SPDX-License-Identifier: MIT
"""A group-wise transform of a frame with an index keeps the index and treats it
as labels, as pandas does: the index columns are no value column, so a running
sum, a shift or a rank leaves them as they are, and the rows keep their labels.
Before, a transform of a frame indexed by a number column ended the process
("a column of its own plan is missing") or shifted the labels.

======================  ===========================================================
what                    test
======================  ===========================================================
the eager frame         test_a_transform_of_an_indexed_frame_keeps_its_labels
a plain plan            test_a_transform_of_an_indexed_plan_gives_what_the_frame_gives
a waiting plan          test_a_transform_of_a_waiting_indexed_plan_gives_what_the_frame_gives
every name is covered   test_every_transform_is_in_the_table
======================  ===========================================================

Each is read with one and with two index levels, the key a data column or an
index level, at batch 0, 1 and 4096, with collect_async, collect_all and stream.
"""

import math

import pandas as pd
import pytest

from dftracer.utils import DataFrame
from dftracer.utils._lazyframe import LazyGroupBy

from .test_owned_arguments import _runs, _snap_frame

ROWS = {
    "k1": [1, 2, 3, 4, 5, 6],
    "k2": [10, 10, 20, 20, 10, 20],
    "a": [1, 1, 2, 2, 1, 2],
    "g": ["x", "y", "x", "y", "x", "y"],
    "v": [10, 20, 30, 40, 50, 60],
    "w": [1.5, 2.5, None, 4.5, 5.5, 6.5],
}

NUMBERS = {name: column for name, column in ROWS.items() if name != "g"}

CALLS = {
    "shift": lambda g: g.shift(1),
    "shift_back": lambda g: g.shift(-1),
    "cumsum": lambda g: g.cumsum(),
    "cummax": lambda g: g.cummax(),
    "cummin": lambda g: g.cummin(),
    "cumprod": lambda g: g.cumprod(),
    "diff": lambda g: g.diff(),
    "pct_change": lambda g: g.pct_change(),
    "rank": lambda g: g.rank(),
    "rank_min_down": lambda g: g.rank("min", False),
    "ffill": lambda g: g.ffill(),
    "bfill": lambda g: g.bfill(),
    "head": lambda g: g.head(1),
    "tail": lambda g: g.tail(1),
    "nth": lambda g: g.nth(0),
    "rolling_sum": lambda g: g.rolling(2).sum(),
    "rolling_mean": lambda g: g.rolling(2).mean(),
    "rolling_min": lambda g: g.rolling(2).min(),
    "rolling_max": lambda g: g.rolling(2).max(),
}
# The result of these has no labels of the rows, or none that pandas gives.
NO_LABELS = {"cumcount": lambda g: g.cumcount(), "ngroup": lambda g: g.ngroup()}
OTHERS = {
    "agg",
    "aggregate",
    "all",
    "any",
    "apply",
    "count",
    "describe",
    "filter",
    "first",
    "get_group",
    "idxmax",
    "idxmin",
    "kurt",
    "last",
    "max",
    "mean",
    "median",
    "min",
    "nunique",
    "ohlc",
    "pipe",
    "prod",
    "product",
    "quantile",
    "reduce",
    "resample",
    "rolling",
    "sample",
    "sem",
    "size",
    "skew",
    "std",
    "sum",
    "take",
    "transform",
    "value_counts",
    "var",
}
PANDAS = {
    "shift": lambda g: g.shift(1),
    "shift_back": lambda g: g.shift(-1),
    "cumsum": lambda g: g.cumsum(),
    "cummax": lambda g: g.cummax(),
    "cummin": lambda g: g.cummin(),
    "cumprod": lambda g: g.cumprod(),
    "diff": lambda g: g.diff(),
    "pct_change": lambda g: g.pct_change(),
    "rank": lambda g: g.rank(),
    "rank_min_down": lambda g: g.rank(method="min", ascending=False),
    "ffill": lambda g: g.ffill(),
    "bfill": lambda g: g.bfill(),
    "head": lambda g: g.head(1),
    "tail": lambda g: g.tail(1),
    "nth": lambda g: g.nth(0),
    "rolling_sum": lambda g: g.rolling(2).sum().droplevel(0).sort_index(),
    "rolling_mean": lambda g: g.rolling(2).mean().droplevel(0).sort_index(),
    "rolling_min": lambda g: g.rolling(2).min().droplevel(0).sort_index(),
    "rolling_max": lambda g: g.rolling(2).max().droplevel(0).sort_index(),
}

# levels: the index columns; key: a data column or an index level
INDEXES = {"one": ["k1"], "two": ["k1", "k2"]}
KEYS = {"data": "a", "index": "k1"}
SHAPES = [(i, k) for i in INDEXES for k in KEYS]
SHAPE_IDS = [f"{i}-{k}" for i, k in SHAPES]


def _key(levels, where):
    return KEYS[where] if where == "data" else INDEXES[levels][-1]


def _frame(levels):
    return DataFrame(ROWS).set_index(INDEXES[levels])


def _clean(value):
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def _rows_of_pandas(out, levels):
    labels = INDEXES[levels]
    if isinstance(out, pd.Series):
        out = out.to_frame()
    return [
        {k: _clean(v) for k, v in row.items()} for row in out.reset_index().to_dict("records")
    ], [c for c in out.columns if c not in labels]


def _close(a, b):
    if isinstance(a, float) or isinstance(b, float):
        return a is not None and b is not None and math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-12)
    return a == b


def _same_rows(got, want):
    assert len(got) == len(want), (got, want)
    key = lambda row: tuple((k, str(row[k])) for k in sorted(row))  # noqa: E731
    for row, w in zip(sorted(got, key=key), sorted(want, key=key)):
        assert row.keys() == w.keys(), (row, w)
        assert all(
            (row[k] is None and w[k] is None) or (row[k] is not None and _close(row[k], w[k]))
            for k in row
        ), (row, w)


@pytest.mark.parametrize("name", sorted(CALLS) + sorted(NO_LABELS))
@pytest.mark.parametrize(("levels", "where"), SHAPES, ids=SHAPE_IDS)
def test_a_transform_of_an_indexed_frame_keeps_its_labels(name, levels, where):
    key = _key(levels, where)
    frame = DataFrame(NUMBERS).set_index(INDEXES[levels])
    call = CALLS.get(name) or NO_LABELS[name]
    out = call(frame.group_by(key))
    assert list(out.index_names()) == ([] if name in NO_LABELS else INDEXES[levels]), (
        out.index_names()
    )
    if name in NO_LABELS:
        assert list(out.columns) == [name]
        return
    pdf = pd.DataFrame(NUMBERS).set_index(INDEXES[levels])
    want_rows, want_columns = _rows_of_pandas(PANDAS[name](pdf.groupby(key)), levels)
    assert list(out.columns) == want_columns, (list(out.columns), want_columns)
    _same_rows([{k: _clean(v) for k, v in r.items()} for r in out.to_dicts()], want_rows)


@pytest.mark.parametrize("name", sorted(CALLS) + sorted(NO_LABELS))
@pytest.mark.parametrize(("levels", "where"), SHAPES, ids=SHAPE_IDS)
def test_a_transform_of_an_indexed_plan_gives_what_the_frame_gives(name, levels, where):
    key = _key(levels, where)
    call = CALLS.get(name) or NO_LABELS[name]
    want = _snap_frame(lambda: call(_frame(levels).group_by(key)))
    assert want[0] == "ok", want
    plan = DataFrame(ROWS).lazy().set_index(INDEXES[levels])
    for how, got in _runs(call(plan.group_by(key))):
        assert got[0] == "ok", (how, got)
        assert got[1] is None or got[1] == want[1], (how, got[1], want[1])
        assert got[3] is None or got[3] == want[3], (how, got[3], want[3])
        _same_rows(got[2], want[2])


def _waiting(levels):
    return DataFrame(ROWS).lazy().to_dummies("g").set_index(INDEXES[levels])


@pytest.mark.parametrize("name", sorted(CALLS) + sorted(NO_LABELS))
@pytest.mark.parametrize(("levels", "where"), SHAPES, ids=SHAPE_IDS)
def test_a_transform_of_a_waiting_indexed_plan_gives_what_the_frame_gives(name, levels, where):
    key = _key(levels, where)
    call = CALLS.get(name) or NO_LABELS[name]
    assert _waiting(levels).holds_packed_columns()
    want = _snap_frame(lambda: call(_waiting(levels).collect().group_by(key)))
    assert want[0] == "ok", want
    for how, got in _runs(call(_waiting(levels).group_by(key))):
        assert got[0] == "ok", (how, got)
        assert got[1] is None or got[1] == want[1], (how, got[1], want[1])
        assert got[3] is None or got[3] == want[3], (how, got[3], want[3])
        assert got[4] is None or got[4] == want[4], (how, got[4], want[4])
        _same_rows(got[2], want[2])


def test_every_transform_is_in_the_table():
    names = {
        n for n in dir(LazyGroupBy) if not n.startswith("_") and callable(getattr(LazyGroupBy, n))
    }
    covered = {"shift", "cumsum", "cummax", "cummin", "cumprod", "diff", "pct_change", "rank"}
    covered |= {"ffill", "bfill", "head", "tail", "nth", "cumcount", "ngroup"}
    assert names - covered - OTHERS == set()
    assert covered <= set(CALLS) | set(NO_LABELS) | {"shift"}


# -- a column or an index level named like a temporary column ---------------------------------

# The names a transform plan would give its own temporary columns.
SCRATCH = [
    "__dftu_row__",
    "__dftu_rn__",
    "__dftu_rev_row__",
    "__dftu_w_0__",
    "__dftu_nn_0__",
    "__dftu_rk_0__",
    "__dftu_res_0__",
    "__dftu_noratio_0__",
    "__dftu1_row__",
    "__dftu_trow__",
]
TRANSFORMS = {**CALLS, **NO_LABELS}


def _scratch_rows(name, where):
    """ROWS, with the index level k1 or the data column v called ``name``."""
    rows = {k: list(v) for k, v in NUMBERS.items()}
    old = "k1" if where == "index" else "v"
    return {(name if k == old else k): v for k, v in rows.items()}


def _scratch_index(name, where):
    return [name] if where == "index" else ["k1"]


@pytest.mark.parametrize("kind", ["plain", "waiting"])
@pytest.mark.parametrize("where", ["index", "data"])
@pytest.mark.parametrize("scratch", SCRATCH)
@pytest.mark.parametrize("name", sorted(TRANSFORMS))
def test_a_transform_over_a_column_named_like_a_temporary_one_gives_what_the_frame_gives(
    name, scratch, where, kind
):
    rows = _scratch_rows(scratch, where)
    index = _scratch_index(scratch, where)
    call = TRANSFORMS[name]

    def plan():
        base = DataFrame(rows).lazy()
        if kind == "waiting":
            base = base.to_dummies("a")
        return base.set_index(index)

    def eager_source():
        frame = DataFrame(rows)
        if kind == "waiting":
            frame = frame.to_dummies("a")
        return frame.set_index(index)

    key = "a" if kind == "plain" else "a_1"
    want = _snap_frame(lambda: call(eager_source().group_by(key)))
    assert want[0] == "ok", want
    for how, got in _runs(call(plan().group_by(key))):
        assert got[0] == "ok", (how, got)
        assert got[1] is None or got[1] == want[1], (how, got[1], want[1])
        assert got[3] is None or got[3] == want[3], (how, got[3], want[3])
        _same_rows(got[2], want[2])


@pytest.mark.parametrize("kind", ["plain", "waiting"])
@pytest.mark.parametrize("label", ["cumcount", "ngroup", "k1"])
@pytest.mark.parametrize("name", sorted(NO_LABELS))
def test_a_counter_is_one_data_column_whatever_the_index_is_called(name, label, kind):
    rows = {(label if k == "k1" else k): v for k, v in NUMBERS.items()}

    def source(frame):
        return (frame.to_dummies("a") if kind == "waiting" else frame).set_index([label])

    key = "a" if kind == "plain" else "a_1"
    want = _snap_frame(lambda: NO_LABELS[name](source(DataFrame(rows)).group_by(key)))
    assert want[0] == "ok", want
    assert want[1] == [name] and want[3] == [], want
    for how, got in _runs(NO_LABELS[name](source(DataFrame(rows).lazy()).group_by(key))):
        assert got[0] == "ok", (how, got)
        assert got[1] is None or got[1] == [name], (how, got[1])
        assert got[3] is None or got[3] == [], (how, got[3])
        _same_rows(got[2], want[2])
