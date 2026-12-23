# SPDX-License-Identifier: MIT
"""A plan types a column op as the op runs, and gives no type over a column that
the op refuses: the column that a refused op would write is left out of a plan
over no row and never gets the type of its input.

=========================  ================================================================
what                       test
=========================  ================================================================
a column the op reads      test_an_op_is_typed_over_the_columns_it_reads
a column the op refuses    test_an_op_has_no_type_over_a_column_it_refuses
=========================  ================================================================

The grid is every op below over every kind of column; the eager frame says which
pairs run. Each plan is read at batch 0, 1 and 4096, with collect_async,
collect_all and stream, over its rows and over no row.
"""

import datetime

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, col  # noqa: E402

from .test_empty_keyless import _typed_runs  # noqa: E402
from .test_owned_arguments import _agree, _snap_frame  # noqa: E402

DAYS = [datetime.date(2024, 1, d) for d in (1, 2)]
STAMPS = [datetime.datetime(2024, 1, d) for d in (1, 2)]
SPANS = [datetime.timedelta(hours=1), datetime.timedelta(hours=2)]

INPUTS = {
    "float16": pa.array([1.5, 2.5], pa.float16()),
    "float64": pa.array([1.5, 2.5]),
    "int64": pa.array([1, 2], pa.int64()),
    "uint64": pa.array([1, 2], pa.uint64()),
    "bool": pa.array([True, False]),
    "string": pa.array(["a", "b"]),
    "large_string": pa.array(["a", "b"], pa.large_string()),
    "binary": pa.array([b"a", b"b"]),
    "date32": pa.array(DAYS, pa.date32()),
    "timestamp": pa.array(STAMPS, pa.timestamp("us")),
    "duration": pa.array(SPANS, pa.duration("us")),
    "decimal128": pa.array([1, 2], pa.decimal128(10, 2)),
    "list": pa.array([[1], [2]], pa.list_(pa.int64())),
}

OPS = {
    "sin": lambda e: e.sin(),
    "log10": lambda e: e.log10(),
    "erf": lambda e: e.erf(),
    "bitwise_count_ones": lambda e: e.bitwise_count_ones(),
    "cum_sum": lambda e: e.cum_sum(),
    "cum_prod": lambda e: e.cum_prod(),
    "cum_max": lambda e: e.cum_max(),
    "diff": lambda e: e.diff(),
    "pct_change": lambda e: e.pct_change(),
    "is_nan": lambda e: e.is_nan(),
    "is_unique": lambda e: e.is_unique(),
    "rank": lambda e: e.rank(),
    "hash": lambda e: e.hash(),
    "rolling_mean": lambda e: e.rolling_mean(2),
    "rolling_median": lambda e: e.rolling_median(2),
    "rolling_std": lambda e: e.rolling_std(2),
    "ewm_mean": lambda e: e.ewm_mean(0.5),
    "interpolate": lambda e: e.interpolate(),
    "pow": lambda e: e.pow(2),
    "mod": lambda e: e.mod(2),
    "floordiv": lambda e: e.floordiv(2),
    "str_upper": lambda e: e.str.upper(),
    "str_zfill": lambda e: e.str.zfill(3),
    "str_extract": lambda e: e.str.extract("(a)"),
    "shift": lambda e: e.shift(1),
}

GRID = [(kind, op) for op in sorted(OPS) for kind in sorted(INPUTS)]


def _frame(kind):
    return DataFrame.from_arrow(pa.table({"t": INPUTS[kind]}))


def _no_column(got, name):
    return got[0] == "err" or name not in (got[1] or [])


def _eager(kind, op):
    return _snap_frame(lambda: _frame(kind).with_column("u", OPS[op](col("t"))))


def _plan(kind, op):
    return _frame(kind).lazy().with_column("u", OPS[op](col("t")))


def _builds(kind, op):
    # The builder itself refuses some pairs (a TypeError for a temporal column),
    # before any rule is asked.
    try:
        _plan(kind, op)
    except (TypeError, ValueError):
        return False
    return True


BUILT = [(kind, op) for kind, op in GRID if _builds(kind, op)]
READ = [(kind, op) for kind, op in BUILT if _eager(kind, op)[0] == "ok"]
REFUSED = [(kind, op) for kind, op in BUILT if _eager(kind, op)[0] == "err"]


def test_the_grid_has_both_kinds_of_pair():
    assert len(READ) > 100
    assert len(REFUSED) > 100


@pytest.mark.parametrize(("kind", "op"), READ)
def test_an_op_is_typed_over_the_columns_it_reads(kind, op):
    plan = _plan(kind, op)
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "ok", want
    assert "u" in want[1], want
    eager = _eager(kind, op)
    assert _agree(eager, want), (eager, want)
    shape = _snap_frame(lambda: plan.collect(0).head(0))
    for how, got in _typed_runs(plan.head(0)):
        assert _agree(got, shape), (how, got, shape)


@pytest.mark.parametrize(("kind", "op"), REFUSED)
def test_an_op_has_no_type_over_a_column_it_refuses(kind, op):
    plan = _plan(kind, op)
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    for how, got in _typed_runs(plan):
        assert got == want, (how, got, want)
    for how, got in _typed_runs(plan.head(0)):
        assert _no_column(got, "u"), (how, got)
    types = {f[0]: f[1] for f in plan.output_schema()}
    assert types["u"] != types["t"], plan.output_schema()
