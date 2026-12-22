# SPDX-License-Identifier: MIT
"""A plan types a time zone or calendar op as the op runs: a type where the op
reads its column and its options, and none where the op refuses them.

=========================  ================================================================
what                       test
=========================  ================================================================
a column the op reads      test_a_calendar_op_is_typed_over_the_columns_it_reads
a column the op refuses    test_a_calendar_op_has_no_type_over_a_column_it_refuses
an option, wrong kind      test_an_option_of_the_wrong_kind_is_refused_in_every_run
an option, out of range    test_an_option_out_of_range_is_refused_in_every_run
an option, right kind      test_an_option_of_the_right_kind_is_typed_as_the_op_runs
=========================  ================================================================

Each plan is read at batch 0, 1 and 4096, with collect_async, collect_all and
stream, over its rows and over no row; the eager frame is read for the
column cases.
"""

import datetime
import math

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, col  # noqa: E402
from dftracer.utils._expr import ColumnOp  # noqa: E402
from dftracer.utils._expr_ops import run_column_op  # noqa: E402

from .test_empty_keyless import _typed_runs  # noqa: E402
from .test_owned_arguments import _agree, _snap_frame  # noqa: E402

DAYS = [datetime.date(2024, 1, d) for d in (1, 2)]
STAMPS = [datetime.datetime(2024, 1, d) for d in (1, 2)]
SPANS = [datetime.timedelta(hours=1), datetime.timedelta(hours=2)]
CLOCK = [datetime.time(1, 2), datetime.time(3, 4)]

INPUTS = {
    "float64": pa.array([1.5, 2.5]),
    "int32": pa.array([1, 2], pa.int32()),
    "int64": pa.array([1, 2], pa.int64()),
    "bool": pa.array([True, False]),
    "string": pa.array(["a", "b"]),
    "date32": pa.array(DAYS, pa.date32()),
    "date64": pa.array(DAYS, pa.date64()),
    "time64": pa.array(CLOCK, pa.time64("us")),
    "duration": pa.array(SPANS, pa.duration("us")),
    "timestamp": pa.array(STAMPS, pa.timestamp("us")),
    "timestamp_utc": pa.array(STAMPS, pa.timestamp("us", tz="UTC")),
}

# The ops as an expression makes them, each with the kinds of column it reads.
OPS = {
    "year": (lambda e: e.dt.year(), {"int64", "date32", "date64", "duration"}),
    "strftime": (lambda e: e.dt.strftime("%Y"), {"int64", "date32", "date64", "duration"}),
    "round": (lambda e: e.dt.round("1h"), {"int64", "date64", "duration"}),
    "cast_time_unit": (lambda e: e.dt.cast_time_unit("ms"), {"duration"}),
    "date": (lambda e: e.dt.date(), {"date64"}),
    "time": (lambda e: e.dt.time(), set()),
    "tz_localize": (lambda e: e.dt.tz_localize("UTC"), set()),
    "tz_convert": (lambda e: e.dt.tz_convert("UTC"), set()),
}
# A Timestamp is read by every op, in a zone or not, except that an aware one
# cannot be localized.
STAMP_KINDS = {"timestamp", "timestamp_utc"}


def _reads(op, kind):
    if kind in STAMP_KINDS:
        return not (op == "tz_localize" and kind == "timestamp_utc")
    return kind in OPS[op][1]


READ = [(kind, op) for op in sorted(OPS) for kind in sorted(INPUTS) if _reads(op, kind)]
REFUSED = [(kind, op) for op in sorted(OPS) for kind in sorted(INPUTS) if not _reads(op, kind)]


def _frame(kind):
    return DataFrame.from_arrow(pa.table({"t": INPUTS[kind]}))


def _no_column(got, name):
    return got[0] == "err" or name not in (got[1] or [])


def _plan(kind, op):
    return _frame(kind).lazy().with_column("u", OPS[op][0](col("t")))


@pytest.mark.parametrize(("kind", "op"), READ)
def test_a_calendar_op_is_typed_over_the_columns_it_reads(kind, op):
    plan = _plan(kind, op)
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "ok", want
    assert "u" in want[1], want
    eager = _snap_frame(lambda: _frame(kind).with_column("u", OPS[op][0](col("t"))))
    assert _agree(eager, want), (eager, want)
    shape = _snap_frame(lambda: plan.collect(0).head(0))
    for how, got in _typed_runs(plan.head(0)):
        assert _agree(got, shape), (how, got, shape)


@pytest.mark.parametrize(("kind", "op"), REFUSED)
def test_a_calendar_op_has_no_type_over_a_column_it_refuses(kind, op):
    plan = _plan(kind, op)
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    eager = _snap_frame(lambda: _frame(kind).with_column("u", OPS[op][0](col("t"))))
    assert eager[0] == "err", eager
    for how, got in _typed_runs(plan):
        assert got == want, (how, got, want)
    # The column that a refused op would write has no type, so a plan over no
    # row leaves it out or fails, and never gives it the type of its input.
    for how, got in _typed_runs(plan.head(0)):
        assert _no_column(got, "u"), (how, got)
    types = {f[0]: f[1] for f in plan.output_schema()}
    assert types["u"] != types["t"], plan.output_schema()


LOCALIZE = "dftu.series.tz_localize"
PART = "dftu.series.dt_part"
FORMAT = "dftu.series.dt_format"
ROUND = "dftu.series.dt_round"
AS_UNIT = "dftu.series.dt_as_unit"


def _stamps(unit="us"):
    return DataFrame.from_arrow(pa.table({"t": pa.array(STAMPS, pa.timestamp(unit))}))


STAMP_CODE = _stamps().lazy().output_schema()[0][1]


def _op_plan(op, **kwargs):
    return _stamps().lazy()._column_op("t", op, **kwargs)


# An option that is not an integer, for an op that reads an integer: text, a
# float (a whole one too), null and a float that is not a number.
WRONG_KIND = {
    "text": "x",
    "text of a mode": "fixed",
    "float": 5.5,
    "whole float": 2.0,
    "nan": math.nan,
    "inf": math.inf,
    "minus inf": -math.inf,
}
# The option that a call gives the value to ('a' or 'b') and the call.
WRONG_KIND_CALLS = {
    "tz_localize options": ("a", lambda v: dict(op=LOCALIZE, a=v, text="UTC")),
    "dt_part part": ("a", lambda v: dict(op=PART, a=v)),
    "dt_part unit": ("b", lambda v: dict(op=PART, a=1, b=v)),
    "dt_format unit": ("a", lambda v: dict(op=FORMAT, a=v, text="%Y")),
    "dt_round every": ("a", lambda v: dict(op=ROUND, a=v, b=2)),
    "dt_round mode": ("b", lambda v: dict(op=ROUND, a=3_600_000_000, b=v)),
    "dt_as_unit unit": ("a", lambda v: dict(op=AS_UNIT, a=v, b=1)),
    "dt_as_unit mode": ("b", lambda v: dict(op=AS_UNIT, a=1, b=v)),
}


def _refused_with(plan, *words):
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    for word in words:
        assert word in want[2][0], want
    for how, got in _typed_runs(plan):
        assert got == want, (how, got, want)
    for how, got in _typed_runs(plan.head(0)):
        assert _no_column(got, "t"), (how, got)
    assert dict((f[0], f[1]) for f in plan.output_schema())["t"] != STAMP_CODE
    return want


@pytest.mark.parametrize("value", sorted(WRONG_KIND))
@pytest.mark.parametrize("call", sorted(WRONG_KIND_CALLS))
def test_an_option_of_the_wrong_kind_is_refused_in_every_run(call, value):
    slot, make = WRONG_KIND_CALLS[call]
    spec = make(WRONG_KIND[value])
    plan = _op_plan(**spec)
    _refused_with(plan, f"option '{slot}' of op '{spec['op']}' must be an integer")


def _eager(spec):
    return run_column_op(
        _stamps()["t"],
        ColumnOp(spec["op"], None, spec.get("a", 0), spec.get("b", 0), spec.get("text")),
        None,
    )


@pytest.mark.parametrize("value", sorted(WRONG_KIND))
@pytest.mark.parametrize("call", sorted(WRONG_KIND_CALLS))
def test_an_eager_op_refuses_an_option_of_the_wrong_kind_as_the_plan_does(call, value):
    spec = WRONG_KIND_CALLS[call][1](WRONG_KIND[value])
    with pytest.raises(TypeError):
        _eager(spec)


# An integer that a 32-bit option would cut to a value the op accepts, and a
# value out of the op's range.
OUT_OF_RANGE = {
    "dt_part part, 2**32": dict(op=PART, a=1 << 32),
    "dt_part part, 17": dict(op=PART, a=17),
    "dt_part part, -1": dict(op=PART, a=-1),
    "dt_part unit, 4": dict(op=PART, a=1, b=4),
    "dt_part unit, 2**32 + 1": dict(op=PART, a=1, b=(1 << 32) + 1),
    "dt_format unit, 4": dict(op=FORMAT, a=4, text="%Y"),
    "dt_format unit, 2**32 + 2": dict(op=FORMAT, a=(1 << 32) + 2, text="%Y"),
    "dt_format directive": dict(op=FORMAT, a=2, text="%Q"),
    "dt_round every, 0": dict(op=ROUND, a=0, b=2),
    "dt_round every, -1": dict(op=ROUND, a=-1, b=2),
    "dt_round mode, 3": dict(op=ROUND, a=3_600_000_000, b=3),
    "dt_round mode, 2**32": dict(op=ROUND, a=3_600_000_000, b=1 << 32),
    "dt_as_unit unit, 4": dict(op=AS_UNIT, a=4, b=1),
    "dt_as_unit unit, 2**32 + 1": dict(op=AS_UNIT, a=(1 << 32) + 1, b=1),
    "dt_as_unit mode, 2": dict(op=AS_UNIT, a=1, b=2),
}


@pytest.mark.parametrize("name", sorted(OUT_OF_RANGE))
def test_an_option_out_of_range_is_refused_in_every_run(name):
    plan = _op_plan(**OUT_OF_RANGE[name])
    _refused_with(plan)


VALID = {
    "dt_part year": dict(op=PART, a=0, b=2),
    "dt_part second": dict(op=PART, a=7, b=0),
    "dt_format": dict(op=FORMAT, a=2, text="%Y-%m"),
    "dt_round hour": dict(op=ROUND, a=3_600_000_000, b=2),
    "dt_round ceil": dict(op=ROUND, a=1_000, b=1),
    "dt_as_unit ms": dict(op=AS_UNIT, a=1, b=1),
    "tz_localize none": dict(op=LOCALIZE, a=0, text="America/New_York"),
    "tz_localize earliest": dict(op=LOCALIZE, a=1, text="America/New_York"),
    "tz_localize shift": dict(op=LOCALIZE, a=(4 << 8) | (3_600_000_000_000 << 16), text="UTC"),
}


@pytest.mark.parametrize("name", sorted(VALID))
def test_an_option_of_the_right_kind_is_typed_as_the_op_runs(name):
    if "tz_localize" not in name:
        assert len(_eager(VALID[name])) == len(STAMPS)
    plan = _op_plan(**VALID[name])
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "ok", want
    shape = _snap_frame(lambda: plan.collect(0).head(0))
    for how, got in _typed_runs(plan.head(0)):
        assert _agree(got, shape), (how, got, shape)
    for how, got in _typed_runs(plan):
        assert _agree(got, want), (how, got, want)
