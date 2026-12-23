# SPDX-License-Identifier: MIT
"""An integer option that does not fit its token is refused, in the eager op
and in every read of a plan alike, and never cut or wrapped.

An option rides a token of the op's signature: a 32-bit one (a part, a unit, a
mode, an enum), a signed 64-bit one, an unsigned 64-bit one or a double. Each
test runs the values at the edges of those ranges (min, max, max + 1, -1, and
the ends of uint64) through one op per token, eager and as a plan step, read at
collect(0), collect(1), collect(4096), collect_async, collect_all and stream
over 1 and 4096 rows.
"""

import pytest

pa = pytest.importorskip("pyarrow")

import datetime  # noqa: E402

from dftracer.utils import DataFrame, col, collect_all  # noqa: E402
from dftracer.utils._expr import ColumnOp  # noqa: E402
from dftracer.utils._expr_ops import run_column_op  # noqa: E402

INT32 = (-(2**31), 2**31 - 1)
INT64 = (-(2**63), 2**63 - 1)
UINT64 = (0, 2**64 - 1)

WANT = {
    "i32": ("an integer that fits 32 bits", INT32),
    "i64": ("an integer from -9223372036854775808 to 9223372036854775807", INT64),
    "u64": ("an integer from 0 to 18446744073709551615", UINT64),
    "f64": (None, (INT64[0], UINT64[1])),
}

EDGES = [
    -(2**63) - 1,
    -(2**63),
    -(2**31) - 1,
    -(2**31),
    -1,
    0,
    1,
    2**31 - 1,
    2**31,
    2**32,
    2**63 - 1,
    2**63,
    2**64 - 1,
    2**64,
]

STAMPS = [datetime.datetime(2024, 1, d) for d in (1, 2)]


def _frame(kind):
    if kind == "stamps":
        return DataFrame.from_arrow(pa.table({"x": pa.array(STAMPS, pa.timestamp("ns"))}))
    if kind == "text":
        return DataFrame({"x": ["abc", "def"]})
    if kind == "bool":
        return DataFrame({"x": [True, False], "y": [False, True]})
    if kind == "float":
        return DataFrame({"x": [1.5, 2.5, 4.0]})
    if kind == "one":
        return DataFrame({"x": [5]})
    return DataFrame({"x": [1, 2, 3]})


# (op, frame, token of slot 'a', token of slot 'b', the call for slot 'a', the
# call for slot 'b'); a slot that the op does not read is None.
CASES = {
    "dt_part": (
        "dftu.series.dt_part",
        "stamps",
        "i32",
        "i32",
        lambda v: dict(a=v, b=2),
        lambda v: dict(a=0, b=v),
    ),
    "dt_round": (
        "dftu.series.dt_round",
        "stamps",
        "i64",
        "i32",
        lambda v: dict(a=v, b=1),
        lambda v: dict(a=3_600_000_000, b=v),
    ),
    "dt_as_unit": (
        "dftu.series.dt_as_unit",
        "stamps",
        "i32",
        "i32",
        lambda v: dict(a=v, b=1),
        lambda v: dict(a=1, b=v),
    ),
    "tz_localize": (
        "dftu.series.tz_localize",
        "stamps",
        "i64",
        None,
        lambda v: dict(a=v, text="UTC"),
        None,
    ),
    "str_slice_stop": (
        "dftu.series.str_slice_stop",
        "text",
        "i64",
        "i64",
        lambda v: dict(a=v, b=3),
        lambda v: dict(a=0, b=v),
    ),
    "shift": ("dftu.series.shift", "int", "i64", None, lambda v: dict(a=v), None),
    "rolling": (
        "dftu.series.rolling",
        "float",
        "i64",
        "i32",
        lambda v: dict(a=v, b=0),
        lambda v: dict(a=2, b=v),
    ),
    "rolling_quantile": (
        "dftu.series.rolling_quantile",
        "float",
        "i64",
        "f64",
        lambda v: dict(a=v, b=0.5),
        lambda v: dict(a=2, b=v),
    ),
    "ewm_mean": ("dftu.series.ewm_mean", "float", "f64", None, lambda v: dict(a=v), None),
    "sample": (
        "dftu.series.sample",
        "one",
        "i64",
        "u64",
        lambda v: dict(a=v, b=7),
        lambda v: dict(a=1, b=v),
    ),
    "compare": (
        "dftu.series.compare",
        "int",
        "cmp",
        None,
        lambda v: dict(a=v, b=1),
        None,
    ),
    "prim": ("dftu.series.prim", "float", "prim", None, lambda v: dict(a=v), None),
    "cast": ("dftu.series.cast", "int", "dtype", None, lambda v: dict(a=v), None),
    "rank": (
        "dftu.series.rank",
        "float",
        "rank",
        "i64",
        lambda v: dict(a=v, b=0),
        lambda v: dict(a=0, b=v),
    ),
    "logical": (
        "dftu.series.logical",
        "bool",
        "logical",
        None,
        lambda v: dict(a=v, column2="y"),
        None,
    ),
}
TOKENS_32 = {"i32", "cmp", "prim", "logical", "dtype", "reduce", "rank", "rolling"}

# A sample of no row is a column of another length, which a column step cannot
# hold.
POINTS = [
    (name, slot, edge)
    for name, case in sorted(CASES.items())
    for slot in (0, 1)
    if case[4 + slot] is not None
    for edge in EDGES
    if not (name == "sample" and slot == 0 and -(2**63) <= edge <= 0)
]


def _kind(token):
    return "i32" if token in TOKENS_32 else token


def _err(ex):
    return ("err", type(ex).__name__, str(ex.args[0]) if ex.args else "")


def _snap(thunk):
    try:
        return ("ok", repr(thunk()))
    except Exception as ex:  # noqa: BLE001
        return _err(ex)


def _values(frame):
    return frame["x"].to_list()


def _eager(op, frame, spec):
    spec = dict(spec)
    second = frame[spec.pop("column2")] if "column2" in spec else None
    got = run_column_op(
        frame["x"],
        ColumnOp(op, None, spec.get("a", 0), spec.get("b", 0), spec.get("text")),
        second,
    )
    return got.to_list()


def _plan(op, frame, spec):
    return frame.lazy()._column_op("x", op, **spec)


def _lazy_runs(op, frame, spec):
    try:
        plan = _plan(op, frame, spec)
    except Exception as ex:  # noqa: BLE001
        return {"build": _err(ex)}
    runs = {f"collect({b})": _snap(lambda b=b: _values(plan.collect(b))) for b in (0, 1, 4096)}
    runs["async"] = _snap(lambda: _values(plan.collect_async().get()))
    runs["collect_all"] = _snap(lambda: _values(collect_all([plan])[0]))
    for b in (1, 4096):
        runs[f"stream({b})"] = _snap(lambda b=b: [v for f in plan.stream(b) for v in _values(f)])
    return runs


def _refusal(op, slot, token, value):
    """What a value outside its token's range is read as, or None for a value
    inside it."""
    low, high = WANT[_kind(token)][1]
    if not -(2**63) <= value <= 2**64 - 1:
        return "OverflowError"
    if low <= value <= high:
        return None
    text = WANT[_kind(token)][0]
    return f"option '{'ab'[slot]}' of op '{op}' must be {text}, not {value}"


@pytest.mark.parametrize(("name", "slot", "value"), POINTS)
def test_an_option_at_the_edge_of_its_token_runs_alike_eager_and_in_a_plan(name, slot, value):
    op, frame_kind, token_a, token_b, call_a, call_b = CASES[name]
    token = (token_a, token_b)[slot]
    spec = (call_a, call_b)[slot](value)
    frame = _frame(frame_kind)
    eager = _snap(lambda: _eager(op, frame, spec))
    lazy = _lazy_runs(op, frame, spec)
    refusal = _refusal(op, slot, token, value)
    if refusal is not None:
        # A value that the token cannot hold is refused as an error of the
        # same class and text in every read, never run as another value.
        assert eager[0] == "err", (name, slot, value, eager)
        if refusal == "OverflowError":
            assert eager[1] == "OverflowError", eager
        else:
            assert eager[1:] == ("DFTUtilsValueError", refusal), eager
        for how, got in lazy.items():
            assert got == eager, (how, got, eager)
        return
    for how, got in lazy.items():
        if eager[0] == "ok":
            assert got == eager, (how, got, eager)
        else:
            assert got[0] == "err", (how, got, eager)


def test_str_slice_with_a_stop_above_int64_is_refused_as_eager_refuses_it():
    df = DataFrame({"s": ["abc", "def"]})
    plan = df.lazy().with_column("y", col("s").str.slice(0, 2**63))
    eager = _snap(lambda: df.with_column("y", col("s").str.slice(0, 2**63)).to_dicts())
    assert eager[0] == "err", eager
    for b in (0, 1, 4096):
        got = _snap(lambda b=b: plan.collect(b).to_dicts())
        assert got == eager, (b, got, eager)


@pytest.mark.parametrize("name", ["rolling_mean", "shift"])
def test_a_window_or_a_shift_above_int64_is_refused_as_eager_refuses_it(name):
    df = DataFrame({"x": [1.0, 2.0, 3.0]})

    def make(e):
        return getattr(e, name)(2**63)

    plan = df.lazy().with_column("y", make(col("x")))
    eager = _snap(lambda: df.with_column("y", make(col("x"))).to_dicts())
    assert eager[0] == "err", eager
    for b in (0, 1, 4096):
        got = _snap(lambda b=b: plan.collect(b).to_dicts())
        assert got == eager, (b, got, eager)
