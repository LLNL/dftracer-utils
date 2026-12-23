# SPDX-License-Identifier: MIT
"""A plan types a column as the kernel does, and refuses what the kernel refuses.

========================  =========================================================
what                      test
========================  =========================================================
a NaN clip bound          test_a_nan_clip_bound_on_an_integer_column_is_a_missing_bound
a float test on text      test_a_float_class_test_of_a_column_that_is_not_a_number_names_the_op
a cast over no row        test_a_cast_plan_over_no_row_is_typed_where_the_cast_runs
an option over no row     test_an_option_plan_over_no_row_is_refused_where_the_op_refuses
========================  =========================================================

Each plan is read at batch 0, 1 and 4096, with collect_async, collect_all and
stream; the eager frame is what each run must give.
"""

import datetime
import math

import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, Series, col
from dftracer.utils.errors import DFTUtilsError

from .test_empty_keyless import _typed_runs
from .test_owned_arguments import _snap_frame

NAN = float("nan")
INT_TYPES = ("int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64")


@pytest.mark.parametrize("dtype", INT_TYPES)
@pytest.mark.parametrize(
    ("lower", "upper"), [(NAN, None), (None, NAN), (NAN, NAN), (NAN, 2), (1, NAN)]
)
def test_a_nan_clip_bound_on_an_integer_column_is_a_missing_bound(dtype, lower, upper):
    frame = DataFrame({"i": [1, 2, 3]}).cast({"i": dtype})
    expr = col("i").clip(lower, upper)
    want = frame["i"].clip(lower, upper).to_list()
    assert frame.apply(expr).to_list() == want
    assert not any(isinstance(v, float) and math.isnan(v) for v in want)
    plan = frame.lazy().with_column("o", expr)
    for how, got in _typed_runs(plan):
        assert got[0] == "ok", (how, got)
        assert [row["o"] for row in got[2]] == want, (how, got)
        assert got[4][-1] == str(frame.dtypes[0]), (how, got)


NOT_A_NUMBER = {
    "string": pa.array(["x", None]),
    "large_string": pa.array(["x", None], pa.large_string()),
    "binary": pa.array([b"x", None]),
    "large_binary": pa.array([b"x", None], pa.large_binary()),
    "fixed_binary": pa.array([b"xx", None], pa.binary(2)),
    "list": pa.array([[1], None]),
    "large_list": pa.array([[1], None], pa.large_list(pa.int64())),
    "fixed_list": pa.array([[1, 2], None], pa.list_(pa.int64(), 2)),
    "struct": pa.array([{"a": 1}, None]),
    "map": pa.array([[("a", 1)], None], pa.map_(pa.string(), pa.int64())),
    "dictionary": pa.array(["x", "y"]).dictionary_encode(),
}


@pytest.mark.parametrize("op", ["is_nan", "is_finite", "is_infinite"])
@pytest.mark.parametrize("kind", NOT_A_NUMBER)
def test_a_float_class_test_of_a_column_that_is_not_a_number_names_the_op(kind, op):
    series = Series.from_arrow(NOT_A_NUMBER[kind])
    with pytest.raises(DFTUtilsError, match=f"^{op}: the column must be a number"):
        getattr(series, op)()


FRAME = {
    "x": [1.5, -2.0, 3.25],
    "i": [1, 2, 3],
    "s": ["ab", "cd", "ef"],
    "b": [True, False, True],
    "ts": [datetime.datetime(2024, 5, 6, 7, 8, 9)] * 3,
    "d": [datetime.date(2024, 5, 6)] * 3,
    "du": [datetime.timedelta(seconds=5)] * 3,
}


def _same_as_rows(frame, column, op, kwargs):
    """What the op gives over the rows, and what the plan gives over no row: its
    type, or no column where the op refuses its input."""
    plan = frame.lazy()._column_op(column, op, **kwargs)
    want = _snap_frame(lambda: plan.collect(0))
    for how, got in _typed_runs(plan.head(0)):
        if want[0] == "ok":
            assert got[0] == "ok", (how, got, want)
            assert got[1] in (None, want[1]), (how, got, want)
            assert got[4] in (None, want[4]), (how, got, want)
        else:
            assert got[0] == "err" or not got[1], (how, got, want)
    return want[0]


CAST_TARGETS = range(1, 31)


@pytest.mark.parametrize("column", sorted(FRAME))
@pytest.mark.parametrize("target", CAST_TARGETS)
def test_a_cast_plan_over_no_row_is_typed_where_the_cast_runs(column, target):
    _same_as_rows(DataFrame(FRAME), column, "dftu.series.cast", {"a": target})


def test_a_cast_to_each_type_runs_for_some_column_and_is_refused_for_another():
    frame = DataFrame(FRAME)
    outcomes = {
        (column, target): _same_as_rows(frame, column, "dftu.series.cast", {"a": target})
        for column in FRAME
        for target in (13, 16, 23, 24, 26, 27)
    }
    assert outcomes[("s", 13)] == "ok"
    assert outcomes[("s", 16)] == "ok"
    assert outcomes[("s", 26)] == "ok"
    assert outcomes[("x", 16)] == "ok"
    assert outcomes[("s", 27)] == "err"
    assert outcomes[("s", 23)] == "err"
    assert outcomes[("b", 24)] == "err"


SCALAR_OPS = (
    "pow_scalar",
    "mod_scalar",
    "mod_or_zero_scalar",
    "floordiv_scalar",
    "floordiv_or_zero_scalar",
)
WINDOW_OPS = ("rolling_median", "rolling_std", "rolling_var")

OPTION_CASES = [
    ("x", "shift", {"a": 1}, "ok"),
    ("x", "shift", {"a": -1}, "ok"),
    ("x", "shift", {"a": 0.5}, "err"),
    ("x", "shift", {"a": "1"}, "err"),
    *[("x", op, {"a": 0, "b": 0}, "ok") for op in ("sort", "argsort")],
    *[("x", op, {"a": 0.5, "b": 0}, "err") for op in ("sort", "argsort")],
    *[("x", op, {"a": 0, "b": 0.5}, "err") for op in ("sort", "argsort")],
    ("x", "rank", {"a": 0, "b": 0}, "ok"),
    ("x", "rank", {"a": 0.5, "b": 0}, "err"),
    ("x", "rank", {"a": 0, "b": 0.5}, "err"),
    ("x", "rolling", {"a": 2, "b": 0}, "ok"),
    ("x", "rolling", {"a": 0.5, "b": 0}, "err"),
    ("x", "rolling", {"a": 2, "b": 0.5}, "err"),
    ("x", "rolling_quantile", {"a": 2, "b": 0.5}, "ok"),
    ("x", "rolling_quantile", {"a": 0.5, "b": 0.5}, "err"),
    ("x", "rolling_quantile", {"a": 2, "b": "q"}, "err"),
    *[("x", op, {"a": 2}, "ok") for op in WINDOW_OPS],
    *[("x", op, {"a": 0.5}, "err") for op in WINDOW_OPS],
    *[("x", op, {"a": 2, "b": 0}, "ok") for op in SCALAR_OPS],
    *[("x", op, {"a": 2, "b": 0.5}, "err") for op in SCALAR_OPS],
    *[("x", op, {"a": 2, "b": "z"}, "err") for op in SCALAR_OPS],
    ("s", "str_slice_stop", {"a": 0, "b": 1}, "ok"),
    ("s", "str_slice_stop", {"a": 0.5, "b": 1}, "err"),
    ("s", "str_slice_stop", {"a": 0, "b": 0.5}, "err"),
    *[("s", op, {"a": 5, "text": "0"}, "ok") for op in ("str_pad_start", "str_pad_end")],
    *[("s", op, {"a": 5, "text": ""}, "err") for op in ("str_pad_start", "str_pad_end")],
    *[("s", op, {"a": 5.5, "text": "0"}, "err") for op in ("str_pad_start", "str_pad_end")],
    *[("s", "str_case", {"a": mode}, "ok") for mode in (0, 1, 2)],
    *[("s", "str_case", {"a": mode}, "err") for mode in (-1, 3, 7, 15, 0.5)],
    ("x", "fill_nan", {"a": 0.0}, "ok"),
    ("x", "fill_nan", {"a": "x"}, "err"),
]


@pytest.mark.parametrize(
    ("column", "op", "kwargs", "outcome"),
    OPTION_CASES,
    ids=[f"{c[1]}-{c[0]}-{c[2]}" for c in OPTION_CASES],
)
def test_an_option_plan_over_no_row_is_refused_where_the_op_refuses(column, op, kwargs, outcome):
    got = _same_as_rows(DataFrame(FRAME), column, f"dftu.series.{op}", kwargs)
    assert got == outcome
