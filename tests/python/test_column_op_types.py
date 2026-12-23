# SPDX-License-Identifier: MIT
"""A column a plan computes with a column op (``rolling_*``, ``cum_*``,
``rank``, ``shift``, ``diff``, the math and bitwise functions, ``dt`` and ``str``
ops, with or without ``over``) has the type the eager frame gives, before the
plan runs and when it runs over no row.

========================  =========================================================
what                      test
========================  =========================================================
every column op is here   test_every_column_op_is_in_the_table
the table runs            test_every_column_op_runs_on_some_type
plan type, with units     test_a_column_op_has_the_type_the_eager_frame_gives
no row, no key            test_a_group_by_with_no_key_over_a_column_op_of_no_row_gives_what_the_eager_frame_gives
a computed column         test_a_computed_column_has_the_type_the_eager_frame_gives
                          test_a_group_by_with_no_key_over_a_computed_column_of_no_row_gives_what_the_eager_frame_gives
the plan of the report    test_a_rolling_mean_of_no_row_is_a_float_in_every_way_a_plan_runs
every pair of types       test_a_binary_expression_has_the_type_the_eager_frame_gives
every type, one operand   test_a_unary_expression_has_the_type_the_eager_frame_gives
========================  =========================================================

Each op is read over a column of every type the engine has (8 integer widths, 2
float widths, bool, string, timestamp, duration, date). The eager frame says
which pairs of op and type run; the plan has the eager type for each of them.
The second test reads each op over no row, with each aggregate a group_by with
no key takes, at batch 0, 1 and 4096, with collect_async, collect_all and stream.
"""

import datetime
import operator

import pytest

from dftracer.utils import DataFrame, col
from dftracer.utils._expr import ColumnOpNode, Expr, has_column_op

from .test_empty_keyless import _typed_runs
from .test_owned_arguments import _agree, _snap_frame

VALUES = {
    "i8": ([1, 2, 3, 4], "int8"),
    "i16": ([1, 2, 3, 4], "int16"),
    "i32": ([1, 2, 3, 4], "int32"),
    "i64": ([1, 2, 3, 4], None),
    "u8": ([1, 2, 3, 4], "uint8"),
    "u16": ([1, 2, 3, 4], "uint16"),
    "u32": ([1, 2, 3, 4], "uint32"),
    "u64": ([1, 2, 3, 4], "uint64"),
    "f32": ([1.5, 2.5, 3.5, 4.5], "float32"),
    "f64": ([1.5, 2.5, 3.5, 4.5], None),
    "bool": ([True, False, True, True], None),
    "str": (["a", "bb", "c", "dd"], None),
    "ts": ([datetime.datetime(2020, 1, d) for d in (1, 2, 3, 4)], None),
    "dur": ([datetime.timedelta(seconds=d) for d in (1, 2, 3, 5)], None),
    "date": ([datetime.date(2020, 1, d) for d in (1, 2, 3, 4)], None),
}


def _frame(kind):
    values, cast = VALUES[kind]
    frame = DataFrame({"x": values, "g": [1, 1, 2, 2]})
    return frame.cast({"x": cast}) if cast else frame


# Each op as a function of the column expression. An op that needs a pattern, a
# width or a unit has its operands here; the rest take none.
_NO_OPERAND = (
    "expr.arccos expr.arccosh expr.arcsin expr.arcsinh expr.arctan expr.arctanh "
    "expr.arg_sort expr.backward_fill expr.bfill expr.bitwise_count_ones "
    "expr.bitwise_count_zeros expr.bitwise_leading_ones expr.bitwise_leading_zeros "
    "expr.bitwise_trailing_ones expr.bitwise_trailing_zeros expr.cbrt expr.cos "
    "expr.cosh expr.cot expr.cum_count expr.cum_max expr.cum_min expr.cum_prod "
    "expr.cum_sum expr.cummax expr.cummin expr.cumprod expr.cumsum expr.diff "
    "expr.drop_nans expr.drop_nulls expr.duplicated expr.erf expr.erfc expr.ffill "
    "expr.forward_fill expr.hash expr.interpolate expr.is_duplicated expr.is_finite "
    "expr.is_infinite expr.is_nan expr.is_not_nan expr.is_unique expr.log10 "
    "expr.pct_change expr.rank expr.reverse expr.shift expr.sin expr.sinh expr.sort "
    "expr.tan expr.tanh dt.date dt.day dt.day_of_week dt.day_of_year dt.dayofweek "
    "dt.dayofyear dt.days_in_month dt.daysinmonth dt.epoch dt.hour dt.is_leap_year "
    "dt.is_month_end dt.is_month_start dt.is_quarter_end dt.is_quarter_start "
    "dt.is_year_end dt.is_year_start dt.iso_year dt.microsecond dt.millisecond "
    "dt.minute dt.month dt.nanosecond dt.normalize dt.ordinal_day dt.quarter "
    "dt.second dt.time dt.timestamp dt.total_seconds dt.week dt.weekday dt.year "
    "str.to_titlecase"
).split()
_OPERANDS = {
    "expr.ewm_mean": (0.5,),
    "expr.ewm_std": (0.5,),
    "expr.fill_nan": (0,),
    "expr.floordiv": (2,),
    "expr.mod": (2,),
    "expr.pow": (2,),
    "expr.rolling_max": (2,),
    "expr.rolling_mean": (2,),
    "expr.rolling_median": (2,),
    "expr.rolling_min": (2,),
    "expr.rolling_quantile": (0.5, 2),
    "expr.rolling_std": (2,),
    "expr.rolling_sum": (2,),
    "expr.rolling_var": (2,),
    "dt.cast_time_unit": ("ms",),
    "dt.ceil": ("1h",),
    "dt.convert_time_zone": ("UTC",),
    "dt.floor": ("1h",),
    "dt.replace_time_zone": ("UTC",),
    "dt.round": ("1h",),
    "dt.strftime": ("%Y",),
    "dt.to_string": ("%Y",),
    "dt.truncate": ("1h",),
    "dt.tz_convert": ("UTC",),
    "dt.tz_localize": ("UTC",),
    "str.count": ("a",),
    "str.count_matches": ("a",),
    "str.extract": ("(a)", 1),
    "str.pad_end": (5, "x"),
    "str.pad_start": (5, "x"),
    "str.slice": (0, 2),
    "str.strip_prefix": ("a",),
    "str.strip_suffix": ("a",),
    "str.zfill": (5,),
}
_RANKS = ("average", "min", "max", "dense", "ordinal")


def _owner(expr, owner):
    return expr if owner == "expr" else getattr(expr, owner)


def _op(name):
    owner, method = name.split(".")
    args = _OPERANDS.get(name, ())
    return lambda e: getattr(_owner(e, owner), method)(*args)


COLUMN_OPS = {name: _op(name) for name in [*_NO_OPERAND, *_OPERANDS]}
for _method in _RANKS:
    COLUMN_OPS[f"expr.rank({_method})"] = lambda e, m=_method: e.rank(m)
    COLUMN_OPS[f"expr.rank({_method},descending)"] = lambda e, m=_method: e.rank(m, descending=True)
COLUMN_OPS["expr.shift(-1)"] = lambda e: e.shift(-1)
COLUMN_OPS["expr.sort(descending)"] = lambda e: e.sort(descending=True, nulls_last=True)
COLUMN_OPS["expr.arg_sort(descending)"] = lambda e: e.arg_sort(descending=True)
# the group-wise form: every op that has one
# the engine refuses over() of these as a with_column, as it does for a frame
_NO_OVER = ("dt.epoch", "dt.timestamp")
for _name in [*_NO_OPERAND, *_OPERANDS]:
    if _name in _NO_OVER:
        continue
    try:
        _op(_name)(col("x")).over("g")
    except (TypeError, AttributeError):
        continue
    COLUMN_OPS[f"{_name}.over"] = lambda e, n=_name: _op(n)(e).over("g")


def test_every_column_op_is_in_the_table():
    """Every method of an expression that makes a column op, found by trying the
    operands a method may take, is one of the table."""
    guesses = [(), (1,), (2,), (0.5,), (2, 0.5), ("a",), ("h",), ("UTC",), ("%Y",), (3, "a")]
    seen = set()
    for owner in ("expr", "dt", "str"):
        probe = _owner(col("x"), owner)
        for method in dir(type(probe)):
            if method.startswith("_") or not callable(getattr(probe, method)):
                continue
            for args in guesses:
                try:
                    made = getattr(probe, method)(*args)
                except BaseException:  # noqa: BLE001
                    continue
                if isinstance(made, Expr) and has_column_op(made):
                    seen.add(f"{owner}.{method}")
                    break
    assert seen - set(COLUMN_OPS) == set(), sorted(seen - set(COLUMN_OPS))
    assert isinstance(col("x").cum_sum(), ColumnOpNode)


def _eager(kind, make):
    """The eager frame with the op's column ``m``, or None where the op does not
    run over the type."""
    try:
        return _frame(kind).with_column("m", make(col("x")))
    except Exception:  # noqa: BLE001
        return None


def _field(frame, name="m"):
    return frame.dtypes[frame.columns.index(name)]


def test_every_column_op_runs_on_some_type():
    idle = [
        name
        for name, make in COLUMN_OPS.items()
        if all(_eager(kind, make) is None for kind in VALUES)
    ]
    assert idle == []


# The group-wise forms that still differ, as they did before (the Nov 28 build
# gives the same): a rolling sum, min or max, a shift, of an integer column
# collects as that integer type in a plan and as Float64 in the eager frame, and
# a rolling window over a group is typed only when it runs. A strict xfail, so a
# fix turns the test red until the mark goes.
OVER_OPEN = (
    "expr.rolling_max.over",
    "expr.rolling_mean.over",
    "expr.rolling_min.over",
    "expr.rolling_sum.over",
    "expr.shift.over",
)
OVER_EMPTY_OPEN = tuple(n for n in OVER_OPEN if n != "expr.rolling_mean.over")


def _open(names, still_open):
    note = pytest.mark.xfail(
        strict=True, reason="over(): the plan and the eager frame type it apart"
    )
    return [pytest.param(n, marks=note) if n in still_open else n for n in sorted(names)]


@pytest.mark.parametrize("name", _open(COLUMN_OPS, OVER_OPEN))
def test_a_column_op_has_the_type_the_eager_frame_gives(name):
    make = COLUMN_OPS[name]
    for kind in VALUES:
        eager = _eager(kind, make)
        if eager is None:
            continue
        plan = _frame(kind).lazy().with_column("m", make(col("x")))
        assert _field(plan) == _field(eager), (kind, _field(plan), _field(eager))
        # the width and unit of a type too: the plan over the eager result
        assert plan.output_schema()[-1] == eager.lazy().output_schema()[-1], kind


AGGS = ("first", "last", "min", "max", "sum", "mean", "count_valid")


@pytest.mark.parametrize("name", _open(COLUMN_OPS, OVER_EMPTY_OPEN))
def test_a_group_by_with_no_key_over_a_column_op_of_no_row_gives_what_the_eager_frame_gives(name):
    make = COLUMN_OPS[name]
    for kind in VALUES:
        if _eager(kind, make) is None:
            continue
        for agg in AGGS:
            spec = f"{agg}:m:o"

            def build(frame, spec=spec, kind=kind):
                return frame.with_column("m", make(col("x"))).head(0).group_by(None, spec)

            want = _snap_frame(lambda kind=kind: build(_frame(kind)))
            for how, got in _typed_runs(build(_frame(kind).lazy())):
                assert _agree(got, want), (kind, spec, how, got, want)


def test_a_rolling_mean_of_no_row_is_a_float_in_every_way_a_plan_runs():
    def build(frame):
        return (
            frame.with_column("m", col("x").rolling_mean(2)).head(0).group_by(None, "sum:m:total")
        )

    want = _snap_frame(lambda: build(DataFrame({"x": [1, 2, 3]})))
    assert want[0] == "ok" and want[2] == [{"total": 0.0}], want
    for how, got in _typed_runs(build(DataFrame({"x": [1, 2, 3]}).lazy())):
        assert _agree(got, want), (how, got, want)
        assert all(type(row["total"]) is float for row in got[2]), (how, got)


# Expressions that are not column ops: the type the engine gives a sum, a
# cast, a comparison, a string function or a fill.
EXPRS = {
    "cast": lambda: col("i").cast("float64"),
    "add": lambda: col("i") + col("i"),
    "sub": lambda: col("i") - 1,
    "mul": lambda: col("i") * 2,
    "div": lambda: col("i") / 2,
    "mod": lambda: col("i") % 2,
    "cmp": lambda: col("i") > 1,
    "and": lambda: (col("i") > 1) & (col("f") > 1),
    "and_bool": lambda: (col("i") > 1) & col("b"),
    "not": lambda: ~col("b"),
    "concat": lambda: col("s") + col("s"),
    "str_len": lambda: col("s").str.len(),
    "upper": lambda: col("s").str.to_uppercase(),
    "lower": lambda: col("s").str.to_lowercase(),
    "strip": lambda: col("s").str.strip(),
    "contains": lambda: col("s").str.contains("a"),
    "replace": lambda: col("s").str.replace("a", "z"),
    "is_in": lambda: col("i").is_in([1, 2]),
    "between": lambda: col("i").between(1, 2),
    "clip": lambda: col("i").clip(1, 2),
    "floor": lambda: col("f").floor(),
    "sign": lambda: col("f").sign(),
    "exp": lambda: col("i").exp(),
    "log": lambda: col("i").log(),
    "fillna": lambda: col("i").fill_null(0),
    "fillna_f": lambda: col("f").fill_null(0.0),
    "isnull": lambda: col("i").is_null(),
    "isnotnull": lambda: col("i").is_not_null(),
    "abs": lambda: col("i").abs(),
    "neg": lambda: -col("i"),
    "sqrt": lambda: col("i").sqrt(),
    "date_add": lambda: col("t") + col("u"),
    "date_sub": lambda: col("t") - col("t"),
    "null_cast": lambda: col("n").cast("int64"),
    "lit": lambda: col("i") * 0 + 1,
    "nested": lambda: (col("i") + 1).cast("float64") * 2.0,
    "str_cmp": lambda: col("s") > "a",
}
ROWS = {
    "i": [3, 1, None, 2],
    "f": [1.5, None, 2.5, 0.5],
    "s": ["b", "a", None, "c"],
    "b": [True, None, False, True],
    "t": [
        datetime.datetime(2024, 1, 3),
        None,
        datetime.datetime(2024, 1, 1),
        datetime.datetime(2024, 1, 2),
    ],
    "u": [
        datetime.timedelta(seconds=3),
        None,
        datetime.timedelta(seconds=1),
        datetime.timedelta(seconds=2),
    ],
    "n": [None, None, None, None],
}


@pytest.mark.parametrize("name", sorted(EXPRS))
def test_a_computed_column_has_the_type_the_eager_frame_gives(name):
    try:
        eager = DataFrame(ROWS).with_column("z", EXPRS[name]())
    except Exception:  # noqa: BLE001
        pytest.skip("the eager frame refuses the expression")
    plan = DataFrame(ROWS).lazy().with_column("z", EXPRS[name]())
    assert plan.output_schema()[-1] == eager.lazy().output_schema()[-1]


@pytest.mark.parametrize("name", sorted(EXPRS))
def test_a_group_by_with_no_key_over_a_computed_column_of_no_row_gives_what_the_eager_frame_gives(
    name,
):
    try:
        DataFrame(ROWS).with_column("z", EXPRS[name]())
    except Exception:  # noqa: BLE001
        pytest.skip("the eager frame refuses the expression")
    for agg in AGGS:
        spec = f"{agg}:z:o"

        def build(frame, spec=spec):
            return frame.with_column("z", EXPRS[name]()).head(0).group_by(None, spec)

        want = _snap_frame(lambda: build(DataFrame(ROWS)))
        for how, got in _typed_runs(build(DataFrame(ROWS).lazy())):
            assert _agree(got, want), (spec, how, got, want)


BINARY = {
    "add": operator.add,
    "sub": operator.sub,
    "mul": operator.mul,
    "div": operator.truediv,
    "floordiv": operator.floordiv,
    "mod": operator.mod,
    "pow": operator.pow,
    "lt": operator.lt,
    "eq": operator.eq,
    "ne": operator.ne,
    "and": operator.and_,
    "or": operator.or_,
    "xor": operator.xor,
}
UNARY = {
    "neg": lambda e: -e,
    "invert": lambda e: ~e,
    "abs": lambda e: e.abs(),
    "is_null": lambda e: e.is_null(),
    "fill_int": lambda e: e.fill_null(0),
    "fill_text": lambda e: e.fill_null("z"),
    "sqrt": lambda e: e.sqrt(),
    "exp": lambda e: e.exp(),
    "log": lambda e: e.log(),
    "floor": lambda e: e.floor(),
    "ceil": lambda e: e.ceil(),
    "sign": lambda e: e.sign(),
    "str_len": lambda e: e.str.len(),
    "upper": lambda e: e.str.to_uppercase(),
    "contains": lambda e: e.str.contains("a"),
    "is_in": lambda e: e.is_in([1, 2]),
    "between": lambda e: e.between(1, 2),
    "clip": lambda e: e.clip(1, 2),
    "add_int": lambda e: e + 1,
    "add_float": lambda e: e + 1.5,
    "mul_int": lambda e: e * 2,
    "div_int": lambda e: e / 2,
    "gt_int": lambda e: e > 1,
    "eq_text": lambda e: e == "a",
    "isna": lambda e: e.isna(),
    **{
        f"cast_{t}": lambda e, t=t: e.cast(t)
        for t in (
            "int8",
            "int16",
            "int32",
            "int64",
            "uint8",
            "uint16",
            "uint32",
            "uint64",
            "float32",
            "float64",
            "bool",
            "string",
        )
    },
}


def _pair(left, right):
    (values, cast), (other, cast_other) = VALUES[left], VALUES[right]
    frame = DataFrame({"x": values, "y": other})
    casts = {k: v for k, v in (("x", cast), ("y", cast_other)) if v}
    return frame.cast(casts) if casts else frame


def _same_type(frame, expr):
    try:
        eager = frame.with_column("m", expr())
    except Exception:  # noqa: BLE001
        return
    plan = frame.lazy().with_column("m", expr())
    assert plan.output_schema()[-1] == eager.lazy().output_schema()[-1]


@pytest.mark.parametrize("name", sorted(BINARY))
def test_a_binary_expression_has_the_type_the_eager_frame_gives(name):
    for left in VALUES:
        for right in VALUES:
            _same_type(_pair(left, right), lambda: BINARY[name](col("x"), col("y")))


@pytest.mark.parametrize("name", sorted(UNARY))
def test_a_unary_expression_has_the_type_the_eager_frame_gives(name):
    for kind in VALUES:
        _same_type(_frame(kind), lambda: UNARY[name](col("x")))
