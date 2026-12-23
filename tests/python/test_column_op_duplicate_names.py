# SPDX-License-Identifier: MIT
"""A frame with two columns of one name keeps the type of each column through a
column op, over no row, in every way a plan runs.

A column op reads and writes the last column of its name; the other columns of
that name pass through as they are. A plan over no row has the type of each
column that the same plan gives over rows (``collect(1)``, then ``head(0)``),
at batch 0, 1 and 4096, with collect_async, collect_all and stream.

=============================  ====================================================
what                           test
=============================  ====================================================
the op writes the last column  test_a_column_op_over_a_repeated_name_types_the_last_column
a scan op over rows            test_a_scan_op_over_a_repeated_name_writes_the_last_column_at_every_batch
a with_column over the name    test_a_computed_column_over_a_repeated_name_types_each_column
a repeated name and an op      test_an_op_over_a_repeated_name_leaves_the_first_column_alone
=============================  ====================================================
"""

import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, col, collect_all
from dftracer.utils._expr import split_column_ops
from dftracer.utils._lazyframe import _ext

from .test_column_op_types import COLUMN_OPS, VALUES

PAIRS = [
    ("i64", "f64"),
    ("f64", "i64"),
    ("str", "i64"),
    ("i64", "str"),
    ("ts", "dur"),
    ("dur", "ts"),
    ("date", "ts"),
    ("f32", "i8"),
    ("bool", "date"),
]


def _repeated(first, second):
    """x:first, x:second, g: two columns named x."""
    values_a, cast_a = VALUES[first]
    values_b, cast_b = VALUES[second]
    frame = DataFrame({"x": values_a, "y": values_b, "g": [1, 1, 2, 2]})
    casts = {name: cast for name, cast in (("x", cast_a), ("y", cast_b)) if cast}
    if casts:
        frame = frame.cast(casts)
    return frame.rename({"y": "x"})


def _arrow_type(t):
    """A group or dedup step hands a String column out as Arrow string_view;
    the engine type is String in both."""
    return "string" if str(t) == "string_view" else str(t)


def _snap(thunk):
    """The Arrow types, names and values of a frame, by position: a frame with
    a repeated name reads each column, not the first of that name."""
    try:
        table = pa.table(thunk())
    except Exception as ex:  # noqa: BLE001
        return ("error", type(ex).__name__)
    return (
        "ok",
        list(table.schema.names),
        [_arrow_type(t) for t in table.schema.types],
        [c.to_pylist() for c in table.columns],
    )


def _stream(plan, batch):
    try:
        frames = [pa.table(f) for f in plan.stream(batch)]
    except Exception as ex:  # noqa: BLE001
        return ("error", type(ex).__name__)
    if not frames:
        return ("ok", None, None, None)
    first = frames[0]
    return (
        "ok",
        list(first.schema.names),
        [_arrow_type(t) for t in first.schema.types],
        [[v for f in frames for v in f.column(i).to_pylist()] for i in range(first.num_columns)],
    )


def _runs(plan):
    out = [(f"collect({b})", _snap(lambda b=b: plan.collect(b))) for b in (0, 1, 4096)]
    out.append(("async", _snap(lambda: plan.collect_async().get())))
    out.append(("collect_all", _snap(lambda: collect_all([plan])[0])))
    out.extend((f"stream({b})", _stream(plan, b)) for b in (1, 4096))
    return out


def _agree(got, want):
    if got[0] != "ok" or want[0] != "ok":
        return got == want
    return all(g is None or g == w for g, w in zip(got, want))


def _no_row(snap):
    return snap if snap[0] != "ok" or snap[3] is None else (*snap[:3], [[] for _ in snap[3]])


def _check_no_row(plan, label):
    """`plan` over no row has, in each way a plan runs, the types that the same
    way gives over rows. A way that fails over rows fixes nothing, and a plan
    with a column that is not typed until it runs (a group window) keeps no
    column over no row at batch 1 and up, as it did before."""
    rows = dict(_runs(plan))
    untyped = any(f[1] == 0 for f in plan.output_schema())
    checked = 0
    for how, got in _runs(plan.head(0)):
        if rows[how][0] != "ok" or (untyped and got[1] == []):
            continue
        want = _no_row(rows[how])
        assert _agree(got, want), (label, how, got, want)
        checked += 1
    return checked


def _in_place(make):
    """The one column op of `make(col("x"))` when it is read from x and writes
    x, as the native step takes it; None for a group-wise or compound form."""
    _, ops = split_column_ops(make(col("x")), ["x", "g"])
    if len(ops) != 1:
        return None
    _, arg, spec = ops[0]
    if spec.agg is not None or spec.over is not None or spec.column2 is not None:
        return None
    if getattr(arg, "name", None) != "x" or spec.op.startswith("dftu.series.dt_epoch"):
        return None
    return spec


@pytest.mark.parametrize("name", sorted(COLUMN_OPS))
def test_a_column_op_over_a_repeated_name_types_the_last_column(name):
    try:
        spec = _in_place(COLUMN_OPS[name])
    except Exception:  # noqa: BLE001
        spec = None
    if spec is None:
        pytest.skip("not an in-place column op")
    for first, second in PAIRS:
        try:
            plan = _ext.LazyFrame._column_op(
                _repeated(first, second).lazy(),
                "x",
                spec.op,
                column2=None,
                a=spec.a,
                b=spec.b,
                text=spec.text,
            )
        except Exception:  # noqa: BLE001
            continue
        _check_no_row(plan, (first, second))


@pytest.mark.parametrize("name", sorted(COLUMN_OPS))
def test_a_computed_column_over_a_repeated_name_types_each_column(name):
    make = COLUMN_OPS[name]
    ran = 0
    for first, second in PAIRS:
        try:
            plan = _repeated(first, second).lazy().with_column("m", make(col("x")))
        except Exception:  # noqa: BLE001
            continue
        ran += _check_no_row(plan, (first, second))
    if not ran:
        pytest.skip("the op runs over none of the types")


@pytest.mark.parametrize(
    ("op", "first", "second", "want"),
    [
        ("dftu.series.cumsum", [1, 2], [1.5, 2.5], ["int64", "double"]),
        ("dftu.series.sin", [1, 2], [3, 4], ["int64", "double"]),
        ("dftu.series.sin", [1.5, 2.5], [3, 4], ["double", "double"]),
    ],
)
def test_an_op_over_a_repeated_name_leaves_the_first_column_alone(op, first, second, want):
    """The op writes the last x; the first x keeps the type it had, over rows
    and over none."""
    frame = DataFrame({"x": first, "y": second}).rename({"y": "x"})
    plan = _ext.LazyFrame._column_op(frame.lazy(), "x", op)
    assert _snap(lambda: plan.collect(1))[2] == want
    for batch in (0, 1, 4096):
        assert _snap(lambda batch=batch: plan.collect(batch).head(0))[2] == want
        assert _snap(lambda batch=batch: plan.head(0).collect(batch))[2] == want
    assert [t for _, t, *_ in plan.output_schema()] == [
        t for _, t, *_ in plan.head(0).output_schema()
    ]


SCAN_OPS = [
    ("dftu.series.cumsum", {}),
    ("dftu.series.diff", {}),
    ("dftu.series.shift", {"a": 1}),
    ("dftu.series.cum_prod", {}),
    ("dftu.series.cummax", {}),
    ("dftu.series.cummin", {}),
    ("dftu.series.ffill", {}),
    ("dftu.series.sin", {}),
]
SCAN_PAIRS = [
    ([1, 2, 3, 5], [1.5, 2.5, 3.5, 5.5]),
    ([1.5, 2.5, 3.5, 5.5], [1, 2, 3, 5]),
    ([1, 2, 3, 5], [10, 20, 30, 50]),
    ([1, None, 3, None], [10, None, 30, None]),
]


@pytest.mark.parametrize(("op", "args"), SCAN_OPS)
@pytest.mark.parametrize(("first", "second"), SCAN_PAIRS)
def test_a_scan_op_over_a_repeated_name_writes_the_last_column_at_every_batch(
    op, args, first, second
):
    """A running op reads and writes the last column of its name at batch 0 as
    at batch 1 and up; the first column keeps its rows."""
    frame = DataFrame({"x": first, "y": second, "g": [1, 1, 2, 2]}).rename({"y": "x"})
    plan = _ext.LazyFrame._column_op(frame.lazy(), "x", op, **args)
    base = _snap(lambda: plan.collect(0))
    assert base[0] == "ok"
    assert base[3][0] == first
    for how, got in _runs(plan):
        assert got[0] == "ok" and got[2] == base[2] and got[3] is not None, (how, got)
        assert got[3][0] == first, (how, got)
        assert got[3][1] == base[3][1], (how, got, base)
