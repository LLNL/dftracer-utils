# SPDX-License-Identifier: MIT
# lit(None) as a null of the other arm's type, and a lazy group_by over any
# aggregate expression, equal to the eager one.
from decimal import Decimal

import pyarrow as pa
import pytest

from dftracer.utils import DataFrame, col, if_else, lit, when

ARMS = {
    "int": (pa.array([1, 2, 3, 4], type=pa.int64()), pa.int64()),
    "int32": (pa.array([1, 2, 3, 4], type=pa.int32()), pa.int32()),
    "float": (pa.array([1.5, 2.5, 3.5, 4.5], type=pa.float64()), pa.float64()),
    "string": (pa.array(["a", "b", "c", "d"], type=pa.string()), pa.string()),
    "bool": (pa.array([True, False, True, True], type=pa.bool_()), pa.bool_()),
    "decimal": (
        pa.array(
            [Decimal("1.25"), Decimal("2.50"), Decimal("3.75"), Decimal("4.00")],
            type=pa.decimal128(18, 2),
        ),
        pa.decimal128(18, 2),
    ),
}


def _arm_frame(kind):
    values, _ = ARMS[kind]
    return DataFrame.from_arrow(pa.table({"c": pa.array([True, False, True, False]), "x": values}))


def _check_null_arm(out, kind, null_first):
    values, arrow_type = ARMS[kind]
    got = pa.table(out).column("y")
    assert got.type == arrow_type
    want = [None if (i % 2 == 0) == null_first else v for i, v in enumerate(values.to_pylist())]
    assert got.to_pylist() == want


@pytest.mark.parametrize("kind", sorted(ARMS))
@pytest.mark.parametrize("null_first", [False, True])
def test_lit_none_takes_the_column_type_eager_and_lazy(kind, null_first):
    f = _arm_frame(kind)
    expr = (
        when(col("c")).then(lit(None)).otherwise(col("x"))
        if null_first
        else when(col("c")).then(col("x")).otherwise(lit(None))
    )
    _check_null_arm(f.with_columns(expr.alias("y")), kind, null_first)
    _check_null_arm(f.lazy().with_column("y", expr).collect(), kind, null_first)


def test_otherwise_none_is_lit_none():
    f = _arm_frame("int")
    out = f.with_columns(when(col("c")).then(col("x")).otherwise(None).alias("y"))
    assert out["y"].to_list() == [1, None, 3, None]


def test_lit_none_against_a_scalar_arm_and_a_cast():
    f = _arm_frame("int")
    out = f.with_columns(when(col("c")).then(5).otherwise(lit(None)).alias("y"))
    assert out["y"].to_list() == [5, None, 5, None]
    cast = f.with_columns((col("x") + lit(None).cast("float64")).alias("y"))
    assert cast["y"].to_list() == [None] * 4


def test_lit_none_with_no_type_is_refused():
    f = _arm_frame("int")
    with pytest.raises(Exception, match="null literal"):
        f.with_columns(when(col("c")).then(lit(None)).otherwise(lit(None)).alias("y"))


def _y(out):
    return pa.table(out).column("y")


def _eager_and_lazy(f, expr):
    """``expr`` as column ``y`` of an eager and a lazy select of ``f``."""
    return [f.select(expr.alias("y")), f.lazy().select(expr.alias("y")).collect()]


@pytest.mark.parametrize(
    ("dtype", "arrow_type"),
    [("float64", pa.float64()), ("int64", pa.int64()), ("binary", pa.binary())],
)
def test_a_typed_null_with_no_column_eager_and_lazy(dtype, arrow_type):
    f = _arm_frame("int")
    outs = [
        *_eager_and_lazy(f, lit(None).cast(dtype)),
        f.with_columns(lit(None).cast(dtype).alias("y")),
        f.lazy().with_column("y", lit(None).cast(dtype)).collect(),
    ]
    for out in outs:
        got = _y(out)
        assert got.type == arrow_type
        assert got.to_pylist() == [None] * 4


def test_a_cast_types_an_all_null_select():
    f = _arm_frame("int")
    expr = when(col("c")).then(None).otherwise(None).cast("int64")
    for out in _eager_and_lazy(f, expr):
        got = _y(out)
        assert got.type == pa.int64()
        assert got.to_pylist() == [None] * 4


def test_a_bool_literal_arm_stays_bool():
    f = _arm_frame("int")
    for expr in (
        when(col("c")).then(lit(True)).otherwise(lit(None)),
        when(col("c")).then(lit(True)).otherwise(None),
        when(col("c")).then(lit(None)).otherwise(lit(False)),
    ):
        for out in _eager_and_lazy(f, expr):
            got = _y(out)
            assert got.type == pa.bool_()
            assert got.to_pylist() in ([True, None, True, None], [None, False, None, False])


@pytest.mark.parametrize(("arrow_type", "want"), [(pa.int8(), pa.int8()), (pa.int64(), pa.int64())])
def test_a_bool_literal_beside_a_typed_arm_keeps_its_type(arrow_type, want):
    f = DataFrame.from_arrow(
        pa.table({"c": pa.array([True, False]), "x": pa.array([7, 9], type=arrow_type)})
    )
    for expr in (
        when(col("c")).then(col("x")).otherwise(lit(True)),
        when(col("c")).then(lit(False)).otherwise(col("x")),
    ):
        for out in _eager_and_lazy(f, expr):
            assert _y(out).type == want


def test_if_else_takes_none_like_otherwise():
    f = _arm_frame("int")
    for out in _eager_and_lazy(f, if_else(col("c"), col("x"), None)):
        assert _y(out).to_pylist() == [1, None, 3, None]
    for out in _eager_and_lazy(f, if_else(col("c"), None, col("x"))):
        assert _y(out).to_pylist() == [None, 2, None, 4]


def test_a_bare_named_null_is_a_string_column_eager_and_lazy():
    f = _arm_frame("int")
    lazy = f.lazy()
    outs = [
        *_eager_and_lazy(f, lit(None)),
        f.with_columns(y=lit(None)),
        f.with_columns(lit(None).alias("y")),
        f.with_column("y", lit(None)),
        lazy.with_columns(y=lit(None)).collect(),
        lazy.with_columns(lit(None).alias("y")).collect(),
        lazy.with_column("y", lit(None)).collect(),
    ]
    for out in outs:
        got = _y(out)
        assert got.type == pa.string()
        assert got.to_pylist() == [None] * 4


@pytest.mark.parametrize(
    ("expr", "arrow_type"),
    [(lit(None), pa.string()), (lit(None).cast("float64"), pa.float64())],
)
def test_a_null_select_on_a_frame_with_no_column(expr, arrow_type):
    f = DataFrame({})
    for out in _eager_and_lazy(f, expr):
        got = _y(out)
        assert got.type == arrow_type
        assert got.to_pylist() == []


# ---- lazy group_by over expressions ------------------------------------------


def _group_frame():
    return DataFrame.from_dict(
        {
            "k": ["a", "b", "a", "b", "a", None],
            "x": [-5, 2, 3, -7, 1, 4],
            "y": [1.5, -2.0, 0.5, 4.0, -1.0, 2.0],
        }
    )


def _rows(frame):
    return sorted(frame.to_dicts(), key=lambda r: (r["k"] is None, r["k"]))


EXPR_AGGS = {
    "abs_max": [col("x").abs().max()],
    "product_sum": [(col("x") * col("y")).sum()],
    "aliased": [
        (col("x") * col("y")).sum().alias("xy"),
        col("x").abs().max().alias("ax"),
        col("y").mean().alias("ym"),
    ],
    "same_value_twice": [
        (col("x") + 1).min().alias("lo"),
        (col("x") + 1).max().alias("hi"),
    ],
    "computed_over_aggs": [(col("x").abs().max() - col("y").min()).alias("r")],
    "argmax_by_expr": [col("x").argmax(col("y") * -1).alias("am")],
}


@pytest.mark.parametrize("name", sorted(EXPR_AGGS))
def test_lazy_group_by_takes_any_expression_like_eager(name):
    aggs = EXPR_AGGS[name]
    f = _group_frame()
    eager = f.group_by("k").agg(*aggs)
    lazy = f.lazy().group_by("k").agg(*aggs).collect()
    assert lazy.columns == eager.columns
    assert _rows(lazy) == _rows(eager)
    streamed = f.lazy().group_by("k").agg(*aggs).collect(2)
    assert _rows(streamed) == _rows(eager)


def test_lazy_group_by_expression_without_keys():
    f = _group_frame()
    eager = f.group_by([]).agg(col("x").abs().max().alias("m"))
    lazy = f.lazy().group_by([]).agg(col("x").abs().max().alias("m")).collect()
    assert lazy.to_dicts() == eager.to_dicts()


def test_lazy_group_by_expression_keeps_hidden_columns_out():
    f = _group_frame()
    out = f.lazy().group_by("k").agg(col("x").abs().max()).collect()
    assert out.columns == f.group_by("k").agg(col("x").abs().max()).columns
    assert not any(c.startswith("__dftu") for c in out.columns)


def test_lazy_group_by_hidden_value_names_never_hide_a_missing_column():
    f = DataFrame.from_dict({"k": ["a", "b", "a"], "x": [-1, 2, -3]})
    aggs = [
        col("x").abs().max().alias("ok"),
        col("__dftu_value_0__").max().alias("missing"),
    ]
    with pytest.raises((KeyError, ValueError)):
        f.group_by("k").agg(*aggs)
    with pytest.raises((KeyError, ValueError)):
        f.lazy().group_by("k").agg(*aggs).collect()
