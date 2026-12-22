# SPDX-License-Identifier: MIT
"""``fillna``, ``where`` and ``mask`` in ``DataFrame.eval`` that take their
value from a column give the type and the values pandas gives, or raise as
pandas does: a row the call replaces that holds a value the type cannot hold
is the only error."""

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame

from .common import skip_below_pandas3


def _cells(values):
    return [None if (v is pd.NA or v != v) else v for v in values]


def _frame():
    return pd.DataFrame(
        {
            "I": pd.Series([3, 1], dtype="int64"),
            "u": pd.Series([1, 0], dtype="uint64"),
            "U": pd.Series([1, 0], dtype="uint64"),
            "i": pd.Series([3, None], dtype="Int64"),
            "uu": pd.Series([5, None], dtype="UInt64"),
            "u8": pd.Series([200, 1], dtype="UInt8"),
        }
    )


def _same_as_pandas(theirs, expr, message=True):
    try:
        want = theirs.eval(expr, engine="python")
    except Exception as e:
        with pytest.raises(type(e)) as got:
            DataFrame.from_pandas(theirs).eval(expr)
        if message:
            assert str(got.value) == str(e)
        return
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _cells(got.to_list()) == _cells(want.tolist())
    assert got.dtype.name.lower() == str(want.dtype).lower()


@pytest.mark.parametrize(
    "expr",
    [
        "I.fillna(u)",
        "I.fillna(u).fillna(-1)",
        "I.fillna(U).fillna(7)",
        "i.fillna(u)",
        "i.fillna(u).fillna(7)",
        "i.fillna(uu)",
        "I.fillna(i).mask(u8 > 1, 2.5)",
        "I.fillna(i).where(u8 > 1, 2.5)",
    ],
)
def test_a_fill_from_a_column_of_the_other_sign_gives_the_pandas_type(expr):
    _same_as_pandas(_frame(), expr)


def _nullable(other):
    return pd.DataFrame(
        {
            "x": pd.array([1, None, 3], dtype="Int8"),
            "n": pd.array([1, None, 300], dtype="Int64"),
            "o": pd.Series(other, dtype="float64"),
        }
    )


@pytest.mark.parametrize(
    "other",
    [
        [10.0, 5.0, 7.0],
        [10.0, None, 7.0],
        [10.0, 5.5, 7.0],
        [10.0, 5.0, 7.5],
        [300.0, 5.0, 7.0],
        [-1.0, 5.0, 7.0],
        [1e30, 5.0, 7.0],
        [float("inf"), 5.0, 7.0],
        [float("-inf"), 5.0, 7.0],
    ],
)
@pytest.mark.parametrize(
    "expr",
    [
        "x.where(x > 1, o)",
        "x.where(x > 0, o)",
        "n.where(n > 1, o)",
        "x.where(x > 1, o).fillna(0.5)",
    ],
)
def test_a_where_from_a_float_column_keeps_a_nullable_integer_type_as_pandas(expr, other):
    # pandas words some of these errors by object, not float64: the type of
    # the error is the same.
    _same_as_pandas(_nullable(other), expr, message=False)


@pytest.mark.parametrize(
    "other",
    [[10.0, 5.0, 7.0], [10.0, None, 7.0], [10.0, 5.0, 7.5], [10.0, 5.0, float("inf")]],
)
@pytest.mark.parametrize(
    "expr", ["x.mask(x > 1, o)", "x.mask(x < 2, o)", "x.fillna(o)", "n.fillna(o)"]
)
def test_a_mask_or_fill_from_a_float_column_keeps_a_nullable_integer_type_as_pandas(expr, other):
    # pandas words some of these errors by object, not float64.
    _same_as_pandas(_nullable(other), expr, message=False)


def test_a_float_column_that_fits_widens_no_nullable_column():
    theirs = _nullable([10.0, 5.0, 7.0])
    got = DataFrame.from_pandas(theirs).eval("x.where(x > 1, o)")
    assert got.dtype.name.lower() == "int8"
    assert got.to_list() == [10, 5, 3]


def test_a_numpy_integer_column_still_widens_for_a_float_column():
    skip_below_pandas3()
    theirs = pd.DataFrame(
        {"I": np.array([1, 2, 3], dtype=np.int64), "o": np.array([10.0, 5.5, 7.0])}
    )
    _same_as_pandas(theirs, "I.where(I > 1, o)")


def _plain(owner_dtype, other, other_dtype, owner=(1, 2, 3)):
    return pd.DataFrame(
        {
            "x": pd.Series(list(owner), dtype=owner_dtype),
            "o": pd.Series(other, dtype=other_dtype),
        }
    )


@pytest.mark.parametrize("method", ["where", "mask"])
@pytest.mark.parametrize(
    "owner_dtype,other,other_dtype",
    [
        # A numpy column and an integer column that share no integer type meet
        # as floats, and pandas raises for neither.
        ("int8", [1000, 5, 7], "uint64"),
        ("int8", [1, 1000, 7], "uint64"),
        ("int8", [1, 5, 7], "uint64"),
        ("int64", [2**63 + 5, 5, 7], "uint64"),
        ("int64", [1, 5, 7], "uint64"),
        ("uint64", [-1, 5, 7], "int64"),
        ("uint64", [1, -1, 7], "int64"),
        ("uint64", [1, 5, 7], "int64"),
        ("uint64", [-1, 5, 7], "int8"),
        ("uint64", [1, 5, 7], "int8"),
    ],
)
def test_a_numpy_integer_column_of_another_sign_widens_as_pandas(
    method, owner_dtype, other, other_dtype
):
    skip_below_pandas3()
    cond = "x > 1" if method == "where" else "x <= 1"
    _same_as_pandas(_plain(owner_dtype, other, other_dtype), f"x.{method}({cond}, o)")


def test_a_nullable_integer_column_still_raises_for_a_row_that_does_not_fit():
    theirs = pd.DataFrame(
        {
            "x": pd.array([1, None, 3], dtype="Int8"),
            "o": pd.Series([1000, 5, 7], dtype="uint64"),
        }
    )
    _same_as_pandas(theirs, "x.where(x > 1, o)")


@pytest.mark.parametrize("dtype", ["int8", "int64", "uint8", "uint64"])
@pytest.mark.parametrize("fill", [[1.5, 2.0, 3.0], [1.0, 2.0, 3.0], [float(2**53), 2.0, 3.0]])
def test_a_numpy_integer_column_has_no_null_to_fill(dtype, fill):
    theirs = _plain(dtype, fill, "float64", owner=(3, 1, 2))
    _same_as_pandas(theirs, "x.fillna(o)")
    _same_as_pandas(theirs, "x.fillna(2.5)")


def test_a_numpy_integer_column_keeps_every_bit_when_filled_from_a_float_column():
    big = 2**63 - 1
    theirs = pd.DataFrame(
        {
            "x": pd.Series([big, 2**53 + 1], dtype="int64"),
            "o": pd.Series([float(2**63), 1.0]),
        }
    )
    got = DataFrame.from_pandas(theirs).eval("x.fillna(o)")
    assert got.dtype.name.lower() == "int64"
    assert got.to_list() == [big, 2**53 + 1]
    _same_as_pandas(theirs, "x.fillna(o)")


@pytest.mark.parametrize("method", ["where", "mask"])
@pytest.mark.parametrize("dtype", ["int8", "int64", "uint8", "uint64"])
@pytest.mark.parametrize(
    "other",
    [
        [10.0, 5.0],
        [10.5, 5.0],
        [10.0, 5.5],
        [10.0, float("nan")],
        [float("nan"), 5.0],
        [10.0, 500.0],
        [10.0, -5.0],
        [-5.0, 10.0],
    ],
)
def test_a_numpy_integer_column_keeps_its_type_for_whole_floats_that_fit(method, dtype, other):
    skip_below_pandas3()
    cond = "x > 2" if method == "where" else "x <= 2"
    theirs = pd.DataFrame(
        {"x": pd.Series([3, 1], dtype=dtype), "o": pd.Series(other, dtype="float64")}
    )
    _same_as_pandas(theirs, f"x.{method}({cond}, o)")


@pytest.mark.parametrize("method", ["where", "mask"])
def test_a_numpy_int64_column_stays_exact_for_whole_floats_that_fit(method):
    big = 2**63 - 1
    cond = "x > 2" if method == "where" else "x <= 2"
    theirs = pd.DataFrame({"x": pd.Series([big, 1], dtype="int64"), "o": pd.Series([10.0, 5.0])})
    got = DataFrame.from_pandas(theirs).eval(f"x.{method}({cond}, o)")
    assert got.dtype.name.lower() == "int64"
    assert got.to_list() == theirs.eval(f"x.{method}({cond}, o)", engine="python").tolist()
    assert big in got.to_list()


def test_a_nullable_integer_column_with_no_null_is_still_nullable():
    theirs = pd.DataFrame(
        {
            "x": pd.array([1, 2, 3], dtype="Int8"),
            "o": pd.Series([1000, 5, 7], dtype="uint64"),
        }
    )
    _same_as_pandas(theirs, "x.where(x > 1, o)")
    _same_as_pandas(theirs, "x.mask(x > 1, o)")
