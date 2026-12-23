# SPDX-License-Identifier: MIT
"""The pandas ``eval`` and ``query`` forms that rule strings use: ``.isin``,
``.str.split(sep).str[i]``, ``@name`` with ``local_dict`` / ``global_dict``, and
``query`` with the same syntax as ``eval``. Each case is checked against pandas."""

import math
import os

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame, DType, Series
from dftracer.utils.errors import DFTUtilsTranspileError

# pandas 2 reads np.ndim as a size on @np and keeps NaN where pandas 3 gives NA.
_IS_PANDAS_3 = int(pd.__version__.split(".")[0]) >= 3
# pandas before 2.2 folds a constant 1 / 0 to inf instead of raising.
_PANDAS_FOLDS_ONE_BY_ZERO = tuple(int(p) for p in pd.__version__.split(".")[:2]) < (2, 2)
_PANDAS_3 = pytest.mark.skipif(not _IS_PANDAS_3, reason="the reference needs pandas 3")

DATA = {
    "cat": ["posix", "stdio", "app", "app.x", "posix", "mpi"],
    "func_name": ["open", "read", "write", "open64", "close", "open"],
    "io_cat": [3, 1, 3, 3, 2, 3],
    "proc_name": ["a#h1#1", "b#h2#2", "c#h3#3", "d", None, "f#h6#6"],
    "time_range": [1, 2, 3, 4, 5, 6],
}


def _ours():
    return DataFrame.from_dict(DATA)


def _theirs():
    return pd.DataFrame(DATA)


def _values(x):
    out = x.to_list() if hasattr(x, "to_list") else list(x)
    return [None if isinstance(v, float) and math.isnan(v) else v for v in out]


def _rows(frame):
    return frame.reset_index(drop=True).to_dict()


def _pandas_rows(frame):
    out = frame.reset_index(drop=True).to_dict(orient="list")
    return {
        k: [None if isinstance(v, float) and math.isnan(v) else v for v in vs]
        for k, vs in out.items()
    }


@pytest.mark.parametrize(
    "expr",
    [
        'func_name.isin(["open", "read"])',
        "func_name.isin(('open', 'read'))",
        'cat == "posix" & ~func_name.isin(["open"])',
        "~io_cat.isin([3])",
        'func_name.isin(["open"]) | io_cat.isin([1, 2])',
    ],
)
def test_isin_matches_pandas(expr):
    want = _theirs().eval(expr)
    assert _values(_ours().eval(expr)) == [bool(v) for v in want]


@pytest.mark.parametrize("i", [0, 1, 2, -1, 5])
def test_split_get_matches_pandas(i):
    expr = f'proc_name.str.split("#").str[{i}]'
    want = _theirs()["proc_name"].str.split("#").str[i]
    assert _values(_ours().eval(expr)) == _values(want)


def test_split_get_as_an_assignment():
    out = _ours().eval('host = proc_name.str.split("#").str[1]')
    assert list(out.columns) == [*DATA, "host"]
    assert out["host"].to_list() == ["h1", "h2", "h3", None, None, "h6"]


def test_split_get_in_a_predicate():
    got = _ours().query('proc_name.str.split("#").str[1] == "h2"')
    assert got["time_range"].to_list() == [2]


def test_local_dict_and_at_names():
    keys = [1, 3]
    want = _pandas_rows(_theirs().query("time_range in @keys", local_dict={"keys": keys}))
    assert _rows(_ours().query("time_range in @keys", local_dict={"keys": keys})) == want
    got = _ours().eval("time_range.isin(@keys)", local_dict={"keys": keys})
    assert _values(got) == [True, False, True, False, False, False]
    got = _ours().eval("io_cat == @n", global_dict={"n": 3})
    assert _values(got) == [True, False, True, True, False, True]


def test_at_names_read_the_caller():
    keys = [2, 4]  # noqa: F841 (read through @keys)
    limit = 3  # noqa: F841 (read through @limit)
    got = _ours().query("time_range in @keys or io_cat < @limit")
    want = _theirs().query("time_range in @keys or io_cat < @limit")
    assert _rows(got) == _pandas_rows(want)


def test_local_dict_wins_over_the_caller():
    keys = [1]
    got = _ours().query("time_range in @keys", local_dict={"keys": [6]})
    assert got["time_range"].to_list() == [6]
    assert keys == [1]


def test_an_unknown_at_name_raises():
    with pytest.raises(NameError, match="missing_name"):
        _ours().eval("time_range in @missing_name", local_dict={})


def test_at_needs_a_name():
    with pytest.raises(SyntaxError):
        _ours().eval("time_range @ io_cat")


@pytest.mark.parametrize(
    "expr",
    [
        'cat.str.contains("posix|stdio")',
        'io_cat == 3 and func_name.str.contains("open")',
        'cat == "app" or cat.str.startswith("app.")',
        'func_name.isin(["open", "close"]) & (io_cat > 1)',
        'not func_name.str.startswith("o")',
    ],
)
def test_query_takes_the_eval_syntax(expr):
    ours = _ours()
    got = _rows(ours.query(expr))
    assert got == _rows(ours[ours.eval(expr)])
    assert got == _pandas_rows(_theirs().query(expr))


def test_query_takes_duql_by_keyword():
    ours = _ours()
    assert ours.query(duql="cat ~ '^st'")["func_name"].to_list() == ["read"]
    assert ours.query(duql="io_cat == 3 and cat == 'app'")["func_name"].to_list() == ["write"]
    with pytest.raises(SyntaxError):
        ours.query("cat ~ '^st'")
    with pytest.raises(TypeError, match="not both"):
        ours.query("io_cat == 3", duql="io_cat == 3")
    with pytest.raises(TypeError, match="local_dict"):
        ours.query(duql="io_cat == 3", local_dict={})


def test_query_needs_one_bool_expression():
    ours = _ours()
    with pytest.raises(TypeError, match="Bool"):
        ours.query("io_cat + 1")
    with pytest.raises(TypeError, match="assignment"):
        ours.query("x = io_cat > 1")


def test_query_runs_the_plan_on_the_rows_kept():
    got = _ours().query("io_cat == 3", select=["func_name"], order_by="func_name", limit=2)
    assert got.to_dict() == {"func_name": ["open", "open"]}


def test_query_drops_null_rows_as_the_eval_mask_does():
    ours = DataFrame.from_dict({"a": [1.0, None, 3.0], "s": ["x", None, "y"]})
    for expr in ["a != 1", "not a > 1", 's != "x"', "a == 1 or a > 2", "~(a < 2)"]:
        assert _rows(ours.query(expr)) == _rows(ours[ours.eval(expr)]), expr
    assert ours.query("a != 1")["a"].to_list() == [3.0]
    assert ours.query("s not in ['x']")["s"].to_list() == [None, "y"]


def test_two_column_compares_match_pandas():
    data = {
        "u1": pd.Series([1, 5, 7, 0, 9], dtype="uint64"),
        "u2": pd.Series([2, 5, 3, 0, 9], dtype="uint64"),
        "f": [0.5, 1.5, 2.5, float("inf"), 1.0],
        "g": [0.5, 1.0, 2.5, float("inf"), 2.0],
        "s": ["x", "y", "z", "app", "x"],
        "t": ["x", "z", "z", "ap", "y"],
    }
    theirs = pd.DataFrame(data)
    ours = DataFrame.from_pandas(theirs)
    for expr in ["u1 < u2", "u1 > u2", "u1 <= u2", "f == g", "f >= g", "s == t", "s != t"]:
        assert _rows(ours.query(expr)) == _pandas_rows(theirs.query(expr)), expr


def test_bool_constants_match_pandas():
    data = {"flag": [True, False, True], "n": [1, 2, 3]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    for expr in ["flag == True", "flag == False", "flag != True", "True == flag", "flag"]:
        assert _rows(ours.query(expr)) == _pandas_rows(theirs.query(expr)), expr


def test_true_and_false_against_a_number_are_one_and_zero():
    data = {"n": [0, 1, 2]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    for expr in ["n == True", "n != True", "n == False", "True == n", "n > False"]:
        assert _values(ours.eval(expr)) == [bool(v) for v in theirs.eval(expr)], expr


def test_a_bool_variable_tests_a_bool_column():
    ours = DataFrame.from_dict({"flag": [True, False, True]})
    assert _values(ours.eval("flag == @f", local_dict={"f": True})) == [True, False, True]
    assert _values(ours.eval("flag != @f", local_dict={"f": True})) == [False, True, False]


def test_bool_literals_stay_out_of_values():
    ours = DataFrame.from_dict({"n": [1, 2, 3]})
    with pytest.raises(DFTUtilsTranspileError, match="True"):
        ours.eval("True if n > 1 else False")


def test_apply_keeps_bool_results():
    def big(x):
        if x > 1:
            return True
        return False

    got = Series.from_list([0, 1, 2]).apply(big)
    assert got.to_list() == [False, False, True]
    assert got.dtype.name == "BOOL"


def test_at_names_cannot_hide_a_column():
    ours = DataFrame.from_dict({"n": [0, 1, 2], "__at_k": [0, 0, 0]})
    got = ours.eval("n == __at_k or n > @k", local_dict={"k": 2})
    want = pd.DataFrame({"n": [0, 1, 2], "__at_k": [0, 0, 0]}).eval(
        "n == __at_k or n > @k", local_dict={"k": 2}
    )
    assert _values(got) == [bool(v) for v in want] == [True, False, False]


def test_an_at_in_a_string_is_text():
    ours = DataFrame.from_dict({"s": ["a@b", "x"]})
    assert ours.query("s == 'a@b'")["s"].to_list() == ["a@b"]
    assert _values(ours.eval("s.str.split('@').str[1]")) == ["b", None]
    assert _values(ours.eval("s.str.contains('@')  # find @mail")) == [True, False]


def test_a_longer_separator_is_refused():
    ours = DataFrame.from_dict({"s": ["a..b"]})
    with pytest.raises(DFTUtilsTranspileError, match="regex"):
        ours.eval('s.str.split("..").str[1]')


def test_at_names_take_numpy_and_series_values():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"n": [1, 2, 3]})
    want = [True, False, True]
    assert _values(ours.eval("n.isin(@k)", local_dict={"k": np.array([1, 3])})) == want
    assert _values(ours.eval("n in @k", local_dict={"k": ours["n"][ours["n"] != 2]})) == want
    assert _values(ours.eval("n < @k", local_dict={"k": np.int64(2)})) == [True, False, False]
    with pytest.raises(DFTUtilsTranspileError, match="@k"):
        ours.eval("n + @k", local_dict={"k": [1]})


def test_an_at_name_is_not_an_assignment_target():
    with pytest.raises(DFTUtilsTranspileError, match="@x"):
        _ours().eval("@x = io_cat + 1", local_dict={"x": 5})


def test_min_and_max_compare_without_subtraction():
    theirs = pd.DataFrame(
        {
            "u1": pd.Series([0, 1, 2**63, 2**64 - 1], dtype="uint64"),
            "u2": pd.Series([1, 0, 2**64 - 1, 2**63], dtype="uint64"),
        }
    )
    ours = DataFrame.from_pandas(theirs)
    assert ours.eval("min(u1, u2)").to_list() == [0, 0, 2**63, 2**63]
    assert ours.eval("max(u1, u2)").to_list() == [1, 1, 2**64 - 1, 2**64 - 1]


def test_query_plan_on_the_pandas_path_has_no_row_labels():
    ours = DataFrame.from_dict(
        {"dur": [50, 150, 200, 80, 300], "cat": ["io", "cpu", "io", "io", "net"]}
    )
    kw = {"group_by": "cat", "aggs": ["count", "sum:dur"], "order_by": "count", "descending": True}
    got = ours.query("dur > 60", **kw)
    want = ours.query(duql="dur > 60", **kw)
    assert got.to_dict() == want.to_dict()
    assert list(got.columns) == list(want.columns)
    assert ours.query("dur > 60", order_by="dur").column_names == ["dur", "cat"]


def test_dicts_without_expr_raise():
    with pytest.raises(TypeError, match="local_dict"):
        _ours().query(local_dict={"x": 1})


def test_no_at_leaves_the_caller_alone():
    import gc
    import weakref

    class Big:
        pass

    obj = Big()
    ref = weakref.ref(obj)
    _ours().eval("io_cat > 1")
    del obj
    gc.collect()
    assert ref() is None


def test_bool_expressions_compare_with_true_and_false():
    data = {"n": [0, 1, 2], "flag": [True, False, True], "s": ["a", "b", "ab"]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    for expr in [
        "(n > 0) == True",
        "(n > 0) == False",
        "~flag == True",
        "s.str.contains('a') == False",
        "n.isin([1]) == False",
        "n.isna() == False",
        "flag == @b",
    ]:
        want = theirs.eval(expr, local_dict={"b": True})
        assert _values(ours.eval(expr, local_dict={"b": True})) == [bool(v) for v in want], expr
    assert ours.eval("1 == True").to_list() == [bool(theirs.eval("1 == True"))] * 3


def test_apply_falls_back_on_bool_and_list_forms():
    flags = Series.from_list([True, False])
    assert flags.apply(lambda x: 1 if x == True else 0).to_list() == [1, 0]  # noqa: E712
    words = Series.from_list(["a#b", "c"])
    assert words.apply(lambda x: len(x.split("#"))).to_list() == [2, 1]
    assert words.apply(lambda x: "c" in x.split("#")).to_list() == [False, True]


def test_temporal_columns_still_compare():
    theirs = pd.DataFrame(
        {
            "a": pd.to_datetime(["2024-01-01", "2024-01-03"]),
            "b": pd.to_datetime(["2024-01-02", "2024-01-02"]),
        }
    )
    theirs["x"] = theirs["b"] - theirs["a"]
    theirs["y"] = theirs["a"] - theirs["b"]
    ours = DataFrame.from_pandas(theirs)
    for expr in ["a < b", "a >= b", "x == y", "x > y"]:
        assert _values(ours.eval(expr)) == [bool(v) for v in theirs.eval(expr)], expr


def test_split_separators_follow_pandas():
    data = {"s": ["e##f", "aaa", "p.q"]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    for expr in [
        's.str.split("##").str[1]',
        's.str.rsplit("#f").str[0]',
        's.str.rsplit(".").str[0]',
        # A separator that overlaps itself splits from the right, as pandas.
        's.str.rsplit("aa").str[0]',
        's.str.rsplit("##").str[1]',
    ]:
        assert _values(ours.eval(expr)) == _values(theirs.eval(expr)), expr
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval('s.str.split("..").str[1]')
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval('s.str.split("#").__str_part__()')


def test_a_folded_name_cannot_hide_a_column():
    ours = DataFrame.from_dict({"n": [0, 1, 2], "__at_k": [0, 0, 0]})
    got = ours.query("n == __\uff41\uff54_k or n > @k", local_dict={"k": 2})
    assert got["n"].to_list() == [0]


def test_a_generator_variable_is_read_once():
    got = _ours().eval("io_cat.isin(@g) | io_cat.isin(@g)", local_dict={"g": (x for x in [1, 2])})
    assert _values(got) == [False, True, False, False, True, False]


def test_numpy_scalars_in_a_list():
    np = pytest.importorskip("numpy")
    got = _ours().eval("io_cat.isin(@k)", local_dict={"k": [np.int64(1), np.int64(2)]})
    assert _values(got) == [False, True, False, False, True, False]


def test_an_at_in_a_string_leaves_the_caller_alone():
    import gc
    import weakref

    class Big:
        pass

    obj = Big()
    ref = weakref.ref(obj)
    _ours().eval("cat == 'a@b'")
    del obj
    gc.collect()
    assert ref() is None


def test_errors_name_the_at_variable():
    with pytest.raises(DFTUtilsTranspileError, match="@fn"):
        _ours().eval("io_cat > @fn(1)", local_dict={"fn": 5})


def test_apply_keeps_numeric_truth_tests():
    def neg(x):
        if (not x) == True:  # noqa: E712
            return 1
        return 0

    assert Series.from_list([0, 1, -1]).apply(neg).to_list() == [1, 0, 0]


def test_float16_columns_still_compare():
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame(
        {"x": np.array([1, 2], dtype=np.float16), "y": np.array([1, 4], dtype=np.float16)}
    )
    ours = DataFrame.from_pandas(theirs)
    assert _values(ours.eval("x == y")) == [True, False]
    assert ours.eval("min(x, y)").to_list() == [1.0, 2.0]


def test_derived_values_compare_directly():
    theirs = pd.DataFrame(
        {
            "s": ["a-b", "C-d"],
            "t": ["a", "c"],
            "u1": pd.Series([0, 2**64 - 1], dtype="uint64"),
            "u2": pd.Series([1, 2**63], dtype="uint64"),
        }
    )
    ours = DataFrame.from_pandas(theirs)
    assert _values(ours.eval("s.str.split('-').str[0] == t")) == [True, False]
    assert _values(ours.eval("s.str.lower().str.split('-').str[0] == t")) == [True, True]
    assert _values(ours.eval("abs(u1) < u2")) == [True, False]
    assert _values(ours.eval("u1.fillna(0) < u2")) == [True, False]


def test_a_dict_closure_stays_in_the_engine():
    import warnings

    keys = {1: "a", 3: "b"}
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        got = Series.from_list([0, 1, 2, 3]).apply(lambda x: x in keys)
    assert got.to_list() == [False, True, False, True]


def test_an_at_function_is_called_on_the_column():
    def helper(x):
        return x * 10

    ours = _ours()
    got = ours.eval("@fn(io_cat)", local_dict={"fn": helper})
    assert _values(got) == [v * 10 for v in _values(ours["io_cat"])]


def test_a_folded_at_name_is_its_variable():
    ours = DataFrame.from_dict({"n": [0, 1, 2]})
    assert _values(ours.eval("n > @ｋ", local_dict={"k": 0})) == [False, True, True]
    with pytest.raises(DFTUtilsTranspileError, match="@k"):
        ours.eval("@ｋ = n + 1", local_dict={"k": 0})


def test_contains_flags_read_bool_variables():
    ours = DataFrame.from_dict({"s": ["A.C", "abc"]})
    got = ours.eval(
        "s.str.contains(@pat, regex=@r, case=@c)", local_dict={"pat": "a.c", "r": False, "c": False}
    )
    assert _values(got) == [True, False]


def test_query_names_an_assignment_first():
    with pytest.raises(TypeError, match="assignment"):
        _ours().query("cat = 'io'")


# libm and Python's math agree within 2 ulps on these inputs.
_MATH_RTOL = 4.5e-16


@pytest.mark.parametrize(
    "name",
    [
        "sqrt",
        "cbrt",
        "log",
        "log1p",
        "log10",
        "exp",
        "expm1",
        "floor",
        "ceil",
        "trunc",
        "sin",
        "cos",
        "tan",
        "sinh",
        "cosh",
        "tanh",
        "erf",
        "erfc",
        "degrees",
        "radians",
        "asin",
        "acos",
        "atan",
        "asinh",
        "acosh",
        "atanh",
        "fabs",
    ],
)
def test_one_argument_math_functions_lower_as_python_math(name):
    if name == "cbrt" and not hasattr(math, "cbrt"):
        pytest.skip("math.cbrt is new in Python 3.11")
    values = [1.5, 2.0, 3.0] if name == "acosh" else [0.25, 0.5, 0.75]
    ours = DataFrame.from_dict({"x": values})
    got = _values(ours.eval(f"math.{name}(x)", local_dict={"math": math}))
    want = [float(getattr(math, name)(v)) for v in values]
    assert got == pytest.approx(want, rel=_MATH_RTOL, abs=0), name


@pytest.mark.parametrize("name", ["isnan", "isinf", "isfinite"])
def test_math_value_tests_lower_as_python_math(name):
    values = [1.5, float("nan"), float("inf"), -float("inf"), 0.0]
    ours = DataFrame.from_dict({"x": values})
    got = _values(ours.eval(f"math.{name}(x)", local_dict={"math": math}))
    assert got == [getattr(math, name)(v) for v in values]
    # A Bool result combines with a mask.
    both = ours.eval(f"math.{name}(x) and x > 1", local_dict={"math": math})
    assert _values(both) == [getattr(math, name)(v) and v > 1 for v in values]


def _clip01(s):
    return s.clip(0, 1)


def _fillna0(s):
    return s.fillna(0)


# The helpers dfanalyzer's fact rules pass: the built-ins keep their engine forms.
_HELPERS = {
    "max": max,
    "min": min,
    "abs": abs,
    "clip01": _clip01,
    "fillna0": _fillna0,
    "math": math,
}


@pytest.mark.parametrize(
    "expr",
    ["clip01(a)", "clip01(a) > 0.5 and b > 1", "fillna0(n) * 2", "clip01(fillna0(n) - 1)"],
)
def test_a_bare_function_of_local_dict_is_called_as_its_at_form(expr):
    data = {"a": [0.5, -1.0, 2.0], "b": [1, 2, 3], "n": [1.0, None, 3.0]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    spelled = expr.replace("clip01(", "@clip01(").replace("fillna0(", "@fillna0(")
    want = theirs.eval(spelled, engine="python", local_dict=_HELPERS).tolist()
    assert _values(ours.eval(expr, local_dict=_HELPERS)) == want


def test_bare_builtins_in_local_dict_keep_their_engine_forms():
    # Sums of halves and whole numbers are exact in float64, so the check is exact.
    rows = [(0.5, 1, 1.0), (-1.0, 2, None), (2.0, 3, 3.0)]
    ours = DataFrame.from_dict(
        {"a": [r[0] for r in rows], "b": [r[1] for r in rows], "n": [r[2] for r in rows]}
    )
    got = _values(ours.eval("max(a, 0) + min(b, 2) + abs(a) + fillna0(n)", local_dict=_HELPERS))
    assert got == [max(a, 0) + min(b, 2) + abs(a) + (n or 0.0) for a, b, n in rows]


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        ("max(a, b)", [12.0, None, 12.0]),
        ("max(a)", [11.0, None, 11.0]),
        ("min(a, b) + 1", [-11.0, None, -11.0]),
        ("max(a) / max(min(a), 1e-9)", [11.0 / 12.0, None, 11.0 / 12.0]),
    ],
)
def test_a_local_function_named_like_a_builtin_wins(expr, want):
    # Values that tell the local functions from the built-ins they shadow.
    names = {
        "max": lambda *xs: xs[0] * 0 + 10 + len(xs),
        "min": lambda *xs: xs[0] * 0 - 10 - len(xs),
    }
    ours = DataFrame.from_dict({"a": [1.0, None, 3.0], "b": [0.5, 2.0, None]})
    spelled = expr.replace("max(", "@max(").replace("min(", "@min(")
    assert _values(ours.eval(spelled, local_dict=names)) == want
    assert _values(ours.eval(expr, local_dict=names)) == want


def test_a_bare_math_call_of_local_dict_lowers_to_the_engine():
    ours = DataFrame.from_dict({"a": [0.5, -1.0, 2.0], "b": [1, 2, 3]})
    got = _values(ours.eval("math.log1p(b) + math.sqrt(clip01(a))", local_dict=_HELPERS))
    want = [
        math.log1p(b) + math.sqrt(min(max(a, 0.0), 1.0)) for a, b in [(0.5, 1), (-1.0, 2), (2.0, 3)]
    ]
    assert got == pytest.approx(want, rel=_MATH_RTOL, abs=0)


def test_a_function_that_gives_an_ndarray_and_a_numpy_module_call_equal_pandas():
    np = pytest.importorskip("numpy")
    data = {"a": [0.5, -1.0, 2.0], "x": [1, 2, 3]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    names = {"np": np, "fmax0": lambda s: np.fmax(s, 0)}
    # Both sides run the same numpy call on the same float64 values, so the check is exact.
    exprs = ["@fmax0(a)", "@fmax0(a) + x"]
    exprs += ["@np.sqrt(x)", "@np.fmax(a, x) > 1"] if _IS_PANDAS_3 else []
    for expr in exprs:
        want = theirs.eval(expr, engine="python", local_dict=names).tolist()
        assert _values(ours.eval(expr, local_dict=names)) == want, expr
    # Without the @, as dfanalyzer spells it.
    want = [float(np.sqrt(v)) for v in data["x"]]
    assert _values(ours.eval("np.sqrt(x)", local_dict=names)) == want


@pytest.mark.parametrize(
    ("expr", "names"),
    [
        ("x > 1 and 1 in [1, 2]", {}),
        ("x > 1 and 3 in [1, 2]", {}),
        ("x > 1 or 3 not in [1, 2]", {}),
        ("(x > 1) & (3 in [1, 2])", {}),
        ("b and @k in @w", {"k": 1, "w": [1]}),
        ("b and 1.0 in [1, 2]", {}),
        ("b and True in [1]", {}),
        ("b and 1 in [None]", {}),
        ("b and 1 in @w", {"w": (1, 2)}),
        ("s in @v", {"v": "ab"}),
        ("s not in @v", {"v": "ab"}),
        ("x in @v", {"v": "ab"}),
    ],
)
def test_a_constant_in_folds_as_pandas(expr, names):
    data = {"x": [1, 2], "s": ["ab", "c"], "b": [True, False]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    assert (
        _values(ours.eval(expr, local_dict=names)) == theirs.eval(expr, local_dict=names).tolist()
    )


def test_isin_of_a_string_variable_raises_as_pandas():
    data = {"s": ["a", "b"]}
    with pytest.raises(TypeError):
        pd.DataFrame(data).eval("s.isin(@v)", local_dict={"v": "a"})
    with pytest.raises(TypeError, match="only list-like"):
        DataFrame.from_dict(data).eval("s.isin(@v)", local_dict={"v": "a"})


@pytest.mark.parametrize(
    ("expr", "names"),
    [
        ('b or "ab" in @v', {"v": "ab"}),
        ('b and "ab" not in @v', {"v": "ab"}),
        ('b and "a" in ["a"]', {}),
        ('b and "a" in @v', {"v": ["a", "b"]}),
        ('"ab" in @v', {"v": "ab"}),
    ],
)
def test_a_string_constant_in_a_constant_raises(expr, names):
    # pandas compares a list and a string by `==` and an array row by row.
    ours = DataFrame.from_dict({"b": [True, False]})
    with pytest.raises(DFTUtilsTranspileError, match="string constant `in` a constant"):
        ours.eval(expr, local_dict=names)


@pytest.mark.parametrize(
    ("expr", "names"),
    [
        ("1 in [1, 2]", {}),
        ("1 in @w", {"w": [1]}),
        ("3 in [1, 2]", {}),
        ("1 == 1", {}),
        ("1 > 2", {}),
        ("True", {}),
        ("False", {}),
        ("1 == 1 and 2 < 3", {}),
        ("@t", {"t": True}),
    ],
)
def test_a_constant_condition_alone_is_that_bool_on_every_row(expr, names):
    # pandas gives one bool; a frame takes it as a column.
    want = pd.DataFrame({"x": [1, 2]}).eval(expr, engine="python", local_dict=names)
    ours = DataFrame.from_dict({"x": [1, None, 3]})
    got = ours.eval(expr, local_dict=names)
    assert got.dtype == DType.BOOL
    assert got.to_list() == [bool(want)] * 3
    assert ours.eval(f"m = {expr}", local_dict=names)["m"].to_list() == [bool(want)] * 3
    assert len(ours.query(expr, local_dict=names)) == (3 if want else 0)


@pytest.mark.parametrize("expr", ["@f(1 in [1])", "@f(1 == 1, x)"])
def test_a_constant_condition_as_a_call_argument_stays_refused(expr):
    # pandas passes one bool here; a column in its place would change the call.
    ours = DataFrame.from_dict({"x": [1, 2]})
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval(expr, local_dict={"f": lambda *a: 5})


@pytest.mark.parametrize(
    ("expr", "match"),
    [
        ("0 in x", "index labels"),
        ("x.isin(1)", "only list-like"),
        ('s.isin("ab")', "only list-like"),
        ("s.isin(@v)", "only list-like"),
        ("x.isin(@n)", "NoneType"),
        ('(x + 1) not in "a"', "only list-like"),
        ("-x in @v", "only list-like"),
        ('(x > 1) in "a"', "only list-like"),
        ("x.isin(None)", "NoneType"),
        ("x.isin(1 + 1)", r"[`\[]int[`\]]"),
        ("x.isin(-@m * 2)", r"[`\[]int[`\]]"),
        ("x.isin(@m + 0.5)", r"[`\[]float[`\]]"),
        ('s.isin(@v + "c")', r"[`\[]str[`\]]"),
        ("not 1.5", "unary ~"),
        ("~f", "invert"),
        ("not f", "invert"),
        ("not (x / 2)", "invert"),
    ],
)
def test_a_wrong_type_in_a_membership_test_raises_type_error(expr, match):
    data = {"x": [1, 2], "s": ["ab", "a"], "f": [1.5, 2.0]}
    names = {"v": "ab", "n": None, "m": 1}
    if expr != "0 in x":  # pandas gives one bool from the index labels
        with pytest.raises(TypeError, match=match):
            pd.DataFrame(data).eval(expr, engine="python", local_dict=names)
    with pytest.raises(TypeError, match=match):
        DataFrame.from_dict(data).eval(expr, local_dict=names)


@pytest.mark.parametrize(
    "expr",
    [
        "x.isin([1 + 1, 6 // 2])",
        "x in [-@m + 2, 2 * 3]",
        "not 1",
        "not 0",
        "not -1",
        "not (1 + 1)",
        "not x",
        "~x",
        "not (x + 1)",
        "~(x * 2)",
        "not b",
    ],
)
def test_not_and_isin_of_numbers_follow_pandas(expr):
    # pandas reads `not` as `~`, the bitwise not of an integer.
    data = {"x": [1, -2, 0], "b": [True, False, True]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    want = theirs.eval(expr, engine="python", local_dict={"m": 1})
    got = _values(ours.eval(expr, local_dict={"m": 1}))
    rows = len(data["x"])
    assert got == (want.tolist() if hasattr(want, "tolist") else [want] * rows)


@pytest.mark.parametrize(
    "expr",
    [
        "x * (2 + 3)",
        "x + @n * 2",
        "x + 2 ** 3",
        "x + 2 ** -1",
        "x + 7 // 2",
        "x + @n % 2",
        "x / (1 - 1)",
        "x > 2 * 1",
        "2 * 3",
        "-(1 + 1)",
    ],
)
def test_arithmetic_on_constants_folds_as_pandas(expr):
    data = {"x": [1, 2, 4]}
    want = pd.DataFrame(data).eval(expr, engine="python", local_dict={"n": 3})
    got = _values(DataFrame.from_dict(data).eval(expr, local_dict={"n": 3}))
    assert got == (want.tolist() if hasattr(want, "tolist") else [want] * 3)


@pytest.mark.parametrize("expr", ["x + 1 / 0", "x + 7 % 0", "x + 7 // 0"])
def test_a_constant_zero_divisor_raises_as_pandas(expr):
    data = {"x": [1, 2]}
    if not _PANDAS_FOLDS_ONE_BY_ZERO or expr != "x + 1 / 0":
        with pytest.raises(ZeroDivisionError):
            pd.DataFrame(data).eval(expr, engine="python")
    with pytest.raises(ZeroDivisionError):
        DataFrame.from_dict(data).eval(expr)


@pytest.mark.parametrize(
    "expr", ["x + @h(2 * 3)", "x + @h(@n * 2)", "x + @g(2 * 3)", "x + @g(not 1)"]
)
def test_a_call_argument_of_constants_is_one_number_as_pandas(expr):
    names = {"h": lambda a: len(str(a)), "g": lambda a: a if a > 3 else 0, "n": 3}
    data = {"x": [1, 2]}
    want = pd.DataFrame(data).eval(expr, engine="python", local_dict=names).tolist()
    assert _values(DataFrame.from_dict(data).eval(expr, local_dict=names)) == want


def test_a_zero_divisor_in_a_branch_of_a_function_that_never_runs_is_no_error():
    def f(r):
        return 1 / 0 if r["x"] > 100 else r["x"]

    ours = DataFrame.from_dict({"x": [1, 0, 3]})
    assert _values(ours.apply(f, axis=1)) == [1, 0, 3]


@pytest.mark.parametrize("expr", ["~u", "not u", "not (u + 1)", "~(u * 2)", "not (x + u)"])
def test_not_of_an_unsigned_value_is_refused(expr):
    ours = DataFrame.from_dict({"x": [1, 2], "u": np.array([1, 2], dtype=np.uint64)})
    with pytest.raises(DFTUtilsTranspileError, match="unsigned"):
        ours.eval(expr)


def test_not_of_the_int64_limits_is_exact():
    data = {"x": [np.iinfo(np.int64).min, np.iinfo(np.int64).max, 0]}
    want = pd.DataFrame(data).eval("not x", engine="python").tolist()
    assert _values(DataFrame.from_dict(data).eval("not x")) == want


@pytest.mark.parametrize("expr", ["x // 0", "x % 0", "x // (2 - 2)", "x % (3 - 3)"])
def test_an_integer_by_a_constant_zero_is_zero_as_pandas(expr):
    data = {"x": [5, -5, 0, None]}
    theirs = pd.DataFrame({"x": pd.array(data["x"], dtype="Int64")})
    want = [None if v is pd.NA else v for v in theirs.eval(expr, engine="python").tolist()]
    assert _values(DataFrame.from_dict(data).eval(expr)) == want


@pytest.mark.parametrize("expr", ["x // y", "x % y", "y % x"])
def test_an_int64_column_by_a_column_zero_is_zero_as_pandas(expr):
    lo = int(np.iinfo(np.int64).min)
    data = {"x": [5, -5, 0, None, 7, 9, lo], "y": [0, 0, 0, 0, None, -4, -1]}
    theirs = pd.DataFrame({k: pd.array(v, dtype="Int64") for k, v in data.items()})
    want = [None if v is pd.NA else v for v in theirs.eval(expr, engine="python").tolist()]
    got = DataFrame.from_dict(data).eval(expr)
    assert got.dtype == DType.INT64
    assert _values(got) == want


PAIRS = [
    ("int64", "int64"),
    ("int32", "int64"),
    ("int8", "int16"),
    ("uint32", "int64"),
    ("uint8", "uint16"),
    ("uint64", "uint64"),
    ("int64", "uint64"),
    ("uint64", "int32"),
]


@_PANDAS_3
@pytest.mark.parametrize(("left", "right"), PAIRS)
@pytest.mark.parametrize(
    "expr", ["x // y", "x % y", "x // (y * 1)", "(x * 1) % y", "x % (y + 0)", "(x + 0) // (y - 0)"]
)
def test_an_integer_pair_by_a_zero_row_is_zero_as_pandas(left, right, expr):
    signed = not left.startswith("u") and not right.startswith("u")
    x = [7, -7, 7, -7, 5, 0] if signed else [7, 9, 7, 9, 5, 0]
    y = [0, 0, -2, 2, 0, 3] if signed else [0, 0, 2, 3, 0, 3]
    ours = DataFrame.from_dict({"x": np.array(x, dtype=left), "y": np.array(y, dtype=right)})
    theirs = pd.DataFrame(
        {
            "x": pd.array(x, dtype=left.capitalize().replace("Ui", "UI")),
            "y": pd.array(y, dtype=right.capitalize().replace("Ui", "UI")),
        }
    )
    want = theirs.eval(expr, engine="python")
    got = ours.eval(expr)
    assert _values(got) == [None if v is pd.NA else v for v in want.tolist()]
    assert got.dtype.name.lower() == str(want.dtype).lower()


@_PANDAS_3
@pytest.mark.parametrize(
    "expr",
    [
        "(x // y) // 0",
        "(x // y) % 0",
        "(x % y) // 0",
        "(x + y) % 0",
        "(x * y) // 0",
        "-(x // y) // 0",
        "(x // y) // (y * 0)",
        "x // (y * 0)",
        "(x * 1) // 0",
        "(y * 1) % 0",
    ],
)
def test_a_signed_and_uint64_result_is_float_by_a_zero_as_pandas(expr):
    # numpy turns an Int64 and a UInt64 into Float64, where a zero divisor
    # gives inf and NA, not the integer 0.
    x, y = [5, -5], [2, 3]
    ours = DataFrame.from_dict({"x": np.array(x, dtype="int64"), "y": np.array(y, dtype="uint64")})
    theirs = pd.DataFrame({"x": pd.array(x, dtype="Int64"), "y": pd.array(y, dtype="UInt64")})
    want = theirs.eval(expr, engine="python")
    got = ours.eval(expr)
    assert _values(got) == [None if v is pd.NA else v for v in want.tolist()]
    assert got.dtype.name.lower() == str(want.dtype).lower()


def test_a_chain_of_floor_divisions_by_subexpressions_stays_small():
    frame = DataFrame.from_dict({"x": [5, 6, 7], "y": [1, 1, 0]})
    assert _values(frame.eval("x" + " // (y * 1)" * 40)) == [5, 6, 0]


@pytest.mark.parametrize("expr", ["x.str // y", "y // x.str", "x.str % y"])
def test_the_str_accessor_on_text_in_arithmetic_raises_as_pandas(expr):
    data = {"x": ["a", "b"], "y": [1, 0]}
    with pytest.raises(TypeError, match="unsupported operand"):
        pd.DataFrame(data).eval(expr)
    with pytest.raises(TypeError, match="unsupported operand type"):
        DataFrame.from_dict(data).eval(expr)


@pytest.mark.parametrize("dtype", ["int8", "int32", "int64", "uint8", "uint64"])
@pytest.mark.parametrize("expr", ["5 // y", "5 % y", "0 // y", "7 // (y * 1)", "3 % (y + 0)"])
def test_an_integer_constant_by_an_integer_column_keeps_its_type(dtype, expr):
    # pandas picks Float64 when a divisor row is 0, and so does the eval, with
    # a null there; with no 0 divisor the integer type stays.
    pd_dtype = dtype.capitalize().replace("Ui", "UI")
    for y in ([4, 2, 3, 1, 1], [0, 2, 3, 0, 1]):
        ours = DataFrame.from_dict({"y": np.array(y, dtype=dtype)})
        theirs = pd.DataFrame({"y": pd.array(y, dtype=pd_dtype)})
        want = theirs.eval(expr, engine="python")
        got = ours.eval(expr)
        values = [None if v is pd.NA or d == 0 else v for v, d in zip(want.tolist(), y)]
        assert _values(got) == values
        if 0 not in y:
            assert got.dtype.name.lower() == str(want.dtype).lower()
        if 0 in y:
            assert got.dtype == DType.FLOAT64
        else:
            kept = theirs.eval(expr.replace("y", "(y + 9)")).dtype.name.lower()
            assert got.dtype.name.lower() == kept


@pytest.mark.parametrize("expr", ["x.str // y", "x // y.str", "x.str % y"])
def test_the_str_accessor_on_an_integer_raises_as_pandas(expr):
    data = {"x": [1, 2], "y": [1, 0]}
    with pytest.raises(AttributeError, match="only use .str accessor with string values"):
        pd.DataFrame(data).eval(expr)
    with pytest.raises(
        AttributeError, match="only use .str accessor with string values, not integer"
    ):
        DataFrame.from_dict(data).eval(expr)


def test_a_chain_of_floor_divisions_stays_small():
    frame = DataFrame.from_dict({"x": [5, 6, 7], "y": [1, 1, 1]})
    assert _values(frame.eval("x" + " // y" * 40)) == [5, 6, 7]


@pytest.mark.parametrize("expr", ["x // y", "x % y"])
def test_an_int64_by_a_uint64_zero_goes_float_as_pandas(expr):
    frame = DataFrame.from_dict({"x": [5, 2], "y": np.array([0, 1], dtype=np.uint64)})
    assert frame["y"].dtype == DType.UINT64
    theirs = pd.DataFrame(
        {"x": pd.array([5, 2], dtype="Int64"), "y": pd.array([0, 1], dtype="UInt64")}
    )
    want = [None if v is pd.NA or v != v else v for v in theirs.eval(expr).tolist()]
    got = [None if v is None or v != v else v for v in _values(frame.eval(expr))]
    assert got == want


def test_not_of_a_number_in_a_python_function_is_refused():
    # Python reads `not 5` as False, not as pandas' bitwise not.
    from dftracer.utils._transpile import transpile

    def f(r):
        return not 5

    with pytest.raises(DFTUtilsTranspileError, match="not of a number"):
        transpile(f, ["x"])


def test_a_folded_constant_may_pass_int64_on_the_way():
    data = {"x": [1, 2]}
    want = pd.DataFrame(data).eval("x + -2**63", engine="python").tolist()
    assert _values(DataFrame.from_dict(data).eval("x + -2**63")) == want
    with pytest.raises(DFTUtilsTranspileError, match="out of the integer range"):
        DataFrame.from_dict(data).eval("x + 2**63")


@pytest.mark.parametrize("n", [np.int64(3), np.int32(3), np.float32(3.0)])
def test_a_call_argument_of_a_numpy_scalar_is_one_number(n):
    got = []

    def f(a):
        got.append(a)
        return 0

    DataFrame.from_dict({"x": [1, 2]}).eval("x + @f(@n * 2)", local_dict={"f": f, "n": n})
    assert got == [6]


@pytest.mark.parametrize("expr", ["x + @h(not @t)", "x + @h(not True)"])
def test_not_of_a_bool_in_a_call_argument_is_refused(expr):
    # pandas passes ~True (-2); a logical not would pass False without an error.
    ours = DataFrame.from_dict({"x": [1, 2]})
    with pytest.raises(DFTUtilsTranspileError, match="not a number"):
        ours.eval(expr, local_dict={"h": int, "t": True})


@pytest.mark.parametrize("expr", ["y = -2**64", "x + -(2**64)", "x.isin([2**64])"])
def test_a_constant_past_int64_is_refused(expr):
    with pytest.raises(DFTUtilsTranspileError, match="out of the integer range"):
        DataFrame.from_dict({"x": [1, 2]}).eval(expr)


def test_an_isin_item_up_to_the_uint64_limit_is_a_value():
    data = {"x": [1, 2]}
    for expr in ("x.isin([2**63])", "x in [2**64 - 1]"):
        want = pd.DataFrame(data).eval(expr, engine="python").tolist()
        assert _values(DataFrame.from_dict(data).eval(expr)) == want


@pytest.mark.parametrize("n", [np.array([1, 2]), np.array([3])])
def test_arithmetic_on_a_numpy_array_in_a_call_argument_is_refused(n):
    ours = DataFrame.from_dict({"x": [1, 2]})
    for expr in ("x + @h(@n * 2)", "x + @h(-@n)"):
        with pytest.raises(DFTUtilsTranspileError):
            ours.eval(expr, local_dict={"h": lambda a: 0, "n": n})


def test_an_isin_list_variable_past_uint64_is_refused():
    ours = DataFrame.from_dict({"x": [1, 2]})
    with pytest.raises(DFTUtilsTranspileError, match="out of the integer range"):
        ours.eval("x.isin(@l)", local_dict={"l": [2**64]})


def test_not_of_a_null_int_is_null():
    ours = DataFrame.from_dict({"x": [1, None]})
    assert _values(ours.eval("not x")) == [-2, None]


@pytest.mark.parametrize(
    "expr",
    [
        's.str.split(" ", n=1).str[1]',
        's.str.rsplit(" ", n=1).str[0]',
        's.str.rsplit(" ", n=1).str[-1]',
        's.str.split(pat=" ", n=2).str[2]',
        's.str.split(" ", n=0).str[1]',
        's.str.split("::", n=1).str[1]',
        's.str.rsplit("::", n=1).str[0]',
        's.str.rsplit("::").str[-1]',
    ],
)
def test_split_and_rsplit_take_n_as_pandas(expr):
    data = {"s": ["a b c", "d e", "f", None, "a::b::c", "a:::b"]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    assert _values(ours.eval(expr)) == _values(theirs.eval(expr)), expr


@pytest.mark.parametrize("n", ["None", "True", "False", "@k"])
def test_split_n_takes_none_a_bool_and_a_variable_as_pandas(n):
    data = {"s": ["a b c", "d"]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    for method in ("split", "rsplit"):
        expr = f's.str.{method}(" ", n={n}).str[-1]'
        assert _values(ours.eval(expr, local_dict={"k": 1})) == _values(
            theirs.eval(expr, local_dict={"k": 1})
        ), expr


def test_split_n_must_be_a_whole_number():
    ours = DataFrame.from_dict({"s": ["a b"]})
    with pytest.raises(DFTUtilsTranspileError, match="n= needs a whole number"):
        ours.eval('s.str.split(" ", n=1.5).str[0]')


@pytest.mark.parametrize("op", ["<", "<=", ">", ">=", "==", "!="])
def test_a_bool_against_a_number_at_the_integer_limits_compares_as_pandas(op):
    theirs = pd.DataFrame(
        {
            "b": pd.array([True, True, False, None], dtype="boolean"),
            "x": pd.array([-(2**63), 2**63 - 1, 0, None], dtype="Int64"),
            "u": pd.array([2**64 - 1, 0, 1, None], dtype="UInt64"),
            "f": [0.5, 1.0, -0.0, float("nan")],
        }
    )
    ours = DataFrame.from_pandas(theirs)
    for expr in [f"b {op} x", f"x {op} b", f"b {op} u", f"u {op} b", f"b {op} f"]:
        want = [None if v is pd.NA else bool(v) for v in theirs.eval(expr).tolist()]
        assert _values(ours.eval(expr)) == want, expr


@pytest.mark.parametrize("op", ["<", "<=", ">", ">=", "==", "!="])
def test_a_bool_against_a_computed_number_at_the_limit_compares_as_pandas(op):
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame(
        {
            "b": [True, True, False],
            "u": np.array([-(2**63), 2**63 - 2, 0], dtype=np.int64),
            "c": [False, True, False],
        }
    )
    ours = DataFrame.from_pandas(theirs)
    for expr in [f"b {op} (u + c)", f"(u - c) {op} b"]:
        assert _values(ours.eval(expr)) == theirs.eval(expr).tolist(), expr


def test_a_bare_call_rewrite_touches_only_calls():
    from dftracer.utils._transpile import bare_calls

    np = pytest.importorskip("numpy")
    names = {"np": np, "f": _clip01, "n": _clip01}
    assert bare_calls("np.pi + x", names, ["x"]) == "np.pi + x"
    assert bare_calls("x + 1\f\na = f(x)", names, ["x"]) == "x + 1\f\na = @f(x)"
    assert bare_calls('s.str.split(" ", n=1) + "f(x)"', names, ["s"]) == (
        's.str.split(" ", n=1) + "f(x)"'
    )
    assert bare_calls("np.sqrt(x) + x.f(1) + @f(x)", names, ["x"]) == (
        "@np.sqrt(x) + x.f(1) + @f(x)"
    )


def test_math_fabs_of_the_int64_minimum_is_positive():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_pandas(pd.DataFrame({"i": np.array([-(2**63), -5], dtype=np.int64)}))
    assert _values(ours.eval("math.fabs(i)", local_dict={"math": math})) == [2.0**63, 5.0]


@pytest.mark.parametrize(
    ("expr", "name"),
    [("math.sqrt(x)", "sqrt"), ("math.log(x)", "log"), ("math.asin(x)", "arcsin")],
)
def test_math_outside_the_domain_gives_what_numpy_gives(expr, name):
    np = pytest.importorskip("numpy")
    values = [-1.0, 0.0, 2.0]
    got = DataFrame.from_dict({"x": values}).eval(expr, local_dict={"math": math})
    with np.errstate(all="ignore"):
        want = getattr(np, name)(np.array(values)).tolist()
    # Same values as numpy; NaN cells compare by their NaN-ness.
    assert [str(v) for v in got.to_list()] == [str(v) for v in want]


@pytest.mark.parametrize("name", ["min", "max"])
def test_min_and_max_of_a_bool_and_an_integer_at_the_limits_are_python_min_and_max(name):
    np = pytest.importorskip("numpy")
    b = [True, True, False]
    x = [-(2**63), 2**63 - 1, 0]
    u = [2**64 - 1, 0, 1]
    ours = DataFrame.from_pandas(
        pd.DataFrame({"b": b, "x": np.array(x, dtype=np.int64), "u": np.array(u, dtype=np.uint64)})
    )
    fn = min if name == "min" else max
    for other, values in (("x", x), ("u", u)):
        got = _values(ours.eval(f"{name}(b, {other})"))
        assert got == [int(fn(p, q)) for p, q in zip(b, values)], other
        got = _values(ours.eval(f"{name}({other}, b)"))
        assert got == [int(fn(q, p)) for p, q in zip(b, values)], other


@pytest.mark.parametrize(
    "expr",
    [
        "b and not (1 in [1, 2])",
        "b & (not (1 in [1, 2]))",
        "b and ((1 in [1, 2]) and (2 in [2, 3]))",
    ],
)
def test_not_and_nested_logic_of_a_constant_in_fold_as_pandas(expr):
    data = {"b": [True, False]}
    ours, theirs = DataFrame.from_dict(data), pd.DataFrame(data)
    assert _values(ours.eval(expr)) == theirs.eval(expr).tolist()


def test_not_of_a_constant_in_is_a_logical_not():
    # pandas reads `not True` as the bitwise ~True, -2, which is true; Python 3.16
    # drops ~ on a bool, so the logical answer is kept.
    ours = DataFrame.from_dict({"b": [True, False]})
    assert _values(ours.eval("b or ((3 in [1, 2]) or not (2 in [2, 3]))")) == [True, False]


def test_a_string_in_a_number_or_a_list_of_columns_is_not_folded():
    data = {"b": [True, False], "s": ["a", "b"]}
    ours = DataFrame.from_dict(data)
    for expr, names in (
        ('b and "a" in 1', {}),
        ('b and "a" in @v', {"v": 1}),
        ('b and "a" in [s]', {}),
    ):
        # pandas raises TypeError for a number and AttributeError (pandas 2: ValueError) for a list.
        with pytest.raises((TypeError, AttributeError, ValueError)):
            pd.DataFrame(data).eval(expr, local_dict=names)
        with pytest.raises((DFTUtilsTranspileError, ValueError)):
            ours.eval(expr, local_dict=names)


def test_a_bare_call_reads_only_local_dict():
    ours = DataFrame.from_dict({"x": [1, 2]})
    twice_here = 999  # noqa: F841 - a caller local of the name must not win
    with pytest.raises(DFTUtilsTranspileError, match="^call to 'twice_here' has no engine form"):
        ours.eval("twice_here(x)", global_dict={"twice_here": lambda s: s * 2})
    assert _values(ours.eval("twice_here(x)", local_dict={"twice_here": lambda s: s * 2})) == [2, 4]


@pytest.mark.parametrize("dtype", ["float32", "float16"])
def test_a_bool_against_a_narrow_float_compares_as_pandas(dtype):
    np = pytest.importorskip("numpy")
    values = np.array([0.5, 1.0, -0.0, np.inf, -np.inf, 2.0], dtype=dtype)
    theirs = pd.DataFrame({"b": [True, True, False, True, False, True], "f": values})
    ours = DataFrame.from_pandas(theirs)
    for op in ["<", "<=", ">", ">=", "==", "!="]:
        for expr in [f"b {op} f", f"f {op} b"]:
            assert _values(ours.eval(expr)) == theirs.eval(expr).tolist(), expr


def _nullable_pair():
    theirs = pd.DataFrame(
        {
            "x": pd.array([1, 0, None], dtype="Int64"),
            "y": pd.array([1.0, None, 2.0], dtype="Float64"),
            "b": pd.array([True, False, None], dtype="boolean"),
            "s": ["a b c", "d", "e f"],
        }
    )
    return DataFrame.from_pandas(theirs), theirs


def _cells_of(values):
    return [None if v is pd.NA or (isinstance(v, float) and math.isnan(v)) else v for v in values]


@_PANDAS_3
@pytest.mark.parametrize("expr", ["@np.isfinite(x)", "@np.fmax(x, y)", "@np.sqrt(y)"])
def test_a_numpy_call_keeps_the_null_rows_as_pandas(expr):
    np = pytest.importorskip("numpy")
    ours, theirs = _nullable_pair()
    want = _cells_of(theirs.eval(expr, local_dict={"np": np}).tolist())
    # The same numpy call on the same values, so the check is exact.
    assert _values(ours.eval(expr, local_dict={"np": np})) == want


@pytest.mark.parametrize(
    "expr",
    ["b and 1 in @w", "b and 7 in @w", "b and 1 in @j", "x in @w"],
)
def test_a_constant_in_a_pandas_series_tests_its_index_as_pandas(expr):
    ours, theirs = _nullable_pair()
    names = {"w": pd.Series([1], index=[7]), "j": pd.Index([1])}
    want = _cells_of(theirs.eval(expr, local_dict=names).tolist())
    assert _values(ours.eval(expr, local_dict=names)) == want


@pytest.mark.parametrize(
    "expr",
    [
        "b and (1 in [1]) == True",
        "b and (1 < 2)",
        "b and 2 != 2.0",
        'b and ("a" < "b")',
        'b or ("b" <= "a")',
    ],
)
def test_a_comparison_of_two_constants_folds_as_pandas(expr):
    ours, theirs = _nullable_pair()
    assert _values(ours.eval(expr)) == _cells_of(theirs.eval(expr).tolist())


def test_split_n_takes_a_variable_that_holds_none():
    ours, theirs = _nullable_pair()
    expr = 's.str.split(" ", n=@k).str[1]'
    want = _cells_of(theirs.eval(expr, local_dict={"k": None}).tolist())
    assert _values(ours.eval(expr, local_dict={"k": None})) == want


@pytest.mark.parametrize(
    "expr", ["(b1 + b2) < x", "(b1 + b2) == b1", "(b1 * b2) > x", "(b1 + b2) != b2"]
)
def test_bool_arithmetic_compares_as_pandas(expr):
    theirs = pd.DataFrame(
        {
            "b1": pd.array([True, False, True, None], dtype="boolean"),
            "b2": pd.array([True, False, False, True], dtype="boolean"),
            "x": pd.array([-(2**63), 1, 0, 5], dtype="Int64"),
        }
    )
    ours = DataFrame.from_pandas(theirs)
    assert _values(ours.eval(expr)) == _cells_of(theirs.eval(expr).tolist())


@pytest.mark.parametrize(
    ("expr", "fn"),
    [
        ("min(b, -5)", lambda b: min(b, -5)),
        ("min(-5, b)", lambda b: min(-5, b)),
        ("max(b, 3)", lambda b: max(b, 3)),
    ],
)
def test_min_and_max_of_a_bool_and_a_number_are_numbers(expr, fn):
    flags = [True, False]
    got = DataFrame.from_dict({"b": flags}).eval(expr)
    assert got.dtype.name == "INT64"
    assert _values(got) == [int(fn(b)) for b in flags]


def test_a_numpy_ufunc_sees_the_exact_integers_and_a_function_its_own_nulls():
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame({"x": pd.array([2**53 + 1, 2**53, None], dtype="Int64")})
    ours = DataFrame.from_pandas(theirs)
    names = {"np": np, "ones": lambda s: np.ones(len(s), dtype="int64")}
    for expr in ["@np.equal(x, 9007199254740992)", "@ones(x)"][0 if _IS_PANDAS_3 else 1 :]:
        want = _cells_of(theirs.eval(expr, local_dict=names).tolist())
        assert _values(ours.eval(expr, local_dict=names)) == want, expr
    got = _values(ours.eval("@np.equal(x, 9007199254740992)", local_dict=names))
    assert got == [False, True, None]


def test_max_of_a_bool_and_a_computed_uint64_value():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_pandas(
        pd.DataFrame({"b": [True, False], "u": np.array([2**64 - 1, 0], dtype=np.uint64)})
    )
    assert _values(ours.eval("max(b, u + 0)")) == [2**64 - 1, 0]


def test_a_bare_call_of_math_under_another_name_lowers_to_the_engine():
    ours = DataFrame.from_dict({"x": [1.0, 4.0]})
    got = _values(ours.eval("m.sqrt(x) + m.log1p(x)", local_dict={"m": math}))
    want = [math.sqrt(v) + math.log1p(v) for v in (1.0, 4.0)]
    assert got == pytest.approx(want, rel=_MATH_RTOL, abs=0)


def test_an_apply_in_of_a_constant_and_a_series_closure_is_not_folded():
    from dftracer.utils._transpile import transpile

    keys = pd.Series([1], index=[7])

    def f(row):
        return row["v"] > 1 and 1 in keys

    with pytest.raises(DFTUtilsTranspileError):
        transpile(f, ["v"])


def test_a_number_constant_in_and_raises_by_name():
    ours = DataFrame.from_dict({"b": [True, False]})
    for expr in ("b and ~(1 in [1, 2])", "b and 5"):
        with pytest.raises(DFTUtilsTranspileError, match="takes only Bool values"):
            ours.eval(expr)


@pytest.mark.parametrize("expr", ['b and ("a" == "a")', 'b or ("a" == "b")'])
def test_a_string_compare_of_two_constants_raises(expr):
    # pandas eval reads it as a membership test: `"a" == "a"` gives False.
    with pytest.raises(DFTUtilsTranspileError, match="two constants"):
        DataFrame.from_dict({"b": [True, False]}).eval(expr)


@_PANDAS_3
@pytest.mark.parametrize(
    "expr",
    [
        "@np.power(x, 0)",
        "@np.power(1, x)",
        "@np.power(x, y)",
        "@np.power(y, x)",
        "@np.bitwise_or(b, True)",
        "@np.bitwise_or(True, b)",
        "@np.bitwise_or(b, c)",
        "@np.bitwise_and(b, False)",
        "@np.bitwise_and(b, c)",
        "@np.logical_or(b, c)",
        "@np.bitwise_xor(b, True)",
        "@np.bitwise_or(x, 1)",
    ],
)
def test_a_numpy_ufunc_keeps_the_values_pandas_knows_on_a_null_row(expr):
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame(
        {
            "x": pd.array([2, None, 1], dtype="Int64"),
            "y": pd.array([None, 0, None], dtype="Int64"),
            "b": pd.array([True, None, False], dtype="boolean"),
            "c": pd.array([None, True, None], dtype="boolean"),
        }
    )
    ours = DataFrame.from_pandas(theirs)
    want = _cells_of(theirs.eval(expr, local_dict={"np": np}).tolist())
    assert _values(ours.eval(expr, local_dict={"np": np})) == want


def test_an_apply_string_compare_of_two_constants_is_python():
    from dftracer.utils._transpile import transpile

    def f(row):
        return row["v"] > 1 and "a" == "a"

    got = DataFrame.from_dict({"v": [0, 2]}).apply(f, axis=1)
    assert _values(got) == [False, True]
    assert transpile(f, ["v"]) is not None


@_PANDAS_3
def test_a_numpy_ufunc_reads_an_array_argument_on_a_null_row():
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame(
        {
            "x": pd.array([None, 2, 1], dtype="Int64"),
            "b": pd.array([None, False, True], dtype="boolean"),
        }
    )
    ours = DataFrame.from_pandas(theirs)
    names = {"np": np, "e": np.array([0, 2, 3]), "t": np.array([True, False, False])}
    for expr in ["@np.power(x, [0, 2, 3])", "@np.power(x, @e)", "@np.bitwise_or(b, @t)"]:
        want = _cells_of(theirs.eval(expr, local_dict=names).tolist())
        assert _values(ours.eval(expr, local_dict=names)) == want, expr


def test_a_bitwise_ufunc_of_a_python_list_raises_as_pandas():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_pandas(
        pd.DataFrame({"b": pd.array([None, False, True], dtype="boolean")})
    )
    with pytest.raises(DFTUtilsTranspileError, match="of a list"):
        ours.eval("@np.bitwise_or(b, @t)", local_dict={"np": np, "t": [True, False, False]})


def test_a_numpy_ufunc_takes_only_bool_and_number_values():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"x": [1, None, 2], "s": ["a", None, "b"]})
    names = {
        "np": np,
        "nan": np.array([1.0, 2.0, np.nan]),
        "obj": np.array([2, 4, 8], dtype=object),
        "lst": [2, 4, 8],
        "idx": pd.Series([10, 20, 30], index=[5, 6, 7]),
    }
    for expr in [
        "@np.equal(x, @nan)",
        "@np.bitwise_or(x, @obj)",
        "@np.arctan2(x, @lst)",
        "@np.logical_not(s)",
        "@np.equal(x, [1, None, 2])",
        "@np.add(x, @idx)",
        "@np.logical_or(x, None)",
    ]:
        with pytest.raises(DFTUtilsTranspileError):
            ours.eval(expr, local_dict=names)


def test_a_numpy_ufunc_takes_only_64_bit_types():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_pandas(
        pd.DataFrame(
            {
                "i8": pd.array([127, None, 0], dtype="Int8"),
                "f32": pd.array([1.0, None, -1.5], dtype="Float32"),
                "b": pd.array([True, None, False], dtype="boolean"),
                "x": pd.array([3, None, -2], dtype="Int64"),
            }
        )
    )
    names = {
        "np": np,
        "one": np.int64(1),
        "z0": np.array(1),
        "masked": np.ma.array([1, 2, 3], mask=[True, False, False]),
        "half": np.array([1.0, 2.0, 3.0], dtype=np.float16),
        "u": np.array([1, 2, 3], dtype=np.uint64),
        "mixed": [False, 1.5, 2.5],
        "short": Series.from_numpy(np.array([10, 20])),
    }
    for expr in [
        "@np.add(i8, 1)",
        "@np.divide(f32, 1.5)",
        "@np.add(x, @one)",
        "@np.add(x, @z0)",
        "@np.add(x, @masked)",
        "@np.add(x, @half)",
        "@np.subtract(b, @u)",
        "@np.subtract(x, @u)",
        "@np.divide(x, @mixed)",
        "@np.add(x, @short)",
    ]:
        with pytest.raises(DFTUtilsTranspileError):
            ours.eval(expr, local_dict=names)


# Valgrind sets no SSE exception flags, so numpy's errstate never raises there.
_FP_FLAGS = pytest.mark.skipif(
    bool(os.environ.get("DFTRACER_UTILS_VALGRIND")), reason="Valgrind sets no FP exception flags"
)


@_PANDAS_3
@_FP_FLAGS
def test_a_numpy_ufunc_does_not_raise_on_the_value_in_a_null_row():
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame({"f": pd.array([2.0, None, 3.0], dtype="Float64")})
    ours = DataFrame.from_pandas(theirs)
    names = {"np": np}
    # Exact: both sides call the same numpy function on the same doubles.
    for expr in ["@np.log(f)", "@np.divide(1, f)"]:
        with np.errstate(all="raise"):
            want = _cells_of(theirs.eval(expr, local_dict=names).tolist())
            assert _values(ours.eval(expr, local_dict=names)) == want, expr
    valid = pd.DataFrame({"f": pd.array([0.0, None, -1.0], dtype="Float64")})
    full = pd.DataFrame({"f": pd.array([0.0, -1.0], dtype="Float64")})
    for frame in (valid, full):
        for expr in ["@np.divide(1, f)", "@np.power(f, -1)", "@np.floor_divide(f, 0)"]:
            with np.errstate(all="raise"):
                want = _cells_of(frame.eval(expr, local_dict=names).tolist())
                got = _values(DataFrame.from_pandas(frame).eval(expr, local_dict=names))
            assert got == want, expr
    with np.errstate(all="raise"):
        with pytest.raises(FloatingPointError):
            valid.eval("@np.log(f)", local_dict=names)
    whole = pd.DataFrame({"x": pd.array([None, 5], dtype="Int64")})
    with np.errstate(all="raise"):
        want = _cells_of(whole.eval("@np.log(x)", local_dict=names).tolist())
        assert _values(DataFrame.from_pandas(whole).eval("@np.log(x)", local_dict=names)) == want


@_FP_FLAGS
def test_a_numpy_ufunc_raises_under_errstate_on_a_valid_row():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_pandas(pd.DataFrame({"f": pd.array([0.0, None, -1.0], dtype="Float64")}))
    with np.errstate(all="raise"), pytest.raises(FloatingPointError):
        ours.eval("@np.log(f)", local_dict={"np": np})


def _exact_cells(cells):
    out = []
    for v in cells:
        if v is None or v is pd.NA:
            out.append("null")
        elif isinstance(v, float) and math.isnan(v):
            out.append("nan")
        else:
            out.append(v)
    return out


_UFUNC_GRID = (
    "add subtract multiply divide floor_divide power remainder equal less"
    " bitwise_and bitwise_or bitwise_xor log sqrt negative absolute left_shift"
    " arctan2 fmod maximum fmax float_power ldexp matmul vecdot divmod"
).split()


@_PANDAS_3
@pytest.mark.parametrize("name", _UFUNC_GRID)
def test_a_numpy_ufunc_gives_the_pandas_answer_or_raises(name):
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame(
        {
            "b": pd.array([True, None, False, True], dtype="boolean"),
            "x": pd.array([3, None, -2, 0], dtype="Int64"),
            "u": pd.array([3, None, 2, 0], dtype="UInt64"),
            "f": pd.array([0.0, None, -1.5, 2.0], dtype="Float64"),
        }
    )
    ours = DataFrame.from_pandas(theirs)
    names = {
        "np": np,
        "i4": np.array([1, 0, 2, 3]),
        "b4": np.array([True, False, True, False]),
        "i1": np.array([2]),
        "u4": np.array([1, 0, 2, 3], dtype=np.uint64),
        "s0": np.int64(2),
        "z0": np.array(0),
        "big": [2**63, 0, 1, 2],
    }
    operands = ["b", "x", "u", "f", "0", "2", "-1", "True", "1.5"]
    operands += ["[1, 0, 2, 3]", "[True, False, True, False]", "[1, 2]", "@i4", "@b4", "@i1"]
    operands += ["@u4", "@s0", "@z0", "@big"]
    if not hasattr(np, name):
        pytest.skip(f"numpy {np.__version__} has no {name}")
    func = getattr(np, name)
    if func.nin == 2:
        forms = [
            f"@np.{name}({a}, {c})"
            for a in operands
            for c in operands
            if a in ("b", "x", "u", "f") or c in ("b", "x", "u", "f")
        ]
        forms += [f"@np.{name}(x, 2, None)", f"@np.{name}(x, 0, out=None)"]
        forms += [f"@np.{name}(b, True, out=None)", f"@np.{name}(x, 1, where=@b4)"]
    else:
        forms = [f"@np.{name}({c})" for c in "bxuf"] + [f"@np.{name}(f, out=None)"]

    def run(frame, expr):
        try:
            with np.errstate(all="ignore"):
                return _exact_cells(frame.eval(expr, local_dict=names).tolist())
        except DFTUtilsTranspileError:
            return "refused"
        except Exception:
            return "error"

    for expr in forms:
        got = run(ours, expr)
        # Exact: both sides call the same numpy function on the same doubles.
        assert got != "error", expr
        if got != "refused":
            assert got == run(theirs, expr), expr


def test_a_numpy_ufunc_refuses_a_nan_in_a_column():
    np = pytest.importorskip("numpy")
    # pandas reads a NaN that arithmetic made as null and keeps one it was given.
    ours = DataFrame.from_dict({"f": [float("inf"), None, 2.0], "g": [float("nan"), None, 1.0]})
    names = {"np": np, "two": lambda: np.zeros(2), "flat": lambda: np.zeros((3, 1))}
    for expr in [
        "@np.absolute(g)",
        "@np.add(g, 1)",
        "@np.isnan(f - f)",
        "@np.isnan(@np.negative(f) + f)",
        "@np.add(f, @two())",
        "@np.add(f, @flat())",
    ]:
        with pytest.raises(DFTUtilsTranspileError):
            ours.eval(expr, local_dict=names)
    frame = DataFrame.from_dict({"x__call_y": [1, None, 2]})
    assert _values(frame.eval("@np.add(x__call_y, 1)", local_dict=names)) == [2, None, 3]


@_PANDAS_3
def test_a_numpy_ufunc_takes_a_nested_call_only_from_a_ufunc_of_a_column():
    np = pytest.importorskip("numpy")
    theirs = pd.DataFrame({"x": pd.array([3, None, -2], dtype="Int64")})
    ours = DataFrame.from_pandas(theirs)
    names = {
        "np": np,
        "nan": lambda: np.array([1.0, np.nan, 3.0]),
        "masked": lambda: np.ma.array([1, 2, 3], mask=[True, False, False]),
        "neg": lambda: np.array([-1.0, 4.0, 9.0]),
        "one": lambda: 1,
        "big": np.frompyfunc(lambda a: 2**60 + 1, 1, 1),
    }
    for expr in ["@np.add(@np.add(x, 1), 2)", "@np.sqrt(@np.multiply(x, x))"]:
        want = _exact_cells(theirs.eval(expr, local_dict=names).tolist())
        assert _exact_cells(ours.eval(expr, local_dict=names).to_list()) == want, expr


def test_a_numpy_ufunc_refuses_a_nested_call_that_is_not_a_ufunc_of_a_column():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_pandas(pd.DataFrame({"x": pd.array([3, None, -2], dtype="Int64")}))
    names = {
        "np": np,
        "nan": lambda: np.array([1.0, np.nan, 3.0]),
        "masked": lambda: np.ma.array([1, 2, 3], mask=[True, False, False]),
        "neg": lambda: np.array([-1.0, 4.0, 9.0]),
        "one": lambda: 1,
        "big": np.frompyfunc(lambda a: 2**60 + 1, 1, 1),
    }
    for expr in [
        "@np.equal(x, @nan())",
        "@np.add(x, @masked())",
        "@np.sqrt(@neg())",
        "@np.add(x, @one())",
        "@big(x)",
    ]:
        with pytest.raises(DFTUtilsTranspileError):
            ours.eval(expr, local_dict=names)


def test_a_bitwise_ufunc_of_a_bool_and_a_number_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_pandas(
        pd.DataFrame(
            {
                "x": pd.array([1, None, 8], dtype="Int64"),
                "b": pd.array([None, False, True], dtype="boolean"),
            }
        )
    )
    full = DataFrame.from_dict({"b": [False, True], "x": [2, 0]})
    names = {"np": np, "i": np.array([1, 2, 0])}
    for frame, expr in (
        (ours, "@np.bitwise_or(x, b)"),
        (full, "@np.bitwise_or(b, x)"),
        (ours, "@np.bitwise_or(b, @i)"),
        (ours, "@np.bitwise_and(b, 1)"),
        (ours, "@np.bitwise_xor(b, [1, 0, 2])"),
    ):
        with pytest.raises(DFTUtilsTranspileError, match="no single answer"):
            frame.eval(expr, local_dict=names)


def test_in_a_constant_that_holds_na_raises_as_python():
    ours = DataFrame.from_dict({"b": [True, False]})
    # Python's `in` asks pd.NA == 1 before it reaches the match.
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("b and 1 in @a", local_dict={"a": [pd.NA, 1]})
    got = ours.eval("b and 1 in @a", local_dict={"a": [1, pd.NA]})
    assert _values(got) == [True, False]


def test_a_numpy_ufunc_of_a_nullable_bool_gives_float32_as_pandas():
    np = pytest.importorskip("numpy")
    frame = pd.DataFrame({"b": pd.array([True, None, False], dtype="boolean")})
    got = DataFrame.from_pandas(frame).eval("@np.sqrt(b)", local_dict={"np": np})
    # pandas has no Float16 nullable dtype, so it widens numpy's float16.
    assert got.dtype == DType.FLOAT32
    assert _values(got) == [1.0, None, 0.0]


def test_in_an_array_or_an_index_with_na_folds_as_python():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    # A NumPy array compares every element, so pd.NA anywhere has no truth value.
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("b and 1 in @a", local_dict={"a": np.array([1, pd.NA], dtype=object)})
    # A pandas Series' `in` looks its index up, where pd.NA is only a key.
    s = pd.Series([5], index=pd.Index([pd.NA], dtype=object))
    assert _values(ours.eval("b and 1 in @s", local_dict={"s": s})) == [False, False]


def test_a_name_an_earlier_line_assigns_is_a_column_not_a_call():
    ours = DataFrame.from_dict({"x": [1, 2]})
    with pytest.raises((TypeError, DFTUtilsTranspileError)):
        ours.eval("a = x\nb = a(x)", local_dict={"a": lambda s: s * 2})


def test_a_function_that_gives_float16_keeps_it_on_a_null_row():
    np = pytest.importorskip("numpy")
    frame = pd.DataFrame({"x": pd.array([1, None], dtype="Int64")})
    names = {"f": lambda s: np.array([1.0, 2.0], dtype=np.float16)}
    assert DataFrame.from_pandas(frame).eval("@f(x)", local_dict=names).dtype == DType.FLOAT16


@pytest.mark.parametrize(
    ("expr", "names", "want"),
    [
        ("b and 1 in @s", {"s": pd.Series([5], index=[True])}, [False, False]),
        ("b and 1 in @s", {"s": pd.Index([pd.NA, 1], dtype=object)}, [True, False]),
        ("b and 1 in @s", {"s": {pd.NA, 2}}, [False, False]),
        ("b and 1 in @s", {"s": {pd.NA: "a", 1: "b"}}, [True, False]),
    ],
)
def test_in_a_container_constant_runs_its_own_in(expr, names, want):
    # pandas eval runs Python's `in` on two constants, so the container decides.
    assert _values(DataFrame.from_dict({"b": [True, False]}).eval(expr, local_dict=names)) == want


def test_in_a_numpy_array_compares_as_numpy():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    names = {"a": np.array([9007199254740992.0])}
    assert _values(ours.eval("b and 9007199254740993 in @a", local_dict=names)) == [True, False]


@pytest.mark.parametrize("expr", ["(a) = x\nb = a(x)", " a = x\nb = a(x)", "\uff41 = x\nb = a(x)"])
def test_any_assignment_form_makes_the_name_a_column(expr):
    ours = DataFrame.from_dict({"x": [1, 2]})
    with pytest.raises((TypeError, DFTUtilsTranspileError, SyntaxError)):
        ours.eval(expr, local_dict={"a": lambda s: s * 2})


def test_a_keyword_argument_does_not_make_a_column():
    ours = DataFrame.from_dict({"x": [1, 2]})
    names = {"f": lambda s, k=0: s + k, "k": lambda s: s + 10}
    assert _values(ours.eval("y = f(x, k=1)\nz = k(x)", local_dict=names)["z"]) == [11, 12]


@pytest.mark.parametrize(
    "expr", ["@np.floor_divide(x, 0)", "@np.remainder(x, @k)", "@np.floor_divide(x, False)"]
)
def test_a_whole_number_ufunc_by_a_scalar_zero_raises(expr):
    np = pytest.importorskip("numpy")
    # pandas gives inf or NaN on int64 and 0 on Int64; the engine keeps one type.
    ours = DataFrame.from_dict({"x": [1, 2, 3]})
    with pytest.raises(DFTUtilsTranspileError, match="by zero"):
        ours.eval(expr, local_dict={"np": np, "k": 0})


@pytest.mark.parametrize(
    "k",
    [
        pd.Index([1, pd.NA], dtype="Int64"),
        pd.array([1, pd.NA], dtype="Int64"),
        pd.Series([1, pd.NA], dtype="Int64"),
    ],
)
def test_in_a_pandas_container_that_holds_na_raises(k):
    frame = pd.DataFrame({"x": pd.array([1, 2, None], dtype="Int64")})
    # pandas matches the null row or not by the dtypes of both sides.
    with pytest.raises(DFTUtilsTranspileError, match="missing value"):
        DataFrame.from_pandas(frame).eval("x in @k", local_dict={"k": k})


def test_in_a_narrow_float_array_of_a_variable_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    names = {"v": np.float32(0.1), "k": np.array([0.1], dtype=np.float16)}
    # NumPy rounds the variable by its own type, which the engine does not keep.
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("b and @v in @k", local_dict=names)


def test_in_a_float32_pandas_series_looks_up_its_index():
    ours = DataFrame.from_dict({"b": [True, False]})
    k = pd.Series([10, 20], dtype="float32", index=[1, 2])
    assert _values(ours.eval("b and @v in @k", local_dict={"v": 1, "k": k})) == [True, False]


def test_in_a_pandas_categorical_with_a_missing_value_raises():
    ours = DataFrame.from_dict({"x": [1.0, 2.0, None]})
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("x in @k", local_dict={"k": pd.Categorical([1, pd.NA])})


def test_in_a_narrow_float_array_of_any_variable_form_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    names = {"v": np.float32(0.1), "k": np.array([0.1], dtype=np.float16)}
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("b and (+@v) in @k", local_dict=names)


def test_in_a_narrow_float_container_of_any_kind_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    k = pd.arrays.SparseArray(np.array([0.1], dtype=np.float16))
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("b and @v in @k", local_dict={"v": np.float32(0.1), "k": k})


def test_in_a_list_subclass_runs_its_own_in():
    class Values(list):
        def tolist(self):
            return list(self)

        def __contains__(self, value):
            return False

    ours = DataFrame.from_dict({"b": [True, False]})
    assert _values(ours.eval("b and 1 in @k", local_dict={"k": Values([1])})) == [False, False]


def test_in_a_pandas_index_with_none_or_an_array_raises():
    np = pytest.importorskip("numpy")
    for data, k in (
        ({"x": [True, None]}, pd.Index([None], dtype=object)),
        ({"x": [1, 2]}, pd.Index([np.array([1, 2])], dtype=object)),
    ):
        with pytest.raises(DFTUtilsTranspileError):
            DataFrame.from_dict(data).eval("x in @k", local_dict={"k": k})


def test_a_variable_in_a_list_subclass_raises():
    np = pytest.importorskip("numpy")

    class Values(list):
        def __contains__(self, value):
            return isinstance(value, np.float32) and super().__contains__(value)

    v = np.float32(0.1)
    ours = DataFrame.from_dict({"b": [True, False]})
    # Its own `in` may read the variable's NumPy type, which the engine drops.
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("b and @v in @k", local_dict={"v": v, "k": Values([v])})


@pytest.mark.parametrize("n", [-3, -2, -1, 0, 1])
@pytest.mark.parametrize("pat", ["#", "##"])
def test_split_with_any_limit_matches_pandas_or_raises(pat, n):
    frame = {"s": ["a##b#c", "x"]}
    expr = f's.str.split("{pat}", n={n}).str[0]'
    want = pd.DataFrame(frame).eval(expr)
    if len(pat) > 1 and n < -1:
        # pandas splits a longer separator by a regex, which takes n < -1 as no split.
        with pytest.raises(DFTUtilsTranspileError, match="n="):
            DataFrame.from_dict(frame).eval(expr)
        return
    assert _values(DataFrame.from_dict(frame).eval(expr)) == _values(want)


def test_a_narrow_numpy_float_constant_in_a_compare_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    v = np.float32(0.1)
    # NumPy compares a float32 scalar with a Python float in float32, lost here.
    for expr in ("b and @v == 0.1", "b and @v in @k", "b and 0.1 < -@v"):
        with pytest.raises(DFTUtilsTranspileError, match="float32"):
            ours.eval(expr, local_dict={"v": v, "k": [0.1]})


def test_nan_in_a_list_raises():
    v = float("nan")
    ours = DataFrame.from_dict({"b": [True, False]})
    # Python's `in` finds the same NaN object by identity, lost here.
    with pytest.raises(DFTUtilsTranspileError, match="NaN"):
        ours.eval("b and @v in @k", local_dict={"v": v, "k": [v]})


def test_in_a_list_of_narrow_numpy_floats_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    # NumPy compares each member in its own type, lost here.
    for k in ([np.float32(0.1)], (np.float16(0.1),)):
        with pytest.raises(DFTUtilsTranspileError, match="float"):
            ours.eval("b and 0.1 in @k", local_dict={"k": k})


def test_in_a_user_container_follows_its_own_in_or_raises():
    from collections import UserList

    np = pytest.importorskip("numpy")

    class Values(set):
        def __contains__(self, value):
            return isinstance(value, np.int64) and super().__contains__(value)

    class Keys(dict):
        def __contains__(self, value):
            return isinstance(value, np.int64) and super().__contains__(value)

    class Nothing(UserList):
        def __contains__(self, value):
            return False

    v = np.int64(1)
    ours = DataFrame.from_dict({"b": [True, False]})
    # Their own `in` may read the variable's NumPy type, which the engine drops.
    for k in (Values([v]), Keys({v: 1})):
        with pytest.raises(DFTUtilsTranspileError):
            ours.eval("b and @v in @k", local_dict={"v": v, "k": k})
    theirs = pd.DataFrame({"b": [True, False]}).eval(
        "b and 1 in @k", local_dict={"k": Nothing([1])}
    )
    got = ours.eval("b and 1 in @k", local_dict={"k": Nothing([1])})
    assert _values(got) == [bool(x) for x in theirs]


def test_a_numpy_number_in_a_folded_compare_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    # NumPy compares its own numbers with a Python float in its own types, lost here.
    cases = [
        ("b and @v == 0.1", np.asarray(0.1, dtype=np.float32)),
        ("b and @v == 9007199254740992.0", np.int64(2**53 + 1)),
        ("b and 0.1 in [-@v]", np.float32(-0.1)),
    ]
    big = np.asarray(2**53, dtype=np.float64)
    theirs = pd.DataFrame({"b": [True, False]})
    for expr in ("b and @v == 9007199254740993", "b and @v < 9007199254740993"):
        want = theirs.eval(expr, local_dict={"v": big})
        assert _values(ours.eval(expr, local_dict={"v": big})) == [bool(x) for x in want]
    for expr, v in cases:
        with pytest.raises(DFTUtilsTranspileError, match="constant"):
            ours.eval(expr, local_dict={"v": v})


def test_in_an_iterable_with_its_own_in_follows_it():
    class Odd:
        def __iter__(self):
            return iter([1])

        def __contains__(self, value):
            return False

    names = {"k": Odd()}
    want = pd.DataFrame({"b": [True, False]}).eval("b and 1 in @k", local_dict=names)
    got = DataFrame.from_dict({"b": [True, False]}).eval("b and 1 in @k", local_dict=names)
    assert _values(got) == [bool(x) for x in want]


def test_a_masked_constant_and_an_inverted_bool_constant_raise():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    masked = (
        np.ma.masked,
        np.ma.masked_array(1, mask=True),
        np.ma.masked_array([1, 2], mask=[1, 0]),
    )
    boxed = np.empty((), dtype=object)
    boxed[()] = np.ma.masked
    for v in (*masked, boxed):
        for expr in ("b and 0 in @v", "b and @v == 0", "b and 0 in [@v]", "b and 1 in @k"):
            with pytest.raises(DFTUtilsTranspileError, match="masked"):
                ours.eval(expr, local_dict={"v": v, "k": [v]})
    # `~` of a Bool is -2 in Python and False in NumPy, and the type is lost here.
    for v in (np.bool_(True), np.asarray(True), True):
        with pytest.raises(DFTUtilsTranspileError, match="~"):
            ours.eval("b and ~@v in [0]", local_dict={"v": v})


def test_an_odd_zero_d_value_raises_cleanly():
    np = pytest.importorskip("numpy")

    class Weird:
        shape = ()

        def __len__(self):
            return 0

        def item(self):
            return (1,)

    ours = DataFrame.from_dict({"b": [True, False]})
    for v in (np.zeros((), dtype=[("a", "i4")]), Weird()):
        with pytest.raises(DFTUtilsTranspileError):
            ours.eval("b and @v == 7", local_dict={"v": v})


def test_a_zero_d_object_array_reaches_a_callback_as_its_value():
    from decimal import Decimal

    np = pytest.importorskip("numpy")
    names = {"convert": float, "v": np.array(Decimal("1.2"), dtype=object)}
    got = DataFrame.from_dict({"x": [1.0, 2.0]}).eval("x + @convert(@v)", local_dict=names)
    assert got.to_list() == [2.2, 3.2]  # pandas 3 eval; pandas 2 has no @ calls


def test_a_zero_d_object_array_holding_an_array_raises_cleanly():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    inners = (np.array([1, 2]), pd.Series([1, 2], index=[10, 20]), np.array([1]))
    for inner in (*inners, np.array([1, pd.NA], dtype=object), pd.Series([1, pd.NA])):
        boxed = np.empty((), dtype=object)
        boxed[()] = inner
        for expr in ("b and @v == 1", "b and 1 in @v", "b and 10 in @v"):
            with pytest.raises(DFTUtilsTranspileError):
                ours.eval(expr, local_dict={"v": boxed})


def test_a_function_gets_a_numpy_variable_as_given():
    np = pytest.importorskip("numpy")
    boxed = np.empty((), dtype=object)
    boxed[()] = np.array(3)
    names = {"is_array": lambda v: int(isinstance(v, np.ndarray)), "v": boxed}
    got = DataFrame.from_dict({"x": [1, 2]}).eval("x + @is_array(@v)", local_dict=names)
    assert got.to_list() == [2, 3]  # pandas 3 eval passes the array itself


def test_in_a_two_d_array_with_na_raises():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"b": [True, False]})
    with pytest.raises(DFTUtilsTranspileError):
        ours.eval("b and 1 in @a", local_dict={"a": np.array([[1, pd.NA]], dtype=object)})


def test_a_function_gets_an_iterator_variable_with_its_values():
    got = DataFrame.from_dict({"x": [1, 2]}).eval(
        "x + @total(@values)", local_dict={"total": sum, "values": iter([10, 20])}
    )
    assert got.to_list() == [31, 32]  # pandas 3 eval


def test_a_function_gets_an_iterator_or_a_boxed_array_unread():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"x": [1, 2]})
    # pandas 3 eval answers: next() reads the iterator once, a second sum sees it used up.
    got = ours.eval("x + @take(@values)", local_dict={"take": next, "values": iter([10, 20])})
    assert got.to_list() == [11, 12]
    names = {"total": sum, "values": iter([10, 20])}
    assert ours.eval("x + @total(@values) + @total(@values)", local_dict=names).to_list() == [
        31,
        32,
    ]
    boxed = np.empty((), dtype=object)
    boxed[()] = np.array([10, 20])
    names = {"np": np, "values": boxed}
    assert ours.eval("x + @np.sum(@values)", local_dict=names).to_list() == [11, 22]
    with pytest.raises(DFTUtilsTranspileError, match="function call"):
        ours.eval("x + @values", local_dict={"values": boxed})


def test_a_function_gets_an_iterator_with_its_own_item_types():
    np = pytest.importorskip("numpy")
    ours = DataFrame.from_dict({"x": [1, 2]})
    names = {"total": sum, "values": iter(np.array([0.1] * 10, dtype=np.float32))}
    want = float(sum(np.array([0.1] * 10, dtype=np.float32)))
    assert ours.eval("x + @total(@values)", local_dict=names).to_list() == [1 + want, 2 + want]
    names = {"total": sum, "values": iter([np.int64(2**63 - 1), np.int64(1)])}
    with np.errstate(over="ignore"):
        got = ours.eval("x + @total(@values)", local_dict=names).to_list()
    assert got == [-9223372036854775807, -9223372036854775806]  # pandas 3 eval


def test_a_function_gets_the_iterator_itself():
    ours = DataFrame.from_dict({"x": [1, 2]})
    v = iter([10, 20])
    names = {"take": next, "total": sum, "v": v, "alias": v}
    assert ours.eval("x + @take(@v) + @total(@alias)", local_dict=names).to_list() == [31, 32]

    def rows():
        yield 10
        raise ValueError("bad next row")

    got = ours.eval("x + @take(@v)", local_dict={"take": next, "v": rows()})
    assert got.to_list() == [11, 12]  # pandas 3 eval reads only one item


class _RowCursor:
    def __init__(self) -> None:
        self.rows = iter([10, 20])

    def __iter__(self) -> "_RowCursor":
        return self

    def __next__(self) -> int:
        return next(self.rows)

    def __contains__(self, row: object) -> bool:
        return row in self.rows


def test_a_function_gets_an_iterator_with_its_own_in_unread():
    ours = DataFrame.from_dict({"x": [1, 2]})
    names = {"total": sum, "rows": _RowCursor()}
    assert ours.eval("x + @total(@rows)", local_dict=names).to_list() == [31, 32]
    assert ours.eval("x in @rows", local_dict={"rows": _RowCursor()}).to_list() == [False, False]


class _RangeCursor(_RowCursor):
    def __contains__(self, row: object) -> bool:
        return isinstance(row, int) and 10 <= row <= 20


def test_a_constant_in_an_iterator_runs_python_in_on_it():
    ours = DataFrame.from_dict({"b": [True, False]})
    got = ours.eval("b and 15 in @rows", local_dict={"rows": _RangeCursor()})
    assert got.to_list() == [True, False]  # pandas calls the cursor's own `in`

    def rows():
        yield 1
        raise ValueError("bad later row")

    got = ours.eval("b and 1 in @rows", local_dict={"rows": rows()})
    assert got.to_list() == [True, False]  # Python's `in` stops at the match


def test_a_constant_in_an_iterator_used_twice_raises():
    ours = DataFrame.from_dict({"x": [1, 2, 3]})
    # pandas reads the column `in` first and gives [True, True, False].
    with pytest.raises(DFTUtilsTranspileError, match="another iterator use"):
        ours.eval("x in @rows or 3 in @rows", local_dict={"rows": iter([1, 2])})
    rows = iter([1, 2])
    with pytest.raises(DFTUtilsTranspileError, match="another iterator use"):
        ours.eval("x in @rows or 3 in @alias", local_dict={"rows": rows, "alias": rows})
    text = DataFrame.from_dict({"x": ["1", "2", "3"]})
    rows = iter(["1", "2"])
    names = {"rows": rows, "numbers": map(int, rows)}  # pandas gives [True, True, False]
    with pytest.raises(DFTUtilsTranspileError, match="another iterator use"):
        text.eval("x in @rows or 2 in @numbers", local_dict=names)
    flags = DataFrame.from_dict({"b": [True, True, False]})
    names = {"rows": iter([1, 2]), "total": sum}  # pandas gives [True, True, False]
    with pytest.raises(DFTUtilsTranspileError, match="another iterator use"):
        flags.eval("b and (1 in @rows) and (@total(@rows) == 2)", local_dict=names)
    flags = DataFrame.from_dict({"b": [True, True, False], "x": [1, 2, 3]})
    names = {"rows": iter([1, 2]), "has_match": any}  # pandas gives [True, True, False]
    with pytest.raises(DFTUtilsTranspileError, match="another iterator use"):
        flags.eval("b and (1 in @rows) and @has_match(x in @rows)", local_dict=names)


def test_a_constant_in_an_iterator_an_earlier_line_read_finds_nothing():
    ours = DataFrame.from_dict({"x": [1, 2, 3], "b": [True, True, False]})
    got = ours.eval("a = x in @rows\nc = b and 1 in @rows", local_dict={"rows": iter([1, 2])})
    assert got["c"].to_list() == [False, False, False]  # the first line used it up, as in pandas


def test_each_line_runs_its_own_in_of_an_iterator():
    ours = DataFrame.from_dict({"b": [True, False]})
    for _ in range(500):  # a stale answer came back only when a node id was reused
        got = ours.eval("a = b and 15 in @g\nc = b and 15 in @g", local_dict={"g": iter([15, 16])})
        assert got["a"].to_list() == [True, False]
        assert got["c"].to_list() == [False, False]  # the first line read 15, as in pandas


def _na_or_nan(values):
    """Each value, with a null as "NA" and a NaN as "NaN", which pandas keeps
    apart."""
    out = []
    for v in values:
        if v is None or v is pd.NA:
            out.append("NA")
        elif isinstance(v, float) and math.isnan(v):
            out.append("NaN")
        else:
            out.append(v)
    return out


@_PANDAS_3
@pytest.mark.parametrize(
    ("expr", "x", "y"),
    [
        ("0 // y", ("int64", [0, 5]), ("int64", [0, 2])),
        ("0 // y", ("int64", [0, 5]), ("uint64", [0, 2])),
        ("0 // y", ("int64", [0, 5]), ("int8", [0, 2])),
        ("x // y", ("int64", [0, 5]), ("uint64", [0, 0])),
        ("x / y", ("int64", [0, 5]), ("uint64", [0, 0])),
        ("x / y", ("int64", [0, 5]), ("int64", [0, 0])),
        ("(x // y) // 0", ("int64", [0, 5]), ("uint64", [1, 1])),
        ("0 // (x // y)", ("int64", [0, 5]), ("uint64", [1, 1])),
        ("(x / y) - (x / y)", ("int64", [0, 5]), ("int64", [0, 0])),
    ],
)
def test_a_nan_from_integer_columns_is_na_as_pandas(expr, x, y):
    # pandas keeps a float result of its nullable integers masked, so a NaN
    # there reads as NA.
    ours = DataFrame.from_dict({"x": np.array(x[1], dtype=x[0]), "y": np.array(y[1], dtype=y[0])})
    theirs = pd.DataFrame(
        {
            "x": pd.array(x[1], dtype=x[0].capitalize().replace("Ui", "UI")),
            "y": pd.array(y[1], dtype=y[0].capitalize().replace("Ui", "UI")),
        }
    )
    want = theirs.eval(expr, engine="python")
    got = ours.eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


@pytest.mark.parametrize(
    "expr",
    [
        "x.fillna(0) % 0",
        "x.fillna(0) // 0",
        "x % y.fillna(0)",
        "x // y.fillna(0)",
        "x.abs() // y",
        "x.abs().abs() % y",
        "x.clip(0) // y",
        "x.clip(lower=0) % y",
        "x.clip(0, 3) // y",
        "x.where(x > 0) % y",
        "x.where(x > 0) // 0",
        "x.where(x > 0, 0) // y",
        "x.mask(x > 0) % y",
        "x.mask(x > 0, 1) // y",
        "x.round() // y",
        "x.fillna(y) // 0",
        "u.fillna(0) // 0",
        "(x.fillna(0) + 1) % 0",
        "abs(x.fillna(0)) // 0",
        "x.fillna(1.0) // y",
        "x.clip(1.0) // y",
        "x.where(x > 0, 2.0) // y",
        "x.mask(x > 0, 2.0) % y",
    ],
)
def test_a_method_keeps_the_integer_type_as_pandas(expr):
    # pandas keeps a nullable integer through these methods, a whole float
    # fill included, so a zero divisor gives 0 and not NA.
    theirs = pd.DataFrame(
        {
            "x": pd.array([5, None, -7, 0], dtype="Int64"),
            "y": pd.array([2, 3, 0, 4], dtype="Int64"),
            "u": pd.array([5, None, 7, 0], dtype="UInt64"),
        }
    )
    want = theirs.eval(expr, engine="python")
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


@pytest.mark.parametrize(
    "expr",
    ["-u", "(-u) // 0", "(-u) % 0", "--u", "-u + 1", "-u // 2", "-(u + 1)", "-b", "-b // 3", "-f"],
)
def test_a_negated_unsigned_column_wraps_as_pandas(expr):
    theirs = pd.DataFrame(
        {
            "u": pd.array([5, None, 7, 0], dtype="UInt64"),
            "b": pd.array([5, None, 7, 0], dtype="UInt8"),
            "f": pd.array([0.0, None, 1.5, -2.0], dtype="Float64"),
        }
    )
    want = theirs.eval(expr, engine="python")
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


def _int_frame():
    return pd.DataFrame(
        {
            "x": pd.array([5, None, -7, 0], dtype="Int64"),
            "u": pd.array([5, None, 7, 0], dtype="UInt64"),
            "i": pd.array([5, None, -7, 0], dtype="Int32"),
            "b": pd.array([5, None, 7, 0], dtype="UInt8"),
            "s": pd.array([5, None, -7, 0], dtype="Int8"),
        }
    )


@_PANDAS_3
@pytest.mark.parametrize(
    "expr",
    [
        "x.fillna(0.5)",
        "i.fillna(0.5)",
        "x.fillna(True)",
        "x.fillna(False)",
        "x.fillna(True) == 1",
        "x.fillna(2**63)",
        "x.fillna(1e30)",
        "x.fillna(-2**63 - 1)",
        "u.fillna(-1)",
        "u.fillna(-1.0)",
        "u.fillna(2**64)",
        "u.fillna(1e30)",
        "i.fillna(2**40)",
        "i.fillna(-2**40)",
        "i.fillna(1e10)",
        "i.fillna(2**70)",
        "b.fillna(300)",
        "b.fillna(-1)",
        "x.clip(0, 2.5)",
        "x.clip(0.5, 3)",
        "x.clip(1.5, 0.5)",
        "x.clip(-1.5)",
        "x.clip(True)",
        "x.clip(1e30)",
        "x.clip(2**63)",
        "u.clip(2**64)",
        "u.clip(upper=-1)",
        "u.clip(-1, 2.5)",
        "x.where(x > 0, 0.5)",
        "x.where(x > 0, True)",
        "x.where(x > 0, 2**63)",
        "x.mask(x > 0, 0.5)",
        "u.where(u > 0, -1)",
        "u.where(u > 0, -1.0)",
        "u.where(u > 0, 2**64)",
        "u.mask(u > 0, -1)",
        "i.where(i > 0, 2**40)",
        "b.where(b > 0, 300)",
        "b.mask(b > 0, 256)",
        # Where the text of the error changes from Python 3.13 on.
        "i.fillna(2**60)",
        "i.fillna(2**60 - 1)",
        "i.fillna(-(2**60))",
        "i.fillna(1 - 2**60)",
        "s.fillna(2**31)",
        "s.fillna(2**31 - 1)",
        "s.fillna(-(2**31) - 1)",
        "s.fillna(-(2**31))",
    ],
)
def test_a_fill_an_integer_column_cannot_hold_raises_as_pandas(expr):
    # Each column holds a null, so pandas holds it as a nullable type. Each one
    # replaces a row here; pandas raises only then, the engine on any such
    # column it can replace a row of.
    theirs = _int_frame()
    with pytest.raises(Exception) as want:
        theirs.eval(expr, engine="python")
    with pytest.raises(type(want.value)) as got:
        DataFrame.from_pandas(theirs).eval(expr)
    assert str(got.value) == str(want.value)


@pytest.mark.parametrize(
    "expr",
    [
        "u.clip(-1)",
        "u.clip(-1.5)",
        "u.clip(-2**70)",
        "x.clip(-2**70)",
        "i.clip(0, 2**40)",
        "i.clip(0, 2**70)",
        "b.clip(0, 300)",
        "b.clip(-1)",
        "x.clip(0, 2**64)",
        "x.clip(-0.0)",
        "u.clip(2**63)",
        "u.where(u > 5, 2**63)",
        "u.fillna(2**63)",
        "x.fillna(-2**63)",
        "x.fillna(-0.0)",
        "x.where(x > 0, 2.0)",
    ],
)
def test_a_fill_an_integer_column_holds_keeps_its_type_as_pandas(expr):
    theirs = _int_frame()
    want = theirs.eval(expr, engine="python")
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


@pytest.mark.parametrize(
    "expr",
    [
        "x.fillna(1.5)",
        "x.fillna(300)",
        "x.where(x > 0, 1.5)",
        "x.where(x > 0, 300)",
        "x.mask(x > 0, 1.5)",
        "x.clip(0, 2.5)",
        "x.clip(1.5, 2.5)",
        "x.clip(lower=300)",
        "x.clip(upper=-200)",
        "u.fillna(-1)",
    ],
)
@pytest.mark.parametrize("dtype", [np.int8, np.int64])
def test_a_fill_on_a_numpy_integer_column_widens_as_pandas(expr, dtype):
    # A column with no null is a numpy integer column to pandas, which widens
    # to hold the value instead of raising.
    theirs = pd.DataFrame(
        {"x": np.array([-3, 0, 5, 2], dtype=dtype), "u": np.array([3, 0, 5, 2], np.uint64)}
    )
    want = theirs.eval(expr)
    got = DataFrame.from_pandas(theirs).eval(expr).to_numpy()
    assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()


def _signed_unsigned(null):
    tail = [None] if null else []
    return pd.DataFrame(
        {
            "s": pd.array([3, 2**63 + 5, 1, *tail], dtype="UInt64"),
            "a": pd.array([-1, 4, 2, *tail], dtype="Int64"),
            "x": pd.array([3, -4, 0, *tail], dtype="Int8"),
        }
    )


@pytest.mark.parametrize(
    "expr",
    [
        "s.clip(-5, 3)",
        "s.clip(-5)",
        "s.clip(-5.5, 3.0)",
        "s.clip(upper=2**64)",
        "x.clip(-200, 300)",
        "x.clip(-129, 127)",
        "x.clip(-128)",
    ],
)
@pytest.mark.parametrize("frame", ["numpy", "nullable", "null"])
def test_a_clip_bound_no_value_passes_keeps_the_type_as_pandas(expr, frame):
    theirs = _signed_unsigned(frame == "null")
    if frame == "numpy":
        theirs = theirs.astype({"s": np.uint64, "a": np.int64, "x": np.int8})
    want = theirs.eval(expr, engine="python")
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


@pytest.mark.parametrize(
    "expr", ["a.where(a > 3, s)", "a.mask(a < 3, s)", "s.mask(s > 3, a)", "s.where(s > 2, a)"]
)
@pytest.mark.parametrize("null", [False, True])
def test_a_fill_from_a_column_of_the_other_sign_keeps_the_owner_type_as_pandas(expr, null):
    theirs = _signed_unsigned(null)
    want = theirs.eval(expr, engine="python")
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


@_PANDAS_3
@pytest.mark.parametrize("expr", ["a.where(a < 3, s)", "s.where(s > 3, a)", "s.mask(s < 4, a)"])
@pytest.mark.parametrize("null", [False, True])
def test_a_fill_from_a_column_the_owner_cannot_hold_raises_as_pandas(expr, null):
    # pandas raises only when a replaced row does not fit; so does the engine.
    theirs = _signed_unsigned(null)
    with pytest.raises(Exception) as want:
        theirs.eval(expr, engine="python")
    with pytest.raises(type(want.value)) as got:
        DataFrame.from_pandas(theirs).eval(expr)
    assert str(got.value) == str(want.value)


@pytest.mark.parametrize(
    "expr",
    [
        "x.clip(-7.5)",
        "x.clip(upper=5.5)",
        "x.clip(-7.5, 5.5)",
        "u.clip(-1.5, 7.5)",
        "b.clip(upper=7.5)",
        "i.clip(-7.5, 2**40)",
        "x.where(x.isna() | (x > -10), 0.5)",
        "x.where(x.isna() | (x > -10), True)",
        "x.where(x.isna() | (x > -10), 2**63)",
        "x.mask(x.notna() & (x > 10), 0.5)",
        "u.where(u.isna() | (u >= 0), -1)",
        "b.mask(b.notna() & (b > 10), 300)",
    ],
)
def test_a_fill_that_replaces_no_row_keeps_the_type_as_pandas(expr):
    # pandas raises for a value the type cannot hold only when it replaces a
    # row; with none replaced it keeps the column and its type.
    theirs = _int_frame()
    want = theirs.eval(expr, engine="python")
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


def test_a_clip_below_every_value_keeps_a_nullable_column_as_pandas():
    theirs = pd.DataFrame({"x": pd.array([2, None, 3], dtype="Int64")})
    want = theirs.eval("x.clip(1.5)", engine="python")
    got = DataFrame.from_pandas(theirs).eval("x.clip(1.5)")
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower() == "int64"


def _as_pandas(theirs, expr):
    """Our eval of ``expr`` against pandas': the same values and type, or the
    same error and message."""
    try:
        want = theirs.eval(expr, engine="python")
    except Exception as e:
        with pytest.raises(type(e)) as got:
            DataFrame.from_pandas(theirs).eval(expr)
        assert str(got.value) == str(e)
        return
    got = DataFrame.from_pandas(theirs).eval(expr)
    assert _na_or_nan(got.to_list()) == _na_or_nan(list(want.array))
    assert got.dtype.name.lower() == str(want.dtype).lower()


@_PANDAS_3
@pytest.mark.parametrize("other", [[1000, 5, 7], [5, 6, 1000]])
@pytest.mark.parametrize(
    "expr",
    [
        "x.where(x > 1, o)",
        "x.mask(x < 2, o)",
        "x.where(x > 0, o)",
        "x.where(x < 2, o)",
        "x.mask(x > 2, o)",
    ],
)
def test_a_where_from_a_wider_column_keeps_a_nullable_type_as_pandas(expr, other):
    # pandas keeps Int8 and raises only when a value it writes does not fit.
    theirs = pd.DataFrame(
        {"x": pd.array([1, None, 3], dtype="Int8"), "o": pd.array(other, dtype="Int64")}
    )
    _as_pandas(theirs, expr)


@_PANDAS_3
@pytest.mark.parametrize(
    "expr",
    [
        "u.clip(upper=9223372036854775812)",
        "u.clip(lower=9223372036854775812)",
        "u.where(u > 3, 9223372036854775812)",
        "u.mask(u > 3, 9223372036854775812)",
        "u.where(u > 0, -1)",
        "u.mask(u < 0, -1)",
        "u.where(u > 3, -1)",
        "u.clip(upper=-1)",
        "u.clip(-5, 3)",
    ],
)
@pytest.mark.parametrize("values", [[1, 2**63 + 5], [3, 10, 2**64 - 1]])
def test_a_numpy_uint64_column_takes_a_large_or_negative_value_as_pandas(expr, values):
    # A value past int64 stays UInt64; a negative one widens to floats only
    # when it replaces a row.
    _as_pandas(pd.DataFrame({"u": np.array(values, dtype=np.uint64)}), expr)


@pytest.mark.parametrize(
    "expr",
    [
        "x.clip(upper=7.5).fillna(1.5)",
        "x.clip(upper=7.5).fillna(1)",
        "x.clip(upper=2.5).fillna(1)",
        "x.fillna(1).clip(upper=7.5)",
        "x.clip(lower=-1.5).fillna(2)",
        "x.clip(upper=7.5).clip(lower=0.5).fillna(1.5)",
        "x.clip(upper=7.5).fillna(1).where(x > 0, 0.5)",
        "x.where(x > 0, 2).clip(upper=9.5).fillna(0.5)",
        "x.mask(x > 5, 7).fillna(2).clip(-0.5, 4)",
    ],
)
def test_a_chain_of_fills_on_a_nullable_column_keeps_its_type_as_pandas(expr):
    # A clip that keeps every value keeps the Int8 type, so the next fill of
    # a value Int8 cannot hold raises.
    _as_pandas(pd.DataFrame({"x": pd.array([1, None, 3], dtype="Int8")}), expr)


@pytest.mark.parametrize(
    "expr", ["x.where(x > 5, 1.5)", "x.clip(upper=2.5)", "x.clip(-5.5, 9.5)", "x.mask(x < 0, 300)"]
)
def test_a_numpy_int_column_widens_only_when_a_row_is_replaced_as_pandas(expr):
    _as_pandas(pd.DataFrame({"x": np.array([1, 2, 6], dtype=np.int8)}), expr)


def test_the_eval_docstring_states_when_a_fill_raises():
    doc = DataFrame.eval.__doc__ or ""
    assert "before a row is read" not in doc
    assert "when it replaces a row" in doc
