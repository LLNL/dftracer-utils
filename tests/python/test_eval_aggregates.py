# SPDX-License-Identifier: MIT
"""``DataFrame.eval`` with aggregates, order methods, ``math`` values, a power
with a column exponent and ``-`` of a Bool, each checked against pandas ``eval``."""

import math

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame, DType, Series, lazy
from dftracer.utils.errors import DFTUtilsTranspileError

_IS_PANDAS_3 = int(pd.__version__.split(".")[0]) >= 3

FRAMES = {
    "numpy": pd.DataFrame(
        {
            "a": [3, 1, 2, 2],
            "b": [2, 0, 1, 3],
            "f": [1.5, np.nan, -2.0, 0.0],
            "t": [True, False, True, False],
        }
    ),
    "nullable": pd.DataFrame(
        {
            "a": pd.array([3, None, 2, 2], "Int64"),
            "b": pd.array([2, 0, 1, None], "Int64"),
            "f": pd.array([1.5, None, -2.0, 0.0], "Float64"),
            "t": pd.array([True, False, None, True], "boolean"),
        }
    ),
    "empty": pd.DataFrame(
        {
            "a": pd.array([], "Int64"),
            "b": pd.array([], "Int64"),
            "f": pd.array([], "Float64"),
            "t": pd.array([], "boolean"),
        }
    ),
    "all_null": pd.DataFrame(
        {
            "a": pd.array([None, None], "Int64"),
            "b": pd.array([1, 2], "Int64"),
            "f": pd.array([None, None], "Float64"),
            "t": pd.array([None, None], "boolean"),
        }
    ),
}

AGGREGATES = (
    "sum() mean() median() std() std(ddof=0) var() count() min() max() prod() nunique() any() all()"
).split()
QUANTILES = "quantile() quantile(0.5) quantile(0.3) quantile(q=0.9)".split()
ORDER = (
    "rank() rank(ascending=False) cumsum() cumprod() cummax() cummin() "
    "diff() diff(2) shift() shift(1) shift(-1) shift(periods=2)"
).split()
METHODS = [f"{c}.{m}" for c in "aft" for m in AGGREGATES + ORDER]
METHODS += [f"{c}.{m}" for c in "af" for m in QUANTILES]
# A numpy Bool with a missing row is an object column in pandas.
_NUMPY_OBJECT = {f"t.{m}" for m in ORDER if m.startswith(("diff", "shift"))}

COMBINED = """\
a / a.sum()
a > a.mean()
a == a.max()
a.max() == a
a * a.sum()
f / f.sum()
t & t.any()
t and (a.sum() > 1)
a.sum() / a.count()
a.sum() / b.sum()
a.sum() > 1
a.sum() + 1
a.sum() // 2
a.sum() % 4
a.sum() ** 2
-a.sum()
a.sum() / (a.sum() - a.sum())
a / (a.sum() - a.sum())
(a + b).sum()
(a > 1).sum()
a.abs().sum()
a.shift(1).sum()
a.cumsum() / a.sum()
a.cumsum() > 2
a.rank() == 1
a.shift(1) + b
a.isin([a.max()])
m = a.sum()
m = a.sum() / a.count()
""".splitlines()
COMBINED.append("m = a.shift(1)\nm = m + a.sum()")
POWERS = [
    "a ** b",
    "b ** a",
    "f ** b",
    "b ** f",
    "a ** f",
    "a ** 2",
    "a ** 9",
    "a ** 0.5",
    "f ** 2",
    "2 ** a",
    "2.0 ** a",
    "m = a ** b\nm = m - 1",
]
NEGATED = ["-t", "-(a > 1)", "-(-t)", "-(t & t)", "m = -t"]
MATH = [
    "@math.pi * a",
    "a < @math.inf",
    "-@math.inf < f",
    "@math.e ** a",
    "@math.sqrt(4) * a",
    "@math.sqrt(4)",
    "@math.log(8, 2)",
    "@math.log(8, 2) * a",
    "@math.pow(2, 3)",
    "@math.atan2(1, 1)",
    "@math.hypot(3, 4)",
    "@math.gcd(4, 6) * a",
    "@math.floor(2.5)",
    "@math.sqrt(2 + 2)",
    "@math.sqrt(@math.sqrt(16))",
    "m = @math.sqrt(4)",
]
FORMS = METHODS + COMBINED + POWERS + NEGATED + MATH


def _plain(v):
    if v is None or v is pd.NA or (isinstance(v, float) and math.isnan(v)):
        return None
    v = v.item() if isinstance(v, np.generic) else v
    return float(f"{v:.12g}") if isinstance(v, float) else v


def _answer(v):
    """The kind, the type and the values of an answer of either library."""
    if isinstance(v, (pd.DataFrame, DataFrame)):
        return "frame", _answer(v["m"])
    if isinstance(v, pd.Series):
        dtype = str(v.dtype).lower().replace("boolean", "bool")
        return "series", dtype, [_plain(x) for x in v.tolist()]
    if isinstance(v, Series):
        return "series", v.dtype.name.lower(), [_plain(x) for x in v.to_list()]
    return "scalar", type(_plain(v)).__name__, _plain(v)


def _need_pandas_3(name, expr):
    """Skips a case that pandas 2 fails: it ranks the nulls of a nullable column
    and has no method of an operator result."""
    if _IS_PANDAS_3:
        return
    if expr.startswith("(") or (".rank(" in expr and name in ("nullable", "all_null")):
        pytest.skip("the reference needs pandas 3")


def _check(name, expr):
    _need_pandas_3(name, expr)
    theirs = FRAMES[name]
    given = {"math": math}
    want = _answer(theirs.eval(expr, engine="python", local_dict=given))
    got = _answer(DataFrame.from_pandas(theirs).eval(expr, local_dict=given))
    if name == "numpy" and expr in _NUMPY_OBJECT:
        assert got[1] == "bool"
        got, want = got[2], want[2]
    assert got == want


@pytest.mark.parametrize("name", FRAMES)
@pytest.mark.parametrize("expr", FORMS)
def test_a_form_gives_the_answer_of_pandas(name, expr):
    _check(name, expr)


@pytest.mark.parametrize("method", ["min", "max", "dense", "first"])
@pytest.mark.parametrize("name", FRAMES)
def test_rank_methods_give_the_values_of_pandas(name, method):
    expr = f"a.rank(method='{method}')"
    _need_pandas_3(name, expr)
    want = FRAMES[name].eval(expr, engine="python")
    got = DataFrame.from_pandas(FRAMES[name]).eval(expr)
    assert [_plain(v) for v in got.to_list()] == [_plain(v) for v in want.tolist()]


@pytest.mark.parametrize(
    "expr",
    [
        "a - a.min()",
        "a // a.max()",
        "a % a.max()",
        "a.quantile(0.5) * a",
        "(a - a.mean()) / a.std()",
    ],
)
@pytest.mark.parametrize("name", ["empty", "all_null"])
def test_arithmetic_with_a_missing_aggregate_is_null(name, expr):
    # pandas raises for a number column and pd.NA.
    got = DataFrame.from_pandas(FRAMES[name]).eval(expr)
    assert got.to_list() == [None] * len(FRAMES[name])


@pytest.mark.parametrize(
    "expr", ["0 < a.min() < a", "a > 1 < a.max()", "a.max() > 1 < a", "5 < a.min() < a"]
)
@pytest.mark.parametrize("name", ["numpy", "nullable"])
def test_a_query_chain_with_a_link_of_single_values(name, expr):
    want = FRAMES[name].query(expr, engine="python")
    got = DataFrame.from_pandas(FRAMES[name]).query(expr)
    assert got["b"].to_list() == [_plain(v) for v in want["b"].tolist()]


@pytest.mark.parametrize("name", ["empty", "all_null"])
def test_a_query_chain_with_a_missing_aggregate_keeps_no_row(name):
    # pandas raises, as pd.NA has no truth value.
    assert len(DataFrame.from_pandas(FRAMES[name]).query("0 < a.min() < b")) == 0


@pytest.mark.parametrize(
    "expr",
    [
        "0 < a.min() < 10",
        "0 < a.min() < 1",
        "s.min() == s.max()",
        "s.min() != 'q'",
        "s.min() < s.max()",
    ],
)
def test_single_values_compare_to_one_bool(expr):
    theirs = FRAMES["nullable"].assign(s=pd.array(["z", "a", None, "b"], "string"))
    want = theirs.eval(expr, engine="python")
    assert DataFrame.from_pandas(theirs).eval(expr) is bool(want)


@pytest.mark.parametrize("name", ["numpy", "nullable"])
def test_a_quantile_in_arithmetic_has_the_type_of_pandas(name):
    # With a null, pandas keeps a whole quantile of an integer column an integer.
    _check(name, "a.quantile(0.5) * a")


@pytest.mark.parametrize(
    "expr", ["math.pi * a", "math.sqrt(4) * a", "a < math.inf", "math.log(8, 2)"]
)
def test_math_needs_no_at_sign(expr):
    ours = DataFrame.from_pandas(FRAMES["nullable"])
    want = FRAMES["nullable"].eval(expr.replace("math", "@math"), engine="python")
    assert _answer(ours.eval(expr)) == _answer(want)


@pytest.mark.parametrize("dtype", ["Int8", "Int32", "UInt8", "UInt64", "Float32"])
@pytest.mark.parametrize(
    "expr",
    [
        "a.sum()",
        "a.mean()",
        "a.max()",
        "a / a.sum()",
        "a.cumsum()",
        "a.shift(1)",
        "a.diff()",
        "a ** b",
    ],
)
def test_other_number_types_give_the_values_of_pandas(dtype, expr):
    theirs = pd.DataFrame(
        {"a": pd.array([2, 5, None, 7], dtype), "b": pd.array([1, 2, 1, None], dtype)}
    )
    want = _answer(theirs.eval(expr, engine="python"))
    got = _answer(DataFrame.from_pandas(theirs).eval(expr))
    assert got[0] == want[0]
    pairs = zip(got[-1], want[-1]) if got[0] == "series" else [(got[-1], want[-1])]
    for g, w in pairs:
        assert g == (w if w is None else pytest.approx(w, rel=1e-6))


@pytest.mark.parametrize("dtype", ["int8", "int16", "uint8", "int32", "Int8", "UInt8"])
def test_diff_of_a_narrow_column_wraps_only_where_pandas_does(dtype):
    low, high = (100, 3) if dtype.lower() == "uint8" else (-100, 100)
    if dtype == "int16":
        low, high = -30_000, 30_000
    theirs = pd.DataFrame({"a": pd.array([low, high, low], dtype)})
    want = _answer(theirs.eval("a.diff()", engine="python"))
    assert _answer(DataFrame.from_pandas(theirs).eval("a.diff()")) == want


@pytest.mark.parametrize("dtype", ["Int64", "UInt64"])
def test_a_mean_whose_sum_passes_64_bits_is_right(dtype):
    big = 1_766_000_000_000_000_000
    theirs = pd.DataFrame({"a": pd.array([big] * 12, dtype)})
    assert DataFrame.from_pandas(theirs).eval("a.mean()") == pytest.approx(big, rel=1e-12)


def test_an_unsigned_aggregate_above_int64_keeps_its_value():
    top = 2**64 - 1
    ours = DataFrame.from_pandas(pd.DataFrame({"a": pd.array([1, top], "UInt64")}))
    assert ours.eval("a.max()") == top
    assert ours.eval("a == a.max()").to_list() == [False, True]


@pytest.mark.parametrize("name", ["numpy", "nullable"])
def test_an_integer_to_a_negative_power_raises_as_pandas(name):
    ours = DataFrame.from_pandas(FRAMES[name])
    for expr in ("a ** -1", "a ** (0 - b)"):
        for frame in (FRAMES[name], ours):
            with pytest.raises(ValueError, match="negative integer powers"):
                frame.eval(expr)


def test_a_power_of_zero_or_of_one_is_one_on_a_null_row():
    theirs = pd.DataFrame(
        {"a": pd.array([None, 1, None], "Int64"), "b": pd.array([0, None, 2], "Int64")}
    )
    want = _answer(theirs.eval("a ** b", engine="python"))
    assert _answer(DataFrame.from_pandas(theirs).eval("a ** b")) == want
    assert want[2] == [1, 1, None]


def test_text_columns_count_order_and_shift():
    theirs = pd.DataFrame({"s": pd.array(["b", "a", None], "string"), "a": [1, 2, 3]})
    ours = DataFrame.from_pandas(theirs)
    for expr in ("s.max()", "s.min()", "s.count()", "s.nunique()", "s == s.max()", "s.shift(1)"):
        want = theirs.eval(expr, engine="python")
        if isinstance(want, pd.Series):
            got = [_plain(v) for v in ours.eval(expr).to_list()]
            assert got == [_plain(v) for v in want.tolist()]
        else:
            assert ours.eval(expr) == want
    assert ours.eval("m = s.max()")["m"].to_list() == ["b"] * 3


def test_a_later_line_reads_an_order_column():
    text = "m = a.diff()\nn = m.fillna(0)\nn.cumsum()"
    for name in ("numpy", "nullable"):
        want = _answer(FRAMES[name].eval("m = a.diff()\nm = m.fillna(0)\nm = m.cumsum()"))
        assert _answer(DataFrame.from_pandas(FRAMES[name]).eval(text)) == want[1]


@pytest.mark.parametrize("expr", ["a > a.mean()", "a == a.max()", "t and a.sum() > 1", "-t"])
def test_query_takes_the_forms(expr):
    theirs = FRAMES["nullable"].query(expr, engine="python")
    got = DataFrame.from_pandas(FRAMES["nullable"]).query(expr)
    assert [_plain(v) for v in got["b"].to_list()] == [_plain(v) for v in theirs["b"].tolist()]


def test_a_query_of_one_bool_keeps_all_rows_or_none():
    ours = DataFrame.from_pandas(FRAMES["nullable"])
    assert len(ours.query("a.sum() > 1")) == 4
    assert len(ours.query("a.sum() > 100")) == 0


def test_a_call_gets_an_aggregate_as_one_number():
    seen = []

    def note(v):
        seen.append(v)
        return v

    ours = DataFrame.from_pandas(FRAMES["nullable"])
    assert ours.eval("@note(a.sum()) * a", local_dict={"note": note}).to_list() == [
        21,
        None,
        14,
        14,
    ]
    assert seen == [7]


@pytest.mark.parametrize(
    "expr, error, match",
    [
        ("a.quantile(2)", ValueError, "in .0, 1"),
        ("a.quantile([0.5])", DFTUtilsTranspileError, "quantile"),
        ("a.sum(skipna=False)", DFTUtilsTranspileError, "skipna"),
        ("a.rank(pct=True)", DFTUtilsTranspileError, "pct"),
        ("a.pct_change()", DFTUtilsTranspileError, "pct_change"),
        ("math.nope", DFTUtilsTranspileError, "nope"),
        ("t ** a", TypeError, "Bool"),
        ("t ** 2", TypeError, "Bool"),
        ("t ** 0.5", TypeError, "Bool"),
        ("s.sum()", TypeError, "sum"),
    ],
)
def test_an_unsupported_form_names_itself(expr, error, match):
    theirs = FRAMES["nullable"].assign(s=pd.array(["x"] * 4, "string"))
    with pytest.raises(error, match=match):
        DataFrame.from_pandas(theirs).eval(expr)


def test_math_constants_fold_in_a_python_function():
    ours = DataFrame.from_dict({"a": [1.0, 4.0]})
    got = ours.apply(lambda r: math.pi * r.a if r.a > 1 else math.pow(2, 3), axis=1)
    assert got.to_list() == pytest.approx([8.0, 4 * math.pi])
    # A constant outside the domain raises only for a row that computes it.
    got = ours["a"].apply(lambda x: math.sqrt(-1) if x > 100 else 1.0)
    assert got.to_list() == [1.0, 1.0]


def test_a_lazy_frame_has_no_eval():
    plan = lazy(DataFrame.from_dict({"a": [1, 2]}))
    assert not hasattr(plan, "eval")
    assert plan.collect().eval("a.sum()") == 3


def test_a_frame_from_a_dict_gives_none_for_a_missing_aggregate():
    ours = DataFrame.from_dict({"a": [None, None]}).astype({"a": "Int64"})
    assert ours["a"].dtype == DType.INT64
    assert ours.eval("a.max()") is None
    assert ours.eval("a.sum()") == 0


TEXT_COMPARES = [
    "op.shift() != op",
    "op.shift() == op",
    "op.shift() < op",
    "~(op.shift() == op)",
    "q != op",
    "q == op",
    "q != 'read'",
    "q.isna() | (q != op)",
]


@pytest.mark.parametrize("dtype", ["object", "str", "string"])
@pytest.mark.parametrize("expr", TEXT_COMPARES)
def test_text_compare_reads_a_missing_row_as_pandas_does(dtype: str, expr: str) -> None:
    if dtype == "str" and not _IS_PANDAS_3:
        pytest.skip("pandas 2 reads str as object")
    frame = pd.DataFrame(
        {
            "op": pd.Series(["read", "read", "write", "open"], dtype=dtype),
            "q": pd.Series(["read", None, "write", "close"], dtype=dtype),
        }
    )
    if dtype == "object" and "<" in expr:
        pytest.skip("pandas cannot order object text with a missing row")
    want = [None if pd.isna(v) else bool(v) for v in frame.eval(expr, engine="python")]
    assert DataFrame.from_pandas(frame).eval(expr).to_list() == want


TEXT_TESTS = [
    "q.str.contains('rea')",
    "q.str.contains('REA', case=False)",
    "q.str.contains('rea', regex=False)",
    "q.str.startswith('r')",
    "q.str.endswith('d') == False",
    "q.str.contains('rea') != False",
    "q.str.contains('rea') == q.str.contains('wri')",
    "~q.str.contains('rea')",
    "q.shift().str.contains('rea')",
]


@pytest.mark.parametrize("dtype", ["object", "str", "string"])
@pytest.mark.parametrize("expr", TEXT_TESTS)
def test_text_test_of_a_missing_row_as_pandas(dtype: str, expr: str) -> None:
    if dtype == "str" and not _IS_PANDAS_3:
        pytest.skip("pandas 2 reads str as object")
    if dtype == "object" and expr.startswith("~"):
        pytest.skip("pandas cannot invert an object column")
    frame = pd.DataFrame({"q": pd.Series(["read", None, "write"], dtype=dtype)})
    ours = DataFrame.from_pandas(frame)
    want = [None if pd.isna(v) else bool(v) for v in frame.eval(expr, engine="python")]
    assert ours.eval(expr).to_list() == want
    # A copy of the column and a column of an earlier line keep the kind.
    if dtype != "object":
        copied = ours.assign(c=ours["q"]).eval(expr.replace("q.", "c."))
        assert copied.to_list() == want
        lines = "u = q.str.upper()\nv = " + expr.replace("q.", "u.").replace("'REA'", "'rea'")
        theirs = frame.eval(lines, engine="python")["v"]
        assert ours.eval(lines)["v"].to_list() == [None if pd.isna(v) else bool(v) for v in theirs]


@pytest.mark.parametrize("dtype", ["object", "str", "string"])
@pytest.mark.parametrize("line", ["", "u = q.str.split('#').str[1]\n"])
def test_text_test_of_a_missing_part_as_pandas(dtype: str, line: str) -> None:
    frame = pd.DataFrame({"q": pd.Series(["w#alpha", "w", None, "w#beta"], dtype=dtype)})
    part = "u" if line else "q.str.split('#').str[1]"
    expr = f"{line}v = {part}.str.contains('alpha') == False"
    want = [None if pd.isna(v) else bool(v) for v in frame.eval(expr, engine="python")["v"]]
    assert DataFrame.from_pandas(frame).eval(expr)["v"].to_list() == want


@pytest.mark.parametrize("dtype", ["object", "str", "string"])
def test_a_missing_part_beside_a_nullable_number_as_pandas(dtype: str) -> None:
    frame = pd.DataFrame(
        {
            "q": pd.Series(["w#alpha", "w", None, "w#alpha"], dtype=dtype),
            "n": pd.Series([None, 1, 1, 1], dtype="Int64"),
        }
    )
    for made in ("", "u = (q.str.split('#').str[1] == 'alpha') & (n > 0)\n"):
        test = "u" if made else "((q.str.split('#').str[1] == 'alpha') & (n > 0))"
        expr = f"{made}v = {test} != True"
        want = [None if pd.isna(v) else bool(v) for v in frame.eval(expr, engine="python")["v"]]
        assert DataFrame.from_pandas(frame).eval(expr)["v"].to_list() == want


@pytest.mark.parametrize("dtype", ["object", "str", "string"])
@pytest.mark.parametrize("text", ["q", "q.str.split('#').str[1]"])
@pytest.mark.parametrize(
    "expr", ["(T & (m > 0))", "(T | (m > 5))", "~(T & (m > 0))", "(T & (q != 'w')) != True"]
)
def test_a_missing_text_test_beside_another_test_as_pandas(
    dtype: str, text: str, expr: str
) -> None:
    frame = pd.DataFrame(
        {"q": pd.Series(["w#alpha", "w", None, "w#beta"], dtype=dtype), "m": [1, 1, 1, 1]}
    )
    line = expr.replace("T", f"{text}.str.contains('alpha')", 1)
    want = [None if pd.isna(v) else bool(v) for v in frame.eval(line, engine="python")]
    assert DataFrame.from_pandas(frame).eval(line).to_list() == want


@pytest.mark.parametrize("missing", [None, float("nan")])
@pytest.mark.parametrize("dtype", ["object", "str", "string"])
@pytest.mark.parametrize("text", ["q", "q.str.split('#').str[1]"])
@pytest.mark.parametrize("lines", ["v = E", "u = T\nv = E", "u = T\nw = u\nv = E"])
@pytest.mark.parametrize(
    "expr",
    [
        "u & (m > 0)",
        "(m > 0) & u",
        "u | (m > 0)",
        "(m > 0) | u",
        "u or m > 0",
        "~(u | (m > 0))",
        "u | u",
        "u | (m > 5) | (m > 0)",
        "(m > 5) | u | (m > 0)",
        "(m > 5) | (u | (m > 0))",
        "u | (m > 0) & (m < 2)",
    ],
)
def test_a_missing_text_test_on_each_side_of_and_and_or_as_pandas(
    missing: float | None, dtype: str, text: str, lines: str, expr: str
) -> None:
    # pandas splits a missing `string` to an NA beside the NaN of a missing part;
    # a frame has one null for both.
    gone = "w" if dtype == "string" and "split" in text else missing
    q = ["w#alpha", "w", gone, "w#beta", gone]
    frame = pd.DataFrame({"q": pd.Series(q, dtype=dtype), "m": [1, 1, 1, 1, -1]})
    test = f"{text}.str.contains('alpha')"
    if "u =" not in lines:
        expr = expr.replace("u", f"({test})")
    source = lines.replace("T", test).replace("E", expr)
    theirs = frame.eval(source, engine="python")["v"]
    want = [None if pd.isna(v) else bool(v) for v in theirs]
    assert DataFrame.from_pandas(frame).eval(source)["v"].to_list() == want


@pytest.mark.parametrize("expr", ["u == True", "u != True", "u == False"])
def test_a_missing_text_test_of_an_earlier_line_compares_as_pandas(expr: str) -> None:
    frame = pd.DataFrame({"q": pd.Series(["alpha", "w", None], dtype=object)})
    source = f"u = q.str.contains('alpha')\nv = {expr}"
    want = frame.eval(source, engine="python")["v"].tolist()
    assert DataFrame.from_pandas(frame).eval(source)["v"].to_list() == want


def test_a_missing_part_of_a_frame_made_here_keeps_a_null() -> None:
    frame = DataFrame({"q": ["w#alpha", "w", None]})
    lines = "u = q.str.split('#').str[1]\nv = u.str.contains('alpha') == False"
    assert frame.eval(lines)["v"].to_list() == [False, None, None]


def test_text_made_by_an_earlier_line_keeps_its_kind() -> None:
    frame = pd.DataFrame({"op": pd.Series(["read", "read", "write"], dtype=object)})
    got = DataFrame.from_pandas(frame).eval("prev = op.shift()\nnew = prev != op")
    assert got["new"].to_list() == [True, False, True]


def test_text_of_a_frame_made_here_keeps_a_null() -> None:
    frame = DataFrame({"op": ["read", "read", "write"]})
    assert frame.eval("op.shift() != op").to_list() == [None, False, True]
