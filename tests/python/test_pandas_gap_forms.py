# SPDX-License-Identifier: MIT
"""pandas forms a port from pandas leans on: each one gives what pandas (or
numpy) gives on the same data."""

import datetime
import decimal
import math
import operator
import os
import subprocess
import sys
import textwrap
from fractions import Fraction

import pyarrow as pa
import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")

from dftracer.utils import DataFrame, DType, Series, TraceWriteOptions, col, when  # noqa: E402
from dftracer.utils.errors import (  # noqa: E402
    DFTUtilsError,
    DFTUtilsTranspileError,
    DFTUtilsValueError,
)
from dftracer.utils.trace import TraceViewer  # noqa: E402

# pandas before 3 sums a nullable column and a float16 column in another order
# (a float16 one in float16) and keeps NA out of a string isin; the engine
# follows pandas 3.
_PANDAS_3 = int(pd.__version__.split(".")[0]) >= 3
_PANDAS_21 = tuple(int(x) for x in pd.__version__.split(".")[:2]) >= (2, 1)
_PANDAS_23 = tuple(int(x) for x in pd.__version__.split(".")[:2]) >= (2, 3)
# numpy 1 casts by value, numpy 2 by NEP 50; fmax follows numpy 2.
_NUMPY_2 = int(np.__version__.split(".")[0]) >= 2
_NEP50 = pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")


def _row(dtype: object, other: object) -> tuple:
    # numpy 1 prints a scalar's value without its type, so the key holds both.
    return (
        np.dtype(dtype).name,
        type(other).__name__,
        str(getattr(other, "dtype", "")),
        repr(other),
    )


def _numpy_1_type(dtype: object, other: object, rows: set) -> bool:
    """True where numpy 1 picks the result type by value (NEP 50 does not),
    so only the type differs from numpy 2 and the values still agree."""
    return not _NUMPY_2 and _row(dtype, other) in rows


def _nan_eq(a, b):
    return len(a) == len(b) and all(
        (x is None and (y is None or (isinstance(y, float) and math.isnan(y))))
        or (isinstance(x, float) and math.isnan(x) and isinstance(y, float) and math.isnan(y))
        or x == y
        for x, y in zip(a, b)
    )


def test_transpile_error_is_a_public_library_error():
    assert issubclass(DFTUtilsTranspileError, DFTUtilsValueError)
    assert issubclass(DFTUtilsTranspileError, DFTUtilsError)
    with pytest.raises(DFTUtilsError, match="constant exponent"):
        DataFrame({"a": [1]}).eval("a ** a")


def test_truth_of_a_series_is_ambiguous_as_pandas():
    for data in ([1, 2], [0], []):
        with pytest.raises(ValueError, match="ambiguous"):
            bool(Series(data))
        with pytest.raises(ValueError, match="ambiguous"):
            bool(pd.Series(data, dtype="float64"))


def test_abs_and_string_concatenation_match_pandas():
    assert abs(Series([-1, 2, None])).to_list() == [1, 2, None]
    assert abs(Series([-1.5, 2.0])).to_list() == pd.Series([-1.5, 2.0]).abs().tolist()
    s, p = Series(["a", None, "c"]), pd.Series(["a", None, "c"])
    assert _nan_eq(("app#" + s).to_list(), ("app#" + p).tolist())
    assert _nan_eq((s + "!").to_list(), (p + "!").tolist())
    assert _nan_eq((s + s).to_list(), (p + p).tolist())
    # A number column still adds numbers.
    assert (Series([1, 2]) + 1).to_list() == [2, 3]


def test_memory_usage_is_a_series_by_column():
    df = DataFrame({"a": [1, 2], "s": ["x", "yy"]})
    usage = df.memory_usage()
    assert usage.index.to_list() == ["Index", "a", "s"]
    assert usage["a"] == df["a"].nbytes and usage["Index"] == 0
    no_index = df.memory_usage(index=False, deep=True)
    assert no_index.index.to_list() == ["a", "s"]
    assert no_index.sum() == sum(df[c].nbytes for c in df.columns)
    indexed = DataFrame({"k": [1, 2], "a": [3, 4]}).set_index("k")
    assert indexed.memory_usage()["Index"] == indexed.index.nbytes


def test_drop_with_errors_ignore_skips_missing_columns():
    df, p = DataFrame({"a": [1], "b": [2]}), pd.DataFrame({"a": [1], "b": [2]})
    got = df.drop(columns=["b", "zz"], errors="ignore")
    assert got.columns == list(p.drop(columns=["b", "zz"], errors="ignore").columns)
    with pytest.raises(KeyError):
        df.drop(columns=["zz"])
    with pytest.raises(ValueError, match="errors"):
        df.drop(columns=["b"], errors="warn")


def test_items_and_keys_yield_labels():
    s = Series([1, 5, 3], index=["x", "y", "z"])
    p = pd.Series([1, 5, 3], index=["x", "y", "z"])
    assert list(s.items()) == list(p.items())
    assert list(s.nlargest(2).items()) == list(p.nlargest(2).items())
    assert s.keys() == list(p.keys())
    assert list(Series([4, 6]).items()) == list(pd.Series([4, 6]).items())
    two = DataFrame({"a": [1, 2], "b": ["x", "y"], "v": [3, 4]}).set_index(["a", "b"])["v"]
    p2 = pd.DataFrame({"a": [1, 2], "b": ["x", "y"], "v": [3, 4]}).set_index(["a", "b"])["v"]
    assert list(two.items()) == list(p2.items())
    assert Series([1], name="n", index=["q"]).name == "n"


@pytest.mark.parametrize(
    "values, divisor",
    [([1.0, 0.5, -1.0, 7.5, -7.5, 0.3], 0.1), ([5.0, -5.0, 1e300], 3.0), ([0.0, -0.0], 2.0)],
)
def test_float_floor_division_matches_numpy(values, divisor):
    got = (Series(values) // divisor).to_list()
    want = np.floor_divide(np.array(values), divisor).tolist()
    assert got == want
    assert [math.copysign(1, v) for v in got] == [math.copysign(1, v) for v in want]
    assert (Series(values) % divisor).to_list() == pytest.approx(
        np.mod(np.array(values), divisor).tolist()
    )


def test_linear_quantile_matches_numpy():
    rng = np.random.default_rng(7)
    data = [[1.0, math.inf], [-math.inf, 1.0], list(rng.normal(size=11)), [3.0, 1.0, 2.0, 4.0]]
    for values in data:
        for q in (0.0, 0.05, 0.25, 0.5, 0.7, 0.95, 1.0):
            got = Series(values).quantile(q, interpolation="linear")
            with np.errstate(invalid="ignore"):
                want = float(np.quantile(np.array(values), q, method="linear"))
            assert (math.isnan(got) and math.isnan(want)) or got == want, (values, q)
            for method in ("lower", "higher", "midpoint"):
                got = Series(values).quantile(q, interpolation=method)
                with np.errstate(invalid="ignore"):
                    want = float(np.quantile(np.array(values), q, method=method))
                assert (math.isnan(got) and math.isnan(want)) or got == want, (values, q, method)


def test_groupby_leaves_nan_keys_out_as_pandas():
    d = {"k": [1.0, math.nan, 1.0, None], "v": [1, 2, 3, 4]}
    got = DataFrame(d).groupby("k").agg(s=("v", "sum"))
    want = pd.DataFrame(d).groupby("k").agg(s=("v", "sum"))
    assert got.index.to_list() == want.index.tolist()
    assert got["s"].to_list() == want["s"].tolist()


def test_group_by_reads_leading_column_names_as_keys():
    d = {"host": ["a", "a", None, "b"], "time_range": [1, 1, 2, None], "v": [1, 2, 3, 4]}
    df = DataFrame(d)
    two = df.group_by("host", "time_range").agg(n=("v", "sum"))
    want = pd.DataFrame(d).groupby(["host", "time_range"]).agg(n=("v", "sum")).reset_index()
    assert two["host"].to_list() == want["host"].tolist()
    assert two["time_range"].to_list() == want["time_range"].tolist()
    assert two["n"].to_list() == want["n"].tolist()
    assert df.group_by("host", "time_range", "sum:v")["sum_v"].to_list() == [3]


def test_isin_takes_floats_bools_empty_lists_and_uint64():
    big = 2**63 + 1
    d = {"f": [1.5, 2.0, None], "b": [True, False, None], "i": [1, 2, 3]}
    df, p = DataFrame(d), pd.DataFrame(d).astype({"b": "boolean", "i": "int64"})
    for expr in ("f.isin([1.5, 2])", "b.isin([True])", "i.isin([])", "i.isin([2.0])"):
        assert df.eval(expr).fill_null(False).to_list() == p.eval(expr).tolist(), expr
    u = DataFrame({"u": Series([2**63, big, 1], dtype="uint64")})
    assert u.eval(f"u.isin([{big}])").to_list() == [False, True, False]
    assert u["u"].isin([big, 1]).to_list() == [False, True, True]
    assert u.query("u in [1]")["u"].to_list() == [1]
    assert (
        df.eval("i.isin([1, 'a'])").fill_null(False).to_list()
        == p.eval("i.isin([1, 'a'])").tolist()
    )
    with pytest.raises(OverflowError):
        df.eval(f"i.isin([-1, {big}])")


def test_map_with_a_mapping_matches_pandas():
    s, p = Series(["a", "b", "zz", None, "a"]), pd.Series(["a", "b", "zz", None, "a"])
    m = {"a": 1, "b": 2}
    assert _nan_eq(s.map(m).to_list(), p.map(m).tolist())
    labelled = Series([1, 2], index=["p", "q"], name="v").map({2: 5})
    assert labelled.index.to_list() == ["p", "q"] and labelled.name == "v"
    assert labelled.to_list() == [None, 5]
    n = 100_000
    keys = [i % 97 for i in range(n)]
    assert Series(keys).map({k: k * 2 for k in range(50)}).to_list() == [
        k * 2 if k < 50 else None for k in keys
    ]


def test_cut_labels_and_include_lowest_match_pandas():
    x = [0.0, 0.5, 1.0, 5.0, 6.0, None]
    b = [0.0, 1.0, 5.0]
    for lowest in (False, True):
        got = Series(x).cut(Series(b), right=True, labels=["lo", "hi"], include_lowest=lowest)
        want = pd.cut(pd.Series(x), b, right=True, labels=["lo", "hi"], include_lowest=lowest)
        assert _nan_eq(got.to_list(), [None if pd.isna(v) else v for v in want.tolist()])
    codes = Series(x).cut(Series(b), right=True, labels=False)
    want = pd.cut(pd.Series(x), b, labels=False).tolist()
    assert _nan_eq(codes.to_list(), want)
    with pytest.raises(ValueError, match="one fewer"):
        Series(x).cut(Series(b), labels=["only"])


def test_named_nunique_and_median_are_exact():
    d = {
        "k": ["a", "a", "b", "b", "b", "c"],
        "v": [1, 3, 2, 2, None, None],
        "w": [1.0, 2, 3, 4, 5, 6],
    }
    spec = {"n": ("v", "nunique"), "m": ("w", "median"), "s": ("w", "sum")}
    got = DataFrame(d).groupby("k").agg(**spec)
    want = pd.DataFrame(d).groupby("k").agg(**spec)
    for c in ("n", "m", "s"):
        assert got[c].to_list() == want[c].tolist(), c
    # Past the distinct sketch's exact range: 5000 distinct values in one group.
    many = DataFrame({"k": ["a"] * 5000, "v": list(range(5000))})
    assert many.groupby("k").agg(n=("v", "nunique"))["n"].to_list() == [5000]
    whole = DataFrame(d).agg({"v": "nunique"})
    assert whole["v"].to_list() == [pd.DataFrame(d)["v"].nunique()]


def test_write_table_stores_list_columns(tmp_path):
    df = DataFrame({"a": [1, 2, 3], "tags": [["x", "y"], [], None], "n": [[1, 2], [3], [None]]})
    path = os.fspath(tmp_path / "t")
    df.write_table(path, name="t", options=TraceWriteOptions(build_index=False))
    back = TraceViewer(path).collect()
    # A native read keeps each list column as a list of its element type.
    assert back["tags"].dtype == DType.LIST
    assert back["tags"].child(0).dtype == DType.STRING
    assert back["n"].child(0).dtype == DType.INT64
    assert back["tags"].to_list() == [["x", "y"], [], None]
    assert back["n"].to_list() == [[1, 2], [3], [None]]
    restored = back.to_pandas()
    assert restored["tags"].tolist() == [["x", "y"], [], None]
    assert restored["n"].tolist() == [[1, 2], [3], [None]]
    DataFrame({"f": [[math.nan, math.inf]]}).write_table(
        os.fspath(tmp_path / "nan.pfw.gz"), name="b", options=TraceWriteOptions(build_index=False)
    )
    assert (
        str(TraceViewer(os.fspath(tmp_path / "nan.pfw.gz")).collect()["f"].to_list())
        == "[[nan, inf]]"
    )


_TYPED_LISTS = [
    ("list<int32>", [[1, None], [], None, [-7]], DType.INT32, "int32"),
    ("list<float32>", [[1.5, None], None, [], [0.25]], DType.FLOAT32, "float32"),
    ("list<string>", [["a", None], [], None, ['b"c']], DType.STRING, "string"),
    ("list<bool>", [[True, None], None, [False], []], DType.BOOL, "bool"),
    ("list<uint8>", [[0, 255], [], [None], None], DType.UINT8, "uint8"),
]


@pytest.mark.parametrize("dtype,rows,child,elem", _TYPED_LISTS, ids=[t[0] for t in _TYPED_LISTS])
def test_typed_list_columns_round_trip_through_a_table(tmp_path, dtype, rows, child, elem):
    frame = DataFrame({"i": list(range(len(rows))), "v": Series(rows, dtype=dtype)})
    assert frame["v"].dtype == DType.LIST
    assert frame["v"].child(0).dtype == child
    path = os.fspath(tmp_path / "t")
    frame.write_table(path, name="t", options=TraceWriteOptions(build_index=False))
    header = [f for f in _header_fields(path) if f["name"] == "v"][0]
    assert header == {"name": "v", "dtype": "object", "elem": "list", "elem_dtype": elem}
    back = TraceViewer(path).collect()
    assert back["v"].dtype == DType.LIST
    assert back["v"].child(0).dtype == child
    assert back["v"].to_list() == rows
    assert back["v"].null_count == sum(r is None for r in rows)
    assert back.to_pandas()["v"].tolist() == rows
    # the carried header still describes the frame, so to_pandas restores it exactly
    from dftracer.utils import _table

    assert _table._exact_pandas(back, back._table_header) is not None
    again = os.fspath(tmp_path / "again")
    back.write_table(again, name="t", options=TraceWriteOptions(build_index=False))
    assert TraceViewer(again).collect()["v"].to_list() == rows


def _header_fields(path):
    import gzip
    import json

    for name in sorted(os.listdir(path)):
        full = os.path.join(path, name)
        if os.path.isfile(full) and name.endswith((".gz", ".pfw")):
            opener = gzip.open if name.endswith(".gz") else open
            with opener(full, "rt") as handle:
                return json.loads(handle.readline())["args"]["fields"]
    raise AssertionError(f"no table file in {path}")


def _write_raw_rows(path, fields_json, texts, version="1.0"):
    """A table file with the given header fields (JSON text) and rows (JSON
    texts), written byte for byte."""
    import gzip

    path.mkdir()
    head = '{"name":"dftu.table","cat":"dftu","pid":0,"tid":0,"ts":0,"ph":4,"args":'
    args = (
        '{"format":"dftu.table","format_version":"%s","table":"t","nrows":%d,'
        '"index":[],"index_names":[],"fields":%s,"meta":{}}' % (version, len(texts), fields_json)
    )
    row = '{"name":"r","cat":"dftu","pid":0,"tid":0,"ts":0,"ph":3,"args":'
    with gzip.open(path / "t.pfw.gz", "wt") as handle:
        handle.write(head + args + "}\n")
        for text in texts:
            handle.write(row + text + "}\n")


def _list_field(elem, name="v"):
    return '[{"name":"%s","dtype":"object","elem":"list","elem_dtype":"%s"}]' % (name, elem)


def test_an_empty_table_result_keeps_every_column(tmp_path):
    from dftracer.utils import col

    opts = TraceWriteOptions(build_index=False)
    full = DataFrame({"i": [1, 2], "v": Series([[1], [2, 3]], dtype="list<int32>")})
    path = os.fspath(tmp_path / "full")
    full.write_table(path, name="t", options=opts)
    filtered = TraceViewer(path).filter(col("i") > 5).collect()
    assert filtered.columns == ["i", "v"] and len(filtered) == 0
    assert filtered["v"].dtype == DType.LIST and filtered["v"].child(0).dtype == DType.INT32
    empty = DataFrame({"i": Series([], dtype="int32"), "v": Series([], dtype="list<int32>")})
    path = os.fspath(tmp_path / "empty")
    empty.write_table(path, name="t", options=opts)
    viewer = TraceViewer(path)
    back = viewer.collect()
    assert list(viewer.schema) == ["i", "v"] and back.columns == ["i", "v"]
    assert back["i"].dtype == DType.INT32
    assert back["v"].child(0).dtype == DType.INT32
    assert len(back.to_pandas()) == 0


_BAD_CELLS = [
    ("int32", "[1 2]"),
    ("int32", "[1]junk"),
    ("int32", "[1,]"),
    ("int32", "[1,2"),
    ("uint64", "[01]"),
    ("int32", "[01]"),
    ("float32", "[3.5e38]"),
    ("float64", "[1e999]"),
    ("float64", '["nan"]'),
    ("string", '["a" "b"]'),
    ("bool", "[true false]"),
]


@pytest.mark.parametrize("elem,cell", _BAD_CELLS)
def test_a_malformed_list_cell_is_a_load_error_that_names_the_column(tmp_path, elem, cell):
    path = tmp_path / "bad"
    _write_raw_rows(path, _list_field(elem), ['{"v":[]}', '{"v":' + cell + "}"])
    with pytest.raises(Exception, match=r"row 1.*\bv\b"):
        TraceViewer(os.fspath(path)).collect()


def test_a_well_formed_list_cell_with_zero_and_decimals_reads(tmp_path):
    fields = (
        '[{"name":"u","dtype":"object","elem":"list","elem_dtype":"uint64"},'
        '{"name":"f","dtype":"object","elem":"list","elem_dtype":"float32"}]'
    )
    path = tmp_path / "ok"
    _write_raw_rows(path, fields, ['{"u":[0,10],"f":[0.5,-3.4e38]}'])
    back = TraceViewer(os.fspath(path)).collect()
    assert back["u"].to_list() == [[0, 10]] and back["f"].child(0).dtype == DType.FLOAT32


@pytest.mark.parametrize("value", ["34", "null", '""', '"int33"', '"list"', "true"])
def test_an_invalid_elem_dtype_refuses_the_header(tmp_path, value):
    fields = '[{"name":"v","dtype":"object","elem":"list","elem_dtype":%s}]' % value
    path = tmp_path / "t"
    _write_raw_rows(path, fields, ['{"v":[1]}'])
    with pytest.raises(Exception, match="elem_dtype"):
        TraceViewer(os.fspath(path)).collect()


@pytest.mark.parametrize(
    "fields",
    [
        '[{"name":"v","dtype":"int64","elem_dtype":"int32"}]',
        '[{"name":"v","dtype":"object","elem":"set","elem_dtype":"int32"}]',
        '[{"name":"v","dtype":"object","elem_dtype":"int32"}]',
    ],
)
def test_elem_dtype_is_refused_on_a_field_that_is_not_a_list(tmp_path, fields):
    path = tmp_path / "t"
    _write_raw_rows(path, fields, ['{"v":[1]}'])
    with pytest.raises(Exception, match="elem_dtype"):
        TraceViewer(os.fspath(path)).collect()


def test_list_dtype_refuses_a_mapping_row():
    with pytest.raises(TypeError, match="not a list"):
        Series([{2: "a"}], dtype="list<int32>")


def test_a_float32_list_refuses_a_value_it_cannot_hold():
    with pytest.raises(ValueError, match="float32"):
        Series([[1e40]]).cast("list<float32>")
    with pytest.raises(ValueError, match="float32"):
        Series([[1.0, 1e40]], dtype="list<float32>")
    kept = Series([[math.inf, 1.5]], dtype="list<float32>")
    assert kept.to_list() == [[math.inf, 1.5]]


def test_a_float32_list_rounds_and_refuses_only_an_overflow():
    rounded = Series([[16777217, 0.1, None]], dtype="list<float32>").to_list()
    assert rounded[0][0] == 16777216.0
    assert rounded[0][1] == pytest.approx(0.1, rel=1e-7)
    assert rounded[0][2] is None
    cast = Series([[16777217]], dtype="list<int32>").astype("list<float32>")
    assert cast.to_list() == [[16777216.0]]
    with pytest.raises(ValueError, match="float32"):
        Series([[1e300]], dtype="list<float32>")
    with pytest.raises(ValueError, match="float32"):
        Series([[np.float64(1e300)]], dtype="list<float32>")
    with pytest.raises(ValueError, match="float32"):
        Series([np.array([1.0, 1e300])], dtype="list<float32>")
    kept = Series([[np.int64(2**53 + 1), np.uint64(2**63 + 1)]], dtype="list<float32>")
    assert kept.to_list() == [[2.0**53, 2.0**63]]
    text = Series([["inf", "", "abc"]], dtype="list<string>").astype("list<float32>")
    assert text.to_list() == [[math.inf, None, None]]
    with pytest.raises(ValueError, match="float32"):
        Series([["1e40", "abc"]], dtype="list<string>").astype("list<float32>")


def test_a_null_list_keeps_the_child_in_place(tmp_path):
    rows = [[1, 2], None, [3], None, []]
    series = Series(rows, dtype="list<int32>")
    assert series.null_count == 2 and series.to_list() == rows
    path = os.fspath(tmp_path / "t")
    DataFrame({"v": series}).write_table(
        path, name="t", options=TraceWriteOptions(build_index=False)
    )
    back = TraceViewer(path).collect()["v"]
    assert back.null_count == 2 and back.to_list() == rows and back.child(0).length == 3


def test_a_list_header_without_elem_dtype_reads_as_text(tmp_path):
    import gzip
    import json

    path = tmp_path / "old"
    path.mkdir()
    args = {
        "format": "dftu.table",
        "format_version": "1.0",
        "table": "t",
        "nrows": 2,
        "index": [],
        "index_names": [],
        "fields": [{"name": "v", "dtype": "object", "elem": "list"}],
        "meta": {},
    }
    lines = [
        {"name": "dftu.table", "cat": "dftu", "pid": 0, "tid": 0, "ts": 0, "ph": 4, "args": args}
    ]
    for cell in ([1, 2], None):
        lines.append(
            {"name": "r", "cat": "dftu", "pid": 0, "tid": 0, "ts": 0, "ph": 3, "args": {"v": cell}}
        )
    with gzip.open(path / "t.pfw.gz", "wt") as handle:
        handle.write("".join(json.dumps(line, separators=(",", ":")) + "\n" for line in lines))
    back = TraceViewer(os.fspath(path)).collect()
    assert back["v"].dtype == DType.STRING
    assert back["v"].to_list() == ["[1,2]", None]
    assert back.to_pandas()["v"].tolist() == [[1, 2], None]


def test_list_dtype_builds_a_narrow_child_without_pyarrow():
    body = """
    import sys
    from dftracer.utils import DType, Series
    s = Series([[1], [], None, [None, 3]], dtype="list<int32>")
    assert s.dtype == DType.LIST and s.child(0).dtype == DType.INT32
    assert s.to_list() == [[1], [], None, [None, 3]]
    t = Series.from_list([["a"], None], dtype="List<String>")
    assert t.child(0).dtype == DType.STRING and t.to_list() == [["a"], None]
    c = Series([[1, 2], None], name="x").astype("list<int8>")
    assert c.child(0).dtype == DType.INT8 and c.to_list() == [[1, 2], None] and c.name == "x"
    assert "pyarrow" not in sys.modules
    """
    out = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(body)], capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr[-2000:]


def test_list_dtype_refuses_what_it_cannot_hold():
    with pytest.raises(ValueError, match="unknown dtype name"):
        Series([[1]], dtype="list<decimal>")
    with pytest.raises(ValueError, match="unknown dtype name"):
        Series([[1]], dtype="list<list<int32>>")
    with pytest.raises(ValueError):
        Series([[300]], dtype="list<int8>")
    with pytest.raises(TypeError):
        Series([{"a": 1}]).astype("list<int32>")
    with pytest.raises(TypeError, match="not a list"):
        Series(["ab"], dtype="list<string>")


def test_parts_with_other_list_element_types_do_not_merge(tmp_path):
    path = os.fspath(tmp_path / "t")
    opts = TraceWriteOptions(build_index=False)
    DataFrame({"v": Series([[1]], dtype="list<int32>")}).write_table(path, name="t", options=opts)
    other = os.fspath(tmp_path / "u")
    DataFrame({"v": Series([[1]], dtype="list<int64>")}).write_table(other, name="t", options=opts)
    merged = os.fspath(tmp_path / "both")
    os.mkdir(merged)
    for src, tag in ((path, "a"), (other, "b")):
        for name in os.listdir(src):
            if name.endswith((".gz", ".pfw")):
                os.rename(os.path.join(src, name), os.path.join(merged, tag + name))
    with pytest.raises(Exception, match="elem_dtype"):
        TraceViewer(merged).collect()


_NO_NUMPY = """
import importlib.abc, os, sys, tempfile

class _Block(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name.split(".")[0] in ("numpy", "pandas", "pyarrow", "polars"):
            raise ModuleNotFoundError(f"No module named {name!r}")

sys.meta_path.insert(0, _Block())
from dftracer.utils import DataFrame, Series, TraceWriteOptions
from dftracer.utils.trace import TraceViewer
"""


def test_core_paths_run_without_numpy_pandas_or_pyarrow(tmp_path):
    body = """
    df = DataFrame({"a": [1, 2], "f": [1.0, 2.0], "s": ["x", None]})
    df["c"] = 0
    df["a"] = 7
    df["f"] = 2.5
    df.loc[df["c"] == 0, "s"] = "y"
    assert df["a"].to_list() == [7, 7] and df["s"].to_list() == ["y", "y"]
    df.groupby("s").agg(n=("a", "nunique"), m=("f", "median"))
    Series(["a"]).map({"a": 1})
    df.memory_usage(index=False).sum()
    path = os.path.join(sys.argv[1], "t")
    opts = TraceWriteOptions(build_index=False)
    frame = DataFrame({"a": [1, 2], "f": [1.0, None], "tags": [["p"], ["q"]]})
    frame.write_table(path, name="t", options=opts)
    back = TraceViewer(path).collect()
    back.write_table(os.path.join(sys.argv[1], "u"), name="u", options=opts)
    assert TraceViewer(os.path.join(sys.argv[1], "u")).collect()["a"].to_list() == [1, 2]
    for name in ("numpy", "pandas", "pyarrow"):
        assert name not in sys.modules, name
    """
    out = subprocess.run(
        [sys.executable, "-c", _NO_NUMPY + textwrap.dedent(body), os.fspath(tmp_path)],
        capture_output=True,
        text=True,
    )
    assert out.returncode == 0, out.stderr[-2000:]


def test_list_join_reads_a_list_of_string_views():
    pa = pytest.importorskip("pyarrow")
    if not hasattr(pa, "string_view"):
        pytest.skip("pyarrow has no string_view")
    data = [["/a", "b"], [], None, ["c"]]
    table = pa.table({"a": pa.array(data, type=pa.list_(pa.string_view()))})
    got = DataFrame.from_arrow(table)["a"].list_join("-").to_list()
    assert got == ["/a-b", "", None, "c"]
    assert DataFrame.from_arrow(table)["a"].list_join("").to_list() == ["/ab", "", None, "c"]


def test_large_list_columns_take_the_list_functions(tmp_path):
    pa = pytest.importorskip("pyarrow")
    data = [["a", "bb"], [], None, ["c"]]
    table = pa.table({"v": pa.array(data, type=pa.large_list(pa.string()))})
    v = DataFrame.from_arrow(table)["v"]
    assert v.list_len().to_list() == [2, 0, None, 1]
    assert v.list_join("/").to_list() == ["a/bb", "", None, "c"]
    assert v.list.get(0).to_list() == ["a", None, None, "c"]
    exploded = DataFrame.from_arrow(table).explode("v")
    assert exploded["v"].to_list() == ["a", "bb", None, None, "c"]
    path = os.fspath(tmp_path / "t")
    DataFrame.from_arrow(table).write_table(
        path, name="t", options=TraceWriteOptions(build_index=False)
    )
    assert TraceViewer(path).collect().to_pandas()["v"].tolist() == data


def test_large_list_get_in_an_expression():
    pa = pytest.importorskip("pyarrow")
    from dftracer.utils import col

    table = pa.table({"a": pa.array([["x", "y"], [], None], type=pa.large_list(pa.string()))})
    got = DataFrame.from_arrow(table).select(col("a").str.get(0).alias("x"))
    assert got["x"].to_list() == ["x", None, None]


def test_write_table_decodes_a_dictionary_list_child(tmp_path):
    pa = pytest.importorskip("pyarrow")
    child = pa.array([1, 2, 1]).dictionary_encode()
    arr = pa.ListArray.from_arrays(pa.array([0, 2, 3], pa.int32()), child)
    path = os.fspath(tmp_path / "t")
    DataFrame.from_arrow(pa.table({"l": arr})).write_table(
        path, name="t", options=TraceWriteOptions(build_index=False)
    )
    assert TraceViewer(path).collect().to_pandas()["l"].tolist() == [[1, 2], [1]]


@pytest.mark.parametrize(
    ("data", "mapping"),
    [
        ([1, 2], {1.2: "a", 1.8: "b"}),
        ([1, 2], {1.0: "a", 2.5: "b"}),
        ([1.0, 2.5], {1: "a"}),
        ([1, 2], {True: "t"}),
        ([1, None, 3], {None: 5, 1: 2}),
        ([1.0, math.nan], {math.nan: "z", 1: "a"}),
        (["a", None], {None: "z", "a": "q"}),
        ([1, 2], {}),
    ],
)
def test_map_matches_keys_exactly_as_pandas(data, mapping):
    got = Series(data).map(mapping)
    assert len(got) == len(data)
    assert _nan_eq(got.to_list(), pd.Series(data).map(mapping).tolist())


def test_drop_errors_ignore_keeps_the_row_index():
    df = DataFrame({"a": [1], "b": [2]}).set_index("a")
    assert df.drop(columns="a", errors="ignore").index.to_list() == [1]
    assert df.drop(columns=["a", "b"], errors="ignore").index.to_list() == [1]


def test_isin_compares_integers_and_floats_exactly():
    pa = pytest.importorskip("pyarrow")
    big = 2**53 + 1
    df = DataFrame.from_arrow(pa.table({"u": pa.array([big, 2**53, 3], pa.uint64())}))
    got = df.eval("u.isin([9007199254740992.0, 3.5])").to_list()
    assert (
        got == pd.Series([big, 2**53, 3], dtype="uint64").isin([9007199254740992.0, 3.5]).tolist()
    )


def test_nunique_takes_the_list_form_and_a_key_column():
    df = DataFrame({"g": [1, 1, 2], "a": [1, 2, 4]})
    p = df.to_pandas()
    got = df.groupby("g")["a"].agg(["nunique", "median"]).to_pandas()
    want = p.groupby("g")["a"].agg(["nunique", "median"])
    assert list(got.columns) == list(want.columns)
    assert got["nunique"].tolist() == want["nunique"].tolist()
    assert got["median"].tolist() == want["median"].tolist()
    keyed = df.groupby("g").agg(n=("g", "nunique")).to_pandas()
    assert keyed["n"].tolist() == p.groupby("g").agg(n=("g", "nunique"))["n"].tolist()


def test_series_from_a_series_reindexes_by_label():
    s = Series([10, 20], index=["a", "b"])
    p = pd.Series([10, 20], index=["a", "b"])
    assert _nan_eq(
        Series(s, index=["b", "a", "z"]).to_list(), pd.Series(p, index=["b", "a", "z"]).tolist()
    )
    assert _nan_eq(
        Series(Series([1, 2]), index=[1, 0]).to_list(),
        pd.Series(pd.Series([1, 2]), index=[1, 0]).tolist(),
    )
    assert Series([1, 2], index=["p", "q"]).index.to_list() == ["p", "q"]


@pytest.mark.parametrize(
    "data",
    [[1.0, math.inf], [-1e308, 1e308], [1.0, 2.0, math.inf, math.inf], [1.0, 3.0], [1.0, 5.0, 2.0]],
)
def test_median_and_group_quantile_match_pandas(data):
    with np.errstate(all="ignore"):
        p = pd.DataFrame({"k": [0] * len(data), "v": data})
        df = DataFrame({"k": [0] * len(data), "v": data})
        assert _nan_eq([Series(data).median()], [p["v"].median()])
        assert _nan_eq(
            df.groupby("k").median()["v"].to_list(), p.groupby("k")["v"].median().tolist()
        )
        named = df.groupby("k").agg(m=("v", "median"))["m"].to_list()
        assert _nan_eq(named, p.groupby("k").agg(m=("v", "median"))["m"].tolist())
        for q in (0.0, 0.3, 0.95, 1.0):
            got = df.groupby("k").quantile(q)["v"].to_list()
            assert _nan_eq(got, p.groupby("k")["v"].quantile(q).tolist())


def test_eval_floor_division_and_modulo_match_numpy():
    a = [1.0, 7.5, -1.0, math.inf]
    b = [0.1, 0.1, -0.1, 1.0]
    df = DataFrame({"a": a, "b": b})
    with np.errstate(all="ignore"):
        assert _nan_eq(df.eval("a // b").to_list(), np.floor_divide(a, b).tolist())
        assert _nan_eq(df.eval("a % b").to_list(), np.mod(a, b).tolist())
    ints = DataFrame({"a": [7, -7, 7], "b": [2, 2, -2]})
    assert ints.eval("a // b").to_list() == [3, -4, -4]
    assert ints.eval("a % b").to_list() == [1, 1, -1]


def test_isin_an_empty_list_on_a_string_column():
    df = DataFrame({"s": ["a", None]})
    assert df.eval("s.isin([])").to_list() == [False, False]
    assert len(df.query("s in []")) == 0
    assert len(df.query("s not in []")) == 2


def test_lazy_group_by_reads_leading_column_names_as_keys():
    df = DataFrame({"h": ["a", "a", "b"], "t": [1, 1, 2], "v": [1, 2, 3]})
    got = df.lazy().group_by("h", "t").agg(n=("v", "sum")).collect().sort("h")
    assert got["n"].to_list() == [3, 3]


def test_small_pandas_forms_abs_bool_cut_true_and_defaultdict_map():
    from collections import defaultdict

    assert abs(Series([True, False])).to_list() == [True, False]
    with pytest.raises(ValueError, match="labels"):
        Series([1.0]).cut(Series([0.0, 2.0]), labels=True)
    d = defaultdict(lambda: "z", {1: "a"})
    assert (
        Series([1, 2]).map(d).to_list()
        == pd.Series([1, 2]).map(defaultdict(lambda: "z", {1: "a"})).tolist()
    )


def test_median_of_a_dictionary_column():
    pa = pytest.importorskip("pyarrow")
    s = Series(pa.array([10, 40, 20, 20]).dictionary_encode())
    assert s.median() == 20.0


def _layered_columns():
    pa = pytest.importorskip("pyarrow")

    vals = [5.0, None, 1.0, 9.0, 3.0, 3.0, None, 7.0]
    keep = [v is not None and v != 9.0 for v in vals]
    selection = Series(pa.array(vals)).filter(Series(keep))
    assert selection.encoding == 3
    chunks = [vals[:4], vals[4:]]
    dict_chunked = DataFrame.from_arrow(
        pa.Table.from_batches(
            [pa.record_batch({"x": pa.array(c).dictionary_encode()}) for c in chunks]
        ),
        rechunk=False,
    )["x"]
    assert dict_chunked.encoding == 5
    plain_chunked = DataFrame.from_arrow(
        pa.Table.from_batches([pa.record_batch({"x": pa.array(c)}) for c in chunks]),
        rechunk=False,
    )["x"]
    assert plain_chunked.encoding == 5
    kept = [v for v, k in zip(vals, keep) if k]
    present = [v for v in vals if v is not None]
    return [(selection, kept), (dict_chunked, present), (plain_chunked, present)]


def test_median_and_quantile_read_layered_columns_in_place():
    for s, want in _layered_columns():
        assert s.median() == float(np.median(want))
        for q in (0.0, 0.3, 0.5, 1.0):
            assert s.quantile(q, interpolation="linear") == pytest.approx(
                float(np.quantile(want, q))
            )


def test_map_refuses_keys_that_are_not_equal():
    assert _nan_eq(Series(["1"]).map({1: "x"}).to_list(), pd.Series(["1"]).map({1: "x"}).tolist())
    f32 = Series([1.0], dtype="float32")
    assert f32.map({1 + 2**-30: "x"}).to_list() == [None]
    assert f32.map({1.0: "x"}).to_list() == ["x"]


def test_map_defaultdict_fills_null_rows_too():
    from collections import defaultdict

    data = ["a", None, "b"]
    d = defaultdict(lambda: "default", {"a": "first"})
    want = pd.Series(data).map(defaultdict(lambda: "default", {"a": "first"})).tolist()
    assert Series(data).map(d).to_list() == want


def test_an_aggregate_named_as_a_key_is_refused():
    df = DataFrame({"g": [0.5, 0.5, 1.5], "v": [1, 2, 3]})
    for spec in (("g", "nunique"), ("v", "sum")):
        with pytest.raises(ValueError, match="group key"):
            df.groupby("g").agg(g=spec)


def test_a_computed_aggregate_keeps_its_hidden_columns_apart_from_user_names():
    df = DataFrame({"k": [1, 1], "v": [2, 10]})
    got = df.group_by("k").agg(
        (col("v").max() + 1).alias("__dftu_agg_1__"),
        (col("v").min() + 2).alias("b"),
    )
    assert got["__dftu_agg_1__"].to_list() == [11]
    assert got["b"].to_list() == [4]
    keyed = DataFrame({"__dftu_agg_0__": [1, 1], "v": [2, 10]})
    got = keyed.group_by("__dftu_agg_0__").agg((col("v").min() + 2).alias("b"))
    assert got["b"].to_list() == [4]
    named = DataFrame({"max_v": [1, 1, 2], "v": [2, 10, 5]})  # the engine's own name for max(v)
    assert named.group_by("max_v").agg(col("v").max().alias("b"))["b"].to_list() == [10, 5]
    assert named.group_by("max_v").agg((col("v").max() + 1).alias("b"))["b"].to_list() == [11, 6]
    single = DataFrame({"k": [1, 1, 2], "_": [2, 10, 5]})  # the list form strips "_" + "_"
    got = single.groupby("k", as_index=False)["_"].agg([(col("_").max() + 1).alias("b")])
    assert got["b"].to_list() == [11, 6]


def test_a_lazy_computed_aggregate_keeps_its_hidden_columns_apart_from_user_names():
    df = DataFrame({"k": [1, 1], "v": [2, 10]})
    got = (
        df.lazy()
        .group_by("k")
        .agg(
            (col("v").max() + 1).alias("__dftu_agg_1__"),
            (col("v").min() + 2).alias("b"),
        )
        .collect()
    )
    assert got["__dftu_agg_1__"].to_list() == [11]
    assert got["b"].to_list() == [4]
    keyed = DataFrame({"__dftu_agg_0__": [1, 1], "v": [2, 10]})
    got = keyed.lazy().group_by("__dftu_agg_0__").agg((col("v").min() + 2).alias("b")).collect()
    assert got["b"].to_list() == [4]
    named = DataFrame({"max_v": [1, 1, 2], "v": [2, 10, 5]})
    got = named.lazy().group_by("max_v").agg((col("v").max() + 1).alias("b")).collect()
    assert sorted(got["b"].to_list()) == [6, 11]


def test_a_string_spec_with_a_second_column_names_its_output_as_the_engine_does():
    df = DataFrame({"k": [1, 1, 1], "x": [1, 2, 3], "y": [1, 3, 2]})
    span = (col("x").max() - col("x").min()).alias("span")
    for got in (
        df.group_by("k").agg(span, "corr:x:__dftu_agg_1__:y"),
        df.lazy().group_by("k").agg(span, "corr:x:__dftu_agg_1__:y").collect(),
    ):
        assert got.columns == ["k", "span", "__dftu_agg_1__"]
        assert got["span"].to_list() == [2]
        assert got["__dftu_agg_1__"].to_list() == [pytest.approx(0.5)]
    assert df.group_by("k").agg("quantile:x:q::0.5:2")["q"].to_list() == [2.0]
    # A field the engine reads loosely reads the same way on both paths.
    seven = DataFrame({"k": [1] * 7, "x": [1, 2, 3, 4, 5, 6, 7]})
    for spec in ("sum:x:a:b", "quantile:x:a::0.1_9:2", "quantile:x:a::0.9:1_0"):
        eager = seven.group_by("k").agg(spec)
        lazy = seven.lazy().group_by("k").agg(spec).collect()
        assert eager.to_dict() == lazy.to_dict()
    with pytest.raises(ValueError, match="NUL"):
        df.lazy().group_by("k").agg(span, "sum:x:__dftu_agg_1__\x00extra").collect()
    x = col("x")
    nul = x.sum().alias("__dftu_agg_1__\x00other")
    for grouped in (df.group_by("k"), df.lazy().group_by("k")):
        with pytest.raises(ValueError, match="NUL"):
            grouped.agg((x.max() - x.min()).alias("span"), nul)
    inf = DataFrame({"k": [1, 1], "x": [1.0, float("inf")]})
    for grouped in (inf.group_by("k"), inf.lazy().group_by("k")):
        got = grouped.agg("quantile:x:q::0:0:1")
        got = got if isinstance(got, DataFrame) else got.collect()
        assert math.isnan(got["q"].to_list()[0])


def test_string_specs_that_the_engine_names_alike_are_refused_not_overwritten():
    df = DataFrame({"k": [0, 0], "x": [1, 2], "y": [9, 10]})
    for grouped in (df.group_by("k"), df.lazy().group_by("k")):
        with pytest.raises(ValueError, match="two outputs named 'latency'"):
            grouped.agg("sum:x:latency:ms", "sum:y:latency:s")
        got = grouped.agg("count::rows", col("x").quantile(0.5))
        got = got if isinstance(got, DataFrame) else got.collect()
        assert got.to_dict() == {"k": [0], "rows": [2], "p50_x": [2.0]}
    # Ops with no expression code run beside a second column or a level.
    ops = DataFrame({"k": [0, 0, 0], "ts": [0, 1, 3], "dur": [2, 4, 8], "x": [1, 2, 4]})
    for specs in (("busy:ts:busy_us:dur",), ("bit_or:x:q", "quantile:dur:m::0.5")):
        eager = ops.group_by("k").agg(*specs).to_dict()
        assert eager == ops.lazy().group_by("k").agg(*specs).collect().to_dict()
    assert eager == {"k": [0], "q": [7], "m": [4.0]}
    with pytest.raises(ValueError, match="its own agg call"):
        df.group_by("k").agg("bit_or:x:q", (col("y") + 1).sum())
    # Only a row count leaves its column empty; "sum::z" sums the column "".
    blank = DataFrame({"k": [0, 0], "": [7, 11], "x": [1, None]})
    assert blank.group_by("k").agg("sum::z").to_dict() == {"k": [0], "z": [18]}
    got = blank.group_by("k").agg("count::rows:", col("x").quantile(0.5))
    assert got.to_dict() == {"k": [0], "rows": [2], "p50_x": [1.0]}
    with pytest.raises(ValueError, match="two outputs named 'sum'"):
        df.groupby("k")["x"].agg([col("x").sum().alias("x_sum"), col("x").max().alias("sum")])
    keyed = DataFrame({"": [0, 0], "x": [7, 11]})
    with pytest.raises(ValueError, match="is a group key"):
        keyed.lazy().group_by("").agg("sum:x:").collect()
    # The engine would cut the name at the NUL and sum x.
    with pytest.raises(ValueError):
        df.group_by("k").agg(col("x\x00").sum().alias("total"))


def test_an_aggregate_over_a_column_named_with_a_colon_reads_that_column():
    df = DataFrame({"k": [1, 1], "x": [1, 2], "x:__dftu_agg_0__": [7, 11]})
    span = (col("x:__dftu_agg_0__").max() - col("x").min()).alias("span")
    got = df.group_by("k").agg(span, "sum:x:q")
    assert got.to_dict() == {"k": [1], "span": [10], "q": [3]}
    assert df.group_by("k").agg(col("x:__dftu_agg_0__").sum())[
        "sum_x:__dftu_agg_0__"
    ].to_list() == [18]
    lazy = df.lazy().group_by("k").agg(span, "sum:x:q").collect()
    assert lazy.to_dict() == {"k": [1], "span": [10], "q": [3]}


def test_a_list_aggregate_keeps_the_names_a_computed_entry_gives():
    df = DataFrame({"k": [1, 1], "v": [1, 3]})
    got = df.groupby("k", as_index=False)["v"].agg(["max", (col("v").min() - 1).alias("v_max")])
    assert got["max"].to_list() == [3]
    assert got["v_max"].to_list() == [0]


def test_a_group_cov_refuses_a_key_named_like_its_output_columns():
    for key in ("a", "b", "value"):
        df = DataFrame({key: [10, 10, 20, 20], "v": [3, 1, 5, 8], "w": [1, 2, 3, 5]})
        for method in ("cov", "corr"):
            with pytest.raises(ValueError, match="clashes"):
                getattr(df.group_by(key), method)()


def test_a_pivot_table_keeps_a_pivot_value_named_like_its_row_column():
    data = {
        "x": ["a", "a"],
        "y": [0, 0],
        "metric": ["__dftu_pivot_row__", "other"],
        "v": [7, 8],
    }
    got = DataFrame(data).pivot_table("v", ["x", "y"], "metric")
    want = pd.DataFrame(data).pivot_table(index=["x", "y"], columns="metric", values="v")
    want = want.reset_index()
    assert got.columns == list(want.columns)
    for name in want.columns:
        assert got[name].to_list() == want[name].tolist()


def test_an_over_aggregate_keeps_a_column_named_like_its_value_column():
    data = {"k": [0, 0, 1], "v": [3, 1, 9], "__dftu_over_v__": [90, 91, 92]}
    want = pd.DataFrame(data).groupby("k")["v"].transform("sum").tolist()
    for frame, done in _both(DataFrame(data)):
        got = done(frame.with_columns(total=col("v").sum().over("k")))
        assert got["total"].to_list() == want == [4, 4, 9]
        assert got["__dftu_over_v__"].to_list() == [90, 91, 92]


def test_an_over_aggregate_keeps_a_key_named_like_its_row_column():
    data = {"__dftu_over_row__": [0, 0, 1], "v": [3, 1, 9]}
    want = pd.DataFrame(data).groupby("__dftu_over_row__")["v"].transform("sum").tolist()
    for frame, done in _both(DataFrame(data)):
        got = done(frame.with_columns(total=col("v").sum().over("__dftu_over_row__")))
        assert got["total"].to_list() == want == [4, 4, 9]
        assert got["__dftu_over_row__"].to_list() == [0, 0, 1]


def test_a_column_op_keeps_a_column_named_like_its_temporary_column():
    data = {"v": [3, 1, 9], "__dftu_cop_0__": [20, 30, 40]}
    want = (pd.DataFrame(data)["v"].cumsum() + pd.DataFrame(data)["__dftu_cop_0__"]).tolist()
    for frame, done in _both(DataFrame(data)):
        got = done(frame.with_columns(r=col("v").cum_sum() + col("__dftu_cop_0__")))
        assert got["r"].to_list() == want == [23, 34, 53]
        assert got["__dftu_cop_0__"].to_list() == [20, 30, 40]


def test_a_lazy_loc_slice_keeps_a_column_named_like_its_row_column():
    data = {"__dftu_loc_row__": [10, 11, 12], "v": [3, 1, 9]}
    got = DataFrame(data).lazy().loc[1:2].collect()
    want = pd.DataFrame(data).loc[1:2]
    assert got["v"].to_list() == want["v"].tolist() == [1, 9]
    assert got["__dftu_loc_row__"].to_list() == want["__dftu_loc_row__"].tolist() == [11, 12]


def test_an_index_merge_keeps_a_column_named_like_its_row_id_column():
    ldata = {"k": [20, 10], "__dftu_lid": [700, 800]}
    rdata = {"rk": [10, 30], "v": [3, 9]}
    got = DataFrame(ldata).merge(DataFrame(rdata).set_index("rk"), left_on="k", right_index=True)
    want = pd.DataFrame(ldata).merge(
        pd.DataFrame(rdata).set_index("rk"), left_on="k", right_index=True
    )
    assert got.columns == list(want.columns)
    for name in want.columns:
        assert got[name].to_list() == want[name].tolist()
    assert got["__dftu_lid"].to_list() == [800]


def test_an_outer_index_merge_keeps_a_column_named_like_its_sort_column():
    ldata = {"k": [20, 10], "__dftu_sk0": [700, 800]}
    rdata = {"rk": [10, 30], "v": [3, 9]}
    got = DataFrame(ldata).merge(
        DataFrame(rdata).set_index("rk"), left_on="k", right_index=True, how="outer"
    )
    assert got["k"].to_list() == [10, 20, 30]
    assert got["__dftu_sk0"].to_list() == [800, 700, None]
    if _PANDAS_23:  # pandas 2.0 does not sort the keys of an outer merge
        want = pd.DataFrame(ldata).merge(
            pd.DataFrame(rdata).set_index("rk"), left_on="k", right_index=True, how="outer"
        )
        assert got.columns == list(want.columns)
        for name in want.columns:
            assert _nan_eq(got[name].to_list(), want[name].tolist())


def test_a_resample_first_keeps_a_column_named_like_its_tick_column():
    ts = [datetime.datetime(2026, 1, 1, 12, 30), datetime.datetime(2026, 1, 1, 12)]
    data = {"ts": ts, "__dftu_tick__": [7, 8]}
    got = DataFrame(data).resample("1h", on="ts").first()
    want = pd.DataFrame(data).resample("1h", on="ts").first()
    assert isinstance(got, DataFrame)
    assert got["__dftu_tick__"].to_list() == want["__dftu_tick__"].tolist() == [8]


def test_a_resample_sum_keeps_a_column_named_like_its_bin_column():
    ts = [datetime.datetime(2026, 1, 1, 12, 30), datetime.datetime(2026, 1, 1, 12)]
    data = {"ts": ts, "__dftu_bin__": [7, 8]}
    got = DataFrame(data).resample("1h", on="ts").sum()
    want = pd.DataFrame(data).resample("1h", on="ts").sum()
    assert isinstance(got, DataFrame)
    assert got["__dftu_bin__"].to_list() == want["__dftu_bin__"].tolist() == [15]


def test_a_group_apply_refuses_a_key_named_like_its_value_column():
    frame = DataFrame({"value": [8, 8, 9], "v": [3, 1, 9]})
    with pytest.raises(ValueError, match="clashes"):
        frame.group_by("value").apply(lambda g: g["v"].max() + 1)
    with pytest.raises(ValueError, match="clashes"):
        frame.group_by("value").apply(lambda g: float(g["v"].to_list()[0]))
    with pytest.raises(ValueError, match="clashes"):
        frame.lazy().group_by("value").apply(lambda g: g["v"].max() + 1)


def test_a_label_join_keeps_columns_named_like_its_level_tags():
    right = DataFrame({"w": [10, 20], "v": [1, 2]}).set_index("v")
    pright = pd.DataFrame({"w": [10, 20], "v": [1, 2]}).set_index("v")
    for name in ("__dftu_l0", "__dftu_lid"):
        data = {name: [100, 200], "v": [1, 2]}
        got = DataFrame(data).set_index("v").join(right)
        want = pd.DataFrame(data).set_index("v").join(pright)
        assert got.columns == list(want.columns)
        for column in want.columns:
            assert got[column].to_list() == want[column].tolist()
        assert got[name].to_list() == [100, 200]
        assert got["w"].to_list() == [10, 20]


def test_an_over_keeps_a_group_key_named_like_its_value_column():
    data = {"__dftu_v__": [1, 1, 2], "v": [1, 2, 3]}
    pandas_frame = pd.DataFrame(data)
    by = pandas_frame.groupby("__dftu_v__")["v"]
    for name, want in (("sum", by.transform("sum")), ("cum_sum", by.cumsum())):
        for frame, done in _both(DataFrame(data)):
            expr = getattr(col("v"), name)().over("__dftu_v__")
            got = done(frame.with_columns(out=expr))
            assert got["out"].to_list() == want.tolist()
            assert got["__dftu_v__"].to_list() == [1, 1, 2]


def test_a_lazy_rank_over_keeps_a_column_named_like_its_row_column():
    data = {"k": [1, 1, 2], "v": [3, 1, 2], "__dftu_over_row__": [7, 8, 9]}
    eager = DataFrame(data).with_columns(r=col("v").rank().over("k"))
    got = DataFrame(data).lazy().with_columns(r=col("v").rank().over("k")).collect()
    assert got["__dftu_over_row__"].to_list() == [7, 8, 9]
    assert got["r"].to_list() == eager["r"].to_list()
    assert got["r"].to_list() == pd.DataFrame(data).groupby("k")["v"].rank().tolist()


def test_a_group_value_counts_keeps_a_column_named_count_apart_from_its_counts():
    for data, by in (
        ({"k": [1, 1, 2], "count": [5, 6, 7], "v": [1.0, 2.0, 3.0]}, "k"),
        ({"count": [1, 1, 2], "v": [1.0, 2.0, 3.0]}, "count"),
    ):
        got = DataFrame(data).groupby(by).value_counts()
        want = pd.DataFrame(data).groupby(by).value_counts()
        assert isinstance(got, Series)
        assert got.name == want.name == "count"
        assert got.to_list() == want.tolist() == [1, 1, 1]
        assert got.index_names() == list(want.index.names)
        index = got.index
        levels = [index[c] for c in index.columns] if isinstance(index, DataFrame) else [index]
        assert [lv.to_list() for lv in levels] == [
            want.index.get_level_values(i).tolist() for i in range(want.index.nlevels)
        ]
        frame = DataFrame(data)
        with pytest.raises(ValueError, match="clashes"):
            frame.group_by(by).value_counts()
        with pytest.raises(ValueError, match="clashes"):
            frame.lazy().group_by(by).value_counts()


def test_a_lazy_column_op_keeps_an_output_named_like_its_temporary_column():
    df = DataFrame({"v": [3, 1, 9], "__dftu_cop_0__": [20, 30, 40]})
    got = df.lazy().with_columns(**{"__dftu_cop_1__": col("v").cum_sum()}).collect()
    assert got["__dftu_cop_1__"].to_list() == [3, 4, 13]
    assert got["__dftu_cop_0__"].to_list() == [20, 30, 40]
    plain = DataFrame({"v": [3, 1, 9]}).lazy()
    got = plain.select(col("v").cum_sum().alias("__dftu_cop_0__")).collect()
    assert got["__dftu_cop_0__"].to_list() == [3, 4, 13]


def test_a_pivot_refuses_a_value_named_like_its_index_column():
    one = DataFrame({"x": ["a", "b"], "metric": ["x", "other"], "v": [7, 8]})
    two = DataFrame({"x": ["a", "a"], "y": [0, 0], "metric": ["x", "other"], "v": [7, 8]})
    calls = (
        lambda: one.pivot("x", "metric", "v"),
        lambda: one.lazy().pivot("x", "metric", "v").collect(),
        lambda: one.pivot_table("v", "x", "metric"),
        lambda: one.pivot_table("v", "x", "metric", aggfunc="median"),
        lambda: two.pivot_table("v", ["x", "y"], "metric", aggfunc="mean"),
    )
    for call in calls:
        with pytest.raises(ValueError, match="clashes"):
            call()


def test_a_pandas_group_apply_keeps_a_key_named_value():
    data = {"value": [8, 8, 9], "v": [3, 1, 9]}
    want = pd.DataFrame(data).groupby("value").apply(lambda g: g["v"].max() + 1)
    got = DataFrame(data).groupby("value").apply(lambda g: g["v"].max() + 1)
    assert isinstance(got, Series)
    assert got.name is None
    assert got.to_list() == want.tolist() == [4, 10]
    assert got.index.to_list() == want.index.tolist()
    got = DataFrame(data).groupby("value").apply(lambda g: g["v"].max())
    assert got.to_list() == [3, 9]
    got = DataFrame(data).groupby("value").apply(lambda g: float(g["v"].to_list()[0]))
    assert got.to_list() == [3.0, 9.0]


def test_a_list_aggregate_keeps_its_hidden_names_apart_from_the_stripped_names():
    df = DataFrame({"k": [1, 1], "v": [1, 3]})
    got = df.groupby("k", as_index=False)["v"].agg(
        [col("v").max().alias("v___dftu_agg_0__"), (col("v").min() - 1).alias("delta")]
    )
    assert got["__dftu_agg_0__"].to_list() == [3]
    assert got["delta"].to_list() == [0]


def test_a_pivot_table_keeps_a_bytes_pivot_value_named_like_its_row_column():
    df = DataFrame({"x": ["a"], "y": [0], "metric": [b"__dftu_pivot_row__"], "v": [7]})
    got = df.pivot_table("v", ["x", "y"], "metric")
    assert got["__dftu_pivot_row__"].to_list() == [7]
    assert got["x"].to_list() == ["a"]


def test_a_pivot_table_retry_keeps_off_the_input_columns():
    row = "__dftu_pivot_row__"
    one = DataFrame({"x": ["a"], "y": [42], "metric": [row], row + "_": [7]})
    assert one.pivot_table(row + "_", ["x", "y"], "metric").to_dict() == {
        "x": ["a"],
        "y": [42],
        row: [7],
    }
    key = DataFrame({"x": ["a"], row + "_": [5], "metric": [row], "v": [7]})
    assert key.pivot_table("v", ["x", row + "_"], "metric").to_dict() == {
        "x": ["a"],
        row + "_": [5],
        row: [7],
    }
    on = DataFrame({"x": ["a"], "y": [0], row + "_": [row], "v": [7]})
    assert on.pivot_table("v", ["x", "y"], row + "_").to_dict() == {"x": ["a"], "y": [0], row: [7]}


def test_a_pivot_names_two_close_floats_apart():
    df = DataFrame({"x": ["a", "a"], "on": [1.0000001, 1.0000002], "v": [7, 8]})
    want = {"x": ["a"], "1.0000001": [7], "1.0000002": [8]}
    assert df.pivot("x", "on", "v").to_dict() == want
    assert df.lazy().pivot("x", "on", "v").collect().to_dict() == want


def test_a_pivot_keys_negative_zero_as_zero():
    for data in (
        {"x": ["a", "b"], "on": [-0.0, 0.0], "v": [7, 8]},
        {"x": ["a", "a"], "on": [0.0, -0.0], "v": [7, 8]},
    ):
        df = DataFrame(data)
        want = pd.DataFrame(data).pivot_table("v", "x", "on", aggfunc="first").reset_index()
        for got in (df.pivot("x", "on", "v"), df.lazy().pivot("x", "on", "v").collect()):
            assert got["x"].to_list() == want["x"].tolist()
            assert got[got.columns[1]].to_list() == want[want.columns[1]].tolist()


@pytest.mark.parametrize("dtype", ["float16", "float32", "float64"])
@pytest.mark.parametrize("values", [[-0.0, 0.0], [1.0, 2.0]])
def test_a_lazy_pivot_finds_the_cells_of_every_float_width(dtype, values):
    on = Series.from_numpy(np.array(values, dtype=dtype))
    df = DataFrame({"x": ["a", "b"], "on": on, "v": [7, 8]})
    want = df.pivot("x", "on", "v").to_dict()
    assert df.lazy().pivot("x", "on", "v").collect().to_dict() == want
    cells = [v for name, column in want.items() if name != "x" for v in column if v is not None]
    assert sorted(cells) == [7, 8]


_KEY_TYPES = ["int8", "int16", "int32", "int64", "uint8", "uint16", "uint32"]


@pytest.mark.parametrize("dtype", [*_KEY_TYPES, "float16", "float32", "float64"])
def test_a_group_by_keeps_the_key_type(dtype):
    key = np.array([1, 2, 1], dtype=dtype)
    df = DataFrame({"k": Series.from_numpy(key), "v": [1, 2, 3]})
    for frame, run in _both(df):
        got = run(frame.group_by("k").agg(col("v").sum().alias("s")))
        assert got["k"].dtype == df["k"].dtype
        assert sorted(zip(got["k"].to_list(), got["s"].to_list())) == [(1, 4), (2, 2)]
        assert run(frame.group_by("k").transform("mean"))["v"].to_list() == [2.0, 2.0, 2.0]
        applied = run(frame.group_by("k").apply(lambda g: g["v"] - g["v"].mean()))
        values = applied.to_list() if isinstance(applied, Series) else applied["value"].to_list()
        assert values == [-1.0, 0.0, 1.0]


@pytest.mark.parametrize("dtype", [*_KEY_TYPES, "float16", "float32", "float64"])
def test_an_over_aggregate_groups_by_every_key_width(dtype):
    key = np.array([1, 2, 1], dtype=dtype)
    df = DataFrame({"k": Series.from_numpy(key), "v": [1, 2, 3]})
    for frame, run in _both(df):
        got = run(frame.with_columns(t=col("v").sum().over("k"), u=(col("v") * 2).sum().over("k")))
        assert got.columns == ["k", "v", "t", "u"]
        assert got["k"].dtype == df["k"].dtype
        assert got["t"].to_list() == [4, 2, 4]
        assert got["u"].to_list() == [8, 4, 8]


def test_an_over_aggregate_groups_a_null_narrow_key():
    key = Series.from_arrow(pa.array([1, None, 1, None], type=pa.int8()))
    df = DataFrame({"k": key, "v": [1, 2, 3, 4]})
    for frame, run in _both(df):
        assert run(frame.with_columns(t=col("v").sum().over("k")))["t"].to_list() == [4, 6, 4, 6]


def test_a_lazy_pivot_keys_every_nan_as_one_value():
    payload = np.array([0x7FC00123], dtype=np.uint32).view(np.float32)[0]
    on = np.array([payload, np.float32(1.5), -np.float32("nan")], dtype=np.float32)
    df = DataFrame({"x": ["a", "b", "b"], "on": Series.from_numpy(on), "v": [7, 8, 9]})
    want = df.pivot("x", "on", "v").to_dict()
    assert want["nan"] == [7, 9]
    assert df.lazy().pivot("x", "on", "v").collect().to_dict() == want


def test_a_lazy_pivot_of_only_null_values_gives_the_index_alone():
    on = Series.from_arrow(pa.array([None, None], type=pa.string()))
    df = DataFrame({"x": ["a", "b"], "on": on, "v": [7, 9]})
    assert df.pivot("x", "on", "v").to_dict() == {"x": ["a", "b"]}
    assert df.lazy().pivot("x", "on", "v").collect().to_dict() == {"x": ["a", "b"]}


def _pivot_shape(frame, agg):
    out = frame.pivot("x", "on", "v", agg)
    return out.to_dict(), [out[c].dtype for c in out.columns]


@pytest.mark.parametrize("agg", ["first", "last", "sum", "mean", "count", "max"])
@pytest.mark.parametrize(
    "index",
    [pa.nulls(2, pa.int8()), pa.nulls(2, pa.string()), pa.array([1, 2], pa.int8())],
    ids=["null-int8", "null-string", "int8"],
)
@pytest.mark.parametrize("on", [[None, None], ["a", "b"]], ids=["null-on", "on"])
def test_a_lazy_pivot_gives_the_eager_columns_and_types(index, on, agg):
    df = DataFrame(
        {
            "x": Series.from_arrow(index),
            "on": on,
            "v": Series.from_arrow(pa.array([7, 9], pa.int32())),
        }
    )
    lazy = df.lazy().pivot("x", "on", "v", agg).collect()
    assert (lazy.to_dict(), [lazy[c].dtype for c in lazy.columns]) == _pivot_shape(df, agg)


def test_a_lazy_pivot_of_no_rows_gives_the_index_alone():
    df = DataFrame(
        {
            "x": Series.from_arrow(pa.array([], pa.int8())),
            "on": Series.from_arrow(pa.array([], pa.string())),
            "v": Series.from_arrow(pa.array([], pa.int32())),
        }
    )
    lazy = df.lazy().pivot("x", "on", "v").collect()
    assert (lazy.to_dict(), [lazy[c].dtype for c in lazy.columns]) == _pivot_shape(df, "first")


@pytest.mark.parametrize("column", ["x", "on", "v"])
def test_a_lazy_pivot_of_no_rows_keeps_a_large_string_column(column):
    types = {"x": pa.string(), "on": pa.string(), "v": pa.int32()}
    types[column] = pa.large_string()
    df = DataFrame({c: Series.from_arrow(pa.array([], t)) for c, t in types.items()})
    lazy = df.lazy().pivot("x", "on", "v").collect()
    assert (lazy.to_dict(), [lazy[c].dtype for c in lazy.columns]) == _pivot_shape(df, "first")


def _no_rows(column, dtype):
    types = {"x": pa.string(), "on": pa.string(), "v": pa.int32()}
    types[column] = dtype
    return DataFrame({c: Series.from_arrow(pa.array([], t)) for c, t in types.items()})


def test_a_lazy_pivot_of_no_rows_takes_a_list_value_column():
    df = _no_rows("v", pa.list_(pa.int64()))
    assert df.lazy().pivot("x", "on", "v").collect().to_dict() == {"x": []}


@pytest.mark.parametrize("column", ["x", "on", "v"])
def test_a_lazy_pivot_of_no_rows_takes_a_fixed_size_binary_column(column):
    df = _no_rows(column, pa.binary(3))
    lazy = df.lazy().pivot("x", "on", "v").collect()
    assert (lazy.to_dict(), [lazy[c].dtype for c in lazy.columns]) == _pivot_shape(df, "first")


@pytest.mark.parametrize("dtype", [pa.binary(3), pa.binary(), pa.large_string()])
def test_a_lazy_join_of_no_matches_keeps_its_typed_columns(dtype):
    left = DataFrame({"k": [1], "v": Series.from_arrow(pa.array([b"abc"], pa.binary(3)))})
    right = DataFrame({"k": [2], "w": Series.from_arrow(pa.array([None], dtype))})
    eager = left.join(right, on="k")
    lazy = left.lazy().join(right.lazy(), on="k").collect()
    assert lazy.to_dict() == eager.to_dict() == {"k": [], "v": [], "w": []}
    assert [lazy[c].dtype for c in lazy.columns] == [eager[c].dtype for c in eager.columns]


def test_a_lazy_pivot_of_no_rows_refuses_a_list_on_column_as_eager_does():
    df = _no_rows("on", pa.list_(pa.int64()))
    with pytest.raises(DFTUtilsValueError):
        df.pivot("x", "on", "v")
    with pytest.raises(DFTUtilsError):
        df.lazy().pivot("x", "on", "v").collect()


@pytest.mark.parametrize(
    "keys",
    [
        pa.array([None, b"bb", b"aa"], pa.binary(2)),
        pa.array([None, decimal.Decimal("2.0"), decimal.Decimal("1.0")], pa.decimal128(4, 1)),
    ],
    ids=["fixed-binary", "decimal"],
)
def test_a_group_keeps_the_keys_after_a_null_fixed_width_key(keys):
    df = DataFrame({"k": Series.from_arrow(keys), "v": [20, 21, -71]})
    for frame, run in _both(df):
        got = run(frame.group_by("k", dropna=True).filter(lambda g: g["v"].sum() > 0))
        assert got["v"].to_list() == [21]
        sums = run(frame.group_by("k", dropna=False).agg(col("v").sum().alias("s")))
        assert sorted(sums["s"].to_list()) == [-71, 20, 21]


@pytest.mark.parametrize("agg", ["first", "last"])
def test_a_lazy_pivot_takes_a_null_cell_as_eager_does(agg):
    df = DataFrame({"x": [1, 1, 1, 2], "on": ["a"] * 4, "v": [None, 7, None, 5]})
    lazy = df.lazy().pivot("x", "on", "v", agg).collect()
    assert (
        lazy.to_dict() == df.pivot("x", "on", "v", agg).to_dict() == {"x": [1, 2], "a": [None, 5]}
    )


def test_a_lazy_pivot_keeps_a_decimal_first_value():
    v = Series.from_arrow(pa.array([decimal.Decimal("2.00")], pa.decimal128(6, 2)))
    df = DataFrame({"x": [1], "on": ["a"], "v": v})
    lazy = df.lazy().pivot("x", "on", "v").collect()
    assert lazy["a"].dtype == df["v"].dtype
    assert lazy.to_dict() == df.pivot("x", "on", "v").to_dict()


@pytest.mark.parametrize("dropna", [True, False])
def test_a_lazy_group_keeps_its_null_key_rows_as_eager_does(dropna):
    df = DataFrame({"k": [1, None, 1, None], "v": [10, 20, 70, 100]})

    def forms(frame):
        g = frame.group_by("k", dropna=dropna)
        return (
            g.transform("mean"),
            g.apply(lambda x: x["v"] - x["v"].mean()),
            g.filter(lambda x: x["v"].sum() > 0),
        )

    for eager, lazy in zip(forms(df), forms(df.lazy())):
        got = lazy.collect()
        if isinstance(eager, Series):
            assert got["value"].to_list() == eager.to_list()
        else:
            assert got.to_dict() == eager.to_dict()


def test_a_lazy_pivot_joins_back_on_a_narrow_index():
    x = Series.from_arrow(pa.array([1, 2], pa.int8()))
    df = DataFrame({"x": x, "on": ["a", "b"], "v": [7, 9]})
    wide = df.lazy().pivot("x", "on", "v").collect()
    assert df.join(wide, on="x")["a"].to_list() == [7, None]


def test_a_group_apply_keeps_its_hidden_columns_apart_from_frame_columns():
    df = DataFrame({"k": [1, 1, 2], "v": [2, 10, 5], "__dftu_agg_0__": [7, 7, 7]})
    for frame in (df, df.lazy()):
        got = frame.group_by("k").apply(lambda g: g["v"] - g["v"].mean())
        got = got.collect() if hasattr(got, "collect") else got
        values = got.to_list() if isinstance(got, Series) else got["value"].to_list()
        assert values == [-4.0, 4.0, 0.0]


def _clash(extra):
    return DataFrame({"k": [1, 1, 2], "v": [2, 10, 5], **extra})


def _both(frame):
    """The frame as it is and as a lazy plan, with a collect for each."""
    return ((frame, lambda x: x), (frame.lazy(), lambda x: x.collect()))


def test_a_group_transform_keeps_a_column_named_like_its_temporary_value():
    for frame, done in _both(_clash({"__dftu_t_v__": [100] * 3})):
        got = done(frame.group_by("k").transform("mean"))
        assert got["v"].to_list() == [6.0, 6.0, 5.0]
        assert got["__dftu_t_v__"].to_list() == [100.0, 100.0, 100.0]


def test_a_group_transform_keeps_a_column_named_like_its_row_column():
    for frame, done in _both(_clash({"__dftu_row__": [7, 8, 9]})):
        got = done(frame.group_by("k").transform("mean"))
        assert got["__dftu_row__"].to_list() == [7.5, 7.5, 9.0]


def test_a_group_apply_keeps_a_column_named_like_its_row_column():
    for frame, done in _both(_clash({"__dftu_row__": [7, 8, 9]})):
        got = done(
            frame.group_by("k").apply(lambda g: g["__dftu_row__"] - g["__dftu_row__"].mean())
        )
        values = got.to_list() if isinstance(got, Series) else got["value"].to_list()
        assert values == [-0.5, 0.5, 0.0]


def test_a_lazy_group_filter_keeps_a_column_named_like_its_row_column():
    frame = _clash({"__dftu_row__": [7, 8, 9]})
    for f in (frame, frame.lazy()):
        got = f.group_by("k").filter(lambda g: g["v"].sum() > 3)
        got = got.collect() if hasattr(got, "collect") else got
        assert got["__dftu_row__"].to_list() == [7, 8, 9]


def test_a_group_take_keeps_a_column_named_like_its_row_column():
    for frame, done in _both(_clash({"__dftu_group_row__": [7, 8, 9]})):
        got = done(frame.group_by("k").take([0]))
        assert got["__dftu_group_row__"].to_list() == [7, 9]


def test_a_group_sample_keeps_columns_named_like_its_row_and_hash_columns():
    extra = {"__dftu_hash__": [7, 8, 9], "__dftu_group_row__": [4, 5, 6]}
    for frame, done in _both(_clash(extra)):
        got = done(frame.group_by("k").sample(1))
        rows = list(zip(got["k"].to_list(), got["__dftu_hash__"].to_list()))
        assert [r for r in rows if r[0] == 2] == [(2, 9)]
        assert len(rows) == 2
        assert dict(rows)[1] in (7, 8)
        assert got["__dftu_group_row__"].to_list() == [
            {7: 4, 8: 5}[h] if k == 1 else 6 for k, h in rows
        ]


def test_a_lazy_gather_every_keeps_a_column_named_like_its_row_column():
    lazy = _clash({"__dftu_row__": [7, 8, 9]}).lazy()
    got = lazy.gather_every(2).collect()
    assert got["k"].to_list() == [1, 2]
    assert got["v"].to_list() == [2, 5]
    assert got["__dftu_row__"].to_list() == [7, 9]


def test_a_group_sem_keeps_a_column_named_like_its_count_column():
    frame = _clash({"__dftu_n_v__": [2.0, 4.0, 5.0]})
    for f, done in _both(frame):
        got = done(f.group_by("k").sem())
        assert got["__dftu_n_v__"].to_list() == [1.0, None]


def test_a_group_corrwith_keeps_a_column_named_like_its_temporary_columns():
    other = [1.0, 5.0, 2.0]
    for name in (
        "__dftu_x_v__",
        "__dftu_with_v__",
        "__dftu_n_v__",
        "__dftu_vx_v__",
        "__dftu_vy_v__",
    ):
        extra = [9.0, 1.0, 4.0]
        df = DataFrame({"k": [1, 1, 1], "v": [2.0, 10.0, 5.0], name: extra})
        got = df.group_by("k").corrwith(Series(other))
        assert got["v"].to_list()[0] == pytest.approx(np.corrcoef([2.0, 10.0, 5.0], other)[0, 1])
        assert got[name].to_list()[0] == pytest.approx(np.corrcoef(extra, other)[0, 1])
    assert got[name].to_list()[0] == pytest.approx(-0.911, abs=1e-3)


def test_a_group_monotonic_check_takes_a_key_named_like_its_temporary_column():
    for key in ("__dftu_mono_v__", "__dftu_mono_bad__", "__dftu_rows__", "__dftu_bad__"):
        df = DataFrame({key: [1, 1, 2], "v": [5, 2, 9]})
        got = df.groupby(key)["v"].is_monotonic_increasing
        want = df.to_pandas().groupby(key)["v"].is_monotonic_increasing
        assert got[key].to_list() == list(want.index)
        assert got["v"].to_list() == list(want.values)


def test_a_group_shift_with_a_fill_keeps_a_column_named_like_its_position_column():
    df = _clash({"__dftu_pos__": [7, 8, 9]})
    got = df.group_by("k").shift(1, fill_value=0)
    want = df.to_pandas().groupby("k").shift(1, fill_value=0)
    assert got["__dftu_pos__"].to_list() == want["__dftu_pos__"].to_list() == [0, 7, 0]
    assert got["v"].to_list() == [0, 2, 0]


def test_a_group_unique_takes_a_key_named_like_its_count_column():
    df = DataFrame({"__dftu_n__": [1, 1, 2], "v": [5, 2, 9]})
    got = df.groupby("__dftu_n__")["v"].unique()
    assert got["__dftu_n__"].to_list() == [1, 2]
    assert got["v"].to_list() == [[5, 2], [9]]


def test_a_group_cov_keeps_two_pairs_whose_temporary_names_would_meet():
    df = DataFrame(
        {
            "k": [1, 1, 1, 2, 2, 2],
            "p": [1.0, 2.0, 4.0, 1.0, 5.0, 2.0],
            "q__r": [2.0, 1.0, 3.0, 1.0, 3.0, 9.0],
            "p__q": [3.0, 1.0, 8.0, 2.0, 2.0, 7.0],
            "r": [5.0, 3.0, 1.0, 4.0, 9.0, 2.0],
        }
    )
    got = df.group_by("k").cov()
    want = df.to_pandas().groupby("k").cov()
    rows = {(k, a, b): v for k, a, b, v in got.to_pandas().itertuples(index=False)}
    assert len(rows) == want.size
    for key, v in want.stack().to_dict().items():
        assert rows[key] == pytest.approx(v)


def test_a_group_idxmax_keeps_a_column_named_like_its_position_column():
    df = _clash({"__dftu_pos__": [8, 7, 9]})
    for frame, done in _both(df):
        got = done(frame.group_by("k").idxmax())
        assert got["v"].to_list() == [1, 2]
        assert got["__dftu_pos__"].to_list() == [0, 2]


def test_a_pivot_table_keeps_a_column_named_like_its_row_column():
    df = DataFrame(
        {
            "__dftu_pivot_row__": ["a", "a", "b", "b"],
            "r": ["u", "u", "u", "v"],
            "c": ["x", "y", "x", "y"],
            "v": [1, 2, 3, 4],
        }
    )
    got = df.pivot_table("v", ["__dftu_pivot_row__", "r"], "c")
    want = (
        df.to_pandas()
        .pivot_table(index=["__dftu_pivot_row__", "r"], columns="c", values="v", aggfunc="first")
        .reset_index()
    )
    assert got["__dftu_pivot_row__"].to_list() == want["__dftu_pivot_row__"].to_list()
    assert got["x"].to_list()[0] == 1
    assert got["y"].to_list()[0] == 2


def _frame_with(name):
    return DataFrame({"k": [2, 1, 2, 1], "v": [3, 10, 8, 4], name: [7, 8, 9, 6]})


def test_a_pandas_group_take_keeps_a_column_named_like_its_row_column():
    df = _frame_with("__dftu_group_row__")
    got = df.groupby("k").take([0])
    want = df.to_pandas().groupby("k").take([0])
    assert got["__dftu_group_row__"].to_list() == want["__dftu_group_row__"].to_list() == [8, 7]
    assert got["v"].to_list() == want["v"].to_list()


def test_a_pandas_group_nlargest_takes_a_key_and_a_value_named_like_its_row_column():
    name = "__dftu_group_row__"
    df = DataFrame({name: [2, 1, 2, 1], "v": [3, 10, 8, 4]})
    got = df.groupby(name)["v"].nlargest(1)
    want = df.to_pandas().groupby(name)["v"].nlargest(1)
    assert got.to_list() == want.tolist()
    df = DataFrame({"k": [2, 1, 2, 1], name: [3, 10, 8, 4]})
    got = df.groupby("k")[name].nlargest(1)
    want = df.to_pandas().groupby("k")[name].nlargest(1)
    assert got.to_list() == want.tolist()


def test_a_pandas_group_apply_over_rows_takes_a_key_named_like_its_row_column():
    name = "__dftu_group_row__"
    df = DataFrame({name: [2, 1, 2, 1], "v": [3, 10, 8, 4]})
    got = df.groupby(name).apply(lambda g: g["v"] - g["v"].mean())
    assert isinstance(got, Series)
    assert got.to_list() == [3.0, -3.0, -2.5, 2.5]
    if _PANDAS_23:  # pandas 2.0 names this result ['v'] and refuses it
        want = df.to_pandas().groupby(name)[["v"]].apply(lambda g: g["v"] - g["v"].mean())
        assert got.to_list() == want.to_numpy().ravel().tolist()


def test_a_pandas_group_take_without_sorting_keeps_a_column_named_like_its_first_column():
    df = _frame_with("__dftu_group_first__")
    got = df.groupby("k", sort=False).take([0, 1])
    want = df.to_pandas().groupby("k", sort=False).take([0, 1])
    assert got["__dftu_group_first__"].to_list() == want["__dftu_group_first__"].to_list()
    assert got["v"].to_list() == want["v"].to_list()


def test_a_pandas_group_nlargest_without_sorting_takes_a_key_and_a_value_named_like_its_first_column():
    name = "__dftu_group_first__"
    df = DataFrame({name: [2, 1, 2, 1], "v": [3, 10, 8, 4]})
    got = df.groupby(name, sort=False)["v"].nlargest(2)
    want = df.to_pandas().groupby(name, sort=False)["v"].nlargest(2)
    assert got.to_list() == want.tolist()
    df = DataFrame({"k": [2, 1, 2, 1], name: [3, 10, 8, 4]})
    got = df.groupby("k", sort=False)[name].nlargest(2)
    want = df.to_pandas().groupby("k", sort=False)[name].nlargest(2)
    assert got.to_list() == want.tolist()


def test_a_pandas_group_take_keeps_a_column_named_like_its_order_column():
    df = _frame_with("__dftu_group_ord__")
    got = df.groupby("k").take([1, 0])
    want = df.to_pandas().groupby("k").take([1, 0])
    assert got["__dftu_group_ord__"].to_list() == want["__dftu_group_ord__"].to_list()
    assert got["v"].to_list() == want["v"].to_list()


def test_a_pandas_group_nlargest_takes_a_key_named_like_its_rank_column():
    name = "__dftu_rank__"
    df = DataFrame({name: [2, 1, 2, 1], "v": [3, 10, 8, 4]})
    got = df.groupby(name)["v"].nlargest(1)
    want = df.to_pandas().groupby(name)["v"].nlargest(1)
    assert got.to_list() == want.tolist()


def test_a_pandas_group_apply_to_a_series_takes_a_key_named_like_its_value_column():
    name = "__dftu_group_value__"
    df = DataFrame({name: [2, 1, 2, 1], "v": [3, 10, 8, 4]})
    got = df.groupby(name).apply(lambda g: Series.from_list([x * 2 for x in g["v"].to_list()]))
    assert isinstance(got, Series)
    assert got.to_list() == [20, 8, 6, 16]
    if _PANDAS_23:  # pandas 2.0 names this result ['v'] and refuses it
        want = df.to_pandas().groupby(name)[["v"]].apply(lambda g: g["v"] * 2)
        assert got.to_list() == want.to_numpy().ravel().tolist()


def test_map_skips_keys_no_value_of_the_dtype_equals():
    pa = pytest.importorskip("pyarrow")
    assert Series(["1", "a"]).map({1: "ONE", "a": "A"}).to_list() == [None, "A"]
    assert Series(["a", "b"]).map({(1, 2): "T", "a": "A"}).to_list() == ["A", None]
    assert Series([1.0, 2.0]).map({10**400: "BIG", 1.0: "A"}).to_list() == ["A", None]
    f32 = Series(pa.array([float(2**24), 1.0], type=pa.float32()))
    assert f32.map({2**24 + 1: "BAD", 1: "OK", 1e300: "X"}).to_list() == [None, "OK"]


def test_abs_of_a_bool_column_everywhere():
    assert Series([True, False]).abs().to_list() == [True, False]
    assert DataFrame({"b": [True, False]}).abs()["b"].to_list() == [True, False]


def test_list_agg_keeps_a_key_that_starts_with_the_column_name():
    df = DataFrame({"a_id": [1, 1, 2], "a": [1, 2, 4]})
    got = df.groupby("a_id", as_index=False)["a"].agg(["nunique", "median"]).to_pandas()
    want = df.to_pandas().groupby("a_id", as_index=False)["a"].agg(["nunique", "median"])
    assert list(got.columns) == list(want.columns)


def test_median_above_the_parallel_size_with_far_ranks():
    # Two clusters of distinct values: the two middle ranks sit in buckets
    # with empty buckets between them, and no bucket holds a quarter of them.
    data = list(range(200_000)) + [10**9] * 50_000 + list(range(10**9 + 1, 10**9 + 150_001))
    s = Series(data)
    want = pd.Series(data).median()
    assert s.median() == want
    assert s.quantile(0.5, interpolation="midpoint") == want
    assert DataFrame({"k": [0] * len(data), "v": data}).groupby("k").median()["v"].to_list() == [
        want
    ]


def test_floor_division_by_a_float_zero_and_on_uint64_match_numpy():
    pa = pytest.importorskip("pyarrow")
    df = DataFrame({"x": [1.0, -1.0, 0.0], "y": [0.0, 0.0, 0.0]})
    with np.errstate(all="ignore"):
        assert _nan_eq(df.eval("x // y").to_list(), np.floor_divide([1.0, -1.0, 0.0], 0.0).tolist())
        # pandas gives NaN, its missing value, which is null here.
        assert df.eval("x % y").to_list() == [None, None, None]
    big = [2**64 - 1, 2**63, 7]
    u = DataFrame.from_arrow(pa.table({"u": pa.array(big, pa.uint64())}))
    a = np.array(big, dtype=np.uint64)
    assert u.eval("u // 2").to_list() == (a // 2).tolist()
    assert u.eval("u % 3").to_list() == (a % 3).tolist()


def test_rolling_median_of_wide_values():
    s = Series([-1e308, 1e308])
    assert (
        s.rolling_median(2).to_list()[-1]
        == pd.Series([-1e308, 1e308]).rolling(2).median().tolist()[-1]
    )


def test_a_key_named_size_keeps_its_values():
    data = {"size": [9, 9, 8], "v": [2, 3, 4]}
    want = pd.DataFrame(data).groupby("size")
    got = DataFrame(data).groupby("size")
    assert got.size().to_pandas().to_dict() == want.size().to_dict()
    assert (
        got.agg(distinct=("v", "nunique")).to_pandas().to_dict()
        == want.agg(distinct=("v", "nunique")).to_dict()
    )
    with pytest.raises(ValueError, match="cannot insert size"):
        DataFrame(data).groupby("size", as_index=False).size()


def test_a_list_agg_named_as_a_key_is_refused():
    data = {"sum": [1, 1, 2], "v": [2, 3, 4]}
    with pytest.raises(ValueError, match="cannot insert sum"):
        pd.DataFrame(data).groupby("sum", as_index=False)["v"].agg(["sum", "median"])
    for as_index in (True, False):
        with pytest.raises(ValueError, match="cannot insert sum"):
            DataFrame(data).groupby("sum", as_index=as_index)["v"].agg(["sum", "median"])


def test_reverse_uint64_floordiv_and_mod_stay_exact():
    pa = pytest.importorskip("pyarrow")
    big = 2**53
    s = Series(pa.array([big, 3, 0], type=pa.uint64()))
    want = np.array([big + 1], dtype=np.uint64) % np.array([big, 3], dtype=np.uint64)
    got = (big + 1) % s
    assert got.dtype == DType.UINT64
    # An integer zero divisor gives 0, as numpy and pandas' nullable arrays do.
    assert got.to_list() == [int(want[0]), int(want[1]), 0]
    assert ((big + 1) // s).to_list() == [1, (big + 1) // 3, 0]


@pytest.mark.parametrize("dtype", ["int8", "int32", "int64", "uint8", "uint64"])
@pytest.mark.parametrize("op", [operator.floordiv, operator.mod])
def test_an_integer_series_by_a_zero_is_zero_as_numpy(dtype, op):
    x = np.array([7, 9, 5, 0], dtype=dtype)
    y = np.array([0, 2, 0, 3], dtype=dtype)
    a, b = Series.from_pandas(pd.Series(x)), Series.from_pandas(pd.Series(y))
    name = "floordiv" if op is operator.floordiv else "mod"
    with np.errstate(all="ignore"):
        cases = [
            (op(a, b), op(x, y)),
            (getattr(a, name)(b), op(x, y)),
            (op(a, 0), op(x, np.array(0, dtype=dtype))),
            (getattr(a, name)(0), op(x, np.array(0, dtype=dtype))),
            (op(5, b), op(np.array(5, dtype=dtype), y)),
            (getattr(b, "r" + name)(5), op(np.array(5, dtype=dtype), y)),
        ]
    for got, want in cases:
        assert got.to_list() == want.tolist()
        assert got.dtype.name.lower() == str(want.dtype)
    nullable = op(
        pd.array(x, dtype=dtype.capitalize().replace("Ui", "UI")),
        pd.array(y, dtype=dtype.capitalize().replace("Ui", "UI")),
    )
    assert op(a, b).to_list() == list(nullable)


def test_map_matches_float16_keys():
    pa = pytest.importorskip("pyarrow")
    s = Series(pa.array(np.array([1.0, 1.5], dtype=np.float16)))
    assert s.map({1.0: "hit", 1.5: "half"}).to_list() == ["hit", "half"]
    assert s.map({1.0001: "near"}).to_list() == [None, None]


def test_abs_of_a_filtered_bool_keeps_its_encoding():
    s = Series([True, False, True]).filter(Series([True, False, True]))
    assert s.encoding == 3
    out = abs(s)
    assert out.encoding == 3
    assert out.to_list() == [True, True]


def test_describe_keeps_a_key_that_starts_with_the_column_name():
    data = {"a_id": [1, 1, 2], "a": [1, 2, 4]}
    out = DataFrame(data).groupby("a_id", as_index=False)["a"].describe()
    assert out.columns[0] == "a_id"
    assert out["a_id"].to_list() == [1, 2]


def test_map_matches_numpy_scalar_keys():
    ints = Series([1, 2])
    assert ints.map({np.int64(1): "A"}).to_list() == ["A", None]
    f32 = Series([1.5, 2.0], dtype="float32")
    assert f32.map({np.float32(1.5): "A"}).to_list() == ["A", None]


def test_lazy_group_by_refuses_an_aggregate_named_as_a_key():
    from dftracer.utils import col

    lf = DataFrame({"g": [1, 1, 2], "v": [1, 2, 4]}).lazy()
    with pytest.raises(DFTUtilsError, match="is a group key"):
        lf.group_by("g").agg(col("v").sum().alias("g")).collect()


def test_explode_gives_one_missing_value_for_a_null_list_with_items_under_it():
    pa = pytest.importorskip("pyarrow")
    arr = pa.ListArray.from_arrays([0, 1, 2], [math.inf, 1.0], mask=pa.array([True, False]))
    s = Series(arr)
    assert s.to_list() == [None, [1.0]]
    out = s.explode().to_list()
    assert len(out) == 2
    assert out[0] is None
    assert out[1] == 1.0
    frame = DataFrame({"k": [1, 2], "l": s})
    assert frame.explode("l")["k"].to_list() == [1, 2]
    assert frame.explode("l")["l"].to_list() == [None, 1.0]


def test_grouped_expression_quantile_is_numpy_quantile_of_each_group():
    from dftracer.utils import col

    rng = np.random.default_rng(1)
    keys, vals = [], []
    for g in range(3000):
        v = list(rng.uniform(0, 100, int(rng.integers(1, 6))))
        r = rng.random()
        if r < 0.1:
            v.append(math.inf)
        elif r < 0.2:
            v.insert(0, -math.inf)
        elif r < 0.25:
            v += [math.inf, -math.inf]
        keys += [g] * len(v)
        vals += v
    df = DataFrame({"k": keys, "v": vals})
    groups = pd.Series(vals).groupby(keys)
    for q, how in ((0.95, "linear"), (0.5, "linear"), (0.3, "midpoint")):
        out = df.group_by(["k"]).agg(col("v").quantile(q, how).alias("v")).sort("k")
        with np.errstate(invalid="ignore"):
            want = [float(np.quantile(g.to_numpy(), q, method=how)) for _, g in groups]
        assert _nan_eq(out["v"].to_list(), want)
    p95 = df.lazy().group_by("k").agg(col("v").percentile(95)).collect().sort("k")
    with np.errstate(invalid="ignore"):
        want = [float(np.quantile(g.to_numpy(), 0.95)) for _, g in groups]
    assert _nan_eq(p95["p95_v"].to_list(), want)
    # GroupBy.quantile keeps pandas' group formula: [95.7, inf] is inf there.
    two = DataFrame({"k": [1, 1], "v": [95.7, math.inf]})
    assert two.groupby("k").quantile(0.95)["v"].to_list() == [math.inf]
    assert math.isnan(two.group_by(["k"]).agg(col("v").quantile(0.95, "linear").alias("v"))["v"][0])


def test_eval_text_compare_isin_none_and_mixed_lists_match_pandas():
    data = {"a": ["x", None, "y"], "b": ["x", None, "z"], "n": [1, 2, 3]}
    # The reference is pandas on nullable dtypes, whatever text dtype the pandas version picks.
    p = pd.DataFrame(data).astype({"a": "string", "b": "string", "n": "Int64"})
    df = DataFrame(data)
    for expr in (
        "a == 'x'",
        "a != 'x'",
        "a == b",
        "a != b",
        "a < 'y'",
        "a.isin(['x', None])",
        "~a.isin(['x', None])",
        "a.isin(['x', 1])",
        "n.isin([1, 'x'])",
        "a in ['x', None]",
        "a not in ['x', None]",
    ):
        if "None" in expr and not _PANDAS_3:
            continue
        want = [None if pd.isna(v) else v for v in p.eval(expr).tolist()]
        assert df.eval(expr).to_list() == want, expr
    assert df.query("a != 'x'")["n"].to_list() == p.query("a != 'x'")["n"].tolist()
    assert Series(["a", "1", "b"]).isin(["a", 1]).to_list() == [True, False, False]
    assert Series([1, 2]).isin([2, "2"]).to_list() == [False, True]


def test_repeat_takes_one_count_per_element_as_numpy():
    counts = [2, 0, 1, 3]
    s = Series([10, 20, 30, 40])
    want = np.repeat([10, 20, 30, 40], counts).tolist()
    assert s.repeat(Series(counts)).to_list() == want
    assert s.repeat(counts).to_list() == want
    labelled = pd.Series([1.5, None, 3.0], index=["x", "y", "z"])
    ours = Series([1.5, None, 3.0], index=["x", "y", "z"]).repeat([1, 2, 0])
    assert ours.to_list() == [1.5, None, None]
    assert list(ours.index) == list(labelled.repeat([1, 2, 0]).index)
    assert Series([], dtype="int64").repeat([]).to_list() == []
    with pytest.raises(ValueError):
        s.repeat([1, -1, 0, 0])
    with pytest.raises(ValueError):
        s.repeat([1, 2])


def test_scalar_on_an_empty_frame_keeps_the_type_of_the_value():
    f = DataFrame.from_dict({"a": Series([], dtype="int64")})
    f["z"] = 0
    f["f"] = 1.5
    f["a"] = 0
    p = pd.DataFrame({"a": pd.Series([], dtype="int64")})
    p["z"] = 0
    p["f"] = 1.5
    assert (f["z"].dtype, f["f"].dtype, f["a"].dtype) == (DType.INT64, DType.FLOAT64, DType.INT64)
    assert (str(p["z"].dtype), str(p["f"].dtype)) == ("int64", "float64")


def test_group_transforms_of_an_empty_frame_keep_their_columns():
    f = DataFrame.from_dict({"pid": Series([], dtype="int64"), "v": Series([], dtype="float64")})
    g = f.groupby("pid")
    counted = g.cumcount()
    assert counted.columns == ["cumcount"] and counted.dtypes == [DType.INT64]
    for name in ("cumsum", "cummax", "cummin", "diff", "ffill"):
        out = getattr(g, name)()
        assert out.columns == ["v"] and out.dtypes == [DType.FLOAT64], name
    assert len(counted) == 0


def test_cast_of_values_to_a_list_type_gives_one_value_lists():
    assert Series([1, None, 3]).cast("list<int64>").to_list() == [[1], None, [3]]
    got = Series([1.5, math.nan, None]).cast("list<float64>").to_list()
    assert got[0] == [1.5] and math.isnan(got[1][0]) and got[2] is None
    assert Series(["a", None]).cast("list<string>").to_list() == [["a"], None]
    widened = Series([1, 2]).cast("list<float64>")
    assert widened.to_list() == [[1.0], [2.0]] and widened.child(0).dtype == DType.FLOAT64


def test_empty_lists_of_every_scalar_item_type():
    for name, item in (
        ("list<large_string>", DType.LARGE_STRING),
        ("list<large_binary>", DType.LARGE_BINARY),
        ("list<float16>", DType.FLOAT16),
        ("list<date32>", DType.DATE32),
        ("list<date64>", DType.DATE64),
        ("list<time32>", DType.TIME32),
        ("list<time64>", DType.TIME64),
        ("list<timestamp>", DType.TIMESTAMP),
        ("list<duration[ms]>", DType.DURATION),
        ("list<decimal128(10, 2)>", DType.DECIMAL128),
    ):
        s = Series([[]] * 2, dtype=name)
        assert s.to_list() == [[], []], name
        assert s.child(0).dtype == item, name
    zoned = Series([[]], dtype="list<timestamp[ns, tz=UTC]>").child(0)
    assert (zoned.time_unit, zoned.timezone) == (3, "UTC")
    assert Series([["a", None], [], None], dtype="list<large_string>").to_list() == [
        ["a", None],
        [],
        None,
    ]
    with pytest.raises(ValueError, match="unknown dtype name"):
        Series([[]], dtype="list<int64[us]>")


def test_a_bare_list_item_name_keeps_the_column_parameters():
    # DFAnalyzer casts with f"list<{dtype.name.lower()}>", which names no unit or scale.
    at = datetime.datetime(2020, 1, 1, tzinfo=datetime.timezone.utc)
    stamps = Series([at]).dt.as_unit("ms")
    money = Series([decimal.Decimal("1.50")])
    for source in (stamps, stamps.cast("list<timestamp[ms, tz=UTC]>")):
        items = source.cast("list<timestamp>").child(0)
        assert (items.time_unit, items.timezone) == (1, "UTC")
        assert items.to_list() == [at]
    for source in (money, money.cast("list<decimal128(3, 2)>")):
        items = source.cast("list<decimal128>").child(0)
        assert items._decimal == (3, 2)
        assert items.to_list() == [decimal.Decimal("1.50")]
    with pytest.raises(ValueError, match="unknown dtype name"):
        Series([1.5]).cast("list<decimal128>")


def test_where_takes_empty_lists_of_another_item_type():
    pa = pytest.importorskip("pyarrow")
    big = Series(pa.array([["a"], None, []], type=pa.list_(pa.large_string())))
    filled = big.where(big.is_not_null(), Series([[]] * 3))
    assert filled.to_list() == [["a"], [], []]
    assert filled.child(0).dtype == DType.LARGE_STRING
    stamps = Series(pa.array([[1], None], type=pa.list_(pa.timestamp("ns", "UTC"))))
    out = stamps.where(stamps.is_not_null(), Series([[]] * 2))
    assert out.to_list()[1] == [] and out.child(0).timezone == "UTC"


def test_float16_is_a_float():
    assert DType.FLOAT16.is_float
    assert not DType.FLOAT16.is_numeric


# numpy before 2.3 adds a long array in blocks of 8192 values, one block after
# the other, so its bits match the whole-array pairwise order only up to there.
_WHOLE_ARRAY_PAIRWISE = tuple(int(x) for x in np.__version__.split(".")[:2]) >= (2, 3)
_EXACT_NULLABLE = _WHOLE_ARRAY_PAIRWISE and _PANDAS_3


def _check_numpy_sum(got: float, want: float, values: np.ndarray) -> None:
    if _WHOLE_ARRAY_PAIRWISE or len(values) <= 8192:
        assert got == want, len(values)
    else:
        assert abs(got - want) <= 1e-13 * float(np.nansum(np.abs(values))), len(values)


def test_float_sum_has_the_bits_of_numpy_pairwise_sum():
    rng = np.random.default_rng(0)
    for n in [*range(0, 260), 1000, 8193, 100003, 1_000_001]:
        a = rng.uniform(-1e3, 1e3, n) * rng.choice([1.0, 1e12, 1e-12], n)
        _check_numpy_sum(Series(a).sum(), float(np.sum(a)), a)
    assert Series(np.full(9, -0.0)).sum() == float(np.sum(np.full(9, -0.0)))


def _group_scale(values, groups, **by):
    """Each group's sum of the cells' magnitudes, in pandas' group order."""
    frame = pd.DataFrame({"g": groups, "a": pd.Series(values).abs()})
    return frame.groupby("g", sort=False, **by)["a"].sum().to_numpy(dtype=float, na_value=np.nan)


def _close_to_pandas(got, want, scale, rel=1e-12):
    """A group sum or mean is NaN where pandas' is, and within `rel` of the
    group's total magnitude `scale` elsewhere. Plain adds round differently from
    pandas' Kahan sum, so the bits differ in the last places."""
    g = np.asarray(got, dtype=float)
    w = np.asarray(want, dtype=float)
    assert np.array_equal(np.isnan(g), np.isnan(w))
    ok = ~np.isnan(g)
    with np.errstate(invalid="ignore"):  # inf - inf, where the two are equal
        gap = np.abs(g[ok] - w[ok])
    assert np.all((g[ok] == w[ok]) | (gap <= rel * np.asarray(scale, dtype=float)[ok]))


@pytest.mark.parametrize(
    ("n", "keys"),
    [(5000, 7), (50000, 300), (70000, 7), (300000, 500), (300000, 60000), (2_000_000, 50)],
)
@pytest.mark.parametrize("nullable", [False, True])
def test_group_by_float_sum_matches_pandas_to_rounding(n, keys, nullable):
    """pandas groupby sums a float column with Kahan compensation in row order;
    plain adds agree to 1e-12 of the group's magnitude."""
    rng = np.random.default_rng(n)
    g = rng.integers(0, keys, n)
    x = rng.uniform(-1e3, 1e3, n) * rng.choice([1.0, 1e12, 1e-12], n)
    p = pd.DataFrame({"g": g, "x": x})
    if nullable:
        p["x"] = pd.array(np.where(rng.random(n) < 0.05, np.nan, x), dtype="Float64")
        p.loc[rng.random(n) < 0.05, "x"] = pd.NA
    by = p.groupby("g", sort=False)["x"]
    want, want_mean = by.sum(), by.mean()
    got = (
        DataFrame.from_pandas(p).group_by("g").agg(s=col("x").sum(), m=col("x").mean()).to_pandas()
    )
    assert got["g"].tolist() == want.index.tolist()
    scale = _group_scale(p["x"], p["g"])
    count = np.maximum(by.count().to_numpy(), 1)
    for name, ref, tol in (("s", want, scale), ("m", want_mean, scale / count)):
        _close_to_pandas(
            got[name].to_numpy(dtype=float, na_value=np.nan),
            ref.to_numpy(dtype=float, na_value=np.nan),
            tol,
        )


def _f32_values(n: int, seed: int) -> np.ndarray:
    rng = np.random.default_rng(seed)
    return (rng.uniform(-1e3, 1e3, n) * rng.choice([1.0, 1e6, 1e-6], n)).astype(np.float32)


@pytest.mark.parametrize("n", [0, 7, 8, 129, 1000, 100003])
@pytest.mark.parametrize("nullable", [False, True])
def test_float32_sum_and_mean_add_in_float32_as_pandas(n, nullable):
    x = _f32_values(n, n)
    p = pd.Series(x, dtype="Float32" if nullable else "float32")
    if nullable and n:
        p[np.random.default_rng(1).random(n) < 0.05] = pd.NA
    s = Series.from_pandas(p)
    if not nullable or _EXACT_NULLABLE or (_PANDAS_3 and n <= 8192):
        assert s.sum() == float(p.sum())
        if n:
            assert s.mean() == float(p.mean())
        return
    scale = float(np.sum(np.abs(x.astype(np.float64))))
    assert abs(s.sum() - float(p.sum())) <= 1e-5 * scale
    if n:
        assert abs(s.mean() - float(p.mean())) <= 1e-5 * scale / n


@pytest.mark.parametrize(("n", "keys"), [(5000, 7), (300000, 60000)])
@pytest.mark.parametrize("nullable", [False, True])
def test_group_by_float32_keeps_float32_and_matches_pandas(n, keys, nullable):
    rng = np.random.default_rng(n)
    p = pd.DataFrame({"g": rng.integers(0, keys, n), "x": _f32_values(n, n + 1)})
    if nullable:
        p["x"] = p["x"].astype("Float32")
        p.loc[rng.random(n) < 0.05, "x"] = pd.NA
    by = p.groupby("g", sort=False)["x"]
    got = (
        DataFrame.from_pandas(p)
        .group_by("g")
        .agg(
            s=col("x").sum(),
            m=col("x").mean(),
            lo=col("x").min(),
            hi=col("x").max(),
            f=col("x").first(),
            la=col("x").last(),
        )
    )
    # A moment next to the sum keeps the full field stats, not the light cells.
    with_skew = DataFrame.from_pandas(p).group_by("g").agg(s2=col("x").sum(), k=col("x").skew())
    checks = [("s", by.sum()), ("m", by.mean()), ("lo", by.min()), ("hi", by.max())]
    checks += [("f", by.first()), ("la", by.last())]
    assert with_skew["s2"].dtype == DType.FLOAT32
    # A Float32 cell adds in double and rounds once to Float32; pandas rounds
    # each add in Float32 (with Kahan compensation): they agree to 1e-6 of the
    # group's magnitude.
    scale = _group_scale(p["x"].astype(np.float64), p["g"])
    count = np.maximum(by.count().to_numpy(), 1)
    sum_ref = by.sum().to_numpy(dtype=np.float32, na_value=np.nan)
    _close_to_pandas(with_skew["s2"].to_numpy().astype(np.float32), sum_ref, scale, 1e-6)
    for name, want in checks:
        assert got[name].dtype == DType.FLOAT32, name
        ours = got[name].to_numpy().astype(np.float32)
        ref = want.to_numpy(dtype=np.float32, na_value=np.nan)
        if name == "s":
            _close_to_pandas(ours, ref, scale, 1e-6)
        elif name == "m":
            _close_to_pandas(ours, ref, scale / count, 1e-6)
        else:
            assert np.array_equal(ours, ref, equal_nan=True), name


@pytest.mark.skipif(not _PANDAS_21, reason="pandas 2.0 sums a group with an infinity to NaN")
@pytest.mark.parametrize("n", [5000, 300000])
def test_group_by_float_sum_with_text_keys_inf_and_minus_zero_as_pandas(n):
    rng = np.random.default_rng(n)
    x = rng.uniform(-1e3, 1e3, n) * rng.choice([1.0, 1e12, 1e-12], n)
    g = np.array(["k%d" % i for i in range(9)])[rng.integers(0, 9, n)]
    x[rng.random(n) < 0.001] = np.inf
    x[rng.random(n) < 0.001] = -np.inf
    p = pd.DataFrame({"g": np.concatenate([g, ["z"]]), "x": np.concatenate([x, [-0.0]])})
    by = p.groupby("g", sort=False)["x"]
    got = DataFrame.from_pandas(p).group_by("g").agg(s=col("x").sum(), m=col("x").mean())
    scale = _group_scale(p["x"], p["g"])
    count = by.count().to_numpy()
    for name, want, tol in [("s", by.sum(), scale), ("m", by.mean(), scale / count)]:
        a, b = got[name].to_numpy().astype(float), want.to_numpy(dtype=float)
        _close_to_pandas(a, b, tol)
        assert np.array_equal(np.signbit(a), np.signbit(b)), name


@pytest.mark.parametrize(("n", "keys"), [(200000, 7), (200000, 5000), (300000, 7)])
def test_group_by_computed_float_sum_matches_pandas_to_rounding(n, keys):
    rng = np.random.default_rng(keys)
    x = rng.uniform(-1e3, 1e3, n) * rng.choice([1.0, 1e12, 1e-12], n)
    p = pd.DataFrame({"g": rng.integers(0, keys, n), "x": x})
    by = (p["x"] * 1.5).groupby(p["g"], sort=False)
    got = (
        DataFrame.from_pandas(p)
        .group_by("g")
        .agg(s=(col("x") * 1.5).sum(), m=(col("x") * 1.5).mean())
    )
    scale = _group_scale(p["x"] * 1.5, p["g"])
    count = by.count().to_numpy()
    for name, want, tol in [("s", by.sum(), scale), ("m", by.mean(), scale / count)]:
        _close_to_pandas(got[name].to_numpy().astype(float), want.to_numpy(dtype=float), tol)


@pytest.mark.parametrize("keys", [7, 5000])
def test_group_by_computed_float16_sum_matches_a_pandas_float64_sum(keys):
    # The product stays float16 as in pandas (6e4 * 2 is inf); pandas sums a
    # float16 group in float32, we sum it in Float64 (a known difference).
    rng = np.random.default_rng(16)
    n = 200000
    h = (rng.uniform(-1, 1, n) * rng.choice([1.0, 1e-3, 6e4], n)).astype(np.float16)
    p = pd.DataFrame({"g": rng.integers(0, keys, n), "h": h})
    product = p["h"] * 2
    assert product.dtype == np.float16
    want = product.astype("float64").groupby(p["g"], sort=False).sum()
    got = DataFrame.from_pandas(p).group_by("g").agg(s=(col("h") * 2).sum())
    assert got["s"].dtype == DType.FLOAT64
    theirs = want.to_numpy()
    if not _PANDAS_21:
        # pandas 2.0 sums a group with an infinity to NaN; a sum with an
        # infinity is the same in any order, so numpy gives the answer there.
        wide = product.astype("float64").groupby(p["g"], sort=False)
        finite = wide.agg(lambda x: bool(np.isfinite(x.to_numpy()).all())).to_numpy()
        plain = wide.agg(lambda x: float(np.sum(x.to_numpy()))).to_numpy()
        theirs = np.where(finite, theirs, plain)
    scale = _group_scale(product.astype("float64"), p["g"])
    _close_to_pandas(got["s"].to_numpy(), theirs, scale)


@pytest.mark.parametrize("keys", [7, 5000])
def test_group_by_computed_float32_sum_matches_pandas(keys):
    n = 200000
    p = pd.DataFrame(
        {
            "g": np.random.default_rng(keys).integers(0, keys, n),
            "a": _f32_values(n, keys),
            "b": _f32_values(n, keys + 1),
        }
    )
    want = (p["a"] + p["b"]).groupby(p["g"], sort=False).sum()
    got = DataFrame.from_pandas(p).group_by("g").agg(s=(col("a") + col("b")).sum())
    assert got["s"].dtype == DType.FLOAT32
    scale = _group_scale((p["a"] + p["b"]).astype(np.float64), p["g"])
    _close_to_pandas(
        got["s"].to_numpy().astype(np.float32), want.to_numpy(dtype=np.float32), scale, 1e-6
    )


def test_float16_sum_adds_in_float64_as_pandas():
    x = np.random.default_rng(0).uniform(0, 60000, 100000).astype(np.float16)
    p = pd.Series(x)
    mine = Series.from_pandas(p).sum()
    assert float(x.astype(np.float32).sum()) != mine
    if _PANDAS_3:
        assert mine == float(p.sum())
    else:
        # pandas 2 sums float16 in float16 (inf here), so the float64 sum is the reference.
        want = float(np.sum(x.astype(np.float64)))
        assert abs(mine - want) <= 1e-12 * want


def _longest_run(mask: np.ndarray) -> int:
    edges = np.flatnonzero(np.diff(np.concatenate(([True], mask, [True])).astype(np.int8)))
    return int(np.max(np.diff(edges)[::2])) if len(edges) else 0


def test_float_sum_with_nulls_has_the_bits_of_pandas_float64():
    """pandas sums a ``Float64`` column as ``np.sum(values, where=~mask)``: each run
    of values between two nulls is its own pairwise sum, added from the left."""
    rng = np.random.default_rng(1)
    for n, share in [
        (0, 0.0),
        (5, 1.0),
        (300, 0.5),
        (100003, 1 / 7),
        (100003, 0.001),
        (20000, 0.0001),
    ]:
        a = rng.uniform(0, 1000, n) * rng.choice([1.0, 1e12, 1e-12], n)
        mask = rng.random(n) < share
        ref = pd.Series(pd.arrays.FloatingArray(a, mask))
        got = Series(np.where(mask, np.nan, a)).fill_nan(None)
        assert got.null_count == int(mask.sum())
        exact = _EXACT_NULLABLE or (_PANDAS_3 and _longest_run(mask) <= 8192)
        for mine, want in ((got.sum(), float(ref.sum())), (got.mean(), ref.mean())):
            if pd.isna(want):
                assert mine is None, (n, share)
            elif exact:
                assert mine == want, (n, share)
            else:
                assert abs(mine - want) <= 1e-13 * float(np.sum(np.abs(a))), (n, share)


def test_series_of_an_empty_numpy_array_keeps_its_type():
    assert Series(np.array([], dtype=np.float64)).dtype == DType.FLOAT64
    assert Series(np.array([], dtype=np.int32)).dtype == DType.INT32
    for empty in (
        np.array([], dtype=object),
        np.array([], dtype="datetime64[ns]"),
        np.array([], dtype="U"),
    ):
        assert len(Series(empty)) == 0


_TEXT = ["abc", "", "x", "héllo", "日本語テキスト", None]
_BOUNDS = [None, -10, -3, -1, 0, 1, 2, 7]


def _text_pair():
    pa = pytest.importorskip("pyarrow")
    frame = DataFrame.from_arrow(pa.table({"s": pa.array(_TEXT)}))
    return frame, pd.Series(_TEXT, dtype=pd.StringDtype("python"))


def _pd_cells(values):
    return [None if pd.isna(v) else v for v in values]


@pytest.mark.parametrize("start", _BOUNDS)
@pytest.mark.parametrize("stop", _BOUNDS)
def test_str_slice_counts_characters_as_pandas(start, stop):
    frame, ref = _text_pair()
    want = _pd_cells(ref.str.slice(start, stop).tolist())
    assert frame["s"].str.slice(start, stop).to_list() == want
    assert col("s").str.slice(start, stop).apply(frame).to_list() == want


@pytest.mark.parametrize("i", range(-8, 8))
def test_str_get_is_a_character_as_pandas(i):
    frame, ref = _text_pair()
    want = _pd_cells(ref.str.get(i).tolist())
    assert frame["s"].str.get(i).to_list() == want
    assert col("s").str.get(i).apply(frame).to_list() == want


@pytest.mark.parametrize("n", [-8, -3, -1, 0, 2, 8])
def test_str_head_and_tail_take_characters_as_polars(n):
    frame, ref = _text_pair()
    rows = ref.tolist()
    head = [None if pd.isna(r) else r[:n] for r in rows]
    tail = [None if pd.isna(r) else r[-n:] if n < 0 else r[max(len(r) - n, 0) :] for r in rows]
    assert frame["s"].str.head(n).to_list() == head
    assert col("s").str.head(n).apply(frame).to_list() == head
    assert frame["s"].str.tail(n).to_list() == tail
    assert col("s").str.tail(n).apply(frame).to_list() == tail


@pytest.mark.parametrize("i", [(1 << 63) - 1, -(1 << 63)])
def test_str_get_at_the_int64_ends_is_null(i):
    frame, _ = _text_pair()
    want = [None] * len(frame)
    assert frame["s"].str.get(i).to_list() == want
    assert col("s").str.get(i).apply(frame).to_list() == want


def test_str_slice_with_a_length_past_the_int64_end_runs_to_the_end():
    frame, ref = _text_pair()
    want = _pd_cells(ref.str.slice(1).tolist())
    assert frame["s"].str_slice(1, (1 << 63) - 1).to_list() == want


@pytest.mark.parametrize("start", [None, 0, 1, -2, 3])
@pytest.mark.parametrize("stop", [None, 2, -1, 5])
def test_str_slice_replace_equals_pandas(start, stop):
    frame, ref = _text_pair()
    want = _pd_cells(ref.str.slice_replace(start, stop, "Z").tolist())
    assert frame["s"].str.slice_replace(start, stop, "Z").to_list() == want
    assert col("s").str.slice_replace(start, stop, "Z").apply(frame).to_list() == want


@pytest.mark.parametrize("stop", [None, 3])
def test_str_slice_replace_without_repl_removes_the_part_as_pandas(stop):
    frame, ref = _text_pair()
    want = _pd_cells(ref.str.slice_replace(1, stop).tolist())
    assert frame["s"].str.slice_replace(1, stop, None).to_list() == want
    assert col("s").str.slice_replace(1, stop, None).apply(frame).to_list() == want


@pytest.mark.parametrize(
    "values",
    [
        [1.0, np.inf],
        [1.0, np.inf, 2.0],
        [-np.inf, np.inf],
        [np.inf, np.inf],
        [1.0, 2.0, -np.inf, np.nan],
        [np.inf],
        [np.nan, np.inf],
    ],
)
def test_group_by_var_and_std_with_an_infinity_are_nan_as_pandas(values):
    p = pd.DataFrame({"g": [0] * len(values), "x": values})
    by = p.groupby("g")["x"]
    got = DataFrame.from_pandas(p).group_by("g").agg(v=col("x").var(), s=col("x").std())
    for name, want in [("v", by.var()), ("s", by.std())]:
        a = got[name].to_numpy().astype(float)
        assert np.array_equal(np.isnan(a), np.isnan(want.to_numpy(dtype=float))), name


@pytest.mark.parametrize("values", [[np.inf, 1.0, 2.0], [1.0, np.inf, 2.0, 3.0], [1.0, 2.0]])
@pytest.mark.parametrize("window", [1, 2])
def test_rolling_var_and_std_are_missing_where_pandas_gives_nan(values, window):
    p = pd.Series(values).rolling(window)
    s = Series(values).rolling(window)
    for mine, want in ((s.var(), p.var()), (s.std(), p.std())):
        got = mine.to_numpy().astype(float)
        assert np.array_equal(got, want.to_numpy(), equal_nan=True)


def test_a_bool_series_compares_as_0_and_1_as_pandas():
    p = pd.Series([True, False, None], dtype="boolean")
    s = Series.from_pandas(p)
    other = pd.Series([1, 0, 1], dtype="Int64")
    cases = [
        (s == 1, p == 1),
        (s != 0, p != 0),
        (s < 1, p < 1),
        (s == True, p == True),  # noqa: E712
        (s == s, p == p),
        (s == Series.from_pandas(other), p == other),
    ]
    for got, want in cases:
        assert got.to_list() == [None if v is pd.NA else bool(v) for v in want]


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ([1.0, np.nan, 3.0, np.nan, 5.0], [2.0, 2.0, np.nan, np.nan, 1.0]),
        ([1, 4, 3], [2.0, 2.0, np.nan]),
    ],
)
def test_fmax_and_fmin_let_a_missing_value_lose_as_numpy(a, b):
    sa = Series.from_pandas(pd.Series(a))
    sb = Series.from_pandas(pd.Series(b))
    for got, want in [
        (sa.fmax(sb), np.fmax(a, b)),
        (sa.fmin(sb), np.fmin(a, b)),
        (sa.fmax(2.5), np.fmax(a, 2.5)),
        (sa.fmin(2.5), np.fmin(a, 2.5)),
        (sa.fmax(np.nan), np.fmax(a, np.nan)),
    ]:
        g = np.array([np.nan if v is None else v for v in got.to_list()], dtype=float)
        assert np.array_equal(g, np.asarray(want, dtype=float), equal_nan=True)


@pytest.mark.parametrize("n", [-1, 0, 1, 2, 5])
@pytest.mark.parametrize("method", ["split", "rsplit"])
def test_str_split_and_rsplit_take_n_as_pandas(method, n):
    p = pd.Series(["a/b/c", "x", "a/b", "", None, "aaa", "//"])
    want = getattr(p.str, method)("/", n=n).tolist()
    got = getattr(Series.from_pandas(p).str, method)("/", n=n).to_list()
    assert got == [None if not isinstance(w, list) else w for w in want]
    # An overlapping separator splits where Python's rsplit does.
    q = pd.Series(["aaa", "aaaa"])
    assert (
        getattr(Series.from_pandas(q).str, method)("aa", n=n).to_list()
        == getattr(q.str, method)("aa", n=n).tolist()
    )


@pytest.mark.parametrize("method", ["split", "rsplit"])
def test_str_split_n_in_an_expression_as_pandas(method):
    p = pd.DataFrame({"s": ["a/b/c", "x", "a/b/c/d"]})
    want = getattr(p["s"].str, method)("/", n=1).tolist()
    e = getattr(col("s").str, method)("/", n=1)
    got = DataFrame.from_pandas(p).with_columns(t=e)["t"].to_list()
    assert got == want


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize(
    ("a", "b"),
    [
        (np.array([1, 4, 3], dtype=np.int64), np.nan),
        (np.array([1, 4, 3], dtype=np.int64), 2.5),
        (np.array([1.0, 4.0], dtype=np.float32), 2.5),
        (np.array([True, False]), 1),
        (np.array([1, 4], dtype=np.int32), np.array([2, 3], dtype=np.int64)),
        (np.array([1.0, 4.0], dtype=np.float32), np.array([2, 3], dtype=np.int16)),
        (np.array([1.0, 4.0], dtype=np.float32), np.array([2, 3], dtype=np.int32)),
        (np.array([1, 4], dtype=np.uint8), np.array([2, -3], dtype=np.int8)),
    ],
)
def test_fmax_keeps_the_dtype_numpy_gives(a, b):
    sa = Series.from_pandas(pd.Series(a))
    other = Series.from_pandas(pd.Series(b)) if isinstance(b, np.ndarray) else b
    want = np.fmax(a, b)
    got = sa.fmax(other)
    assert got.dtype.name.lower() == want.dtype.name, (got.dtype, want.dtype)
    g = np.array([np.nan if v is None else v for v in got.to_list()], dtype=float)
    assert np.array_equal(g, want.astype(float), equal_nan=True)


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize(
    ("dtype", "scalar"),
    [
        ("int64", np.int64(3)),
        ("float32", np.float32(2.5)),
        ("int8", np.int64(2)),
        ("float32", np.float64(2.5)),
        ("float32", np.int64(2)),
        ("int8", np.float32(2.5)),
        ("bool", np.int8(2)),
        ("bool", np.float32(2.5)),
        ("int64", np.uint64(2)),
        ("uint8", np.int8(2)),
        ("int8", np.bool_(True)),
        ("int8", np.float32("nan")),
        ("uint64", np.uint64(2**63 + 5)),
        ("float64", np.uint64(2**64 - 1)),
        ("int64", np.uint64(2**63)),
        ("uint64", 2**64 - 1),
        ("float32", 2**63),
        ("float64", 1 << 100),
    ],
)
def test_fmax_takes_a_numpy_scalar_with_its_dtype(dtype, scalar):
    """A numpy scalar is strong (NEP 50), so its dtype takes part in the
    promotion; an int past Int64 max fits a UInt64 or a float column."""
    a = np.array([1, 0, 4], dtype=dtype)
    s = Series([1, 0, 4]).astype(dtype)
    for mine, want in ((s.fmax(scalar), np.fmax(a, scalar)), (s.fmin(scalar), np.fmin(a, scalar))):
        assert mine.dtype.name.lower() == want.dtype.name
        assert mine.to_list() == want.tolist()


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize(("dtype", "value"), [("int8", 1000), ("uint8", -1), ("int64", 1 << 63)])
def test_fmax_refuses_an_int_out_of_the_column_range(dtype, value):
    with pytest.raises(OverflowError):
        np.fmax(np.array([1], dtype=dtype), value)
    with pytest.raises(OverflowError):
        Series([1]).astype(dtype).fmax(value)


_WIDE_OPS = {
    "+": lambda a, b: a + b,
    "-": lambda a, b: a - b,
    "*": lambda a, b: a * b,
    "/": lambda a, b: a / b,
    "r-": lambda a, b: b - a,
    "r+": lambda a, b: b + a,
    "r*": lambda a, b: b * a,
}


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize("op", list(_WIDE_OPS))
@pytest.mark.parametrize(
    ("dtype", "value"),
    [
        ("uint64", 2**63),
        ("uint64", 2**64 - 1),
        ("float32", 2**63),
        ("float64", 2**64 - 1),
        ("float64", 1 << 100),
        ("float32", -(1 << 100)),
    ],
)
def test_arithmetic_with_an_int_past_int64_as_numpy(dtype, value, op):
    f = _WIDE_OPS[op]
    want = f(np.array([1, 2, 7], dtype=dtype), value)
    got = f(Series([1, 2, 7]).astype(dtype), value)
    assert got.dtype.name.lower() == want.dtype.name
    assert got.to_list() == want.tolist()


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
def test_a_float16_column_takes_an_int_past_int64():
    # numpy keeps float16 and overflows to inf.
    got = Series([1.0]).astype("float16") + 2**63
    assert got.dtype == DType.FLOAT16
    assert got.to_list() == (pd.Series([1.0], dtype="float16") + 2**63).tolist() == [math.inf]


_ARITH_DTYPES = {
    "bool": [True, False, True],
    "int8": [1, -2, 100],
    "uint8": [1, 2, 200],
    "int16": [1, -2, 300],
    "int32": [1, -2, 7],
    "int64": [1, -2, 7],
    "uint64": [1, 2, 7],
    "float16": [1.5, -2.0, 4.0],
    "float32": [1.5, -2.0, 4.0],
    "float64": [1.5, -2.0, 4.0],
}
_ARITH_OPS = {
    "+": operator.add,
    "-": operator.sub,
    "*": operator.mul,
    "/": operator.truediv,
    "//": operator.floordiv,
    "%": operator.mod,
    "**": operator.pow,
}
_ARITH_SCALARS = [1, 3, -1, 1000, 2**63, 2.5, True]


def _pandas_only(left: str, op: str, right: str) -> bool:
    """The cases where pandas departs from numpy, which we follow: an integer
    divided by zero (inf, or 0 for %, where we give null), a float % 0 (NaN,
    null here) and bool with bool, which pandas refuses."""
    zero_divisor = right == "bool" and op in ("//", "%")
    both_bool = left in ("bool", "True") and right in ("bool", "True")
    return zero_divisor or both_bool or (left == str(2**63) and right == "bool")


def _arith_outcome(f):
    try:
        out = f()
    except Exception as e:  # noqa: BLE001 - the outcome is compared, not raised
        return type(e).__name__, None, None
    if isinstance(out, pd.Series):
        return None, str(out.dtype), out.tolist()
    return None, out.dtype.name.lower(), out.to_list()


# numpy's pow on x86 runs its own SIMD math, which can differ from libm in the
# last bit, so ** compares floats within 2 ulps of the result type.
_POW_ULPS = 2


def _ulp_eq(got, want, dtype: str, ulps: int = _POW_ULPS) -> bool:
    if len(got) != len(want):
        return False
    for x, y in zip(got, want):
        finite = (
            isinstance(x, float) and isinstance(y, float) and math.isfinite(x) and math.isfinite(y)
        )
        if finite:
            tol = ulps * float(np.spacing(np.array(abs(y), dtype=dtype)))
            if not math.isfinite(tol) or abs(x - y) > tol:
                return False
        elif not _nan_eq([x], [y]):
            return False
    return True


def _same_outcome(want, got, ulps: int = 0) -> bool:
    if want[0] is not None or got[0] is not None:
        return want[0] is not None and got[0] is not None
    if want[1] != got[1]:
        return False
    if ulps and want[1].startswith("float"):
        return _ulp_eq(got[2], want[2], want[1], ulps)
    return _nan_eq(got[2], want[2])


def _arith_matrix(test):
    """Run ``test`` over every op and dtype as numpy 2 and pandas 3 type them."""
    for mark in (
        pytest.mark.parametrize("dtype", list(_ARITH_DTYPES)),
        pytest.mark.parametrize("op", list(_ARITH_OPS)),
        pytest.mark.filterwarnings("ignore::RuntimeWarning"),
        pytest.mark.skipif(not (_NUMPY_2 and _PANDAS_3), reason="NEP 50 and pandas 3 result types"),
    ):
        test = mark(test)
    return test


def _arith_operands(dtype, op):
    p = pd.Series(_ARITH_DTYPES[dtype], dtype=dtype)
    return _ARITH_OPS[op], p, Series.from_pandas(p)


@_arith_matrix
def test_arithmetic_with_a_scalar_takes_numpys_type_and_values(dtype, op):
    f, p, s = _arith_operands(dtype, op)
    bad = []
    for k in _ARITH_SCALARS:
        for left, right, pf, sf in (
            (dtype, repr(k), lambda k=k: f(p, k), lambda k=k: f(s, k)),
            (repr(k), dtype, lambda k=k: f(k, p), lambda k=k: f(k, s)),
        ):
            if _pandas_only(left, op, right):
                continue
            want, got = _arith_outcome(pf), _arith_outcome(sf)
            if not _same_outcome(want, got, _POW_ULPS if op == "**" else 0):
                bad.append(f"{left} {op} {right}: pandas {want[1:]} ours {got[1:]}")
    assert not bad, "\n".join(bad)


@_arith_matrix
def test_arithmetic_of_two_columns_takes_numpys_type_and_values(dtype, op):
    f, p, s = _arith_operands(dtype, op)
    bad = []
    for other, values in _ARITH_DTYPES.items():
        if _pandas_only(dtype, op, other):
            continue
        q = pd.Series(values, dtype=other)
        want = _arith_outcome(lambda q=q: f(p, q))
        got = _arith_outcome(lambda q=q: f(s, Series.from_pandas(q)))
        if not _same_outcome(want, got, _POW_ULPS if op == "**" else 0):
            bad.append(f"{dtype} {op} {other}: pandas {want[1:]} ours {got[1:]}")
    assert not bad, "\n".join(bad)


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize("value", [-1, -(1 << 100)])
@pytest.mark.parametrize("op", ["+", "-", "*", "r-", "r+", "r*"])
@pytest.mark.parametrize("dtype", ["uint8", "uint16", "uint32", "uint64"])
def test_an_unsigned_column_refuses_a_negative_int_as_numpy(op, value, dtype):
    with pytest.raises(OverflowError):
        _WIDE_OPS[op](np.array([1], dtype=dtype), value)
    with pytest.raises(OverflowError):
        _WIDE_OPS[op](Series([1]).astype(dtype), value)


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize(
    "dtype", ["uint8", "uint16", "uint32", "uint64", "int8", "int16", "int32", "int64", "float32"]
)
@pytest.mark.parametrize("k", [5, 2.5, 0, 5.0, 0.0])
def test_a_number_minus_a_column_as_numpy(dtype, k):
    lowest = int(np.iinfo(dtype).min) if np.issubdtype(dtype, np.signedinteger) else 0
    values = [1, 0, 7, 5, lowest]
    want = k - np.array(values, dtype=dtype)
    got = k - Series(values).astype(dtype)
    assert got.dtype.name.lower() == want.dtype.name
    assert got.to_list() == want.tolist()
    assert np.array_equal(np.signbit(np.array(got.to_list(), dtype=float)), np.signbit(want))


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize("op", ["//", "%", "**", "r//", "r%", "r**"])
@pytest.mark.parametrize("dtype", ["uint8", "uint16", "uint32", "uint64"])
def test_an_unsigned_column_refuses_a_negative_int_in_floordiv_mod_and_pow(op, dtype):
    f = {
        "//": lambda a: a // -1,
        "%": lambda a: a % -1,
        "**": lambda a: a**-1,
        "r//": lambda a: -1 // a,
        "r%": lambda a: -1 % a,
        "r**": lambda a: (-1) ** a,
    }[op]
    with pytest.raises(OverflowError):
        f(np.array([1], dtype=dtype))
    with pytest.raises(OverflowError):
        f(Series([1]).astype(dtype))


@pytest.mark.parametrize("op", ["+", "-", "*", "r-"])
@pytest.mark.parametrize("dtype", ["int64", "int8", "uint32"])
def test_arithmetic_refuses_an_int_past_int64_on_a_narrower_column(dtype, op):
    with pytest.raises(OverflowError):
        _WIDE_OPS[op](Series([1]).astype(dtype), 2**63)


@pytest.mark.parametrize("dtype", ["uint8", "uint16", "uint32", "uint64"])
def test_a_negative_number_over_an_unsigned_column_as_pandas(dtype):
    p = pd.Series([1, 2, 4], dtype=dtype)
    s = Series.from_pandas(p)
    assert (-1 / s).to_list() == (-1 / p).tolist()
    assert s.rdiv(-2).to_list() == p.rdiv(-2).tolist()
    assert s.where(s > 1, -1).to_list() == p.where(p > 1, -1).tolist()


@pytest.mark.skipif(not _PANDAS_3, reason="pandas 2 picks another type for some of these")
@pytest.mark.parametrize("dtype", ["uint8", "uint32", "uint64", "int8", "int32"])
@pytest.mark.parametrize("value", [-1, 300, -200, 2**40])
@pytest.mark.parametrize("method", ["where", "mask"])
def test_where_widens_for_an_int_out_of_the_column_range_as_pandas(dtype, value, method):
    p = pd.Series([1, 2, 4], dtype=dtype)
    s = Series.from_pandas(p)
    want = getattr(p, method)(p > 1, value)
    got = getattr(s, method)(s > 1, value)
    assert got.dtype.name.lower() == want.dtype.name
    assert got.to_list() == want.tolist()


@pytest.mark.parametrize("value", [2.5, float("nan")])
def test_where_on_float32_with_a_float_keeps_float32_as_pandas(value):
    p = pd.Series([1.0, 2.0, 4.0], dtype="float32")
    s = Series.from_pandas(p)
    for method in ("where", "mask"):
        want = getattr(p, method)(p > 1, value)
        got = getattr(s, method)(s > 1, value)
        assert got.dtype == DType.FLOAT32
        assert _nan_eq(got.to_list(), want.tolist())


@pytest.mark.parametrize("value", [0, -1, 255, 256, -129, 2**63, 2**64 - 1])
def test_min_int_type_as_numpy_min_scalar_type(value):
    from dftracer.utils._enums import min_int_type

    assert min_int_type(value).name.lower() == np.min_scalar_type(value).name


@pytest.mark.parametrize(
    ("dtype", "value"),
    [("uint8", 300), ("int8", 300), ("int64", 2**63), ("uint32", 2**63), ("uint64", -(2**63) - 1)],
)
def test_a_number_out_of_the_column_range_over_it_as_pandas(dtype, value):
    p = pd.Series([1, 2], dtype=dtype)
    s = Series.from_pandas(p)
    assert (value / s).to_list() == (value / p).tolist()


@pytest.mark.parametrize("op", ["radd", "rsub", "rmul", "rdiv", "rfloordiv", "rmod", "rpow"])
def test_a_frame_reflected_op_meets_a_scalar_as_pandas(op):
    p = pd.DataFrame({"a": [1, 2, 4]})
    d = DataFrame.from_pandas(p)
    assert getattr(d, op)(3)["a"].to_list() == getattr(p, op)(3)["a"].tolist()
    other = Series([10, 20, 30])
    assert (
        getattr(d, op)(other)["a"].to_list()
        == getattr(p, op)(pd.Series([10, 20, 30]), axis=0)["a"].tolist()
    )


def test_a_frame_reflected_op_refuses_an_int_past_int64_as_the_series_does():
    d = DataFrame({"a": [1, 2, 4]})
    with pytest.raises(OverflowError):
        d.radd(2**63)
    with pytest.raises(OverflowError):
        2**63 + d["a"]
    assert (2 // d)["a"].to_list() == [2, 1, 0]
    assert (2 % d)["a"].to_list() == [0, 0, 2]
    assert (2**d)["a"].to_list() == [2, 4, 16]


def test_a_group_by_transform_with_no_keys_takes_the_aggregate_type():
    d = DataFrame({"a": Series([1, 2, 4]).astype("int8")})
    assert d.group_by().transform("sum")["a"].dtype == DType.INT64


_HUGE_ON_F16 = pytest.mark.skipif(
    not _PANDAS_23,
    reason="pandas before 2.3 widens a float16 column for an int past the float16 range",
)


@pytest.mark.filterwarnings("ignore:overflow encountered in cast:RuntimeWarning")
@pytest.mark.parametrize(
    "value",
    [
        2.5,
        float("nan"),
        300,
        -1,
        pytest.param(-(1 << 63), marks=_HUGE_ON_F16),
        pytest.param((1 << 63) - 1, marks=_HUGE_ON_F16),
        pytest.param(2**63, marks=_HUGE_ON_F16),
        pytest.param(2**70, marks=_HUGE_ON_F16),
    ],
)
def test_where_on_float16_keeps_float16_as_pandas(value):
    p = pd.Series([1.0, 2.0, 4.0], dtype="float16")
    cond = [False, True, True]
    got = Series.from_pandas(p).where(Series(cond), value)
    want = p.where(pd.Series(cond), value)
    assert got.dtype == DType.FLOAT16
    assert _nan_eq(got.to_list(), want.tolist())


@pytest.mark.parametrize(
    "expr", ["2**70 // s", "2**70 % s", "s // 2**70", "s % 2**70", "s ** 2**70", "(2**70) ** s"]
)
def test_floordiv_mod_and_pow_of_a_float_column_take_an_int_past_int64_as_pandas(expr):
    if " ** " in expr and not _NUMPY_2:
        pytest.skip("numpy 1 raises OverflowError for a float to the power of 2**70")
    p = pd.Series([1.5, 2.0, 4.0])
    want = eval(expr, {"s": p}).tolist()
    assert eval(expr, {"s": Series.from_pandas(p)}).to_list() == want


def test_a_frame_op_takes_a_numpy_scalar_as_pandas():
    p = pd.DataFrame({"a": [1, 2, 4]})
    d = DataFrame.from_pandas(p)
    assert d.rfloordiv(np.int64(3))["a"].to_list() == p.rfloordiv(np.int64(3))["a"].tolist()
    assert d.rpow(np.float32(2.5))["a"].to_list() == p.rpow(2.5)["a"].tolist()
    assert (d + np.int64(1))["a"].to_list() == [2, 3, 5]
    assert d.gt(np.int64(1))["a"].to_list() == [False, True, True]
    assert (d + np.bool_(True))["a"].to_list() == (p + np.bool_(True))["a"].tolist()
    assert (np.int64(3) // d)["a"].to_list() == (np.int64(3) // p)["a"].tolist()


@pytest.mark.parametrize(
    "value",
    [
        np.int64(1),
        np.uint8(1),
        pytest.param(
            np.float32(1.5),
            marks=pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 gives Float64"),
        ),
        Fraction(1, 2),
    ],
)
@pytest.mark.parametrize("op", ["__add__", "__sub__", "__mul__", "__truediv__"])
def test_a_series_op_takes_a_numpy_scalar_as_pandas(op, value):
    p = pd.Series([1, 2, 4], dtype="int8")
    got = getattr(Series.from_pandas(p), op)(value)
    want = getattr(p, op)(value if not isinstance(value, Fraction) else float(value))
    assert isinstance(got, Series)
    assert got.to_list() == want.tolist()
    assert got.dtype.name.lower() == str(want.dtype)


@pytest.mark.parametrize("value", [True, np.bool_(True), np.bool_(False)])
def test_a_series_op_takes_a_bool_as_pandas(value):
    p = pd.Series([1, 2], dtype="int8")
    # pandas divides by False with its own zero-division rule (inf).
    ops = (operator.add, operator.mul) + ((operator.floordiv,) if value else ())
    for f in ops:
        got = f(Series.from_pandas(p), value)
        assert isinstance(got, Series)
        assert got.dtype == DType.INT8 and got.to_list() == f(p, value).tolist()
    assert (value + Series.from_pandas(p)).to_list() == (value + p).tolist()


@pytest.mark.parametrize("value", [5, -(1 << 63), (1 << 63) - 1])
def test_full_like_of_a_float16_series_keeps_float16_as_numpy(value):
    got = Series([1.5, 2.5]).astype("float16").full_like(value)
    want = np.full_like(np.array([1.5, 2.5], dtype="float16"), value)
    assert got.dtype == DType.FLOAT16
    assert got.to_list() == want.tolist()


def test_full_like_of_a_float16_series_takes_an_int_past_int64_as_float64():
    got = Series([1.5, 2.5]).astype("float16").full_like(2**63)
    assert got.dtype == DType.FLOAT64
    assert got.to_list() == [float(2**63)] * 2


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize(
    "dtype, value", [("int8", 1000), ("int8", -129), ("uint8", 256), ("int16", 1 << 15)]
)
@pytest.mark.parametrize("op", ["+", "-", "*", "//", "%", "**"])
def test_an_int_outside_a_narrow_column_raises_as_numpy(dtype, value, op):
    f = _ARITH_OPS[op]
    with pytest.raises(OverflowError):
        f(np.array([1], dtype=dtype), value)
    with pytest.raises(OverflowError):
        f(Series([1]).astype(dtype), value)


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize("op", ["//", "%", "**"])
def test_floordiv_mod_and_pow_of_uint64_take_an_int_past_int64_as_numpy(op):
    f = _ARITH_OPS[op]
    a = np.array([1, 2, 7, 1 << 63], dtype="uint64")
    got = f(Series.from_numpy(a), 1 << 63)
    assert got.dtype == DType.UINT64
    assert got.to_list() == f(a, 1 << 63).tolist()


@pytest.mark.parametrize("left", [np.int64(3), np.float32(2.5), np.uint8(4), np.bool_(True)])
@pytest.mark.parametrize("op", ["+", "-", "*", "/", "**"])
def test_a_numpy_scalar_on_the_left_of_a_series_op_gives_a_series(left, op):
    if op == "-" and isinstance(left, np.bool_):
        pytest.skip("numpy refuses a boolean subtract")
    f = _ARITH_OPS[op]
    p = pd.Series([1, 2, 4])
    got = f(left, Series.from_pandas(p))
    assert isinstance(got, Series)
    assert _nan_eq(got.to_list(), f(left, p).tolist())


def test_a_frame_op_on_a_frame_with_no_numeric_column_raises_as_pandas():
    p = pd.DataFrame({"s": ["a", "b"]})
    with pytest.raises(TypeError):
        p - 1
    with pytest.raises(TypeError):
        DataFrame.from_pandas(p) - 1


def test_a_float16_frame_column_takes_part_in_a_frame_op():
    p = pd.DataFrame({"h": pd.Series([1.5, 2.0], dtype="float16")})
    got = DataFrame.from_pandas(p) * 2
    assert got["h"].dtype == DType.FLOAT16
    assert got["h"].to_list() == (p * 2)["h"].tolist()


@pytest.mark.parametrize(
    "expr", [col("u") + (-1), col("u") - 300, col("i") + 1000, col("i") * -129]
)
def test_an_expression_refuses_an_int_literal_outside_a_narrow_column(expr):
    d = DataFrame.from_pandas(
        pd.DataFrame({"u": pd.Series([1, 2], dtype="uint8"), "i": pd.Series([1, -2], dtype="int8")})
    )
    with pytest.raises(DFTUtilsError, match="out of range"):
        d.with_columns(expr.alias("x"))


def test_an_array_or_a_pandas_series_on_the_left_still_computes_as_numpy():
    s = Series([1.0, 2.0, 3.0])
    got = np.array([1.0, 2.0, 3.0]) + s
    assert isinstance(got, np.ndarray) and got.tolist() == [2.0, 4.0, 6.0]
    assert (pd.Series([1.0, 1.0, 1.0]) + s).tolist() == [2.0, 3.0, 4.0]
    assert np.log(Series([1.0])).tolist() == [0.0]


@pytest.mark.skipif(not _NUMPY_2, reason="numpy 1 casts by value, not by NEP 50")
@pytest.mark.parametrize("value", [np.float16(1.5), np.float32(1.5), np.int8(3), np.bool_(True)])
@pytest.mark.parametrize("method", ["floordiv", "mod", "pow"])
def test_a_named_op_takes_a_numpy_scalar_as_pandas(method, value):
    p = pd.Series([1, 2, 7], dtype="int8")
    got = getattr(Series.from_pandas(p), method)(value)
    want = getattr(p, method)(value)
    assert got.dtype.name.lower() == str(want.dtype)
    if method == "pow":
        assert _ulp_eq(got.to_list(), want.tolist(), str(want.dtype))
    else:
        assert got.to_list() == want.tolist()


@pytest.mark.skipif(not _NUMPY_2, reason="pandas on numpy 1 divides a big int as objects")
@pytest.mark.parametrize("value", [5, 2**63, -(2**63) - 1, 2**64])
def test_an_int_over_a_bool_series_divides_as_pandas(value):
    p = pd.Series([True, False])
    got = value / Series.from_pandas(p)
    want = value / p
    assert got.dtype.name.lower() == str(want.dtype)
    assert got.to_list() == want.tolist()


@pytest.mark.parametrize("value", [True, False, np.bool_(True)])
@pytest.mark.parametrize("method", ["floordiv", "mod", "pow"])
def test_a_named_op_on_a_bool_series_with_a_bool_matches_the_operator(method, value):
    s = Series([True, False, True])
    op = {"floordiv": operator.floordiv, "mod": operator.mod, "pow": operator.pow}[method]
    got = getattr(s, method)(value)
    want = op(s, value)
    assert got.dtype == want.dtype == DType.INT8
    assert got.to_list() == want.to_list()


def test_an_array_on_the_left_of_a_frame_op_is_refused_clearly():
    df = DataFrame.from_dict({"a": [1, 2]})
    with pytest.raises(TypeError, match="not ndarray"):
        np.array([1, 2]) + df


@pytest.mark.parametrize("op", [operator.floordiv, operator.mod, operator.pow])
@pytest.mark.parametrize("dtype", ["bool", "int8", "uint8", "int64", "float16", "float32"])
def test_a_lazy_floordiv_mod_or_pow_declares_the_type_it_gives(dtype, op):
    values = [True, True, True] if dtype == "bool" else [1, 2, 5]
    bad = []
    for other in ["bool", "int16", "uint64", "float64", 3, 2.5]:
        cols = {"x": pd.Series(values, dtype=dtype)}
        if isinstance(other, str):
            cols["y"] = pd.Series([True] * 3 if other == "bool" else [2, 2, 3], dtype=other)
        df = DataFrame.from_pandas(pd.DataFrame(cols))
        rhs = col("y") if isinstance(other, str) else other
        for expr in (op(col("x"), rhs), op(rhs, col("x"))):
            lf = df.lazy().with_columns(expr.alias("r"))
            declared = dict(lf.collect_schema())["r"]
            got = lf.collect()["r"].dtype
            if declared != got:
                bad.append(f"{dtype} {op.__name__} {other}: declared {declared} gives {got}")
    assert not bad, "\n".join(bad)


@pytest.mark.parametrize("dtype", ["int8", "int16", "int32", "int64"])
def test_a_negative_integer_exponent_column_is_refused_for_each_width(dtype):
    exponent = Series.from_pandas(pd.Series([-1, 2], dtype=dtype))
    base = Series.from_pandas(pd.Series([2, 3], dtype=dtype))
    for f in (lambda: 2**exponent, lambda: base**exponent):
        with pytest.raises(ValueError, match="negative integer powers"):
            f()


def test_lazy_temporal_arithmetic_declares_and_gives_the_kernels_type():
    p = pd.DataFrame(
        {
            "t": pd.to_datetime(["2024-01-01", "2024-01-02"]).as_unit("us"),
            "t2": pd.to_datetime(["2023-12-31", "2024-01-01"]).as_unit("us"),
            "d": pd.to_timedelta(["1h", "2h"]).as_unit("us"),
        }
    )
    df = DataFrame.from_pandas(p)
    cases = {
        "t + d": (col("t") + col("d"), p["t"] + p["d"]),
        "d + t": (col("d") + col("t"), p["d"] + p["t"]),
        "t - t2": (col("t") - col("t2"), p["t"] - p["t2"]),
        "t - d": (col("t") - col("d"), p["t"] - p["d"]),
        "d * 2": (col("d") * 2, p["d"] * 2),
        "2 * d": (2 * col("d"), 2 * p["d"]),
    }
    for name, (expr, want) in cases.items():
        lf = df.lazy().with_columns(expr.alias("r"))
        got = lf.collect()["r"]
        assert dict(lf.collect_schema())["r"] == got.dtype, name
        assert got.to_list() == want.tolist(), name
    df = DataFrame.from_pandas(p.assign(i=[1, 2]))
    refused = (col("t") * col("d"), col("t") + 1, col("t") + col("i"))
    for expr in refused:
        with pytest.raises(ValueError, match="is not defined"):
            df.lazy().with_columns(expr.alias("r")).collect()
    with pytest.raises(ValueError, match="not a float"):
        df.lazy().with_columns((col("d") * 2.5).alias("r")).collect()
    # The tick kernels would truncate a float factor; pandas scales by it.
    with pytest.raises(TypeError):
        Series.from_pandas(p["d"]) * 2.5


def test_a_lazy_text_plus_text_joins_the_strings():
    df = DataFrame.from_dict({"a": ["x", "y"], "b": ["1", "2"]})
    lf = df.lazy().select([(col("a") + col("b")).alias("c")])
    assert lf.collect()["c"].to_list() == ["x1", "y2"]
    wc = df.lazy().with_columns((col("a") + col("b")).alias("c"))
    assert wc.collect()["c"].to_list() == ["x1", "y2"]
    with pytest.raises(ValueError, match="take only"):
        df.lazy().with_columns((col("a") - col("b")).alias("c")).collect()
    filtered = df.lazy().filter(col("a") == "x").select([(col("a") + col("b")).alias("c")])
    assert filtered.collect()["c"].to_list() == ["x1"]


def test_a_lazy_floordiv_on_text_declares_no_type_and_fails_when_it_runs():
    df = DataFrame.from_dict({"s": ["a", "b"]})
    lf = df.lazy().with_columns((col("s") // 2).alias("s"))
    assert dict(lf.collect_schema())["s"] == DType.UNKNOWN
    for batch in (0, 1, 4096):
        with pytest.raises(DFTUtilsError):
            lf.collect(batch)


def test_a_wrapped_temporal_column_keeps_its_unit_and_timezone_in_the_schema():
    from dftracer.utils import dftracer_utils_ext as ext
    from dftracer.utils import if_else

    def retype(kind, unit, zone=""):
        return ext._series_retype(Series([10, 20, 30]), int(kind), unit, zone)

    df = DataFrame(
        {
            "t_ns": retype(DType.TIMESTAMP, 3),
            "t2_ns": retype(DType.TIMESTAMP, 3),
            "t_utc": retype(DType.TIMESTAMP, 2, "UTC"),
            "t_ny": retype(DType.TIMESTAMP, 2, "America/New_York"),
            "d_us": retype(DType.DURATION, 2),
            "d_ns": retype(DType.DURATION, 3),
            "c": Series([True, False, True]),
            "f": Series([1.5, 2.5, 3.5]),
        }
    )
    c = col("c")
    cases = {
        "if_else + d": if_else(c, col("t_ns"), col("t2_ns")) + col("d_us"),
        "if_else - t": if_else(c, col("t_ns"), col("t2_ns")) - col("t2_ns"),
        "tz if_else + d": if_else(c, col("t_utc"), col("t_utc")) + col("d_us"),
        "duration if_else + d": if_else(c, col("d_ns"), col("d_ns")) + col("d_us"),
    }
    for name, expr in cases.items():
        plan = df.lazy().with_columns(expr.alias("r"))
        declared = next(f[1:4] for f in ext.LazyFrame.output_schema(plan) if f[0] == "r")
        got = plan.collect()["r"]
        assert declared == (int(got.type), got.time_unit, got.timezone), name
    refused = (
        if_else(c, col("t_utc"), col("t_ny")),
        if_else(c, col("t_ns"), col("d_ns")),
        if_else(c, col("t_ns"), 5),
        if_else(c, col("t_ns"), 2.5),
        if_else(c, col("d_ns"), col("f")),
    )
    for expr in refused:
        with pytest.raises(ValueError, match="one type, unit, timezone and scale"):
            df.lazy().with_columns(expr.alias("r")).collect()


def test_a_group_transform_over_a_duration_keeps_working():
    p = pd.DataFrame(
        {"k": [1, 1, 2, 1], "d": pd.to_timedelta(["1h", "2h", "3h", None]).as_unit("us")}
    )
    g = DataFrame.from_pandas(p).group_by("k")
    summed = g.cumsum()["d"].to_pandas()
    assert str(summed.dtype) == "timedelta64[us]"
    assert summed.tolist()[:3] == p.groupby("k")["d"].cumsum().tolist()[:3]
    assert summed.isna().tolist() == [False, False, False, True]
    assert g.cummax()["d"].to_list() == p.groupby("k")["d"].cummax().tolist()[:3] + [None]
    assert g.rank()["d"].to_list() == [1.0, 2.0, 1.0, None]


def test_a_group_pct_change_over_a_frame_with_a_duration_matches_pandas():
    p = pd.DataFrame(
        {
            "k": [1, 1, 2, 2],
            "f": [1.0, 2.0, 3.0, 6.0],
            "d": pd.to_timedelta(["1h", "2h", "3h", "6h"]).as_unit("us"),
        }
    )
    got = DataFrame.from_pandas(p).group_by("k").pct_change()
    want = p.groupby("k")[["f", "d"]].pct_change()
    for c in ("f", "d"):
        assert got[c].to_list() == [None if pd.isna(v) else v for v in want[c]]


def test_a_duration_series_pct_change_matches_pandas():
    p = pd.Series(pd.to_timedelta(["1h", "2h", None, "0h", "3h", "6h"]).as_unit("us"))
    s = Series.from_pandas(p)
    want = [None if pd.isna(v) else v for v in p.pct_change(fill_method=None)]
    assert s.pct_change().to_list() == want
    plan = DataFrame({"d": s}).lazy().with_columns(col("d").pct_change().alias("r"))
    got = plan.collect()["r"]
    assert got.to_list() == want
    assert plan.schema["r"] == got.dtype == DType.FLOAT64
    # A ratio that is not exact rounds as pandas' c / o - 1 does.
    for pair in ([3000, 4000], [3, 7]):
        q = pd.Series(pd.to_timedelta(pair, unit="us"))
        got_ratio = Series.from_pandas(q).pct_change().to_list()[1]
        assert got_ratio == q.pct_change(fill_method=None).iloc[1]


def test_where_with_a_number_on_a_temporal_series_is_refused():
    s = Series.from_pandas(pd.Series(pd.to_timedelta(["1h", "2h", "3h"])))
    mask = Series([True, False, True])
    for op in (s.where, s.mask):
        for other in (1.5, 2):
            with pytest.raises(TypeError, match="must be a Series or null"):
                op(mask, other)
    assert s.where(mask).to_list()[1] is None
    # NaN on a temporal column is NaT in pandas, a null here.
    assert s.where(mask, float("nan")).to_list()[1] is None
    assert s.mask(mask, float("nan")).to_list()[0] is None
    assert s.where(mask, np.float32("nan")).to_list()[1] is None
    for other in (np.array([1.0, 2.0, 3.0]), decimal.Decimal("NaN"), np.timedelta64(5, "s")):
        with pytest.raises(TypeError, match="must be a Series"):
            s.where(mask, other)
    f = Series([1.0, 2.0, 3.0])
    for other in (np.float32(0.5), np.int64(9)):
        want = pd.Series([1.0, 2.0, 3.0]).mask(pd.Series([True, False, True]), other)
        assert f.mask(mask, other).to_list() == want.tolist()


def test_a_float32_pct_change_keeps_float32_as_pandas():
    p = pd.Series([3.0, 7.0, None, 2.0, 5.0], dtype="float32")
    want = p.pct_change(fill_method=None)
    s = Series.from_pandas(p)
    got = s.pct_change()
    assert got.dtype == DType.FLOAT32
    assert got.to_list()[1:] == [None if pd.isna(v) else v for v in want.tolist()[1:]]
    plan = DataFrame({"x": s}).lazy().with_columns(col("x").pct_change().alias("r"))
    assert plan.schema["r"] == plan.collect()["r"].dtype == DType.FLOAT32
    assert DataFrame({"x": s}).pct_change()["x"].dtype == DType.FLOAT32
    grouped = DataFrame({"k": Series([1, 1, 1, 1, 1]), "x": s}).group_by("k").pct_change()
    assert grouped["x"].to_list() == got.to_list()


def test_a_frame_pct_change_takes_a_duration_and_refuses_a_timestamp():
    p = pd.DataFrame({"f": [1.0, 2.0, 4.0], "d": pd.to_timedelta([3000, 4000, 8000], unit="us")})
    got = DataFrame.from_pandas(p).pct_change()
    want = p.pct_change(fill_method=None)
    for c in ("f", "d"):
        assert got[c].to_list()[1:] == want[c].tolist()[1:]
    assert got["d"].to_list()[0] is None
    stamped = p.assign(t=pd.to_datetime([1, 2, 3], unit="s"))
    with pytest.raises(TypeError):
        stamped.pct_change(fill_method=None)
    with pytest.raises(TypeError, match="pct_change takes no timestamp column"):
        DataFrame.from_pandas(stamped).pct_change()
    with pytest.raises(ZeroDivisionError):
        p.assign(b=[True, False, True]).pct_change(fill_method=None)
    with pytest.raises(TypeError, match="pct_change takes no bool column"):
        DataFrame.from_pandas(p.assign(b=[True, False, True])).pct_change()
    half = DataFrame({"h": Series.from_pandas(pd.Series([1.0, 2.0, 4.0], dtype="float16"))})
    assert half.pct_change()["h"].dtype == DType.FLOAT16
    assert half.pct_change()["h"].to_list() == [None, 1.0, 1.0]


def test_a_float16_series_scan_rounds_every_step_to_binary16():
    """numpy's float16 accumulate rounds each step, so 2048 plus three ones
    stays 2048; a sum carried in float32 and rounded once at the end gives 2050
    and 2052 instead."""
    p = pd.Series(np.array([2048.0, 1.0, 1.0, 1.0], dtype=np.float16))
    s = Series.from_pandas(p)
    assert s.dtype == DType.FLOAT16
    for name in ("cumsum", "cumprod", "cummax", "cummin"):
        want = getattr(p, name)()
        got = getattr(s, name)()
        assert got.dtype == DType.FLOAT16, name
        assert got.to_list() == [float(v) for v in want], name
    assert s.cumsum().to_list() == [2048.0] * 4


def test_a_float16_running_product_rounds_every_step_to_binary16():
    p = pd.Series(
        np.array(
            [2.046875, 3.802734375, 0.57666015625, 3.794921875, 1.2470703125], dtype=np.float16
        )
    )
    got = Series.from_pandas(p).cumprod()
    assert got.dtype == DType.FLOAT16
    assert got.to_list() == [float(v) for v in p.cumprod()]
    # A product carried in float32 rounds once and gives 21.25 here.
    assert got.to_list()[-1] == 21.234375


def test_a_float16_running_extreme_orders_by_value():
    p = pd.Series(np.array([-2.0, 1.0, -0.5], dtype=np.float16))
    s = Series.from_pandas(p)
    assert s.cummax().to_list() == [float(v) for v in p.cummax()]
    assert s.cummin().to_list() == [float(v) for v in p.cummin()]


def test_a_float16_diff_and_pct_change_round_to_binary16():
    p = pd.Series(np.array([3.0, 1.0, 7.0], dtype=np.float16))
    s = Series.from_pandas(p)
    got = s.diff()
    assert got.dtype == DType.FLOAT16
    assert got.to_list() == [None if pd.isna(v) else float(v) for v in p.diff()]
    for values in (p, pd.Series(np.array([2048.0, 1.0], dtype=np.float16))):
        assert Series.from_pandas(values).diff().to_list() == [
            None if pd.isna(v) else float(v) for v in values.diff()
        ]
    ratio = s.pct_change()
    assert ratio.dtype == DType.FLOAT16
    assert ratio.to_list() == [
        None if pd.isna(v) else float(v) for v in p.pct_change(fill_method=None)
    ]
    # 1/3 rounds to binary16 before the minus one: -0.666992, not -0.666504.
    assert ratio.to_list()[1] == float(p.pct_change(fill_method=None).iloc[1])


def test_a_float16_group_rank_is_float64_as_pandas():
    values = np.array([1.0, 2.0, 4.0, 8.0], dtype=np.float16)
    p = pd.DataFrame({"g": [1, 1, 2, 2], "v": values})
    d = DataFrame({"g": [1, 1, 2, 2], "v": Series.from_pandas(pd.Series(values))})
    want_rank = p.groupby("g").rank()["v"]
    assert str(want_rank.dtype) == "float64"
    for face in (d.group_by("g"), d.lazy().group_by("g")):
        out = face.rank()
        out = out.collect() if hasattr(out, "collect") else out
        assert out["v"].dtype == DType.FLOAT64
        assert out["v"].to_list() == [float(v) for v in want_rank]


def test_a_float16_group_transform_keeps_the_column_beside_an_int64_one():
    values = np.array([1.5, 2.5, 3.5, 4.5], dtype=np.float16)
    p = pd.DataFrame({"g": [1, 1, 2, 2], "f": values, "i": [1, 2, 3, 4]})
    d = DataFrame(
        {
            "g": [1, 1, 2, 2],
            "f": Series.from_pandas(pd.Series(values)),
            "i": Series([1, 2, 3, 4], dtype=DType.INT64),
        }
    )
    want = p.groupby("g").cummax()
    assert list(want.columns) == ["f", "i"]
    for face in (d.group_by("g"), d.lazy().group_by("g")):
        out = face.cummax()
        out = out.collect() if hasattr(out, "collect") else out
        assert list(out.columns) == ["f", "i"]
        assert out["f"].dtype == DType.FLOAT16
        assert out["f"].to_list() == [float(v) for v in want["f"]]
        assert out["i"].to_list() == [int(v) for v in want["i"]]


def _group_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "k": [1, 1, 1, 2, 2],
            "f": [1.0, np.inf, np.nan, -np.inf, 2.0],
            "ts": pd.to_datetime(
                ["2024-01-01", "2024-01-03", None, "2024-01-02", "2024-01-05"]
            ).as_unit("ns"),
            "td": pd.to_timedelta([1, 2, None, 3, 4], unit="s").as_unit("ns"),
        }
    )


@pytest.mark.parametrize("op", ["cumsum", "cumprod", "cummax", "cummin", "rank", "diff"])
def test_a_group_running_op_keeps_an_infinity_as_pandas(op):
    p = _group_frame()[["k", "f"]]
    got = getattr(DataFrame.from_pandas(p).group_by("k"), op)()["f"].to_list()
    want = getattr(p.groupby("k")["f"], op)().tolist()
    if op == "cumsum":
        # pandas' Kahan sum computes inf - inf for [-inf, 2]; numpy's cumsum
        # and ours keep -inf.
        assert math.isnan(want[4])
        want[4] = -math.inf
    assert _nan_eq(got, want)


@pytest.mark.parametrize("op", ["cumsum", "cummax", "cummin", "diff", "rank"])
@pytest.mark.parametrize("column", ["ts", "td"])
def test_a_group_op_over_a_time_column_matches_pandas(op, column):
    p = _group_frame()[["k", column]]
    grouped = DataFrame.from_pandas(p).group_by("k")
    want_raises = column == "ts" and op == "cumsum"
    if want_raises:
        with pytest.raises(TypeError):
            getattr(p.groupby("k")[column], op)()
        with pytest.raises(TypeError, match="cumsum takes no timestamp column"):
            getattr(grouped, op)()
        return
    got = getattr(grouped, op)()[column].to_pandas()
    want = getattr(p.groupby("k")[column], op)()
    assert str(got.dtype) == str(want.dtype)
    assert got.isna().tolist() == want.isna().tolist()
    assert got.dropna().tolist() == want.dropna().tolist()


@pytest.mark.parametrize(
    ("column", "op"),
    [("ts", "cumprod"), ("ts", "pct_change"), ("td", "cumprod")],
)
def test_a_group_op_pandas_refuses_on_a_time_column_raises_type_error(column, op):
    p = _group_frame()[["k", "f", column]]
    with pytest.raises(TypeError):
        getattr(p.groupby("k"), op)()
    for grouped in (
        DataFrame.from_pandas(p).group_by("k"),
        DataFrame.from_pandas(p).lazy().group_by("k"),
    ):
        with pytest.raises(TypeError, match=f"{op} takes no"):
            getattr(grouped, op)()


def test_a_group_cummax_over_a_date_keeps_the_dates():
    days = [datetime.date(2024, 1, 3), datetime.date(2024, 1, 1), datetime.date(2024, 1, 5)]
    p = pd.DataFrame({"k": [1, 1, 1], "d": pd.Series(days, dtype="date32[pyarrow]")})
    grouped = DataFrame.from_pandas(p).group_by("k")
    assert grouped.cummax()["d"].to_list() == [days[0], days[0], days[2]]
    assert grouped.cummin()["d"].to_list() == [days[0], days[1], days[1]]


def test_a_lazy_group_diff_and_cumsum_keep_the_time_types():
    p = _group_frame()[["k", "ts", "td"]]
    lazy = DataFrame.from_pandas(p).lazy().group_by("k")
    diffed = lazy.diff().collect()
    assert str(diffed["ts"].to_pandas().dtype) == "timedelta64[ns]"
    assert (
        diffed["ts"].to_pandas().dropna().tolist() == p.groupby("k")["ts"].diff().dropna().tolist()
    )
    summed = DataFrame.from_pandas(p[["k", "td"]]).lazy().group_by("k").cumsum().collect()
    assert summed["td"].to_pandas().tolist()[:2] == p.groupby("k")["td"].cumsum().tolist()[:2]


@pytest.mark.parametrize("op", ["diff", "cumsum", "cummax", "cummin"])
def test_a_frame_scan_takes_a_duration_column_as_pandas(op):
    p = pd.DataFrame({"td": pd.to_timedelta([1, 2, 4], unit="ns"), "x": [1.0, 2.0, 3.0]})
    got = getattr(DataFrame.from_pandas(p), op)()["td"].to_pandas()
    # pandas 2 DataFrame.cumsum over a timedelta raises IndexError; the Series
    # form gives the same column on every version.
    want = getattr(p["td"], op)()
    assert str(got.dtype) == str(want.dtype)
    assert got.isna().tolist() == want.isna().tolist()
    assert got.dropna().tolist() == want.dropna().tolist()


def test_a_scan_pandas_refuses_on_a_time_column_raises_type_error():
    ts = pd.Series(pd.to_datetime(["2024-01-01", "2024-01-03"]))
    td = pd.Series(pd.to_timedelta([1, 2], unit="s"))
    for p, op in ((ts, "cumsum"), (ts, "cumprod"), (td, "cumprod")):
        with pytest.raises(TypeError):
            getattr(p, op)()
        with pytest.raises(TypeError, match=f"{op} takes no"):
            getattr(Series.from_pandas(p), op)()
        with pytest.raises(TypeError, match=f"{op} takes no"):
            getattr(DataFrame.from_pandas(p.to_frame("c")), op)()


@pytest.mark.parametrize("op", ["cumsum", "cumprod", "cummax", "cummin"])
@pytest.mark.parametrize("dtype", ["float32", "float64"])
def test_a_group_running_op_skips_a_nan_as_pandas(op, dtype):
    p = pd.DataFrame(
        {
            "k": [1, 1, 1, 2, 2, 2],
            "v": np.array([np.nan, 1.0, 2.0, 4.0, np.nan, 0.5], dtype=dtype),
        }
    )
    want = getattr(p.groupby("k")["v"], op)()
    frame = DataFrame.from_pandas(p)
    frames = [frame]
    if op != "cumprod":
        # A Duration column sends the frame through the composed window plan;
        # cumprod refuses it, and the C++ test covers that path.
        frames.append(DataFrame.from_pandas(p.assign(d=pd.to_timedelta(range(6), unit="s"))))
    for f in frames:
        assert _nan_eq(getattr(f.group_by("k"), op)()["v"].to_list(), want.tolist())


def _plain(values) -> list:
    return [None if pd.isna(x) else x for x in values]


@pytest.mark.parametrize("op", ["cumsum", "cumprod", "cummax", "cummin", "rank"])
def test_a_group_op_over_a_bool_column_matches_pandas(op):
    p = pd.DataFrame(
        {
            "k": [1, 1, 2, 2, 1, 2],
            "b": pd.array([True, None, True, False, False, True], dtype="boolean"),
        }
    )
    want = getattr(p.groupby("k")["b"], op)()
    frame = DataFrame.from_pandas(p)
    eager = getattr(frame.group_by("k"), op)()["b"].to_pandas()
    lazy = getattr(frame.lazy().group_by("k"), op)().collect()["b"].to_pandas()
    for got in (eager, lazy):
        # to_pandas gives a float column as numpy float64, never Float64.
        assert got.dtype == want.dtype or (op == "rank" and got.dtype == "float64")
        assert _plain(got) == _plain(want)


def _group_results(frame, op, **kwargs):
    """The eager and the collected lazy result of a group-by ``k`` op."""
    for grouped in (frame.group_by("k"), frame.lazy().group_by("k")):
        got = getattr(grouped, op)(**kwargs)
        yield got.collect() if hasattr(got, "collect") else got


@pytest.mark.parametrize("op", ["diff", "pct_change"])
def test_a_group_op_pandas_refuses_on_a_bool_column_raises_type_error(op):
    p = pd.DataFrame({"k": [1, 1], "f": [1.0, 2.0], "b": pd.array([True, False], dtype="boolean")})
    with pytest.raises((TypeError, NotImplementedError)):
        getattr(p.groupby("k"), op)()
    frame = DataFrame.from_pandas(p)
    for grouped in (frame.group_by("k"), frame.lazy().group_by("k")):
        with pytest.raises(TypeError, match=f"{op} takes no bool column"):
            getattr(grouped, op)()


@pytest.mark.parametrize("method", ["average", "min", "max", "dense", "first"])
@pytest.mark.parametrize("ascending", [True, False])
@pytest.mark.parametrize(
    ("dtype", "values"),
    [
        ("uint64", [0, 2**63, 2**64 - 1, 5, 5, 2**63]),
        ("uint8", [0, 255, 7, 7, 1, 3]),
        ("int64", [-(2**63), 2**63 - 1, 0, 0, -1, 4]),
    ],
)
def test_a_group_rank_takes_every_integer_as_pandas(dtype, values, method, ascending):
    p = pd.DataFrame({"k": [1, 1, 1, 2, 2, 2], "v": np.array(values, dtype=dtype)})
    want = p.groupby("k")["v"].rank(method=method, ascending=ascending)
    frame = DataFrame.from_pandas(p)
    for got in _group_results(frame, "rank", method=method, ascending=ascending):
        assert got["v"].to_list() == want.tolist()


@pytest.mark.parametrize("method", ["average", "min", "max", "dense", "first"])
@pytest.mark.parametrize("ascending", [True, False])
@pytest.mark.parametrize("dtype", [pa.float64(), pa.float32()])
def test_a_group_rank_leaves_a_real_nan_out_of_the_count(method, ascending, dtype):
    # from_arrow keeps a NaN as a value, where from_pandas makes it null.
    nan = float("nan")
    table = pa.table(
        {
            "k": [1, 1, 1, 2, 2, 2, 2],
            "f": pa.array([1.0, nan, 2.0, nan, 3.0, None, 3.0], type=dtype),
        }
    )
    want = table.to_pandas().groupby("k")["f"].rank(method=method, ascending=ascending)
    frame = DataFrame.from_arrow(table)
    for got in _group_results(frame, "rank", method=method, ascending=ascending):
        assert _plain(got["f"].to_list()) == _plain(want.tolist())


# Nanoseconds of each value, so a Duration of any unit compares with pandas.
def _nanos(values):
    return [None if pd.isna(v) else pd.Timedelta(v).value for v in values]


def _temporal_frame(kind: str) -> pd.DataFrame:
    """A two-key frame over a date32/date64/time32/time64 column."""
    if kind.startswith("date"):
        values = [
            datetime.date(2024, 1, 1),
            datetime.date(2024, 1, 3),
            datetime.date(2024, 1, 2),
            None,
        ]
    else:
        values = [datetime.time(1), datetime.time(3), datetime.time(2), None]
    return pd.DataFrame(
        {"k": [1, 1, 2, 2], "v": pd.Series(values, dtype=pd.ArrowDtype(pa.type_for_alias(kind)))}
    )


_TEMPORAL_UNITS = {
    "date32": 0,
    "date64": 1,
    "time32[s]": 0,
    "time32[ms]": 1,
    "time64[us]": 2,
    "time64[ns]": 3,
}


@pytest.mark.parametrize(("kind", "unit"), sorted(_TEMPORAL_UNITS.items()))
def test_a_temporal_diff_gives_the_duration_pandas_gives(kind, unit):
    p = _temporal_frame(kind)
    frame = DataFrame.from_pandas(p)
    want = p["v"].diff()
    got = Series.from_pandas(p["v"]).diff()
    assert got.type == DType.DURATION
    assert got.time_unit == unit
    assert _nanos(got.to_pandas()) == _nanos(want)
    assert _nanos(frame.diff()["v"].to_pandas()) == _nanos(want)
    for out in _group_results(frame, "diff"):
        assert out["v"].type == DType.DURATION
        assert out["v"].time_unit == unit
        assert _nanos(out["v"].to_pandas()) == _nanos(p.groupby("k")["v"].diff())


@pytest.mark.parametrize(("kind", "unit"), sorted(_TEMPORAL_UNITS.items()))
def test_a_lazy_column_diff_declares_the_duration_collect_gives(kind, unit):
    from dftracer.utils import dftracer_utils_ext as ext

    p = _temporal_frame(kind)
    plan = DataFrame.from_pandas(p).lazy().select([col("v").diff().alias("v")])
    declared = next(f[1:4] for f in ext.LazyFrame.output_schema(plan) if f[0] == "v")
    got = plan.collect()["v"]
    assert declared == (int(got.type), got.time_unit, got.timezone)
    assert declared[0] == int(DType.DURATION)
    assert declared[1] == unit


@pytest.mark.parametrize("kind", sorted(_TEMPORAL_UNITS))
def test_a_temporal_pct_change_raises_type_error(kind):
    p = _temporal_frame(kind)["v"]
    # pandas 2.0 lets pyarrow refuse the divide, later pandas raises TypeError.
    with pytest.raises((TypeError, pa.ArrowNotImplementedError)):
        p.pct_change(fill_method=None)
    with pytest.raises(TypeError, match="pct_change takes no"):
        Series.from_pandas(p).pct_change()
    plan = DataFrame.from_pandas(p.to_frame("v")).lazy()
    with pytest.raises(TypeError, match="pct_change takes no"):
        plan.with_columns(col("v").pct_change().alias("v"))


@pytest.mark.parametrize("op", ["cumsum", "cumprod", "cummax", "cummin"])
def test_a_bool_scan_matches_pandas(op):
    p = pd.Series(pd.array([True, None, False, True], dtype="boolean"))
    want = getattr(p, op)()
    got = getattr(Series.from_pandas(p), op)()
    assert got.type == (DType.BOOL if op in ("cummax", "cummin") else DType.INT64)
    assert _plain(got.to_list()) == _plain(want.tolist())
    frame = getattr(DataFrame.from_pandas(p.to_frame("b")), op)()["b"]
    assert frame.type == got.type
    assert _plain(frame.to_list()) == _plain(want.tolist())


@pytest.mark.parametrize("op", ["cumsum", "cumprod", "cummax", "cummin"])
def test_a_bool_lazy_scan_declares_the_type_collect_gives(op):
    from dftracer.utils import dftracer_utils_ext as ext

    p = pd.Series(pd.array([True, None, False, True], dtype="boolean"))
    plan = (
        DataFrame.from_pandas(p.to_frame("b")).lazy().select([getattr(col("b"), op)().alias("b")])
    )
    declared = next(f[1:4] for f in ext.LazyFrame.output_schema(plan) if f[0] == "b")
    got = plan.collect()["b"]
    assert declared == (int(got.type), got.time_unit, got.timezone)
    assert declared[0] == int(DType.BOOL if op in ("cummax", "cummin") else DType.INT64)
    assert _plain(got.to_list()) == _plain(getattr(p, op)().tolist())


# A float NaN is a present value, and pandas fills over it like a null: a
# forward (or backward) fill copies the nearest value across it, and a NaN with
# no value before (after) it stays a NaN, never a null.
_FILL_VALS = [1.0, float("nan"), float("nan"), 4.0, float("nan")]


def _float_data(vals, dtype, make):
    if make == "arrow":
        return pa.array(vals, type=pa.float32() if dtype is np.float32 else pa.float64())
    return np.array(vals, dtype=dtype)


def _float_series(vals, dtype, make):
    data = _float_data(vals, dtype, make)
    if make == "arrow":
        return Series.from_arrow(data), pd.Series(data.to_pandas())
    return Series.from_numpy(data), pd.Series(data)


@pytest.mark.parametrize("dtype", [np.float64, np.float32])
@pytest.mark.parametrize("make", ["arrow", "numpy"])
@pytest.mark.parametrize("op", ["ffill", "bfill"])
def test_a_series_fill_fills_over_a_float_nan(op, make, dtype):
    s, p = _float_series(_FILL_VALS, dtype, make)
    got = getattr(s, op)()
    assert _nan_eq(got.to_list(), getattr(p, op)().tolist())
    # A NaN stays a NaN: no row becomes a null.
    assert got.is_null().to_list() == [False] * len(_FILL_VALS)


def _keyed_nan_frame(dtype, make):
    """The NaN fill values under two keys, ours and pandas'. Ours is built
    from the Series so the NaN stays a NaN: a frame from pandas reads pandas'
    float NaN as a null."""
    s, p = _float_series(_FILL_VALS, dtype, make)
    keys = [1, 1, 2, 2, 2]
    df = DataFrame({"k": Series(keys), "v": s})
    assert df["v"].is_null().to_list() == [False] * len(_FILL_VALS)
    return df, pd.DataFrame({"k": keys, "v": p})


@pytest.mark.parametrize("dtype", [np.float64, np.float32])
@pytest.mark.parametrize("make", ["arrow", "numpy"])
@pytest.mark.parametrize("op", ["ffill", "bfill"])
def test_a_frame_fill_fills_over_a_float_nan(op, make, dtype):
    df, p = _keyed_nan_frame(dtype, make)
    got = getattr(df, op)()
    assert _nan_eq(got["v"].to_list(), getattr(p, op)()["v"].tolist())
    assert got["v"].is_null().to_list() == [False] * len(_FILL_VALS)


@pytest.mark.parametrize("dtype", [np.float64, np.float32])
@pytest.mark.parametrize("make", ["arrow", "numpy"])
@pytest.mark.parametrize("op", ["ffill", "bfill"])
def test_a_group_fill_fills_over_a_float_nan(op, make, dtype):
    df, p = _keyed_nan_frame(dtype, make)
    want = getattr(p.groupby("k"), op)()["v"].tolist()
    assert _nan_eq(getattr(df.group_by("k"), op)()["v"].to_list(), want)
    lazy = getattr(df.lazy().group_by("k"), op)().collect()
    assert _nan_eq(lazy["v"].to_list(), want)
    # The one-column form of the same thing.
    assert _nan_eq(getattr(df.group_by("k")["v"], op)().to_list(), want)


def test_a_group_fill_over_a_nan_carries_across_stream_chunks():
    # One group over many morsels: a chunk that ends inside the group hands
    # the fill the value it reached, and a NaN before the first value stays.
    n = 400
    vals = [float("nan") if i % 7 == 3 else float(i) for i in range(n)]
    vals[0] = float("nan")
    p = pd.DataFrame({"k": [0] * n, "v": vals})
    df = DataFrame.from_pandas(p)
    want = p.groupby("k").ffill()["v"].tolist()
    for budget, morsel in ((1, 7), (1 << 12, 64)):
        got = df.lazy().memory_budget(budget).group_by("k").ffill().collect(morsel)
        assert _nan_eq(got["v"].to_list(), want)


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
def test_a_duration_pct_change_is_the_ratio_of_ticks(unit):
    # A ratio does not depend on the unit: the same ticks in any of them give
    # 2000 / 1000 - 1 and 4000 / 2000 - 1, rounded as pandas rounds it.
    p = pd.Series(pd.to_timedelta([1000, 2000, 4000], unit=unit))
    want = p.pct_change(fill_method=None)
    got = Series.from_pandas(p).pct_change()
    assert got.type == DType.FLOAT64
    assert got.is_null().to_list() == [True, False, False]
    for i, w in enumerate(want):
        if not pd.isna(w):
            assert got.to_list()[i] == pytest.approx(w, rel=1e-12)


@pytest.mark.parametrize(("left", "right"), [("s", "ms"), ("ms", "s")])
def test_a_time32_difference_of_two_units_takes_the_finer_one(left, right):
    a = pd.Series([datetime.time(2), None], dtype=pd.ArrowDtype(pa.time32(left)))
    b = pd.Series(
        [datetime.time(1, 0, 0, 500000), datetime.time(1)], dtype=pd.ArrowDtype(pa.time32(right))
    )
    want = a - b
    got = Series.from_pandas(a) - Series.from_pandas(b)
    assert got.to_pandas().dtype == "timedelta64[ms]"
    assert want.dtype == pd.ArrowDtype(pa.duration("ms"))
    assert got.to_list() == want.tolist()[:1] + [None]
    frame = DataFrame({"a": Series.from_pandas(a), "b": Series.from_pandas(b)}).lazy()
    plan = frame.with_columns((col("a") - col("b")).alias("d"))
    assert plan.collect()["d"].to_list() == got.to_list()
    assert plan.collect_schema()["d"] == DType.DURATION


_INT_DTYPES = ["int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64"]


def _float_list(values):
    return [
        None if v is None or (isinstance(v, float) and math.isnan(v)) else float(v) for v in values
    ]


@pytest.mark.parametrize("dtype", _INT_DTYPES)
def test_an_integer_diff_is_the_float_pandas_gives_on_every_path(dtype):
    values = np.array([5, 3, 9, 1], dtype=dtype)
    p = pd.DataFrame({"k": [1, 1, 1, 1], "v": values})
    # pandas Series.diff wraps an unsigned difference (uint8 5 - 3 then 3 - 5
    # gives 254.0); its groupby subtracts exactly, and every path here takes
    # that value with the Series dtype.
    want = p.groupby("k")["v"].diff()
    want = want.astype(pd.Series(values).diff().dtype)
    s = Series.from_numpy(values)
    got = s.diff()
    assert got.to_numpy().dtype == want.dtype
    assert _float_list(got.to_list()) == _float_list(want.tolist())
    frame = DataFrame({"k": Series([1, 1, 1, 1]), "v": s})
    assert _float_list(frame.diff()["v"].to_list()) == _float_list(want.tolist())
    want_group = p.groupby("k")["v"].diff()
    for out in _group_results(frame, "diff"):
        assert out["v"].to_numpy().dtype == want_group.dtype
        assert _float_list(out["v"].to_list()) == _float_list(want_group.tolist())
    plan = frame.lazy().with_columns(col("v").diff().alias("v"))
    assert plan.collect_schema()["v"] == plan.collect()["v"].dtype
    assert _float_list(plan.collect()["v"].to_list()) == _float_list(want.tolist())


@pytest.mark.parametrize(
    ("dtype", "values"),
    [
        ("uint64", [2**64 - 1, 1]),
        ("int64", [-(2**63), 2**63 - 1]),
        ("int64", [2**53 + 2, 2**53]),
    ],
)
def test_an_integer_diff_past_int64_is_exact_then_rounded_once(dtype, values):
    # pandas groupby subtracts wide and rounds once; pandas Series.diff wraps
    # uint64 first. Every path here gives the groupby answer.
    p = pd.DataFrame({"k": [1, 1], "v": np.array(values, dtype=dtype)})
    want = _float_list(p.groupby("k")["v"].diff().tolist())
    s = Series.from_numpy(p["v"].to_numpy())
    assert _float_list(s.diff().to_list()) == want
    frame = DataFrame({"k": Series([1, 1]), "v": s})
    for out in _group_results(frame, "diff"):
        assert _float_list(out["v"].to_list()) == want


@pytest.mark.parametrize("dtype", _INT_DTYPES)
@pytest.mark.parametrize("op", ["cumsum", "cumprod"])
def test_a_keyless_running_op_widens_a_narrow_integer_as_pandas(op, dtype):
    values = np.array([100, 100, 2] if dtype in ("int8",) else [200, 200, 2], dtype=dtype)
    want = getattr(pd.Series(values), op)()
    s = Series.from_numpy(values)
    got = getattr(s, op)()
    assert got.to_numpy().dtype == want.dtype
    assert got.to_list() == want.tolist()
    lazy_op = {"cumsum": "cum_sum", "cumprod": "cum_prod"}[op]
    plan = DataFrame({"v": s}).lazy().with_columns(getattr(col("v"), lazy_op)().alias("v"))
    assert plan.collect_schema()["v"] == got.dtype
    assert plan.collect()["v"].to_list() == want.tolist()


@pytest.mark.parametrize("op", ["cumsum", "cumprod", "diff"])
def test_a_float32_group_running_op_keeps_float32(op):
    p = pd.DataFrame({"k": [1, 1, 2, 2], "v": np.array([1.5, 2.25, 3.0, 0.5], dtype=np.float32)})
    want = getattr(p.groupby("k")["v"], op)()
    assert want.dtype == np.float32
    frame = DataFrame({"k": Series([1, 1, 2, 2]), "v": Series.from_numpy(p["v"].to_numpy())})
    for out in _group_results(frame, op):
        assert out["v"].dtype == DType.FLOAT32
        assert _float_list(out["v"].to_list()) == _float_list(want.tolist())


@pytest.mark.parametrize("dtype", ["uint8", "uint16", "uint32", "uint64"])
def test_a_group_cumprod_of_an_unsigned_column_stays_unsigned(dtype):
    values = np.array([3, 4, 5], dtype=dtype)
    frame = DataFrame({"k": Series([1, 1, 1]), "v": Series.from_numpy(values)})
    want = pd.DataFrame({"k": [1, 1, 1], "v": values}).groupby("k")["v"].cumprod()
    for out in _group_results(frame, "cumprod"):
        assert out["v"].dtype == DType.UINT64
        assert out["v"].to_list() == want.tolist()


@pytest.mark.parametrize("dtype", _INT_DTYPES)
@pytest.mark.parametrize("n", [2, -1])
def test_an_integer_diff_of_more_rows_is_exact_too(dtype, n):
    values = np.array([5, 3, 1, 9], dtype=dtype)
    p = pd.DataFrame({"k": [1] * 4, "v": values})
    want = p.groupby("k")["v"].diff(n).astype(pd.Series(values).diff().dtype)
    got = Series.from_numpy(values).diff(n)
    assert got.to_numpy().dtype == want.dtype
    assert _float_list(got.to_list()) == _float_list(want.tolist())


def test_a_64_bit_diff_of_more_rows_rounds_once():
    # 2**53 + 3 - (2**53 + 1) is 2; a subtract of the Float64 images gives 4.
    for dtype, values in (
        ("int64", [2**53 + 1, 0, 2**53 + 3]),
        ("uint64", [2**64 - 1, 0, 2**53 + 1]),
    ):
        got = Series.from_numpy(np.array(values, dtype=dtype)).diff(2)
        assert got.to_list() == [None, None, float(values[2] - values[0])]


_HALF_GROUP = [3.0, 1.0, 7.0, 2048.0, 1.0, 1.0, 1000.0, 100.0, 10.0]


@pytest.mark.parametrize("op", ["cumsum", "cumprod", "cummax", "cummin", "diff", "pct_change"])
def test_a_group_float16_op_gives_the_values_pandas_gives(op):
    # pandas runs a Float16 group sum and product in float32 and keeps float32
    # where float16 would change a value (2048 + 1, 1000 * 100); those give
    # Float32 here always. A ratio is rounded to float16 before it subtracts 1.
    p = pd.DataFrame(
        {"k": [1, 1, 1, 2, 2, 2, 3, 3, 3], "v": np.array(_HALF_GROUP, dtype=np.float16)}
    )
    want = getattr(p.groupby("k")["v"], op)()
    frame = DataFrame({"k": Series(p["k"].tolist()), "v": Series.from_numpy(p["v"].to_numpy())})
    dtype = DType.FLOAT32 if op in ("cumsum", "cumprod") else DType.FLOAT16
    for out in _group_results(frame, op):
        assert out["v"].dtype == dtype
        assert _float_list(out["v"].to_list()) == _float_list(want.tolist())
    lazy = frame.lazy().group_by("k")
    assert getattr(lazy, op)().collect_schema()["v"] == dtype


def test_a_lazy_float16_pct_change_declares_float16():
    plan = DataFrame({"v": Series.from_numpy(np.array([3, 1, 7], dtype=np.float16))}).lazy()
    plan = plan.with_columns(col("v").pct_change().alias("r"))
    assert plan.collect_schema()["r"] == DType.FLOAT16
    assert plan.collect()["r"].dtype == DType.FLOAT16
    want = pd.Series(np.array([3, 1, 7], dtype=np.float16)).pct_change(fill_method=None)
    assert _float_list(plan.collect()["r"].to_list()) == _float_list(want.tolist())


@pytest.mark.parametrize(
    ("op", "values"),
    [
        ("cumsum", [2.0**24, 1.0, 1.0, -(2.0**24)]),
        ("cumprod", [1e20, 1e20, 1e-20]),
        ("cumprod", [1e-30, 1e-30, 1e30]),
        ("cumsum", [3e38, 3e38, -3e38]),
    ],
)
def test_a_float32_group_running_op_steps_in_float32(op, values):
    # pandas adds a Float32 group with a Kahan sum in float32 and multiplies in
    # float32, so a row after an overflow or an underflow keeps it. An infinity
    # then stays infinite, where pandas' compensation gives NaN.
    p = pd.DataFrame({"k": [1] * len(values), "v": np.array(values, dtype=np.float32)})
    want = _float_list(getattr(p.groupby("k")["v"], op)().tolist())
    if values[-1] == -3e38:
        want[-1] = math.inf
    frame = DataFrame({"k": Series(p["k"].tolist()), "v": Series.from_numpy(p["v"].to_numpy())})
    for out in _group_results(frame, op):
        assert _float_list(out["v"].to_list()) == want
    lazy_op = {"cumsum": "cum_sum", "cumprod": "cum_prod"}[op]
    over = frame.lazy().with_columns(getattr(col("v"), lazy_op)().over("k").alias("v"))
    assert _float_list(over.collect()["v"].to_list()) == want


def _nan_list(values):
    """A list with NaN as None, so two lists compare equal when NaN meets NaN."""
    return [None if isinstance(v, float) and math.isnan(v) else v for v in values]


def test_fmax_of_two_missing_values_keeps_numpys_nan():
    left = np.array([1.0, np.nan, np.nan, 4.0])
    right = np.array([2.0, 3.0, np.nan, np.nan])
    got = Series.from_numpy(left).fmax(Series.from_numpy(right))
    assert got.to_numpy().tolist()[:2] == np.fmax(left, right).tolist()[:2]
    assert math.isnan(got.to_numpy()[2])
    assert not got.is_null().to_list()[2]
    nulls = Series.from_list([None, 1.0]).fmax(Series.from_list([None, 2.0]))
    assert nulls.to_list() == [None, 2.0]
    assert _nan_list(Series.from_numpy(left).fmin(float("nan")).to_list()) == _nan_list(
        left.tolist()
    )
    for other in (float("nan"), np.float64("nan")):
        with_null = Series.from_list([None, 1.0]).fmax(other)
        assert not any(with_null.is_null().to_list())
        assert math.isnan(with_null.to_list()[0])
    half = np.array([1.0, np.nan], dtype=np.float16)
    got = Series.from_numpy(half).fmax(float("nan")).to_numpy()
    assert got.dtype == np.float16
    assert _nan_list(got.tolist()) == _nan_list(np.fmax(half, np.nan).tolist())
    int_null = Series.from_list([1, None]).astype("int8").fmax(np.float16(np.nan)).to_numpy()
    assert int_null.dtype == np.fmax(np.int8(1), np.float16(np.nan)).dtype
    assert _nan_list(int_null.tolist()) == [1.0, None]
    assert not any(
        Series.from_list([1, None]).astype("int8").fmax(np.float16(np.nan)).is_null().to_list()
    )


@pytest.mark.parametrize("op", ["fmax", "fmin"])
@pytest.mark.parametrize(
    ("dtype", "other"),
    [
        (np.float16, np.float16(3)),
        (np.float16, np.float32(3)),
        (np.float64, np.array(3.0)),
        (np.int8, np.array(300)),
        (np.float16, np.int8(3)),
    ],
)
def test_fmax_takes_a_numpy_scalar_or_a_0d_array_as_numpy(op, dtype, other):
    values = np.array([1, 5, 2], dtype=dtype)
    want = getattr(np, op)(values, other)
    got = getattr(Series.from_numpy(values), op)(other).to_numpy()
    rows = {_row("float16", np.float32(3)), _row("int8", np.array(300))}
    if not _numpy_1_type(dtype, other, rows):
        assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()


# pandas 2 wraps 2**63 into int64 and takes some mixed int and float cases as int64.
_PANDAS_3 = int(pd.__version__.split(".")[0]) >= 3


@pytest.mark.parametrize(
    ("dtype", "other"),
    [
        ("float32", np.float64(0.1)),
        ("float32", np.float64(9.0)),
        ("float32", np.int64(2**40)),
        ("float32", np.float64(1e300)),
        ("float32", np.array(0.1, dtype=np.float32)),
        ("int8", np.float64(9.0)),
        ("int8", np.int64(300)),
        ("int8", np.float32(1.5)),
        ("int8", np.uint64(5)),
        ("int8", np.array(300)),
        ("uint8", np.int64(-1)),
        ("uint8", np.int8(-1)),
        ("int64", np.float32(1.5)),
        pytest.param(
            "int64",
            np.uint64(2**63),
            marks=pytest.mark.skipif(not _PANDAS_3, reason="pandas 2 wraps the value"),
        ),
        pytest.param(
            "uint64",
            np.int64(-1),
            marks=pytest.mark.skipif(not _PANDAS_3, reason="pandas 2 gives int64"),
        ),
        ("float16", np.float32(1.5)),
        ("float16", np.float32(0.1)),
        pytest.param(
            "float16",
            np.int64(70000),
            marks=pytest.mark.skipif(not _PANDAS_3, reason="pandas 2 gives int64"),
        ),
        ("float64", np.float16(2)),
        ("int16", np.float16(np.inf)),
        ("int8", np.float32(np.nan)),
        ("float16", np.float32(np.nan)),
        ("float32", np.uint64(2**64 - 1)),
        ("float32", np.int64(2**53 + 1)),
        ("int8", np.array(5)),
        ("int16", np.array(300)),
        ("int8", np.array(5, dtype=np.uint8)),
        ("int16", np.array(5, dtype=np.uint8)),
        ("uint8", np.array(5)),
        ("int8", np.array(np.nan, dtype=np.float16)),
        ("int8", np.float16(256)),
        ("int8", np.float32(70000)),
        ("int8", 256.0),
        ("int8", 1.0),
        ("uint8", -1.0),
        ("uint16", np.array(np.nan, dtype=np.float32)),
        pytest.param(
            "uint8",
            np.array(5, dtype=np.uint64),
            marks=pytest.mark.skipif(not _PANDAS_3, reason="pandas 2 keeps uint8"),
        ),
    ],
)
def test_where_takes_a_numpy_scalar_as_pandas(dtype, other):
    p = pd.Series([1, 2, 3], dtype=dtype)
    cond = [True, False, True]
    want = p.where(pd.Series(cond), other)
    s = Series.from_numpy(np.array([1, 2, 3], dtype=dtype))
    result = s.where(Series.from_list(cond), other)
    # pandas has no null: a NaN other stays a NaN value, not a null.
    assert not any(result.is_null().to_list())
    got = result.to_numpy()
    rows = {
        _row("int8", np.int64(300)),
        _row("uint8", np.int64(-1)),
        _row("int8", np.array(5, dtype=np.uint8)),
    }
    if not _numpy_1_type(dtype, other, rows):
        assert got.dtype == want.dtype
    assert _nan_list(got.tolist()) == _nan_list(want.tolist())
    masked = s.mask(Series.from_list([not c for c in cond]), other).to_numpy()
    assert _nan_list(masked.tolist()) == _nan_list(want.tolist())


@pytest.mark.parametrize("values", [[True, False, True], ["a", "b", "c"]])
@pytest.mark.parametrize("other", [1, 1.5, np.int64(1), np.float32(1.5), np.bool_(True)])
def test_where_with_a_number_on_a_bool_or_text_column_raises(values, other):
    # pandas makes an object column here, which the engine cannot hold.
    with pytest.raises(TypeError):
        Series.from_list(values).where(Series.from_list([True, False, True]), other)


def test_a_float16_column_takes_nan_tests_and_comparisons_as_numpy():
    a = np.array([1, np.nan, 2, -np.inf], dtype=np.float16)
    s = Series.from_numpy(a)
    assert s.is_nan().to_list() == np.isnan(a).tolist()
    assert s.is_finite().to_list() == np.isfinite(a).tolist()
    assert s.isna().to_list() == np.isnan(a).tolist()
    filled = s.fill_nan(0.5)
    assert filled.dtype == DType.FLOAT16
    assert filled.to_numpy().tolist() == np.where(np.isnan(a), np.float16(0.5), a).tolist()
    assert s.fill_nan(None).to_list() == [1.0, None, 2.0, -math.inf]
    assert s.drop_nans().to_numpy().tolist() == a[~np.isnan(a)].tolist()
    assert (s <= 1.0).to_list() == (a <= 1).tolist()
    # numpy rounds the number to float16 first, so 0.1 meets the half 0.1.
    tenth = np.array([0.1, 2048], dtype=np.float16)
    assert Series.from_numpy(tenth).eq(0.1).to_list() == (tenth == 0.1).tolist()
    assert Series.from_numpy(tenth).eq(2049).to_list() == [False, True]
    if _NUMPY_2:
        assert (tenth == 2049).tolist() == [False, True]
    assert (
        s.fill_nan(None).fill_null(0.1).to_numpy().tolist()
        == np.where(np.isnan(a), np.float16(0.1), a).tolist()
    )
    # The fill rounds to half once: through float32 first it would be 1.0.
    fill = 1 + 2**-11 + 2**-40
    nan = np.array([np.nan], dtype=np.float16)
    assert Series.from_numpy(nan).fill_nan(fill).to_numpy().tolist() == [np.float16(fill)]
    assert (s <= s).to_list() == (a <= a).tolist()
    assert (s == Series.from_numpy(a.astype(np.float64))).to_list() == (a == a).tolist()


_HALF = np.array([1.5, 2049, 0.1, 60000, np.nan], dtype=np.float16)
_PEERS = {
    "h2": _HALF[::-1].copy(),
    "i8": np.array([1, 2, 3, 4, 5], dtype=np.int8),
    "i16": np.array([1, 2, 3, 4, 5], dtype=np.int16),
    "f32": np.array([0.5, 1, 2, 3, 4], dtype=np.float32),
    "b": np.array([True, False, True, False, True]),
}


@pytest.mark.parametrize(
    ("expr", "ref"),
    [
        (col("h") * 2, lambda e: e["h"] * 2),
        pytest.param(col("h") * 100000.0, lambda e: e["h"] * 100000.0, marks=_NEP50),
        (col("h") / 3, lambda e: e["h"] / 3),
        (1 - col("h"), lambda e: 1 - e["h"]),
        (col("h") + col("h2"), lambda e: e["h"] + e["h2"]),
        ((col("h") + col("h2")) * col("h"), lambda e: (e["h"] + e["h2"]) * e["h"]),
        (col("h") + col("i8"), lambda e: e["h"] + e["i8"]),
        (col("h") + col("b"), lambda e: e["h"] + e["b"]),
        (col("h") + col("i16"), lambda e: e["h"] + e["i16"]),
        (col("h") * col("f32"), lambda e: e["h"] * e["f32"]),
    ],
)
def test_a_float16_expression_gives_numpys_type_and_values(expr, ref):
    env = {"h": _HALF, **_PEERS}
    with np.errstate(all="ignore"):
        want = ref(env)
    frame = DataFrame({name: Series.from_numpy(v) for name, v in env.items()})
    plan = frame.lazy().with_columns(expr.alias("r"))
    for got in (frame.apply(expr), plan.collect()["r"]):
        out = got.to_numpy()
        assert out.dtype == want.dtype
        assert np.array_equal(out, want, equal_nan=True)
    assert str(plan.collect_schema()["r"]) == str(frame.apply(expr).dtype)


def test_a_number_meets_a_float16_column_with_one_rounding():
    # Through float32 first, this value would round to 1.0.
    fill = 1 + 2**-11 + 2**-40
    a = np.array([0.0], dtype=np.float16)
    s = Series.from_numpy(a)
    assert s.fmax(fill).to_numpy().tolist() == np.fmax(a, fill).tolist()
    assert s.where(Series([False]), fill).to_numpy().tolist() == [np.float16(fill)]
    assert s.mask(Series([True]), fill).to_numpy().tolist() == [np.float16(fill)]
    wide = np.array([fill])
    assert (
        Series.from_numpy(wide).astype("float16").to_numpy().tolist()
        == wide.astype(np.float16).tolist()
    )


def test_float16_expression_steps_match_numpy():
    h = np.array([0.1, -1.5, 4.0, 0.0, -0.0, 65504], dtype=np.float16)
    g = np.array([0.2, -1.5, 3.0, -0.0, 0.0, 1], dtype=np.float16)
    b = np.array([True, False, True, True, False, True])
    i8 = np.arange(6, dtype=np.int8)
    f32 = g.astype(np.float32)
    frame = DataFrame(
        {
            "h": Series.from_numpy(h),
            "g": Series.from_numpy(g),
            "b": Series.from_numpy(b),
            "i8": Series.from_numpy(i8),
            "f32": Series.from_numpy(f32),
        }
    )
    fill = 1 + 2**-11 + 2**-40
    hc, pick = col("h"), when(col("b")).then(col("h"))
    cases = [
        (hc == col("g"), h == g),
        (hc < col("g"), h < g),
        ((hc + 0.1) >= (col("g") + 0.2), (h + 0.1) >= (g + 0.2)),
        (hc.abs(), np.abs(h)),
        ((hc + 0.1).abs(), np.abs(h + 0.1)),
        (hc.floor(), np.floor(h)),
        (hc.sign(), np.sign(h)),
        (hc.clip(fill, 2.0), np.clip(h, fill, 2.0)),
        (pick.otherwise(1), np.where(b, h, 1)),
        (pick.otherwise(fill), np.where(b, h, fill)),
        (pick.otherwise(col("i8")), np.where(b, h, i8)),
        (pick.otherwise(col("f32")), np.where(b, h, f32)),
        (when(col("b")).then(1).otherwise(hc), np.where(b, 1, h)),
    ]
    for expr, want in cases:
        plan = frame.lazy().with_columns(expr.alias("r"))
        for got in (frame.apply(expr).to_numpy(), plan.collect()["r"].to_numpy()):
            assert got.dtype == want.dtype
            assert got.tolist() == want.tolist()
            if want.dtype.kind == "f":
                assert np.signbit(got).tolist() == np.signbit(want).tolist()
        assert str(plan.collect_schema()["r"]) == str(frame.apply(expr).dtype)


@pytest.mark.parametrize("dtype", [np.float16, np.float32, np.float64])
@pytest.mark.parametrize(("lo", "hi"), [(0.0, 1.0), (2.0, 1.0), (0.0, None), (None, -0.0)])
def test_clip_keeps_a_zero_as_pandas_and_polars(dtype, lo, hi):
    # Long enough that both the vector loop and the tail run.
    a = np.array([-0.0, 0.0, -1, 2, np.nan, 0.5, -0.0, 3, -0.0, 7] * 3, dtype=dtype)
    low = -np.inf if lo is None else lo
    high = np.inf if hi is None else hi

    def polars_rule(lower, upper):
        # polars: below the lower bound takes it, else above the upper one.
        with np.errstate(invalid="ignore"):
            out = np.where(a < lower, lower, np.where(a > upper, upper, a))
        return out.astype(dtype)

    series_want = pd.Series(a).clip(lo, hi).to_numpy()
    if dtype != np.float16:
        assert (
            np.signbit(series_want).tolist()
            == np.signbit(polars_rule(*sorted((low, high)))).tolist()
        )
    expr = col("x").clip(lower_bound=lo, upper_bound=hi)
    cases = [
        (Series.from_numpy(a).clip(lo, hi).to_numpy(), series_want),
        (DataFrame({"x": Series.from_numpy(a)}).apply(expr).to_numpy(), polars_rule(low, high)),
    ]
    for got, want in cases:
        assert got.dtype == want.dtype
        assert _nan_list(got.tolist()) == _nan_list(want.tolist())
        assert np.signbit(got).tolist() == np.signbit(want).tolist()


@pytest.mark.parametrize("dtype", [np.int8, np.uint8, np.int32, np.int64])
@pytest.mark.parametrize(("lo", "hi"), [(0, 10), (10, 2), (3, None)])
def test_clip_of_an_int_column_as_pandas_and_polars(dtype, lo, hi):
    a = np.array([0, 5, 10, 100, 1, 2, 3, 7, 9, 11] * 3, dtype=dtype)
    low = np.iinfo(dtype).min if lo is None else lo
    high = np.iinfo(dtype).max if hi is None else hi
    # polars: below the lower bound takes it, else above the upper one.
    polars_want = np.where(a < low, low, np.where(a > high, high, a)).astype(dtype)
    expr = col("x").clip(lower_bound=lo, upper_bound=hi)
    got_expr = DataFrame({"x": Series.from_numpy(a)}).apply(expr).to_numpy()
    assert got_expr.tolist() == polars_want.tolist()
    got = Series.from_numpy(a).clip(lo, hi).to_numpy()
    want = pd.Series(a).clip(lo, hi)
    assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()


@pytest.mark.parametrize(
    ("lo", "hi"), [(math.nan, 2), (2, math.nan), (math.nan, math.nan), (math.nan, None)]
)
def test_clip_with_a_nan_bound_clips_nothing_on_that_side_as_pandas(lo, hi):
    a = np.array([0, 2, 3, 7], dtype=np.int8)
    got = Series.from_numpy(a).clip(lo, hi).to_numpy()
    want = pd.Series(a).clip(lo, hi)
    assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()


@pytest.mark.parametrize(
    "text",
    [
        "x.clip(2, 1)",
        "x.clip(1, 2)",
        "x.clip(lower=1)",
        "x.clip(@n, @n)",
        "x.clip(1.5, 2.5)",
        "x.clip(1.0, 3.0)",
    ],
)
@pytest.mark.parametrize("dtype", [np.int8, np.float64])
def test_eval_clip_swaps_reversed_bounds_as_pandas(text, dtype):
    a = np.array([-0.0, 0.0, -1.0, 2.0, 5.0]).astype(dtype)
    names = {"n": math.nan}
    got = DataFrame({"x": Series.from_numpy(a)}).eval(text, local_dict=names).to_numpy()
    want = pd.DataFrame({"x": a}).eval(text, local_dict=names).to_numpy()
    assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()


@pytest.mark.parametrize("text", ["x.clip(1, 300)", "x.clip(lower=300)", "x.clip(upper=-200)"])
def test_eval_clip_with_a_bound_past_an_int_column_keeps_the_values_as_pandas(text):
    # pandas widens only when a row takes the bound; an expression cannot see
    # that, so only the values are compared.
    a = np.array([-3, 0, 5, 2], dtype=np.int8)
    got = DataFrame({"x": Series.from_numpy(a)}).eval(text).to_list()
    assert got == pd.DataFrame({"x": a}).eval(text).tolist()


def test_series_clip_takes_a_huge_unused_int_bound_as_pandas():
    a = np.array([-3, 0, 5], dtype=np.int8)
    got = Series.from_numpy(a).clip(None, 10**1000).to_numpy()
    assert got.dtype == np.int8
    assert got.tolist() == pd.Series(a).clip(None, 10**1000).tolist()


@pytest.mark.parametrize(
    ("dtype", "lo", "hi"),
    [
        (np.int8, np.float32(1.5), None),
        (np.int8, np.float32(1.0), None),
        (np.float32, np.float32(1.5), None),
        pytest.param(np.int8, 1.5, np.float32(2.5), marks=_NEP50),
        pytest.param(np.int8, np.float32(1.5), np.float64(2.5), marks=_NEP50),
        (np.float32, np.float64(1.1), None),
        (np.float16, None, np.float32(1.1)),
        pytest.param(np.float16, np.float64(1.1), None, marks=_NEP50),
        pytest.param(np.float32, 1.1, np.float64(1.1), marks=_NEP50),
    ],
)
def test_series_clip_takes_a_numpy_bound_as_pandas(dtype, lo, hi):
    a = (
        np.array([-3, 0, 1.1, 2, np.nan, 5], dtype=dtype)
        if dtype != np.int8
        else np.array([-3, 0, 5], dtype=dtype)
    )
    got = Series.from_numpy(a).clip(lo, hi).to_numpy()
    want = pd.Series(a).clip(lo, hi).to_numpy()
    assert got.dtype == want.dtype
    assert np.array_equal(got, want, equal_nan=True)


@pytest.mark.parametrize(
    ("values", "text"),
    [
        ([2**53 - 1, 2**53 + 1], "x.clip(9007199254740992.0)"),
        ([-(2**63), 0, 2**63 - 1], "x.clip(-9223372036854775808.0)"),
    ],
)
def test_eval_clip_keeps_int64_values_with_a_whole_float_bound(values, text):
    a = np.array(values, dtype=np.int64)
    got = DataFrame({"x": Series.from_numpy(a)}).eval(text).to_numpy()
    want = pd.DataFrame({"x": a}).eval(text).to_numpy()
    assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()


@pytest.mark.parametrize(
    ("dtype", "value", "want"),
    [
        ("int8", 300, "int16"),
        ("uint8", -1, "int16"),
        ("int16", 70000, "int32"),
        ("uint32", 2**40, "uint64"),
        ("int8", 5, "int8"),
    ],
)
def test_when_with_a_number_past_an_int_column_widens_as_polars(dtype, value, want):
    frame = DataFrame(
        {
            "x": Series.from_numpy(np.array([1, 2], dtype=dtype)),
            "c": Series.from_numpy(np.array([True, False])),
        }
    )
    got = frame.apply(when(col("c")).then(col("x")).otherwise(value)).to_numpy()
    assert got.dtype == np.dtype(want)
    assert got.tolist() == [1, value]


def test_when_with_a_number_no_integer_type_holds_raises_as_polars():
    frame = DataFrame(
        {
            "x": Series.from_numpy(np.array([2**63 + 1, 2], dtype=np.uint64)),
            "c": Series.from_numpy(np.array([True, False])),
        }
    )
    # Int64 would wrap the first row to a negative number.
    with pytest.raises(DFTUtilsError):
        frame.apply(when(col("c")).then(col("x")).otherwise(-1))


@pytest.mark.parametrize("other", ["uint8", "uint32", "bool", "int8", "int64"])
def test_when_of_a_uint64_column_and_another_int_column_never_wraps(other):
    u = np.array([2**63 + 1, 2], dtype=np.uint64)
    frame = DataFrame(
        {
            "u": Series.from_numpy(u),
            "o": Series.from_numpy(np.array([1, 0], dtype=other)),
            "c": Series.from_numpy(np.array([True, False])),
        }
    )
    expr = when(col("c")).then(col("u")).otherwise(col("o"))
    if other.startswith("int"):
        # polars gives Int128 here, which the engine does not have.
        with pytest.raises(DFTUtilsError):
            frame.apply(expr)
    else:
        got = frame.apply(expr).to_numpy()
        assert got.dtype == np.uint64
        assert got.tolist() == [2**63 + 1, 0]


@pytest.mark.parametrize(
    ("text", "want"),
    [("u.where(c)", [1, None, 2**63 + 1]), ("u.mask(c, None)", [None, 2, None])],
)
def test_eval_where_on_a_uint64_column_gives_nulls_where_pandas_gives_nan(text, want):
    # pandas gives float64 NaN, which rounds 2**63 + 1; a frame with no pandas
    # dtype keeps the engine's UInt64 and a null.
    u = np.array([1, 2, 2**63 + 1], dtype=np.uint64)
    c = np.array([True, False, True])
    got = DataFrame({"u": Series.from_numpy(u), "c": Series.from_numpy(c)}).eval(text)
    assert got.to_list() == want


@pytest.mark.parametrize("dtype", [np.uint8, np.uint32])
@pytest.mark.parametrize(
    "text", ["u.where(c) - 2", "u.where(c) + (-2)", "u.where(c).clip(-1, 5)", "u.mask(c) - 3"]
)
def test_eval_where_on_a_narrow_unsigned_column_stays_signed_as_pandas(text, dtype):
    # pandas gives float64; a UInt64 null would wrap the negative values.
    u = np.array([1, 2, 3], dtype=dtype)
    c = np.array([True, False, True])
    got = DataFrame({"u": Series.from_numpy(u), "c": Series.from_numpy(c)}).eval(text)
    want = pd.DataFrame({"u": u, "c": c}).eval(text)
    assert got.to_list() == [None if np.isnan(w) else w for w in want.tolist()]


@pytest.mark.parametrize("dtype", [np.uint8, np.uint32])
def test_eval_clip_of_an_unsigned_column_with_a_negative_and_a_huge_bound(dtype):
    a = np.array([0, 1, 5], dtype=dtype)
    text = "x.clip(-1.0, 9007199254740992.0)"
    got = DataFrame({"x": Series.from_numpy(a)}).eval(text).to_list()
    assert got == pd.DataFrame({"x": a}).eval(text).tolist()


@pytest.mark.parametrize("value", [2.2, 0.1, 16777217])
@pytest.mark.parametrize("op", ["gt", "ge", "lt", "le", "eq"])
def test_a_float32_column_meets_a_number_in_float32_as_numpy(op, value):
    a = np.array([0, 2.2, 3, 16777216], dtype=np.float32)
    want = {
        "gt": np.greater,
        "ge": np.greater_equal,
        "lt": np.less,
        "le": np.less_equal,
        "eq": np.equal,
    }[op]
    # A number meets a float32 array as a float32 (NEP 50); numpy 1 casts by
    # value, so the float32 scalar gives the same answer on both.
    expected = want(a, np.float32(value)).tolist()
    if _NUMPY_2:
        assert want(a, value).tolist() == expected
    assert getattr(Series.from_numpy(a), op)(value).to_list() == expected
    frame = DataFrame({"x": Series.from_numpy(a)})
    assert frame.apply(getattr(col("x"), f"__{op}__")(value)).to_list() == expected


@pytest.mark.parametrize(
    ("dtype", "values"),
    [
        (np.float32, [0.1, 2.2, np.nan]),
        (np.float16, [0.1, 2.2, np.nan]),
        (np.int64, [2**53 + 1, 2**53, -3]),
        (np.uint64, [2**53 + 1, 0, 2**64 - 1]),
    ],
)
@pytest.mark.parametrize("value", [0.1, 2.2, 2.0**53])
@pytest.mark.parametrize("op", ["gt", "ge", "lt", "le", "eq", "ne"])
def test_a_column_meets_a_numpy_float64_in_float64_as_numpy(op, value, dtype, values):
    a = np.array(values, dtype=dtype)
    strong = np.float64(value)
    # NEP 50 compares in float64; numpy 1 casts by value, so the float64 copy
    # gives the NEP 50 answer on both.
    expected = getattr(a.astype(np.float64), f"__{op}__")(strong).tolist()
    if _NUMPY_2:
        assert getattr(a, f"__{op}__")(strong).tolist() == expected
    s = Series.from_numpy(a)
    assert getattr(s, op)(strong).to_list() == expected
    frame = DataFrame({"x": s})
    pred = getattr(col("x"), f"__{op}__")(strong)
    assert frame.apply(pred).to_list() == expected
    kept = frame.filter(pred)["x"].to_numpy()
    np.testing.assert_array_equal(kept, a[np.array(expected)])
    lazy = frame.lazy().select(pred.alias("p")).collect()["p"].to_list()
    assert lazy == expected


def test_series_clip_meets_a_number_bound_in_the_float32_type_as_pandas():
    a = np.array([0, 2.2, 3], dtype=np.float32)
    got = Series.from_numpy(a).clip(np.float64(1.1), 2.2).to_numpy()
    want = pd.Series(a).clip(np.float64(1.1), 2.2).to_numpy()
    assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()


def test_expression_clip_truncates_a_fractional_bound_first_as_polars():
    frame = DataFrame({"x": Series.from_numpy(np.array([-3, 0, 5], dtype=np.int8))})
    assert frame.apply(col("x").clip(upper_bound=-128.5)).to_list() == [-128, -128, -128]
    with pytest.raises(DFTUtilsError):
        frame.apply(col("x").clip(upper_bound=-129.0))


def test_expression_clip_rejects_two_to_the_63_on_an_int64_column_as_polars():
    frame = DataFrame({"x": Series.from_numpy(np.array([-5, 0, 5], dtype=np.int64))})
    with pytest.raises(DFTUtilsError):
        frame.apply(col("x").clip(float(2**63), None))
    assert frame.apply(col("x").clip(float(-(2**63)), None)).to_list() == [-5, 0, 5]


@pytest.mark.parametrize(
    ("lo", "hi"), [(1.5, 2.5), (2.5, 1.5), (300, None), (None, -300), (1, 300), (-300, 1)]
)
def test_clip_of_an_int_column_with_a_bound_past_it_as_pandas_and_polars(lo, hi):
    a = np.array([0, 2, 3, 7], dtype=np.int8)
    want = pd.Series(a).clip(lo, hi)
    got = Series.from_numpy(a).clip(lo, hi).to_numpy()
    assert got.dtype == want.dtype
    assert got.tolist() == want.tolist()
    frame = DataFrame({"x": Series.from_numpy(a)})
    expr = col("x").clip(lower_bound=lo, upper_bound=hi)
    if all(b is None or -128 <= b <= 127 for b in (lo, hi)):
        # polars truncates a fractional bound on an integer column, then takes
        # the lower bound first.
        low, high = int(lo), int(hi)
        want_expr = [low if v < low else high if v > high else v for v in a.tolist()]
        assert frame.apply(expr).to_list() == want_expr
    else:
        # polars rejects a bound past the column's type.
        with pytest.raises(DFTUtilsError):
            frame.apply(expr)


@pytest.mark.parametrize("op", ["sqrt", "exp", "log", "log1p", "expm1"])
def test_float16_expression_math_keeps_float16_as_numpy(op):
    # The last values round differently straight from float64 than through
    # float32. numpy's half loops go through float32 on ARM and straight on
    # x86 with AVX-512, so the exact rule is ours (float64, rounded to float32,
    # then to float16) and numpy is within 1 ulp.
    hard = [0.007297515869140625, 0.005340576171875, 0.005870819091796875, 0.000690460205078125]
    a = np.array([2.0, 0.5, 9.0, *hard], dtype=np.float16)
    frame = DataFrame({"x": Series.from_numpy(a)})
    expr = getattr(col("x"), op)()
    plan = frame.lazy().with_columns(expr.alias("r"))
    numpy_half = getattr(np, op)(a)
    want = getattr(np, op)(a.astype(np.float64)).astype(np.float32).astype(np.float16)
    for got in (frame.apply(expr).to_numpy(), plan.collect()["r"].to_numpy()):
        assert got.dtype == numpy_half.dtype
        assert got.tolist() == want.tolist()
        ulps = np.abs(got.view(np.int16).astype(np.int32) - numpy_half.view(np.int16))
        assert ulps.max() <= 1
    assert plan.collect_schema()["r"] == DType.FLOAT16


@pytest.mark.parametrize("other", [300, np.int64(300), 1.5, np.float32(1.5)])
def test_where_widens_only_when_a_row_takes_other(other):
    values = np.array([1, 2], dtype=np.int8)
    p = pd.Series(values)
    s = Series.from_numpy(values)
    kept = s.where(Series.from_list([True, True]), other).to_numpy()
    assert kept.dtype == p.where([True, True], other).dtype
    unmasked = s.mask(Series.from_list([False, False]), other).to_numpy()
    assert unmasked.dtype == p.mask([False, False], other).dtype


@pytest.mark.parametrize("other", [9, 1.5, np.float32(1.5), None])
def test_a_null_condition_takes_other_in_where_and_mask_as_pandas(other):
    values = np.array([1, 2], dtype=np.int8)
    p = pd.Series(values)
    cond = pd.Series([False, None], dtype="boolean")
    s = Series.from_numpy(values)
    for op in ("where", "mask"):
        want = getattr(p, op)(cond, other)
        got = getattr(s, op)(Series([False, None]), other)
        if other is not None:
            assert got.to_numpy().dtype == want.dtype
        assert _nan_list(got.to_list()) == _nan_list(
            want.astype(object).where(want.notna(), None).tolist()
        )


@pytest.mark.parametrize("op", ["fmax", "fmin"])
@pytest.mark.parametrize(
    ("left", "right"), [(0.0, -0.0), (-0.0, 0.0), (-0.0, -0.0), (1.0, -0.0), (-0.0, 1.0)]
)
@pytest.mark.parametrize("dtype", [np.float64, np.float16])
def test_fmax_and_fmin_order_the_two_zeros(op, left, right, dtype):
    # numpy's float64 sign of fmax(0.0, -0.0) depends on the CPU (x86 gives the
    # first value, ARM gives 0.0), so Float64 follows IEEE 754 maximumNumber.
    # numpy's float16 gives the first value on both.
    want = getattr(np, op)(np.array([left], dtype=dtype), np.array([right], dtype=dtype))
    negative = [math.copysign(1.0, v) < 0 for v in (left, right)]
    if dtype == np.float16:
        want_sign = bool(np.signbit(want[0]))
    else:
        want_sign = all(negative) if op == "fmax" else any(negative)
    s = Series.from_numpy(np.array([left], dtype=dtype))
    for other in (
        Series.from_numpy(np.array([right], dtype=dtype)),
        np.array(right, dtype=dtype),
        right,
    ):
        got = getattr(s, op)(other).to_numpy()
        assert got.tolist() == want.tolist()
        if got[0] == 0:
            assert bool(np.signbit(got[0])) == want_sign


def test_full_like_keeps_the_sign_of_a_zero():
    s = Series.from_numpy(np.array([1.0, 2.0]))
    assert np.signbit(s.full_like(-0.0).to_numpy()).tolist() == [True, True]


def test_a_group_by_over_an_unnamed_index_keeps_the_group_labels():
    df = DataFrame.from_pandas(pd.DataFrame({"x": [2, 5, 6]}, index=[3, 3, 1]))
    (key,) = df.index_names()
    for sort, labels in ((False, [3, 1]), (True, [1, 3])):
        got = df.groupby(key, as_index=True, sort=sort).agg(col("x").quantile(0.5))
        assert got.to_pandas().index.tolist() == labels


def test_a_group_by_with_no_key_runs_an_op_with_no_expression_code():
    df = DataFrame({"ts": [0, 1, 3], "dur": [2, 4, 8], "x": [1, 2, 4]})
    for specs, want in (
        (("busy:ts:b:dur",), {"b": [11.0]}),
        (("bit_or:x:q", "sum:x"), {"q": [7], "sum_x": [7]}),
    ):
        assert df.group_by([]).agg(*specs).to_dict() == want
        assert df.lazy().group_by([]).agg(*specs).collect().to_dict() == want
