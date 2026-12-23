# SPDX-License-Identifier: MIT
"""The one function a step on a waiting plan keeps its arguments with
(``dftracer.utils._owned.owned``), checked for every kind it takes.

Each kind is checked three ways:

1. no late read: the caller changes the object after the call and the result,
   which equals what it was given, does not change;
2. no plan kept alive: the caller's object refers to a plan, and after the
   caller drops both the plan is freed while the result still lives (a kind
   that is refused must free it too);
3. no hook runs: a subclass of the kind, or an object of the kind that
   holds one, gives ``TypeError`` and the hooks it defines log nothing.

An immutable exact value (str, int, float, bool, None, bytes, range, a date, a
timedelta, a datetime or time with a fixed time zone, a Decimal, a DType) is
kept as it is, and it cannot refer to anything, so check 1 and check 2 are
vacuous for it; check 3 covers its subclasses.

The table below is the whole matrix. ``ok`` is a test here; ``n/a`` is a cell that
cannot exist (an immutable value has nothing to change or refer to, and a
class that cannot be subclassed has no hooked form).

======================  ========  ===========  =========
kind                    1 change  2 plan kept  3 hooks
======================  ========  ===========  =========
str int float bytes     n/a       n/a          ok
bool None range DType   n/a       n/a          n/a
date timedelta Decimal  n/a       n/a          ok
datetime time (zones)   n/a       ok           ok
list tuple slice        ok        ok           ok
dict Row                ok        ok           ok
set frozenset           ok        ok           ok
NamedAgg (pandas)       n/a       ok           ok
Series x dtype x index  ok        ok           n/a
frame, with/no index    ok        ok           n/a
frame, a name twice     ok        ok           n/a
every Expr class        ok        ok           ok
numpy array kinds       ok        ok           ok
LazyFrame argument      ok        ok           n/a
======================  ========  ===========  =========

Then each accepted kind is read end to end as the eager frame reads it: loc and
iloc, get and set, and a plan argument of asof, on every way a plan runs.

``test_waiting_arguments.py`` runs every method that waits against a hooked
value in each position, and ``test_waiting_grouping.py`` runs group-by,
rolling and resample of a waiting plan against the eager frame.
"""

import collections
import datetime
import decimal
import gc
import re
import weakref

import numpy as np
import pandas as pd
import pytest

from dftracer.utils import DataFrame, DType, Series, _expr, col, collect_all, lit
from dftracer.utils._apply import Row
from dftracer.utils._expr import Expr
from dftracer.utils._lazyframe import BoundColumn, LazyFrame
from dftracer.utils._owned import _NODES, owned
from dftracer.utils._series_index import levels_of, names_of, with_levels

BASE = {"k": [1, 2, 3], "g": ["a", "a", "a"], "v": [10, 20, 30]}
BATCHES = (0, 1, 4096)
LOG = []
_row_dict = vars(Row)["_values"].__get__


def _eager():
    return DataFrame(BASE).pivot("k", "g", "v")


def _plan():
    return DataFrame(BASE).lazy().pivot("k", "g", "v")


# -- a snapshot that compares two values by their kinds and parts ----------------


def _parts(node):
    slots = vars(type(node)).get("__slots__")
    if slots is not None:
        return [(name, getattr(node, name)) for name in slots]
    return sorted(vars(node).items())


def snap(x):
    k = type(x)
    if k is list:
        return ["list", [snap(i) for i in x]]
    if isinstance(x, tuple):
        return ["tuple", [snap(i) for i in tuple.__iter__(x)]]
    if k is dict:
        return ["dict", [[snap(a), snap(b)] for a, b in x.items()]]
    if k is Row:
        return ["Row", snap(dict(_row_dict(x)))]
    if k is set or k is frozenset:
        return [k.__name__, [snap(i) for i in x]]
    if k is slice:
        return ["slice", snap(x.start), snap(x.stop), snap(x.step)]
    if k is Series:
        return [
            "Series",
            str(x.dtype),
            x.name,
            x.to_list(),
            names_of(x),
            [level.to_list() for level in levels_of(x)],
        ]
    if k is DataFrame:
        table = x.to_arrow()
        columns = [table.column(i).to_pylist() for i in range(table.num_columns)]
        return ["frame", list(x.column_names), columns, list(x.index_names())]
    if k is np.ndarray:
        return ["array", x.dtype.str, x.shape, [snap(i) for i in x.ravel().tolist()]]
    if k is BoundColumn:
        return ["bound", x.name]
    if k is LazyFrame:
        return ["plan", x.collect().to_dicts()]
    if id(k) in _NODES:
        return ["node", k.__name__, [[n, snap(v)] for n, v in _parts(x)]]
    if k in (datetime.datetime, datetime.time) and x.tzinfo is not None:
        return [k.__name__, x, x.utcoffset(), x.tzname()]
    return [k.__name__, x]


def _mutables(x, out):
    """Every object in ``x`` that the caller could change, as (id, object)."""
    k = type(x)
    if k in (list, tuple, set, frozenset):
        out.append((id(x), x)) if k in (list, set) else None
        for i in x:
            _mutables(i, out)
    elif k is dict:
        out.append((id(x), x))
        for v in x.values():
            _mutables(v, out)
    elif k is Row:
        out.append((id(x), x))
        for v in _row_dict(x).values():
            _mutables(v, out)
    elif k is slice:
        for i in (x.start, x.stop, x.step):
            _mutables(i, out)
    elif k in (Series, DataFrame, np.ndarray):
        out.append((id(x), x))
    elif id(k) in _NODES:
        out.append((id(x), x))
        for _, v in _parts(x):
            _mutables(v, out)
    return out


# -- the kinds ------------------------------------------------------------------------


def _noop():
    return None


def _timestamps():
    return datetime.datetime(2026, 1, 2, 3, 4, 5, 6)


class _Holder:
    """A plain object that refers to a plan."""

    def __init__(self, plan):
        self.plan = plan


def _borrowed(values, dtype=None, change=None):
    array = np.array(values, dtype=dtype)
    return array, (lambda: array.__setitem__(slice(None), change if change is not None else 0))


def _series_of(values, dtype=None, change=None):
    array, mutate = _borrowed(values, dtype, change)
    return Series.from_numpy(array), mutate


_SERIES = {
    "int64": lambda: _series_of([100, 200, 300]),
    "int32": lambda: _series_of([100, 200, 300], np.int32),
    "uint8": lambda: _series_of([1, 2, 3], np.uint8, 9),
    "float64": lambda: _series_of([1.5, 2.5, 3.5], None, 9.5),
    "float32": lambda: _series_of([1.5, 2.5, 3.5], np.float32, 9.5),
    "bool": lambda: _series_of([True, False, True], None, False),
    "text": lambda: _series_of(["aa", "bb", "cc"], None, "zz"),
    "datetime": lambda: _series_of(
        ["2020-01-01", "2021-01-01", "2022-01-01"], "M8[us]", np.datetime64("2030-01-01")
    ),
    "timedelta": lambda: _series_of([1, 2, 3], "m8[s]", 99),
    "object_of_plain": lambda: _series_of([100, 200, 300], object),
    "nullable": lambda: (Series.from_list([100, None, 300]), _noop),
    "text_from_list": lambda: (Series.from_list(["p", "q", "r"]), _noop),
    "named": lambda: (Series.from_list([100, 200, 300]).rename("w"), _noop),
}

# index shapes: the label columns each Series sits under
_LABELS = {
    "int": {"i": [10, 20, 30]},
    "text": {"i": ["x", "y", "z"]},
    "two_levels": {"i": [10, 20, 30], "j": ["x", "y", "z"]},
    "reversed": {"i": [30, 20, 10]},
    "duplicates": {"i": [10, 10, 20]},
}


def _indexed_series(shape, kind):
    """A Series of ``kind`` under the labels ``shape``; both are borrowed arrays."""
    labels = {name: np.array(values) for name, values in _LABELS[shape].items()}
    values, mutate_values = _borrowed([100, 200, 300])
    frame = DataFrame.from_numpy({**labels, "val": values}, [*labels, "val"])
    series = frame.set_index(list(labels))["val"]

    def mutate():
        mutate_values()
        for array in labels.values():
            array[...] = array[::-1].copy() if array.dtype.kind != "U" else "zz"

    return series, mutate


def _frame_of(columns, index=None):
    arrays = {name: np.array(values) for name, values in columns.items()}
    frame = DataFrame.from_numpy(arrays, list(arrays))
    if index:
        frame = frame.set_index(index)

    def mutate():
        for array in arrays.values():
            array[...] = array[::-1].copy() if array.dtype.kind != "U" else "zz"

    return frame, mutate


# the values of a column that the caller holds, and what the caller changes them to
_DUP_COLUMNS = {
    "int64": ([100, 200, 300], None, 9),
    "int32": ([100, 200, 300], np.int32, 9),
    "uint8": ([1, 2, 3], np.uint8, 9),
    "float64": ([1.5, 2.5, 3.5], None, 9.5),
    "float32": ([1.5, 2.5, 3.5], np.float32, 9.5),
    "bool": ([True, False, True], None, False),
    "text": (["aa", "bb", "cc"], None, "zz"),
    "datetime": (["2020-01-01", "2021-01-01", "2022-01-01"], "M8[us]", np.datetime64("2030-01-01")),
    "timedelta": ([1, 2, 3], "m8[s]", 99),
}


def _frame_with_a_name_twice(dtype, indexed):
    """A frame with two columns named ``r``: the row positions, and the caller's
    array, then ``x``."""
    values, dtype_of, change = _DUP_COLUMNS[dtype]
    array, mutate = _borrowed(values, dtype_of, change)
    x = np.array([7, 8, 9])
    frame = DataFrame.from_numpy({"r": array, "x": x}, ["r", "x"]).with_row_index("r")
    if indexed:
        frame = frame.set_index("x")

    def mutate_both():
        mutate()
        x[...] = 0

    return frame, mutate_both


_FRAMES = {
    **{
        f"frame_name_twice_{dtype}{'_index' if indexed else ''}": (
            lambda dtype=dtype, indexed=indexed: _frame_with_a_name_twice(dtype, indexed)
        )
        for dtype in _DUP_COLUMNS
        for indexed in (False, True)
    },
    "frame": lambda: _frame_of({"new": [100, 200, 300], "also": [1.5, 2.5, 3.5]}),
    "frame_text": lambda: _frame_of({"new": ["aa", "bb", "cc"]}),
    "frame_one_index": lambda: _frame_of({"j": [3, 2, 1], "new": [100, 200, 300]}, "j"),
    "frame_two_index": lambda: _frame_of(
        {"j": [3, 2, 1], "m": ["x", "y", "z"], "new": [100, 200, 300]}, ["j", "m"]
    ),
}


def _array(values, dtype, change=0):
    array = np.array(values, dtype=dtype)
    return array, (lambda: array.__setitem__(Ellipsis, change))


_ARRAYS = {
    "bool": lambda: _array([True, False, True], bool, False),
    "int8": lambda: _array([1, 2, 3], np.int8, 9),
    "int64": lambda: _array([1, 2, 3], np.int64, 9),
    "uint32": lambda: _array([1, 2, 3], np.uint32, 9),
    "float32": lambda: _array([1.5, 2.5], np.float32, 9.5),
    "float64": lambda: _array([1.5, 2.5], np.float64, 9.5),
    "complex128": lambda: _array([1 + 2j, 3j], np.complex128, 9j),
    "datetime64": lambda: _array(
        ["2020-01-01", "2021-01-01"], "M8[D]", np.datetime64("2030-01-01")
    ),
    "timedelta64": lambda: _array([1, 2], "m8[s]", 99),
    "unicode": lambda: _array(["aa", "bb"], "U2", "zz"),
    "bytes": lambda: _array([b"aa", b"bb"], "S2", b"zz"),
    "object_of_plain": lambda: _array([1, "x", None, 2.5], object, 9),
    "object_of_lists": lambda: _array_of_lists(),
    "two_dimensional": lambda: _array([[1, 2], [3, 4]], np.int64, 9),
    "empty": lambda: _array([], np.int64),
    "zero_dimension": lambda: _array(7, np.int64, 9),
    "zero_dimension_object": lambda: _array(7, object, 9),
    "big_endian": lambda: _array([1, 2, 3], ">i4", 9),
}


def _array_of_lists():
    array = np.empty(2, dtype=object)
    array[0], array[1] = [1, 2], [3]
    return array, (lambda: array[0].append(99))


_ZONES = {
    "naive": lambda: _timestamps(),
    "utc": lambda: _timestamps().replace(tzinfo=datetime.timezone.utc),
    "fixed": lambda: _timestamps().replace(tzinfo=datetime.timezone(datetime.timedelta(hours=3))),
    "named": lambda: _timestamps().replace(
        tzinfo=datetime.timezone(datetime.timedelta(hours=-5), "west")
    ),
}


def _exprs():
    """One real expression per class of an expression tree."""
    a, s = col("a"), col("s")
    out = {
        "Col": a,
        "Lit": lit(5),
        "Bin": a + 1,
        "Unary": _expr.Unary("neg", a),
        "Prim": _expr.Prim("sqrt", a),
        "Cmp": a > 1,
        "Logical": (a > 1) & (a < 5),
        "Cast": a.cast("int64"),
        "Clip": a.clip(0, 5),
        "Fillna": a.fill_null(0),
        "IsNull": a.is_null(),
        "_IsIn": a.is_in([1, 2]),
        "_StrPred": s.str.contains("x"),
        "_StrPredCol": s.str.contains(col("t")),
        "_StrMap": s.str.upper(),
        "_StrLen": s.str.len(),
        "_StrFind": s.str.find("x"),
        "_StrReplace": s.str.replace("x", "y"),
        "_StrReplaceCol": s.str.replace(col("t"), "y"),
        "ColumnOpNode": a.cum_sum(),
        "Select": _expr.when(a > 1).then(1).otherwise(2),
        "Agg": a.sum().alias("t"),
        "Named": a.alias("o"),
        "ColumnOp": a.rolling_sum(3).spec,
        "AggLeaf": _expr.AggLeaf(a.sum()),
        "_AnyCol": _expr._AnyCol("x"),
        "_IContains": _expr._IContains(s, "x"),
        "_ILike": _expr._ILike(s, "x%"),
        "_IRegex": _expr._IRegex(s, "x+"),
        "_StrFn": _expr._StrFn("pad", s, None, "x", "", 4, 0),
        "_StrSlice": _expr._StrSlice(s, 0, 2),
        "Wildcard": _expr.Wildcard(),
        "Expr": Expr(),
        "_Udf": _expr._Udf("f", object(), (a,)),
        "BoundColumn": BoundColumn("a", DataFrame({"a": [1, 2]}).lazy()),
    }
    return out


def _scribble(node):
    """Change every part of an expression that the caller can reach."""
    for name, part in _parts(node):
        if isinstance(part, (Expr, _expr.ColumnOp, _expr.Agg, _expr.Named)):
            _scribble(part)
        elif isinstance(part, bool):
            setattr(node, name, not part)
        elif isinstance(part, (int, float)):
            setattr(node, name, part + 1000)
        elif isinstance(part, str):
            setattr(node, name, "zz")
        elif isinstance(part, (list, tuple)):
            for item in part:
                if isinstance(item, Expr):
                    _scribble(item)
            if isinstance(part, list):
                part.clear()


def _expr_kind(name):
    def make():
        node = _exprs()[name]
        return node, (lambda: _scribble(node))

    return make


NamedAgg = pd.NamedAgg


def _set_with_deletions():
    keep = {0, 3, 6, 9, 12, 15}
    for item in list(keep)[::2]:
        keep.discard(item)
    return keep


def _list():
    value = [1, "a", [2, 3], (4, None)]
    return value, value.clear


def _dict():
    value = {"a": 1, "b": [2, {"c": 3}], "d": (4, 5)}
    return value, value.clear


def _row():
    value = Row({"a": 1, "b": [2, 3]})
    return value, _row_dict(value).clear


def _set():
    value = {1, 2, 3, 70}
    return value, value.clear


def _kind_table():
    plain = {
        "str": "a",
        "int": 5,
        "float": 1.5,
        "bool": True,
        "none": None,
        "bytes": b"ab",
        "range": range(1, 3),
        "date": datetime.date(2026, 1, 2),
        "timedelta": datetime.timedelta(seconds=3),
        "decimal": decimal.Decimal("1.5"),
        "dtype": DType.INT64,
    }
    kinds = {name: (lambda v=v: (v, _noop)) for name, v in plain.items()}
    for name, make in _ZONES.items():
        kinds["datetime_" + name] = lambda make=make: (make(), _noop)
        kinds["time_" + name] = lambda make=make: (make().timetz(), _noop)
    kinds.update(
        {
            "list": _list,
            "tuple": lambda: ((1, "a", (2, [3])), _noop),
            "slice": lambda: (slice(1, "a", None), _noop),
            "dict": _dict,
            "row": _row,
            "set": _set,
            "frozenset": lambda: (frozenset({1, 2, 3, 70}), _noop),
            "frozenset_of_tuples": lambda: (frozenset({(1, "a"), (2, "b")}), _noop),
            "set_of_tuples": lambda: _with_clear({(1, "a"), (2, "b")}),
            "namedagg": lambda: (NamedAgg("a", "sum"), _noop),
        }
    )
    for name in _SERIES:
        kinds["series_" + name] = _SERIES[name]
        for shape in _LABELS:
            kinds[f"series_{name}_under_{shape}"] = (
                (lambda shape=shape, name=name: _indexed_series(shape, name))
                if name == "int64"
                else None
            )
    kinds = {k: v for k, v in kinds.items() if v is not None}
    kinds.update(_FRAMES)
    kinds.update({"array_" + name: make for name, make in _ARRAYS.items()})
    kinds.update({"expr_" + name: _expr_kind(name) for name in _exprs()})
    return kinds


def _with_clear(value):
    return value, value.clear


KINDS = _kind_table()


# -- hooked subclasses ----------------------------------------------------------------

_HOOKS = (
    "__hash__",
    "__eq__",
    "__ne__",
    "__lt__",
    "__str__",
    "__repr__",
    "__int__",
    "__index__",
    "__float__",
    "__bool__",
    "__len__",
    "__iter__",
    "__getitem__",
    "__contains__",
    "__getattr__",
    "__array__",
    "__format__",
    "__reduce_ex__",
)


def _hooked_class(base, slots=False):
    def hook(name):
        def run(self, *args, **kwargs):
            LOG.append(name)
            method = getattr(base, name, None)
            if method is None:
                raise AttributeError(name)
            return method(self, *args, **kwargs)

        return run

    body = {name: hook(name) for name in _HOOKS if name != "__getattr__"}

    def getattr_hook(self, name):
        LOG.append("__getattr__:" + name)
        raise AttributeError(name)

    body["__getattr__"] = getattr_hook
    if slots:
        body["__slots__"] = ()
    meta = type(base)
    meta_hooks = {
        "__hash__": lambda cls: LOG.append("meta.__hash__") or type.__hash__(cls),
        "__eq__": lambda cls, other: LOG.append("meta.__eq__") or (cls is other),
        "__instancecheck__": lambda cls, x: LOG.append("meta.__instancecheck__") or False,
        "__subclasscheck__": lambda cls, x: LOG.append("meta.__subclasscheck__") or False,
    }
    hooked_meta = type("HookedMeta", (meta,), meta_hooks)
    return hooked_meta("Hooked" + base.__name__, (base,), body)


def _hooked(name):
    """A hooked object of the kind, or None when its class cannot be subclassed."""
    try:
        return _hooked_object(name)
    except TypeError as ex:
        assert "cannot be subclassed" in str(ex) or "not an acceptable base" in str(ex), ex
        return None


def _hooked_object(name):
    if name in ("str",):
        return _hooked_class(str)("a")
    if name == "int":
        return _hooked_class(int)(5)
    if name == "float":
        return _hooked_class(float)(1.5)
    if name == "bytes":
        return _hooked_class(bytes)(b"ab")
    if name == "date":
        return _hooked_class(datetime.date)(2026, 1, 2)
    if name == "timedelta":
        return _hooked_class(datetime.timedelta)(seconds=3)
    if name == "decimal":
        return _hooked_class(decimal.Decimal)("1.5")
    if name.startswith("datetime_"):
        base = _ZONES[name.split("_", 1)[1]]()
        return _hooked_class(datetime.datetime)(*base.timetuple()[:6], tzinfo=base.tzinfo)
    if name.startswith("time_"):
        base = _ZONES[name.split("_", 1)[1]]().timetz()
        return _hooked_class(datetime.time)(base.hour, base.minute, base.second, tzinfo=base.tzinfo)
    if name == "list":
        return _hooked_class(list)([1, 2])
    if name in ("tuple", "namedagg"):
        return _hooked_class(tuple)((1, 2))
    if name == "dict":
        return _hooked_class(dict)({"a": 1})
    if name == "row":
        return _hooked_class(Row)({"a": 1})
    if name.startswith("set") or name == "set":
        return _hooked_class(set)({1, 2})
    if name.startswith("frozenset"):
        return _hooked_class(frozenset)({1, 2})
    if name.startswith("series_"):
        return _hooked_class(Series)([1, 2, 3])
    if name.startswith("frame"):
        return _hooked_class(DataFrame)({"a": [1, 2]})
    if name.startswith("array_"):
        return np.array([1, 2]).view(_hooked_class(np.ndarray))
    if name.startswith("expr_"):
        cls = type(_exprs()[name[5:]])
        if cls is BoundColumn:
            return None
        node = object.__new__(_hooked_class(cls, slots=True))
        source = _exprs()[name[5:]]
        if vars(cls).get("__slots__") is None:
            node.__dict__.update(vars(source))
        else:
            for slot, part in _parts(source):
                setattr(node, slot, part)
        return node
    return None


# -- checks 1: no late read ------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(KINDS))
def test_the_result_equals_the_argument_and_a_later_change_does_not_reach_it(name):
    value, mutate = KINDS[name]()
    want = snap(value)
    result = owned("loc", value)
    expected = snap(col("a")) if name == "expr_BoundColumn" else want
    assert snap(result) == expected
    held = [i for i, _ in _mutables(result, [])]
    given = [i for i, _ in _mutables(value, [])]
    assert not set(held) & set(given), "the result holds an object the caller holds"
    for mine in (r for _, r in _mutables(result, []) if type(r) is np.ndarray):
        for theirs in (g for _, g in _mutables(value, []) if type(g) is np.ndarray):
            assert not np.shares_memory(mine, theirs)
    mutate()
    assert snap(result) == expected


@pytest.mark.parametrize("name", [n for n in KINDS if n.startswith(("set", "frozenset"))])
def test_a_set_iterates_in_the_order_the_caller_s_set_did(name):
    value, _ = KINDS[name]()
    assert [snap(i) for i in owned("loc", value)] == [snap(i) for i in value]


def _sets_with_deletions():
    out = []
    for step in (2, 3):
        for width in (3, 5, 6, 8, 11, 16, 33):
            keep = set(range(0, 3 * width, 3))
            for item in list(keep)[::step]:
                keep.discard(item)
            out.append(keep)
    return out


def test_a_set_with_deleted_items_is_kept_in_its_order_or_refused_and_never_reordered():
    kept = refused = 0
    for value in _sets_with_deletions():
        before = list(value)
        try:
            result = owned("loc", value)
        except TypeError as ex:
            assert "plain" in str(ex) and "order" in str(ex)
            refused += 1
            continue
        assert list(result) == before and result is not value
        kept += 1
    assert kept and refused


# -- checks 2: no plan kept alive ---------------------------------------------------------


def _carrying(name, plan):
    """A value of the kind that refers to ``plan``, and whether ``owned`` takes it."""
    meta = {"owner": plan}
    if "_under_" in name:
        shape = name.split("_under_")[1]
        names = list(_LABELS[shape])
        levels = [
            Series.from_numpy(np.array([10, 20, 30], dtype=np.dtype("int64", metadata=meta)))
            for _ in names
        ]
        return with_levels(Series.from_list([100, 200, 300]), names, levels), True
    if name.startswith("series_"):
        array = np.array([100, 200, 300], dtype=np.dtype("int64", metadata=meta))
        return Series.from_numpy(array), True
    if name.startswith("frame_name_twice"):
        array = np.array([100, 200, 300], dtype=np.dtype("int64", metadata=meta))
        frame = DataFrame.from_numpy({"r": array, "x": np.array([7, 8, 9])}, ["r", "x"])
        frame = frame.with_row_index("r")
        return (frame.set_index("x") if name.endswith("_index") else frame), True
    if name.startswith("frame"):
        array = np.array([100, 200, 300], dtype=np.dtype("int64", metadata=meta))
        return DataFrame.from_numpy({"new": array}, ["new"]), True
    if name.startswith("array_"):
        return np.array([1, 2, 3], dtype=np.dtype("int64", metadata=meta)), True
    if name == "expr_BoundColumn":
        return BoundColumn("a", plan), True
    return None, False


def _refers_through_a_part(name, plan):
    holder = _Holder(plan)
    if name in ("list", "tuple", "slice", "dict", "row", "set", "frozenset", "namedagg"):
        return {
            "list": [holder],
            "tuple": (holder,),
            "slice": slice(holder, None),
            "dict": {"a": holder},
            "row": Row({"a": holder}),
            "set": {holder},
            "frozenset": frozenset({holder}),
            "namedagg": NamedAgg("a", holder),
        }[name]
    if name.startswith("datetime_") or name.startswith("time_"):
        zone_name = type("Named", (str,), {})("west")
        zone_name.owner = plan
        zone = datetime.timezone(datetime.timedelta(hours=3), zone_name)
        base = _timestamps().replace(tzinfo=zone)
        return base if name.startswith("datetime_") else base.timetz()
    if name.startswith("expr_"):
        node = _exprs()[name[5:]]
        if hasattr(node, "__dict__"):
            node.owner = plan
        else:
            setattr(node, _parts(node)[0][0], holder)
        return node
    return None


@pytest.mark.parametrize(
    "name",
    sorted(
        n
        for n in KINDS
        if n.startswith(("series_", "frame", "array_")) or n in ("expr_BoundColumn",)
    ),
)
def test_a_kind_that_refers_to_the_plan_through_its_buffers_does_not_keep_it(name):
    plan = _plan()
    ref = weakref.ref(plan)
    value, _ = _carrying(name, plan)
    result = owned("loc", value)
    del plan, value
    gc.collect()
    assert ref() is None
    assert result is not None


@pytest.mark.parametrize(
    "name",
    [
        "list",
        "tuple",
        "slice",
        "dict",
        "row",
        "set",
        "frozenset",
        "namedagg",
        "datetime_utc",
        "time_utc",
        *["expr_" + n for n in _exprs() if n not in ("BoundColumn", "Wildcard", "Expr", "_Udf")],
    ],
)
def test_a_value_with_a_part_that_refers_to_the_plan_is_refused_and_does_not_keep_it(name):
    plan = _plan()
    ref = weakref.ref(plan)
    value = _refers_through_a_part(name, plan)
    with pytest.raises(TypeError) as info:
        owned("loc", value)
    assert "plain" in str(info.value) and "collect" in str(info.value)
    del plan, value, info
    gc.collect()
    assert ref() is None


# -- checks 3: no hook runs ------------------------------------------------------------------

_HOOKED = sorted(name for name in KINDS if _hooked(name) is not None)


@pytest.mark.parametrize("name", _HOOKED)
@pytest.mark.parametrize("where", ["value", "in_list", "in_tuple", "in_dict", "in_row"])
def test_an_object_of_a_subclass_is_refused_and_no_hook_of_it_runs(name, where):
    value = _hooked(name)
    wrapped = {
        "value": lambda v: v,
        "in_list": lambda v: [1, v],
        "in_tuple": lambda v: ("a", (v,)),
        "in_dict": lambda v: {"a": 1, "b": v},
        "in_row": lambda v: Row({"a": v}),
    }[where](value)
    del value
    LOG.clear()
    with pytest.raises(TypeError) as info:
        owned("loc", wrapped)
    assert "plain" in str(info.value) and "collect" in str(info.value)
    assert LOG == []


def test_the_hooked_kinds_cover_every_kind_that_can_be_subclassed():
    cannot = {"bool", "none", "range", "dtype", "slice"}
    scalars = {n for n in KINDS if not n.startswith(("series_", "frame", "array_", "expr_"))}
    assert {n for n in scalars if _hooked(n) is None} <= cannot | {"expr_BoundColumn"}
    classes = {type(v) for v in _exprs().values()}
    assert classes | {_expr.ColumnOp, _expr.Agg, _expr.Named} >= {
        c for c in classes if id(c) in _NODES
    }


def test_every_class_of_an_expression_tree_is_a_kind_in_the_table():
    reached = {type(v).__name__ for v in _exprs().values()}
    every = {
        v.__name__ for v in vars(_expr).values() if isinstance(v, type) and issubclass(v, Expr)
    } | {"ColumnOp", "Agg", "Named"}
    assert not every - reached, sorted(every - reached)


@pytest.mark.parametrize("where", ["value", "in_list"])
def test_a_time_zone_with_a_name_that_is_a_subclass_is_refused_and_no_hook_runs(where):
    named = _hooked_class(str)("west")
    zone = datetime.timezone(datetime.timedelta(hours=3), named)
    stamp = _timestamps().replace(tzinfo=zone)
    wrapped = stamp if where == "value" else [stamp]
    LOG.clear()
    with pytest.raises(TypeError):
        owned("loc", wrapped)
    assert LOG == []


def test_a_time_zone_with_an_offset_that_is_a_subclass_is_refused_and_no_hook_runs():
    offset = _hooked_class(datetime.timedelta)(hours=3)
    stamp = _timestamps().replace(tzinfo=datetime.timezone(offset))
    LOG.clear()
    with pytest.raises(TypeError):
        owned("loc", stamp)
    assert LOG == []


def test_a_time_zone_of_another_library_is_refused():
    class Zone(datetime.tzinfo):
        def utcoffset(self, when):
            LOG.append("utcoffset")
            return datetime.timedelta(0)

    LOG.clear()
    with pytest.raises(TypeError):
        owned("loc", _timestamps().replace(tzinfo=Zone()))
    assert LOG == []


# -- a plan as an argument -------------------------------------------------------------------


def _other():
    return DataFrame({"k": [1, 2, 3], "w": [5, 6, 7], "hi": [2, 3, 4]}).lazy()


def test_a_plan_argument_is_a_snapshot_that_a_later_change_does_not_reach():
    other = _other()
    result = owned("asof", other, plans=True)
    want = snap(result)
    assert type(result) is LazyFrame and result is not other
    other.loc[:, "w"] = 999
    assert snap(result) == want
    assert snap(other) != want


def test_a_plan_argument_does_not_keep_the_plan_alive_and_a_loc_key_refuses_one():
    other = _other()
    ref = weakref.ref(other)
    result = owned("asof", other, plans=True)
    with pytest.raises(TypeError) as info:
        owned("loc", other)
    assert "plain" in str(info.value)
    del other, info
    gc.collect()
    assert ref() is None
    assert type(result) is LazyFrame


def test_a_plan_inside_a_list_or_dict_argument_is_a_snapshot_too():
    other = _other()
    result = owned("asof", [{"plan": other}], plans=True)
    other.loc[:, "w"] = 999
    assert result[0]["plan"].collect().to_dicts()[0]["w"] == 5


# -- end to end: every accepted kind reads as the eager frame reads it ---------------------


def _error(ex):
    """An error as a comparable value: an address and a NamedAgg, which the step
    keeps as the plain pair it is, are written the same."""
    text = tuple(
        re.sub(r"0x[0-9a-f]+", "0xADDR", str(arg)).replace(
            "NamedAgg(column='a', aggfunc='sum')", "('a', 'sum')"
        )
        for arg in ex.args
    )
    return ("err", type(ex).__name__, text)


def _rows(frame):
    """The rows of ``frame``, a NaN written as text, since NaN is not equal to itself."""
    return [
        {k: "NaN" if v != v else v for k, v in row.items()}  # noqa: PLR0124
        for row in frame.to_dicts()
    ]


def _snap_frame(thunk):
    try:
        out = thunk()
        if type(out) is Series:
            out = out.to_frame()
    except Exception as ex:  # noqa: BLE001
        return _error(ex)
    return (
        "ok",
        list(out.columns),
        _rows(out),
        list(out.index_names()),
        [str(d) for d in out.dtypes],
    )


def _stream_snap(plan, batch):
    try:
        rows = [
            {k: v for k, v in row.items() if k != "__index_level_0__"}
            for frame in plan.stream(batch)
            for row in _rows(frame)
        ]
    except Exception as ex:  # noqa: BLE001
        return _error(ex)
    return ("ok", None, rows, None, None)


def _agree(got, want):
    if got[0] != "ok" or want[0] != "ok":
        return got == want
    return all(g is None or g == w for g, w in zip(got, want))


def _runs(plan):
    out = [(f"collect({b})", _snap_frame(lambda b=b: plan.collect(b))) for b in BATCHES]
    out.append(("async", _snap_frame(lambda: plan.collect_async().get())))
    out.append(("collect_all", _snap_frame(lambda: collect_all([plan])[0])))
    out.extend((f"stream({b})", _stream_snap(plan, b)) for b in (1, 4096))
    return out


def _step(frame, accessor, key, value):
    if value is _READ:
        return getattr(frame, accessor)[key]
    getattr(frame, accessor)[key] = value
    return frame


_READ = object()

# The positions a kind of value or key is read in; a position where eager
# refuses the kind is read as the same error.
_POSITIONS = {
    "loc_rows": lambda v: ("loc", v, _READ),
    "loc_columns": lambda v: ("loc", (slice(None), v), _READ),
    "iloc_rows": lambda v: ("iloc", v, _READ),
    "loc_write_value": lambda v: ("loc", (slice(None), "new"), v),
    "loc_write_rows": lambda v: ("loc", (v, "a"), 41),
    "iloc_write_value": lambda v: ("iloc", ([0], [0]), v),
}

_SKIPPED_KINDS = ("expr_BoundColumn", "expr_Expr", "expr_Wildcard", "expr_AggLeaf", "expr__Udf")


@pytest.mark.parametrize("position", sorted(_POSITIONS))
@pytest.mark.parametrize("name", [n for n in sorted(KINDS) if n not in _SKIPPED_KINDS])
def test_a_kind_in_each_position_gives_what_the_eager_frame_gives(name, position):
    def build():
        value, mutate = KINDS[name]()
        return _POSITIONS[position](value), mutate

    (accessor, key, value), _ = build()
    want = _snap_frame(lambda: _step(_eager().set_index("k"), accessor, key, value))
    (accessor, key, value), mutate = build()
    try:
        plan = _step(_plan().set_index("k"), accessor, key, value)
    except TypeError as ex:
        # a kind a waiting plan does not take is refused at the call, and eager
        # must not have taken it either
        assert "plain" in str(ex) and "collect" in str(ex)
        assert want[0] == "err"
        return
    mutate()
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)
    ref = weakref.ref(plan)
    del plan
    gc.collect()
    assert ref() is None


_ASOF = {
    "plain": (lambda: _other(), "w"),
    "waiting": (
        lambda: (
            DataFrame({"k": [1, 2, 3], "g": ["a", "a", "a"], "w": [5, 6, 7]})
            .lazy()
            .pivot("k", "g", "w")
        ),
        "a",
    ),
}


@pytest.mark.parametrize("kind", sorted(_ASOF))
def test_asof_over_a_waiting_plan_reads_its_other_plan_as_it_was_and_as_eager_does(kind):
    make, column = _ASOF[kind]

    def eager_other():
        return make().collect()

    left = DataFrame({"k": [1, 2, 3], "g": ["a", "a", "a"], "v": [10, 20, 30]})
    want = _snap_frame(lambda: left.pivot("k", "g", "v").asof(eager_other(), "k"))
    other = make()
    joined = _plan().asof(other, "k")
    other.loc[:, column] = 999
    for how, got in _runs(joined):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("base", [object, tuple])
def test_a_class_whose_name_is_a_str_subclass_is_refused_and_no_hook_of_the_name_runs(base):
    name = _hooked_class(str)("NamedAgg")
    cls = type(name, (base,), {})
    value = cls((1, 2)) if base is tuple else cls()
    LOG.clear()
    with pytest.raises(TypeError) as info:
        owned("loc", value)
    assert "plain" in str(info.value)
    assert LOG == []


# -- every step that keeps an argument, with each form of it ---------------------------------


class _Text(str):
    pass


class _Thing:
    def __str__(self):
        return "a"


_STEP_FORMS = {
    "agg_tuple": lambda f: f.group_by("k").agg(out=("a", "sum")),
    "agg_namedagg": lambda f: f.group_by("k").agg(out=NamedAgg("a", "sum")),
    "agg_named": lambda f: f.group_by("k").agg(col("a").sum().alias("out")),
    "agg_agg": lambda f: f.group_by("k").agg(col("a").sum()),
    "agg_dict": lambda f: f.group_by("k").agg({"a": "sum"}),
    "agg_string": lambda f: f.group_by("k").agg("sum:a"),
    "group_by_sum": lambda f: f.group_by("k").sum(),
    "group_by_aggs": lambda f: f.group_by("k", "sum:a"),
    "group_by_list": lambda f: f.group_by(["k"]).sum(),
    "shift": lambda f: f.shift(1, fill_value=0),
    "cast_names": lambda f: f.cast({"a": "int64"}),
    "cast_dtype": lambda f: f.cast({"a": DType.FLOAT64}),
    "cast_all": lambda f: f.cast("float64"),
    "set_index_name": lambda f: f.set_index("k"),
    "set_index_list": lambda f: f.set_index(["k"]),
    "set_index_tuple": lambda f: f.set_index(("k",)),
    "reset_index": lambda f: f.set_index("k").reset_index(),
    "reset_index_drop": lambda f: f.set_index("k").reset_index(drop=True),
    "gather_every": lambda f: f.gather_every(2, 1),
    "drop_duplicates": lambda f: f.drop_duplicates(),
    "drop_duplicates_subset": lambda f: f.drop_duplicates(["a"]),
    "filter": lambda f: f.filter(col("a") > 10),
    "with_column": lambda f: f.with_column("b", col("a") * 2),
    "reduce": lambda f: f.reduce("sum"),
}


@pytest.mark.parametrize("form", sorted(_STEP_FORMS))
def test_a_step_on_a_waiting_plan_gives_what_the_same_step_on_a_plain_plan_gives(form):
    build = _STEP_FORMS[form]
    want = _snap_frame(lambda: build(_eager().lazy()).collect())
    assert want[0] == "ok"
    plan = build(_plan())
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)
    ref = weakref.ref(plan)
    del plan
    gc.collect()
    assert ref() is None


_REFUSED_STEPS = {
    "shift_numpy_scalar": lambda p: p.shift(1, fill_value=np.int64(0)),
    "cast_ordered_dict": lambda p: p.cast(collections.OrderedDict(a="int64")),
    "set_index_generator": lambda p: p.set_index(c for c in ["k"]),
    "group_by_key_subclass": lambda p: p.group_by(_Text("k")).sum(),
    "group_by_aggs_subclass": lambda p: p.group_by("k", _Text("sum:a")),
    "with_column_name_subclass": lambda p: p.with_column(_Text("b"), col("a")),
    "filter_object": lambda p: p.filter(_Thing()),
    "gather_every_subclass": lambda p: p.gather_every(_Pos(2)),
}


class _Pos(int):
    pass


@pytest.mark.parametrize("name", sorted(_REFUSED_STEPS))
def test_a_step_on_a_waiting_plan_refuses_an_argument_that_is_not_plain(name):
    plan = _plan()
    ref = weakref.ref(plan)
    with pytest.raises(TypeError) as info:
        _REFUSED_STEPS[name](plan)
    assert "plain" in str(info.value) and "collect" in str(info.value), info.value
    del plan, info
    gc.collect()
    assert ref() is None


def test_an_empty_set_index_on_a_waiting_plan_is_the_eager_error_when_it_runs():
    plan = _plan().set_index([])
    with pytest.raises(ValueError, match="at least one column"):
        plan.collect()
