# SPDX-License-Identifier: MIT
"""An argument of a method of a plan that holds columns its data names (after a
pivot, to_dummies or describe) is taken through ``owned`` before anything reads
it: a value that is not a plain one is a ``TypeError`` and none of its hooks
runs. The table lists every method of the plan, of its accessors and of its
group-by and resample objects that makes a step which waits, with each argument
of it in turn.

A method that makes a step of its own (head, slice, sort_by, join, ...) parses
its arguments into native values at the call and keeps no Python object, so it
reads them as it does on a plan that does not wait; it is not in the table.
"""

import ast
import gc
import inspect
import re
import weakref

import pandas as pd
import pytest

from dftracer.utils import DataFrame, col
from dftracer.utils._expr import Expr, Named

from .common import skip_below_pandas3
from .test_owned_arguments import _agree, _runs, _snap_frame

LOG = []
BASE = {"k": [1, 2, 3, 3], "g": ["a", "a", "b", "b"], "v": [10, 20, 30, 40]}


def _plan():
    return DataFrame(BASE).lazy().pivot("k", "g", "v")


def _eager():
    return DataFrame(BASE).pivot("k", "g", "v")


def _logging(base, name):
    """A subclass of ``base`` that logs every hook and every attribute read."""

    def hook(method):
        def run(self, *args, **kwargs):
            LOG.append(method)
            return getattr(base, method)(self, *args, **kwargs)

        return run

    body = {
        m: hook(m)
        for m in (
            "__hash__",
            "__eq__",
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
        )
        if hasattr(base, m)
    }

    def read(self, attr):
        LOG.append("." + attr)
        return object.__getattribute__(self, attr)

    body["__getattribute__"] = read
    return type(name, (base,), body)


class _Fake:
    """An object that claims to be of a class, and reads like one of its."""

    def __init__(self, claimed):
        object.__setattr__(self, "_claimed", claimed)

    @property
    def __class__(self):
        LOG.append(".__class__")
        return self._claimed

    @property
    def name(self):
        LOG.append(".name")
        return "out"

    @property
    def expr(self):
        LOG.append(".expr")
        return col("a")


HOOKED = {
    "str": lambda: _logging(str, "S")("a"),
    "int": lambda: _logging(int, "I")(1),
    "list": lambda: _logging(list, "L")(["a"]),
    "tuple": lambda: _logging(tuple, "T")(("a",)),
    "dict": lambda: _logging(dict, "D")({"a": 1}),
    "object": lambda: _logging(object, "O")(),
    "named": lambda: _Fake(Named),
    "expr": lambda: _Fake(Expr),
}

A = col("a")
OTHER = lambda: DataFrame(BASE).lazy().pivot("k", "g", "v")  # noqa: E731

# method of a plan, with the hooked argument in one position
CALLS = {
    "set_index": lambda p, h: p.set_index(h),
    "set_index_append": lambda p, h: p.set_index("k", append=h),
    "reset_index": lambda p, h: p.reset_index(drop=h),
    "filter": lambda p, h: p.filter(h),
    "with_column_name": lambda p, h: p.with_column(h, A),
    "with_column_expr": lambda p, h: p.with_column("c", h),
    "with_columns_positional": lambda p, h: p.with_columns(h),
    "with_columns_keyword": lambda p, h: p.with_columns(c=h),
    "select": lambda p, h: p.select(h),
    "select_after_a_name": lambda p, h: p.select("k", h),
    "remove": lambda p, h: p.remove(h),
    "top_k_k": lambda p, h: p.top_k(h, by="a"),
    "top_k_by": lambda p, h: p.top_k(1, by=h),
    "top_k_reverse": lambda p, h: p.top_k(1, by="a", reverse=h),
    "bottom_k_k": lambda p, h: p.bottom_k(h, by="a"),
    "bottom_k_by": lambda p, h: p.bottom_k(1, by=h),
    "bottom_k_reverse": lambda p, h: p.bottom_k(1, by="a", reverse=h),
    "shift": lambda p, h: p.shift(h),
    "shift_fill": lambda p, h: p.shift(1, fill_value=h),
    "cast_mapping": lambda p, h: p.cast({"a": h}),
    "cast_all": lambda p, h: p.cast(h),
    "cast_strict": lambda p, h: p.cast("int64", strict=h),
    "gather_every_n": lambda p, h: p.gather_every(h),
    "gather_every_offset": lambda p, h: p.gather_every(2, h),
    "compare_agg_variant": lambda p, h: p.compare_agg(h),
    "compare_agg_on": lambda p, h: p.compare_agg(OTHER(), h),
    "window_partition": lambda p, h: p.window(h, ["k"]),
    "window_order": lambda p, h: p.window(["k"], h),
    "window_specs": lambda p, h: p.window(specs=h),
    "gap_fill_partition": lambda p, h: p.gap_fill(h, "k", 1, ["a"]),
    "gap_fill_time": lambda p, h: p.gap_fill(None, h, 1, ["a"]),
    "gap_fill_bucket": lambda p, h: p.gap_fill(None, "k", h, ["a"]),
    "gap_fill_values": lambda p, h: p.gap_fill(None, "k", 1, h),
    "gap_fill_mode": lambda p, h: p.gap_fill(None, "k", 1, ["a"], h),
    "gap_fill_start": lambda p, h: p.gap_fill(None, "k", 1, ["a"], "none", h, 3),
    "gap_fill_end": lambda p, h: p.gap_fill(None, "k", 1, ["a"], "none", 1, h),
    "asof_other": lambda p, h: p.asof(h, "k"),
    "asof_on": lambda p, h: p.asof(OTHER(), h),
    "asof_by": lambda p, h: p.asof(OTHER(), "k", h),
    "asof_direction": lambda p, h: p.asof(OTHER(), "k", None, h),
    "asof_tolerance": lambda p, h: p.asof(OTHER(), "k", None, "backward", h),
    "interval_other": lambda p, h: p.interval(h, "k", "k", "k"),
    "interval_point": lambda p, h: p.interval(OTHER(), h, "k", "k"),
    "interval_lo": lambda p, h: p.interval(OTHER(), "k", h, "k"),
    "interval_hi": lambda p, h: p.interval(OTHER(), "k", "k", h),
    "interval_by": lambda p, h: p.interval(OTHER(), "k", "k", "k", h),
    "interval_outer": lambda p, h: p.interval(OTHER(), "k", "k", "k", None, h),
    "reduce": lambda p, h: p.reduce(h),
    "drop_duplicates": lambda p, h: p.drop_duplicates(h),
    "agg_func": lambda p, h: p.agg(h),
    "agg_axis": lambda p, h: p.agg("sum", h),
    "agg_named": lambda p, h: p.agg(x=h),
    "group_by_key": lambda p, h: p.group_by(h),
    "group_by_aggs": lambda p, h: p.group_by("k", h),
    "group_by_dropna": lambda p, h: p.group_by("k", dropna=h),
    "group_by_dropna_with_aggs": lambda p, h: p.group_by("k", "count", dropna=h),
    "group_agg": lambda p, h: p.group_by("k").agg(h),
    "group_agg_keyword": lambda p, h: p.group_by("k").agg(x=h),
    "group_head": lambda p, h: p.group_by("k").head(h),
    "group_quantile": lambda p, h: p.group_by("k").quantile(h),
    "group_rolling": lambda p, h: p.group_by("k").rolling(h),
    "group_rolling_quantile": lambda p, h: p.group_by("k").rolling(2).quantile(h),
    "group_resample_rule": lambda p, h: p.group_by("k").resample(h),
    "group_resample_on": lambda p, h: p.group_by("k").resample(1, on=h),
    "group_resample_unit": lambda p, h: p.group_by("k").resample(1, unit=h),
    "resample_rule": lambda p, h: p.resample(h),
    "resample_on": lambda p, h: p.resample(1, on=h),
    "resample_unit": lambda p, h: p.resample(1, unit=h),
    "resample_agg": lambda p, h: p.resample(1, on="k").agg(h),
    "resample_reduce": lambda p, h: p.resample(1, on="k").reduce(h),
    "getitem": lambda p, h: p[h],
    "loc_get": lambda p, h: p.loc[h],
    "loc_get_columns": lambda p, h: p.loc[:, h],
    "loc_set_key": lambda p, h: p.loc.__setitem__(h, 1),
    "loc_set_value": lambda p, h: p.loc.__setitem__((slice(None), "a"), h),
    "iloc_get": lambda p, h: p.iloc[h],
    "iloc_get_columns": lambda p, h: p.iloc[:, h],
    "iloc_set_key": lambda p, h: p.iloc.__setitem__(h, 1),
    "iloc_set_value": lambda p, h: p.iloc.__setitem__(([0], [0]), h),
}


@pytest.mark.parametrize("kind", sorted(HOOKED))
@pytest.mark.parametrize("call", sorted(CALLS))
def test_a_method_takes_an_argument_through_owned_before_it_reads_it(call, kind):
    plan = _plan()
    ref = weakref.ref(plan)
    hooked = HOOKED[kind]()
    del LOG[:]
    with pytest.raises(TypeError) as info:
        CALLS[call](plan, hooked)
    assert "plain" in str(info.value) and "collect" in str(info.value)
    assert LOG == []
    del plan, hooked, info
    gc.collect()
    assert ref() is None


def _method_of(call):
    found = re.search(r"\bp\.(\w+)|\bp(\[)", inspect.getsource(CALLS[call]))
    return found.group(1) or "__getitem__"


def test_every_method_that_waits_is_in_the_table():
    from dftracer.utils._lazyframe import LazyFrame

    marks = ("_plan_waits(", "_later(", "_later_frame(", "@_after_input")
    waits = {
        name
        for name, fn in vars(LazyFrame).items()
        if callable(fn) and getattr(fn, "__name__", "") == name
        if not name.startswith("_") or name == "__getitem__"
        if any(mark in _source(fn) for mark in marks)
    }
    tried = {_method_of(call) for call in CALLS}
    assert waits <= tried, sorted(waits - tried)
    assert "bottom_k" in tried


def _source(fn):
    try:
        return inspect.getsource(fn)
    except (OSError, TypeError):
        return ""


def _is_hooked(node):
    return isinstance(node, ast.Name) and node.id == "h"


def _positions(call):
    """Where the hooked argument ``h`` sits in the calls of ``p`` that the
    table entry ``call`` makes: ``(method, position, keyword)``."""
    source = inspect.getsource(CALLS[call])
    body = source.split("lambda p, h:", 1)[1].strip().rstrip(",")
    found = []
    for node in ast.walk(ast.parse(body, mode="eval").body):
        direct = (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "p"
        )
        if direct:
            found += [(node.func.attr, i, None) for i, a in enumerate(node.args) if _is_hooked(a)]
            found += [(node.func.attr, None, k.arg) for k in node.keywords if _is_hooked(k.value)]
        if (
            isinstance(node, ast.Subscript)
            and isinstance(node.value, ast.Name)
            and node.value.id == "p"
        ):
            found.append(("__getitem__", 0, None))
    return found


def _parameters_left(method):
    """The parameters of ``method`` that no table entry hooks."""
    from dftracer.utils._lazyframe import LazyFrame

    params = [
        p for n, p in inspect.signature(vars(LazyFrame)[method]).parameters.items() if n != "self"
    ]
    kinds = inspect.Parameter
    positional = [
        p for p in params if p.kind in (kinds.POSITIONAL_ONLY, kinds.POSITIONAL_OR_KEYWORD)
    ]
    var_positional = next((p for p in params if p.kind is kinds.VAR_POSITIONAL), None)
    var_keyword = next((p for p in params if p.kind is kinds.VAR_KEYWORD), None)
    named = {p.name for p in positional} | {p.name for p in params if p.kind is kinds.KEYWORD_ONLY}
    tried = set()
    for call in CALLS:
        for name, position, keyword in _positions(call):
            if name != method:
                continue
            if position is not None and position < len(positional):
                tried.add(positional[position].name)
            elif position is not None and var_positional:
                tried.add(var_positional.name)
            elif keyword in named:
                tried.add(keyword)
            elif var_keyword:
                tried.add(var_keyword.name)
    return {p.name for p in params} - tried


def test_every_argument_of_every_method_that_waits_is_hooked():
    """No parameter of a method that waits is left out of the table: a method
    that reads one of them before it takes it through ``owned`` (``bottom_k``
    read ``reverse``) runs a hook of it on a plan that waits."""
    from dftracer.utils._lazyframe import LazyFrame

    marks = ("_plan_waits(", "_later(", "_later_frame(", "@_after_input")
    waits = [
        name
        for name, fn in vars(LazyFrame).items()
        if callable(fn) and getattr(fn, "__name__", "") == name
        if not name.startswith("_") or name == "__getitem__"
        if any(mark in _source(fn) for mark in marks)
    ]
    assert waits
    left = {name: sorted(_parameters_left(name)) for name in waits if _parameters_left(name)}
    assert left == {}


# -- a pandas NamedAgg ------------------------------------------------------------------


def _group_agg(frame, spec):
    return frame.group_by("k").agg(out=spec)


@pytest.mark.parametrize(
    "spec",
    [
        pd.NamedAgg(column="a", aggfunc="sum"),
        pd.NamedAgg("a", "max"),
        pd.NamedAgg("b", "count"),
        ("a", "sum"),
    ],
    ids=["keywords", "positional", "count", "tuple"],
)
def test_a_pandas_named_agg_gives_what_the_eager_frame_gives(spec):
    want = _snap_frame(lambda: _group_agg(_eager(), spec))
    assert want[0] == "ok"
    plan = _group_agg(_plan(), spec)
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


def test_a_pandas_named_agg_is_the_same_class_kept_with_its_own_parts():
    skip_below_pandas3()
    from dftracer.utils._owned import owned

    spec = pd.NamedAgg("a", "sum")
    kept = owned("agg", spec)
    assert type(kept) is pd.NamedAgg and kept is not spec
    assert (kept.column, kept.aggfunc) == ("a", "sum")
    spec.column = "b"
    assert kept.column == "a"


def test_a_named_agg_of_pandas_2_is_a_tuple_and_is_kept_as_one(monkeypatch):
    import collections

    from dftracer.utils._owned import owned

    named = collections.namedtuple("NamedAgg", ["column", "aggfunc"])
    monkeypatch.setattr(pd, "NamedAgg", named)
    kept = owned("agg", named("a", "sum"))
    assert type(kept) is named and tuple(kept) == ("a", "sum")
    plan = _group_agg(_plan(), named("a", "sum"))
    want = _snap_frame(lambda: _group_agg(_eager(), ("a", "sum")))
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("base", ["tuple", "object"])
def test_a_class_named_NamedAgg_that_is_not_pandas_s_is_refused(base):
    from dftracer.utils._owned import owned

    cls = type("NamedAgg", (tuple,) if base == "tuple" else (object,), {})
    value = cls(("a", "sum")) if base == "tuple" else cls()
    with pytest.raises(TypeError) as info:
        owned("agg", value)
    assert "plain" in str(info.value)


def test_a_pandas_named_agg_with_a_part_that_is_not_plain_is_refused_with_no_hook():
    hooked = HOOKED["str"]()
    del LOG[:]
    with pytest.raises(TypeError):
        _plan().group_by("k").agg(out=pd.NamedAgg(hooked, "sum"))
    assert LOG == []


# -- the name of a column of a plan that waits ----------------------------------------------


@pytest.mark.parametrize(
    "build",
    [
        lambda f: f.with_column("c", f["a"] + 1),
        lambda f: f.filter(f["a"] > 10),
        lambda f: f.with_column("c", f["a"].cast("float64")),
        lambda f: f.with_columns(c=f["a"] * 2),
    ],
    ids=["with_column", "filter", "cast", "with_columns"],
)
def test_a_column_named_on_a_plan_that_waits_gives_what_the_eager_frame_gives(build):
    want = _snap_frame(lambda: build(_eager()))
    assert want[0] == "ok", want
    for how, got in _runs(build(_plan())):
        assert _agree(got, want), (how, got, want)


def test_a_reduction_of_a_column_named_on_a_plan_that_waits_gives_the_eager_value():
    assert _plan()["a"].sum().collect() == _eager()["a"].sum()
    assert _plan()["a"].mean().collect() == _eager()["a"].mean()


def test_a_column_named_on_a_plan_that_waits_and_is_not_there_is_an_error_when_it_runs():
    step = _plan().with_column("c", _plan()["zz"] + 1)
    with pytest.raises(KeyError):
        step.collect()


# -- a frame value that has a column name twice -------------------------------------------


@pytest.mark.parametrize("name_twice", [False, True], ids=["one_name", "name_twice"])
def test_a_frame_value_that_holds_the_plan_does_not_keep_it_alive(name_twice):
    import numpy as np

    plan = _plan()
    ref = weakref.ref(plan)
    dtype = np.dtype("int64", metadata={"owner": plan})
    frame = DataFrame.from_numpy({"r": np.array([10, 20, 30], dtype=dtype)}, ["r"])
    if name_twice:
        frame = frame.with_row_index("r")
    assert frame.columns == (["r", "r"] if name_twice else ["r"])
    columns = [0, 1] if name_twice else [1]
    plan.iloc[:, columns] = frame
    del dtype, frame
    gc.collect()
    assert ref() is not None
    got = plan.collect()
    want = _eager().to_dicts()
    assert len(got.to_dicts()) == len(want)
    del plan, got
    gc.collect()
    assert ref() is None


# -- the aggregate of the whole plan ------------------------------------------------------

AGGS = {
    "name": lambda f: f.agg("sum"),
    "list": lambda f: f.agg(["sum", "max"]),
    "dict": lambda f: f.agg({"a": "sum"}),
    "named": lambda f: f.agg(x=("a", "sum")),
    "pandas_named": lambda f: f.agg(x=pd.NamedAgg("a", "max")),
    "axis_index": lambda f: f.agg("sum", axis="index"),
    "select": lambda f: f.select(col("a").sum(), col("b").max()),
}


@pytest.mark.parametrize("name", sorted(AGGS))
def test_an_aggregate_of_a_plan_that_waits_gives_what_the_eager_frame_gives(name):
    want = _snap_frame(lambda: AGGS[name](_eager()))
    assert want[0] == "ok", want
    for how, got in _runs(AGGS[name](_plan())):
        assert _agree(got, want), (how, got, want)


def test_an_aggregate_across_columns_of_a_plan_that_waits_gives_what_the_eager_frame_gives():
    want = _snap_frame(lambda: _eager().agg("sum", axis=1))
    assert want[0] == "ok", want
    got = _snap_frame(lambda: _plan().agg("sum", axis=1).collect())
    assert _agree(got, want), (got, want)


# -- a trace viewer indexed like a plan --------------------------------------------------


@pytest.fixture
def viewer(tmp_path):
    import gzip
    import json

    from dftracer.utils.trace import TraceViewer

    path = str(tmp_path / "t.pfw.gz")
    with gzip.open(path, "wt") as f:
        for i in range(8):
            event = {"ph": 1, "name": "n", "cat": "c", "pid": 1, "tid": 1}
            f.write(json.dumps({**event, "ts": i * 10, "dur": i + 1}) + "\n")
    return TraceViewer(path)


def test_a_trace_viewer_is_indexed_by_a_name_a_list_a_mask_and_a_slice(viewer):
    from dftracer.utils.trace import TraceViewer

    assert viewer["dur"].sum().collect() == 36
    assert type(viewer[["ts", "dur"]]) is TraceViewer
    assert viewer[["ts", "dur"]].collect().column_names == ["ts", "dur"]
    assert viewer[col("dur") > 4].collect().num_rows == 4
    assert viewer[1:3].collect().num_rows == 2
