# SPDX-License-Identifier: MIT
"""A group-by, a rolling window or a resample of a plan that holds columns its
data names (after a pivot, to_dummies or describe) is the eager one: the plan
makes it on the frame it collects to, so its columns, dtypes, values and index
are those the eager frame gives, on every way a plan runs.

========================  =========================================================
what                      test
========================  =========================================================
every group-by method     test_a_group_by_method_gives_what_the_eager_frame_gives
inline group_by specs     test_inline_group_by_specs_give_what_the_eager_frame_gives
key kinds and dropna      test_a_key_gives_what_the_eager_frame_gives
rolling windows           test_a_rolling_window_gives_what_the_eager_frame_gives
resample of a plan        test_a_resample_gives_what_the_eager_frame_gives
resample of a group-by    test_a_group_resample_gives_what_the_eager_frame_gives
a name no group has       test_a_name_the_eager_group_by_lacks_is_refused_at_the_call
a callable argument       test_a_callable_is_refused_at_the_call
every method is covered   test_every_group_by_method_is_in_the_table
aggregate forms           test_an_aggregate_form_gives_what_the_eager_frame_gives
a step after names        test_a_step_after_an_aggregate_that_names_its_columns_reads_them
keys of a resample        test_the_keys_of_a_group_resample_are_the_eager_ones_or_an_attribute_error
a group_by with no key    test_a_group_by_with_no_key_gives_what_the_eager_frame_gives
                          test_a_group_by_with_no_key_of_a_plan_the_data_names_gives_what_the_eager_frame_gives
a str subclass            test_a_str_subclass_is_read_as_a_name_or_an_op_as_a_str_is
                          test_a_str_subclass_in_a_group_by_of_a_plan_the_data_names_is_refused_at_the_call
an agg with an index      test_an_agg_of_an_indexed_plan_gives_what_the_eager_frame_gives
                          test_an_agg_of_an_indexed_plan_names_no_index_column
                          test_an_agg_of_an_indexed_plan_with_no_form_is_refused_as_the_eager_frame_refuses_it
========================  =========================================================

Each is read on a pivot, a to_dummies and a describe plan, with and without an
index, at batch 0, 1 and 4096, with collect_async, collect_all and stream.
"""

import datetime
import gc
import inspect
import math
import weakref

import pandas as pd
import pytest

from dftracer.utils import DataFrame, F, Series, col
from dftracer.utils._groupby import GroupRolling
from dftracer.utils._lazyframe import LazyGroupBy

from .test_owned_arguments import _runs, _snap_frame

LONG = {
    "k": [1, 1, 2, 2, 3, 3],
    "g": ["a", "b", "a", "b", "a", "a"],
    "v": [10, 20, 30, 40, 50, 60],
    "w": [1.5, 2.5, None, 4.5, 5.5, 6.5],
}
STAMPS = {
    "k": [datetime.datetime(2024, 1, 1) + datetime.timedelta(hours=7 * i) for i in range(6)],
    "g": ["a", "b", "a", "b", "a", "a"],
    "v": [10, 20, 30, 40, 50, 60],
}

# name: (plan, [(key, dropna)])
PLANS = {
    "pivot": (lambda: DataFrame(LONG).lazy().pivot("k", "g", "v"), [("k", True), ("b", False)]),
    "pivot_indexed": (
        lambda: DataFrame(LONG).lazy().pivot("k", "g", "v").set_index("k"),
        [("a", True), (["a", "b"], False)],
    ),
    "to_dummies": (
        lambda: DataFrame(LONG).lazy().to_dummies("g"),
        [("g_a", True), (["k", "g_b"], True), ("w", False)],
    ),
    "to_dummies_indexed": (
        lambda: DataFrame(LONG).lazy().to_dummies("g").set_index("k"),
        [("g_a", True)],
    ),
    "describe": (lambda: DataFrame(LONG).lazy().describe(), [("statistic", True), ("k", True)]),
    "describe_indexed": (
        lambda: DataFrame(LONG).lazy().describe().set_index("statistic"),
        [("k", True)],
    ),
}
CASES = [(name, key, dropna) for name, (_, keys) in PLANS.items() for key, dropna in keys]
IDS = [f"{name}-{key}-{dropna}" for name, key, dropna in CASES]

# Every method of a lazy group-by with the calls that read it, as (args, kwargs).
SUM_A = col("a").sum().alias("out")
CALLS = {
    "agg": [
        (("sum",), {}),
        ((["sum", "max"],), {}),
        (({"a": "sum"},), {}),
        ((), {"out": ("a", "sum")}),
        ((), {"out": ("v", "max")}),
        ((SUM_A,), {}),
        ((col("a").sum(),), {}),
        (("sum:a",), {}),
    ],
    "all": [((), {})],
    "any": [((), {})],
    "bfill": [((), {})],
    "count": [((), {})],
    "cumcount": [((), {})],
    "cummax": [((), {})],
    "cummin": [((), {})],
    "cumprod": [((), {})],
    "cumsum": [((), {})],
    "describe": [((), {})],
    "diff": [((), {})],
    "ffill": [((), {})],
    "first": [((), {})],
    "get_group": [((1,), {}), (("a",), {})],
    "head": [((), {}), ((1,), {})],
    "idxmax": [((), {})],
    "idxmin": [((), {})],
    "kurt": [((), {})],
    "last": [((), {})],
    "max": [((), {})],
    "mean": [((), {})],
    "median": [((), {})],
    "min": [((), {})],
    "ngroup": [((), {})],
    "nth": [((0,), {}), (([0, 1],), {})],
    "nunique": [((), {})],
    "ohlc": [((), {})],
    "pct_change": [((), {})],
    "prod": [((), {})],
    "product": [((), {})],
    "quantile": [((), {}), ((0.25,), {}), ((0.75, "lower"), {})],
    "rank": [((), {}), (("min", False), {})],
    "reduce": [(("sum",), {}), (("mean",), {}), (("count_valid",), {})],
    "sample": [((1,), {}), ((2, 3), {}), ((1,), {"random_state": 5})],
    "sem": [((), {})],
    "shift": [((), {}), ((2,), {}), ((-1,), {})],
    "size": [((), {})],
    "skew": [((), {})],
    "std": [((), {})],
    "sum": [((), {})],
    "tail": [((), {}), ((1,), {})],
    "take": [(([0],), {}), (([1, 0],), {})],
    "transform": [(("cumsum",), {}), (("rank",), {})],
    "value_counts": [((), {}), ((True,), {})],
    "var": [((), {})],
}
CALLS["aggregate"] = CALLS["agg"]
# Taking a callable, or making an object to call a method of.
OTHER = {"apply", "filter", "pipe", "rolling", "resample"}
FLAT = [(name, args, kwargs) for name, calls in CALLS.items() for args, kwargs in calls]


def _group_names():
    return {
        n for n in dir(LazyGroupBy) if not n.startswith("_") and callable(getattr(LazyGroupBy, n))
    }


def test_every_group_by_method_is_in_the_table():
    assert _group_names() - OTHER == set(CALLS)


def _same(a, b):
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=1e-9)
    return a == b


def _agree(got, want):
    """``got`` is ``want``; a float may differ in its last digits, as the
    summary of a plan does with the size of the batches it runs in."""
    if got[0] != "ok" or want[0] != "ok":
        return got == want
    # a stream has no columns, index or dtypes: only its rows
    if any(
        g is not None and g != w for g, w in zip((*got[1:2], *got[3:]), (*want[1:2], *want[3:]))
    ):
        return False
    rows, wanted = got[2], want[2]
    return len(rows) == len(wanted) and all(
        row.keys() == w.keys() and all(_same(row[k], w[k]) for k in row)
        for row, w in zip(rows, wanted)
    )


def _eager(name):
    return PLANS[name][0]().collect()


def _check(plan_name, build, plan):
    want = _snap_frame(lambda: build(_eager(plan_name)))
    try:
        step = build(plan)
    except Exception as ex:  # noqa: BLE001
        got = ("err", type(ex).__name__)
        assert got[0] == "err" and want[0] == "err", (got, want)
        assert got[1] == want[1], (got, want)
        return
    for how, got in _runs(step):
        assert _agree(got, want), (how, got, want)
    ref = weakref.ref(plan)
    del plan, step
    gc.collect()
    assert ref() is None


@pytest.mark.parametrize("call", FLAT, ids=[f"{n}-{i}" for i, (n, _, _) in enumerate(FLAT)])
@pytest.mark.parametrize(("plan_name", "key", "dropna"), CASES, ids=IDS)
def test_a_group_by_method_gives_what_the_eager_frame_gives(plan_name, key, dropna, call):
    name, args, kwargs = call

    def build(frame):
        return getattr(frame.group_by(key, dropna=dropna), name)(*args, **kwargs)

    _check(plan_name, build, PLANS[plan_name][0]())


@pytest.mark.parametrize("plan_name", sorted(PLANS))
@pytest.mark.parametrize(
    "aggs",
    [("count",), ("sum:a",), ("sum:a", "max:a"), (col("a").sum(),), (col("a").sum().alias("t"),)],
    ids=["count", "sum", "two", "agg", "aliased"],
)
def test_inline_group_by_specs_give_what_the_eager_frame_gives(plan_name, aggs):
    key = PLANS[plan_name][1][0][0]

    def build(frame):
        return frame.group_by(key, *aggs)

    _check(plan_name, build, PLANS[plan_name][0]())


@pytest.mark.parametrize(
    "key",
    [
        None,
        [],
        Series.from_list([1, 1, 2]),
        [Series.from_list([1, 1, 2]), "k"],
        ["k"],
        ("k",),
    ],
    ids=["none", "empty", "series", "series-and-name", "list", "tuple"],
)
def test_a_key_gives_what_the_eager_frame_gives(key):
    def build(frame):
        return frame.group_by(key).sum()

    _check("pivot", build, PLANS["pivot"][0]())


@pytest.mark.parametrize("window", [1, 2, 3])
@pytest.mark.parametrize(
    "call",
    [
        ("sum", (), {}),
        ("mean", (), {}),
        ("min", (), {}),
        ("max", (), {}),
        ("median", (), {}),
        ("std", (), {}),
        ("var", (), {}),
        ("quantile", (0.5,), {}),
    ],
    ids=lambda c: c[0],
)
@pytest.mark.parametrize(("plan_name", "key", "dropna"), CASES, ids=IDS)
def test_a_rolling_window_gives_what_the_eager_frame_gives(plan_name, key, dropna, call, window):
    name, args, kwargs = call

    def build(frame):
        return getattr(frame.group_by(key, dropna=dropna).rolling(window), name)(*args, **kwargs)

    _check(plan_name, build, PLANS[plan_name][0]())


def test_every_rolling_method_is_tried():
    names = {n for n in dir(GroupRolling) if not n.startswith("_")}
    assert names == {"sum", "mean", "min", "max", "median", "std", "var", "quantile"}


RESAMPLE_CALLS = [
    ("sum", (), {}),
    ("mean", (), {}),
    ("min", (), {}),
    ("max", (), {}),
    ("count", (), {}),
    ("size", (), {}),
    ("first", (), {}),
    ("last", (), {}),
    ("std", (), {}),
    ("var", (), {}),
    ("median", (), {}),
    ("nunique", (), {}),
    ("ohlc", (), {}),
    ("prod", (), {}),
    ("reduce", ("sum",), {}),
    ("agg", ("sum",), {}),
    ("agg", (), {"out": ("a", "sum")}),
    ("aggregate", ({"a": "sum"},), {}),
]
RESAMPLES = {
    "int": (lambda: DataFrame(LONG).lazy().pivot("k", "g", "v"), [1, 2], {}),
    "int_unit": (lambda: DataFrame(LONG).lazy().pivot("k", "g", "v"), [2], {"unit": "ms"}),
    "stamp": (
        lambda: DataFrame(STAMPS).lazy().pivot("k", "g", "v"),
        ["1D", "12h", datetime.timedelta(hours=12), datetime.timedelta(days=1)],
        {},
    ),
}
RESAMPLE_CASES = [
    (name, rule, indexed, call)
    for name, (_, rules, _) in RESAMPLES.items()
    for rule in rules
    for indexed in (False, True)
    for call in RESAMPLE_CALLS
]


@pytest.mark.parametrize(
    ("kind", "rule", "indexed", "call"),
    RESAMPLE_CASES,
    ids=[f"{k}-{r}-{'ix' if i else 'on'}-{c[0]}{c[1]}{c[2]}" for k, r, i, c in RESAMPLE_CASES],
)
def test_a_resample_gives_what_the_eager_frame_gives(kind, rule, indexed, call):
    make, _, extra = RESAMPLES[kind]
    name, args, kwargs = call

    def plan():
        return make().set_index("k") if indexed else make()

    def build(frame):
        grouped = frame.resample(rule, **({} if indexed else {"on": "k"}), **extra)
        return getattr(grouped, name)(*args, **kwargs)

    want = _snap_frame(lambda: build(plan().collect()))
    try:
        step = build(plan())
    except Exception as ex:  # noqa: BLE001
        assert want[0] == "err", (ex, want)
        return
    for how, got in _runs(step):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("rule", [1, 2])
@pytest.mark.parametrize(
    "call",
    [("sum", (), {}), ("mean", (), {}), ("count", (), {}), ("agg", ("sum",), {})],
    ids=lambda c: c[0],
)
@pytest.mark.parametrize("plan_name", ["pivot", "pivot_indexed"])
def test_a_group_resample_gives_what_the_eager_frame_gives(plan_name, call, rule):
    name, args, kwargs = call

    def build(frame):
        on = "k" if plan_name == "pivot" else None
        return getattr(frame.group_by("a").resample(rule, on=on), name)(*args, **kwargs)

    _check(plan_name, build, PLANS[plan_name][0]())


@pytest.mark.parametrize("name", ["cum_sum", "expanding", "ngroups", "groups", "nlargest", "_x"])
def test_a_name_the_eager_group_by_lacks_is_refused_at_the_call(name):
    grouped = PLANS["pivot"][0]().group_by("k")
    with pytest.raises(AttributeError):
        getattr(grouped, name)


@pytest.mark.parametrize("method", ["apply", "filter", "pipe", "transform"])
def test_a_callable_is_refused_at_the_call(method):
    grouped = PLANS["pivot"][0]().group_by("k")
    with pytest.raises(TypeError) as info:
        getattr(grouped, method)(lambda frame: frame)
    assert "plain" in str(info.value)


def test_a_rolling_window_is_read_without_a_hook():
    log = []

    class Window(int):
        def __int__(self):
            log.append("int")
            return 2

        def __index__(self):
            log.append("index")
            return 2

        def __lt__(self, other):
            log.append("lt")
            return False

    grouped = PLANS["pivot"][0]().group_by("k")
    with pytest.raises(TypeError) as info:
        grouped.rolling(Window(2))
    assert "plain" in str(info.value)
    assert log == []


def test_the_keys_of_a_group_by_are_its_names():
    assert PLANS["pivot"][0]().group_by(["k", "b"]).keys == ["k", "b"]


def test_a_group_by_does_not_keep_a_series_key_the_caller_changes():
    import numpy as np

    values = np.array([1, 1, 2])
    key = Series.from_numpy(values)
    grouped = PLANS["pivot"][0]().group_by(key)
    values[:] = 3
    want = _snap_frame(
        lambda: PLANS["pivot"][0]().collect().group_by(Series.from_list([1, 1, 2])).sum()
    )
    for how, got in _runs(grouped.sum()):
        assert _agree(got, want), (how, got, want)


def test_the_signature_of_a_resample_is_the_one_of_a_plan():
    names = list(inspect.signature(DataFrame(LONG).lazy().resample).parameters)
    assert names == ["rule", "on", "unit"]


# -- the columns an aggregate gives ----------------------------------------------------

JOIN_ROWS = {"k": [1, 2, 3], "v": [10, 20, 30]}
PIVOT_ROWS = {"k": [1, 3, 3], "on": ["a", "a", "b"], "w": [5, 7, 9]}


def _join_plan():
    pivot = DataFrame(PIVOT_ROWS).lazy().pivot("k", "on", "w")
    return DataFrame(JOIN_ROWS).lazy().join(pivot, on="k")


def _join_frame():
    pivot = DataFrame(PIVOT_ROWS).pivot("k", "on", "w")
    return DataFrame(JOIN_ROWS).join(pivot, on="k")


# name: (plan, key, a value column); a plan after a pivot, to_dummies or describe has
# no column of its own, and a join of a plain plan with a pivot lists the plain ones
AGG_PLANS = {
    "pivot": (lambda: DataFrame(LONG).lazy().pivot("k", "g", "v"), "k", "a"),
    "pivot_indexed": (
        lambda: DataFrame(LONG).lazy().pivot("k", "g", "v").set_index("k"),
        "a",
        "b",
    ),
    "to_dummies": (lambda: DataFrame(LONG).lazy().to_dummies("g"), "k", "v"),
    "to_dummies_indexed": (
        lambda: DataFrame(LONG).lazy().to_dummies("g").set_index("k"),
        "g_a",
        "v",
    ),
    "describe": (lambda: DataFrame(LONG).lazy().describe(), "statistic", "k"),
    "describe_indexed": (
        lambda: DataFrame(LONG).lazy().describe().set_index("statistic"),
        "k",
        "v",
    ),
    "join": (_join_plan, "k", "v"),
    "join_indexed": (lambda: _join_plan().set_index("k"), "a", "v"),
}

# Forms of a group-by that name every column they read and every column they give
# (an output name, a column, a function), and so give the plan its columns at once
# when it lists its own.
KNOWN = {
    "spec3": lambda f, k, v: f.group_by(k, f"sum:{v}:x"),
    "spec3_two": lambda f, k, v: f.group_by(k, f"sum:{v}:x", f"max:{v}:y"),
    "spec3_count": lambda f, k, v: f.group_by(k, "count"),
    "spec3_list_key": lambda f, k, v: f.group_by([k], f"sum:{v}:x"),
    "spec3_no_key": lambda f, k, v: f.group_by(None, f"sum:{v}:x"),
    "agg_spec3": lambda f, k, v: f.group_by(k).agg(f"sum:{v}:x"),
    "agg_tuple": lambda f, k, v: f.group_by(k).agg(x=(v, "sum")),
    "agg_tuples": lambda f, k, v: f.group_by(k).agg(x=(v, "sum"), y=(v, "max")),
    "agg_named_agg": lambda f, k, v: f.group_by(k).agg(x=pd.NamedAgg(v, "sum")),
    "agg_named_agg_keywords": lambda f, k, v: f.group_by(k).agg(
        x=pd.NamedAgg(column=v, aggfunc="max")
    ),
    "agg_dict": lambda f, k, v: f.group_by(k).agg({v: "sum"}),
    "agg_dict_two": lambda f, k, v: f.group_by(k).agg({v: "sum", "k": "max"}),
    "agg_spec_and_tuple": lambda f, k, v: f.group_by(k).agg(f"sum:{v}:z", x=(v, "max")),
    "aggregate_tuple": lambda f, k, v: f.group_by(k).aggregate(x=(v, "sum")),
    "agg_key_as_value": lambda f, k, v: f.group_by(k).agg(x=(k, "sum")),
    "agg_output_is_key": lambda f, k, v: f.group_by(k).agg(**{k: (v, "sum")}),
    "agg_no_key": lambda f, k, v: f.group_by(None).agg(x=(v, "sum")),
    "whole_tuple": lambda f, k, v: f.agg(x=(v, "sum")),
    "whole_tuples": lambda f, k, v: f.agg(x=(v, "sum"), y=(v, "max")),
    "whole_named_agg": lambda f, k, v: f.agg(x=pd.NamedAgg(v, "sum")),
    "whole_dict": lambda f, k, v: f.agg({v: "sum"}),
    "whole_dict_and_tuple": lambda f, k, v: f.agg({v: "sum"}, y=(k, "max")),
    "whole_spec3": lambda f, k, v: f.agg(f"sum:{v}:x"),
    "whole_axis_index": lambda f, k, v: f.agg(x=(v, "sum"), axis="index"),
    "spec3_count_and_spec": lambda f, k, v: f.group_by(k, "count", f"sum:{v}:total"),
    "spec3_list_keys_count": lambda f, k, v: f.group_by([k, v], "count"),
}

# Forms the data names columns of, or that give more than a name says.
WAITS = {
    "spec2": lambda f, k, v: f.group_by(k, f"sum:{v}"),
    "spec2_two": lambda f, k, v: f.group_by(k, f"sum:{v}", f"max:{v}"),
    "leading_key": lambda f, k, v: f.group_by(k, v, f"sum:{v}:x"),
    "agg_func": lambda f, k, v: f.group_by(k).agg("sum"),
    "agg_func_max": lambda f, k, v: f.group_by(k).agg("max"),
    "agg_func_mean": lambda f, k, v: f.group_by(k).agg("mean"),
    "agg_funcs": lambda f, k, v: f.group_by(k).agg(["sum", "max"]),
    "agg_dict_list": lambda f, k, v: f.group_by(k).agg({v: ["sum", "max"]}),
    "agg_dict_wildcard": lambda f, k, v: f.group_by(k).agg({"*": "sum"}),
    "agg_expr": lambda f, k, v: f.group_by(k).agg(col(v).sum()),
    "agg_expr_alias": lambda f, k, v: f.group_by(k).agg(col(v).sum().alias("x")),
    "agg_expr_keyword": lambda f, k, v: f.group_by(k).agg(x=col(v).sum()),
    "agg_wildcard": lambda f, k, v: f.group_by(k).agg(F.any.count()),
    "agg_spec2": lambda f, k, v: f.group_by(k).agg(f"sum:{v}"),
    "agg_expr_and_tuple": lambda f, k, v: f.group_by(k).agg(col(v).sum(), x=(v, "max")),
    "agg_func_and_tuple": lambda f, k, v: f.group_by(k).agg("sum", x=(v, "max")),
    "group_sum": lambda f, k, v: f.group_by(k).sum(),
    "group_mean": lambda f, k, v: f.group_by(k).mean(),
    "group_reduce": lambda f, k, v: f.group_by(k).reduce("sum"),
    "whole_func": lambda f, k, v: f.agg("sum"),
    "whole_func_max": lambda f, k, v: f.agg("max"),
    "whole_funcs": lambda f, k, v: f.agg(["sum", "max"]),
    "whole_dict_list": lambda f, k, v: f.agg({v: ["sum", "max"]}),
    "whole_expr": lambda f, k, v: f.agg(col(v).sum()),
    "whole_expr_alias": lambda f, k, v: f.agg(col(v).sum().alias("x")),
    "whole_wildcard": lambda f, k, v: f.agg(F.any.count()),
    "whole_spec2": lambda f, k, v: f.agg(f"sum:{v}"),
    "whole_func_and_tuple": lambda f, k, v: f.agg("sum", x=(v, "sum")),
    "whole_axis_columns": lambda f, k, v: f.agg("sum", axis=1),
    "whole_axis_columns_name": lambda f, k, v: f.agg("sum", axis="columns"),
    "whole_axis_index_func": lambda f, k, v: f.agg("sum", axis="index"),
    "count_no_key": lambda f, k, v: f.group_by(None, "count"),
    "count_empty_keys": lambda f, k, v: f.group_by([], "count"),
    "count_empty_tuple": lambda f, k, v: f.group_by((), "count"),
    "count_no_key_and_spec": lambda f, k, v: f.group_by(None, "count", f"sum:{v}:x"),
    "spec_inline_expr": lambda f, k, v: f.group_by(k, col(v).sum().alias("total")),
    "spec_inline_expr_two": lambda f, k, v: f.group_by(
        k, col(v).sum().alias("a1"), col(v).max().alias("a2")
    ),
    "spec_inline_expr_mixed": lambda f, k, v: f.group_by(k, "count", col(v).sum().alias("t")),
    "resample_tuple": lambda f, k, v: f.resample(1, on=k).agg(x=(v, "sum")),
    "resample_tuples": lambda f, k, v: f.resample(1, on=k).agg(x=(v, "sum"), y=(v, "max")),
    "resample_named_agg": lambda f, k, v: f.resample(1, on=k).aggregate(x=pd.NamedAgg(v, "sum")),
    "resample_spec3": lambda f, k, v: f.resample(1, on=k).agg(f"sum:{v}:x"),
    "resample_str_rule": lambda f, k, v: f.resample("1ms", on=k).agg(x=(v, "sum")),
    "resample_func": lambda f, k, v: f.resample(1, on=k).agg("sum"),
    "resample_funcs": lambda f, k, v: f.resample(1, on=k).agg(["sum", "max"]),
    "resample_dict": lambda f, k, v: f.resample(1, on=k).agg({v: "sum"}),
    "resample_expr": lambda f, k, v: f.resample(1, on=k).agg(col(v).sum()),
    "resample_indexed": lambda f, k, v: f.resample(1).agg(x=(v, "sum")),
    "group_resample_tuple": lambda f, k, v: f.group_by(k).resample(1, on=v).agg(x=(v, "sum")),
}
FORMS = {**KNOWN, **WAITS}


def test_a_form_is_either_named_or_waits():
    assert not set(KNOWN) & set(WAITS)


@pytest.mark.parametrize("form", sorted(FORMS))
@pytest.mark.parametrize("plan_name", sorted(AGG_PLANS))
def test_an_aggregate_form_gives_what_the_eager_frame_gives(plan_name, form):
    make, key, value = AGG_PLANS[plan_name]

    def build(frame):
        return FORMS[form](frame, key, value)

    want = _snap_frame(lambda: build(make().collect()))
    try:
        step = build(make())
    except Exception as ex:  # noqa: BLE001
        assert want[0] == "err", (ex, want)
        assert type(ex).__name__ == want[1], (ex, want)
        return
    for how, got in _runs(step):
        assert _agree(got, want), (how, got, want)
    ref = weakref.ref(step)
    del step
    gc.collect()
    assert ref() is None


@pytest.mark.parametrize("form", sorted(KNOWN))
def test_an_aggregate_that_names_its_columns_gives_the_plan_its_names(form):
    want = _snap_frame(lambda: KNOWN[form](_join_frame(), "k", "v"))
    plan = KNOWN[form](_join_plan(), "k", "v")
    if want[0] != "ok":
        # the eager frame refuses it (an output named as a key): the plan waits
        assert plan.holds_packed_columns()
        return
    assert not plan.holds_packed_columns()
    assert plan.columns == want[1]
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)
    names = [f"c{i}" for i in range(len(want[1]))]
    assert list(plan.rename(names).collect().columns) == names


@pytest.mark.parametrize("form", sorted(WAITS))
def test_an_aggregate_the_data_names_waits_for_the_data(form):
    want = _snap_frame(lambda: WAITS[form](_join_frame(), "k", "v"))
    try:
        plan = WAITS[form](_join_plan(), "k", "v")
    except Exception as ex:  # noqa: BLE001
        assert want[0] == "err", (ex, want)
        return
    assert plan.holds_packed_columns()
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("name", ["__names_probe__", "x", "row"])
@pytest.mark.parametrize("func", ["sum", "max", "count", ["sum", "max"]])
def test_a_column_called_like_a_probe_is_aggregated_as_the_eager_frame_does(name, func):
    def build(frame):
        return frame.agg(func)

    want = _snap_frame(lambda: build(_with_column(name).collect()))
    assert want[0] == "ok", want
    assert any(c.startswith("s") or c.endswith("s") or "g_" in c for c in want[1]), want[1]
    plan = build(_with_column(name))
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


def _with_column(name):
    base = DataFrame({"s": ["x", "y", "x"], "g": ["a", "b", "a"], "k": [1, 2, 3]})
    return base.lazy().to_dummies("g").with_row_index(name)


def test_a_series_key_gives_the_name_key_to_the_plan_when_it_runs():
    key = Series.from_list([1, 1])
    plan = _join_plan().group_by(key).agg(x=("v", "sum"))
    assert plan.holds_packed_columns()
    want = _snap_frame(lambda: _join_frame().group_by(Series.from_list([1, 1])).agg(x=("v", "sum")))
    assert want[1] == ["key", "x"]
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


# -- the attributes of a group-by --------------------------------------------------------

KEYS = {
    "name": lambda: "a",
    "list": lambda: ["a", "b"],
    "empty": lambda: [],
    "none": lambda: None,
    "series": lambda: Series.from_list([1, 1, 2]),
    "series_and_name": lambda: [Series.from_list([1, 1, 2]), "a"],
    "two_series": lambda: [Series.from_list([1, 1, 2]), Series.from_list([3, 3, 4])],
}
GROUPINGS = {
    "group_by": lambda f, key: f.group_by(key),
    "rolling": lambda f, key: f.group_by(key).rolling(2),
    "resample_on": lambda f, key: f.group_by(key).resample(1, on="k"),
    "resample_indexed": lambda f, key: f.set_index("k").group_by(key).resample(1),
    "resample_unit": lambda f, key: f.group_by(key).resample(1, "k", "ms"),
    "plan_resample_on": lambda f, key: f.resample(1, on="k"),
    "plan_resample_indexed": lambda f, key: f.set_index("k").resample(1),
}


def _attributes(grouping):
    """The public names of an eager grouping that no method of it carries."""
    return sorted(n for n in dir(grouping) if not n.startswith("_"))


def _read(thunk):
    try:
        value = thunk()
    except AttributeError:
        return ("AttributeError",)
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__)
    return ("callable",) if callable(value) else ("value", value)


@pytest.mark.parametrize("key", sorted(KEYS))
@pytest.mark.parametrize("grouping", sorted(GROUPINGS))
def test_an_attribute_of_a_group_by_is_the_eager_one_or_an_attribute_error(grouping, key):
    if grouping.startswith("plan_resample") and key != "name":
        return
    plan = PLANS["pivot"][0]()
    eager = PLANS["pivot"][0]().collect()
    eager_object = GROUPINGS[grouping](eager, KEYS[key]())
    waiting = GROUPINGS[grouping](plan, KEYS[key]())
    for name in sorted(set(_attributes(eager_object)) | set(_attributes(waiting)) | {"keys"}):
        want = _read(lambda attr=name: getattr(eager_object, attr))
        got = _read(lambda attr=name: getattr(waiting, attr))
        if want[0] == "callable":
            assert got[0] == "callable" or got == ("AttributeError",), (name, got, want)
        elif want[0] == "value":
            assert got == want or got == ("AttributeError",), (name, got, want)
            assert name != "keys" or got == want, (name, got, want)
        else:
            assert got[0] != "callable", (name, got, want)
            assert got == want or got == ("AttributeError",) or want[0] == "err", (name, got, want)


def test_a_group_resample_knows_the_index_only_of_the_plan_that_set_it():
    plan = PLANS["pivot"][0]()
    indexed = plan.set_index("k")
    assert indexed.group_by("a").resample(1).keys == ["a", "k"]
    for later in (indexed.head(2), indexed.reset_index(), indexed.set_index("b", append=True)):
        with pytest.raises(AttributeError):
            later.group_by("a").resample(1).keys  # noqa: B018


# -- the steps after an aggregate that names its columns ------------------------------------


def _steps(names, threshold):
    first, last = names[0], names[-1]
    out = {
        "filter_not_null": lambda f: f.filter(col(first).is_not_null()),
        "with_column": lambda f: f.with_column("zz", col(first).is_null()),
        "with_column_replace": lambda f: f.with_column(last, col(first)),
        "with_columns": lambda f: f.with_columns(zz=col(last).is_null(), yy=col(first).is_null()),
        "select_expr": lambda f: f.select(col(last), col(first).is_null().alias("zz")),
        "select_names": lambda f: f.select(*reversed(names)),
        "sort": lambda f: f.sort(list(names)),
    }
    if threshold is not None:
        out["filter_compare"] = lambda f: f.filter(col(last) >= threshold)
    return out


def _threshold(frame):
    rows = frame.to_dicts()
    value = rows[0][frame.columns[-1]] if rows and frame.columns else None
    return value if isinstance(value, (int, str)) else None


@pytest.mark.parametrize("form", sorted(KNOWN))
@pytest.mark.parametrize("plan_name", sorted(AGG_PLANS))
def test_a_step_after_an_aggregate_that_names_its_columns_reads_them(plan_name, form):
    make, key, value = AGG_PLANS[plan_name]
    eager = FORMS[form](make().collect(), key, value) if _builds(form, make, key, value) else None
    if eager is None or len(set(eager.columns)) != len(eager.columns) or not eager.columns:
        return
    for name, step in _steps(list(eager.columns), _threshold(eager)).items():
        want = _snap_frame(lambda step=step: step(FORMS[form](make().collect(), key, value)))
        plan = step(FORMS[form](make(), key, value))
        for how, got in _runs(plan):
            assert _agree(got, want), (name, how, got, want)


def _builds(form, make, key, value):
    try:
        FORMS[form](make().collect(), key, value)
    except Exception:  # noqa: BLE001
        return False
    return True


# -- the keys of a group-by resample ---------------------------------------------------------

RESAMPLE_KEYS = {
    "valid": lambda f, k, v: f.group_by(k).resample(1, on=v),
    "unit": lambda f, k, v: f.group_by(k).resample(1, v, "ms"),
    "text_rule": lambda f, k, v: f.group_by(k).resample("1ms", on=v),
    "rule_as_keyword": lambda f, k, v: f.group_by(k).resample(rule=2, on=v),
    "time_is_key": lambda f, k, v: f.group_by(k).resample(1, on=k),
    "time_is_a_key_of_two": lambda f, k, v: f.group_by([k, v]).resample(1, on=v),
    "missing_time": lambda f, k, v: f.group_by(k).resample(1, on="missing"),
    "bad_rule_text": lambda f, k, v: f.group_by(k).resample("notarule", on=v),
    "bool_rule": lambda f, k, v: f.group_by(k).resample(True, on=v),
    "zero_rule": lambda f, k, v: f.group_by(k).resample(0, on=v),
    "negative_rule": lambda f, k, v: f.group_by(k).resample(-3, on=v),
    "float_rule": lambda f, k, v: f.group_by(k).resample(1.5, on=v),
    "none_rule": lambda f, k, v: f.group_by(k).resample(None, on=v),
}


def _read_keys(build, frame, key, value):
    try:
        return ("value", build(frame, key, value).keys)
    except AttributeError:
        return ("AttributeError",)
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__)


@pytest.mark.parametrize("case", sorted(RESAMPLE_KEYS))
@pytest.mark.parametrize("plan_name", sorted(AGG_PLANS))
def test_the_keys_of_a_group_resample_are_the_eager_ones_or_an_attribute_error(plan_name, case):
    make, key, value = AGG_PLANS[plan_name]
    want = _read_keys(RESAMPLE_KEYS[case], make().collect(), key, value)
    got = _read_keys(RESAMPLE_KEYS[case], make(), key, value)
    listed = list(make().schema)
    if got[0] != "value" or want[0] != "err":
        assert got in (want, ("AttributeError",)), (got, want)
        return
    # The eager frame refuses it and the plan gives keys: the plan lists no
    # column that shows the call wrong, only the data does, and a collect
    # gives the error the eager frame gives.
    assert not listed, (got, want, listed)

    def agg(frame):
        return RESAMPLE_KEYS[case](frame, key, value).agg(x=(value, "sum"))

    wanted = _snap_frame(lambda: agg(make().collect()))
    assert wanted[0] == "err", wanted
    for how, run in _runs(agg(make())):
        assert run == wanted, (how, run, wanted)


# -- an expression among the inline specs of a plain group-by -----------------------------

INLINE_ROWS = {"k": [1, 1, 2], "g": [1, 2, 1], "v": [10, 20, 30]}
INLINE = {
    "alias": lambda f: f.group_by("k", col("v").sum().alias("total")),
    "bare": lambda f: f.group_by("k", col("v").sum()),
    "two": lambda f: f.group_by("k", col("v").sum().alias("a"), col("v").max().alias("b")),
    "count_and_expr": lambda f: f.group_by("k", "count", col("v").sum().alias("t")),
    "spec_and_expr": lambda f: f.group_by("k", "sum:v:s", col("v").max().alias("m")),
    "two_keys": lambda f: f.group_by("k", "g", col("v").sum().alias("t")),
    "no_key": lambda f: f.group_by(None, col("v").sum().alias("t")),
}


@pytest.mark.parametrize("form", sorted(INLINE))
def test_an_expression_among_the_specs_of_a_plain_group_by_gives_what_the_eager_frame_gives(form):
    want = _snap_frame(lambda: INLINE[form](DataFrame(INLINE_ROWS)))
    assert want[0] == "ok", want
    for how, got in _runs(INLINE[form](DataFrame(INLINE_ROWS).lazy())):
        assert _agree(got, want), (how, got, want)


# -- a group-by with no key and a bare op, and names that are a str subclass -------------

NO_KEY_ROWS = {"k": [1, 1, 2], "a": [None, 5, 6], "s": ["x", None, "z"]}
NO_KEYS = {"none": None, "empty_list": [], "empty_tuple": ()}
# The specs that count, and the ones that sum or average: over no row the plan
# gives the one row and the names, and Float64 where the eager frame gives the
# type of the column (the plan has no row to read the type from).
COUNTS = ("count", "count_valid", "count::n")
NO_KEY_SPECS = (*COUNTS, "sum", "mean", "sum:a:t")
NO_KEY_FRAMES = {
    "rows": lambda: DataFrame(NO_KEY_ROWS),
    "no_rows": lambda: DataFrame(NO_KEY_ROWS).head(0),
    "filtered_to_none": lambda: DataFrame(NO_KEY_ROWS).filter(col("k") > 9),
}
NO_KEY_CASES = [
    (frame, spec)
    for frame in sorted(NO_KEY_FRAMES)
    for spec in NO_KEY_SPECS
    if frame == "rows" or spec in COUNTS
]


@pytest.mark.parametrize("key", sorted(NO_KEYS))
@pytest.mark.parametrize(("frame", "spec"), NO_KEY_CASES)
def test_a_group_by_with_no_key_gives_what_the_eager_frame_gives(frame, spec, key):
    want = _snap_frame(lambda: NO_KEY_FRAMES[frame]().group_by(NO_KEYS[key], spec))
    assert want[0] == "ok", want
    plan = NO_KEY_FRAMES[frame]().lazy().group_by(NO_KEYS[key], spec)
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


def test_a_group_by_with_no_key_counts_each_column_not_the_rows():
    plan = DataFrame(NO_KEY_ROWS).lazy().group_by(None, "count")
    assert plan.columns == ["k", "a", "s"]
    assert plan.collect().to_dicts() == [{"k": 3, "a": 2, "s": 2}]


@pytest.mark.parametrize("spec", ["count", "sum"])
@pytest.mark.parametrize("key", sorted(NO_KEYS))
@pytest.mark.parametrize("plan_name", sorted(PLANS))
def test_a_group_by_with_no_key_of_a_plan_the_data_names_gives_what_the_eager_frame_gives(
    plan_name, key, spec
):
    make = PLANS[plan_name][0]
    want = _snap_frame(lambda: make().collect().group_by(NO_KEYS[key], spec))
    plan = make().group_by(NO_KEYS[key], spec)
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


class Text(str):
    """A ``str`` that is not exactly one: a name or an op in a column or a spec."""


TEXT_ROWS = {"k": [1, 1, 2], "g": [2, 3, 2], "v": [None, 10, 20]}
TEXT_CALLS = {
    "op_after_key": lambda f: f.group_by("k", Text("count")),
    "key_then_op": lambda f: f.group_by("k", Text("g"), "count"),
    "key_name": lambda f: f.group_by(Text("k"), "count"),
    "key_names": lambda f: f.group_by([Text("k"), Text("g")], "count"),
    "key_name_spec": lambda f: f.group_by(Text("k"), "sum:v:t"),
    "spec": lambda f: f.group_by("k", Text("sum:v:t")),
    "specs": lambda f: f.group_by("k", Text("sum:v:t"), Text("max:v:m")),
    "no_key_op": lambda f: f.group_by(None, Text("count")),
    "no_key_spec": lambda f: f.group_by(None, Text("sum:v:t")),
    "key_only": lambda f: f.group_by(Text("k")).sum(),
}


@pytest.mark.parametrize("call", sorted(TEXT_CALLS))
def test_a_str_subclass_is_read_as_a_name_or_an_op_as_a_str_is(call):
    want = _snap_frame(lambda: TEXT_CALLS[call](DataFrame(TEXT_ROWS)))
    assert want[0] == "ok", want
    for how, got in _runs(TEXT_CALLS[call](DataFrame(TEXT_ROWS).lazy())):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("call", ["op_after_key", "key_then_op", "key_name_spec", "spec"])
def test_a_str_subclass_in_a_group_by_of_a_plan_the_data_names_is_refused_at_the_call(call):
    rows = {"k": [1, 1, 2], "g": ["a", "b", "a"], "v": [10, 20, 30]}
    with pytest.raises(TypeError, match="plain values only"):
        TEXT_CALLS[call](DataFrame(rows).lazy().to_dummies("g"))


# -- an agg of a plan with an index leaves the index columns out, as the eager frame does -


INDEX_ROWS = {
    "key": [1, 1, 2],
    "g": [1, 2, 1],
    "x": [1, 2, 3],
    "s": ["a", "b", None],
    "tag": ["p", "q", "p"],
}
INDEXED = {
    "none": lambda f: f,
    "one_level": lambda f: f.set_index("key"),
    "two_levels": lambda f: f.set_index(["key", "g"]),
    "text_index": lambda f: f.set_index("tag"),
}
INDEX_AGGS = {
    "count": lambda p: p.agg("count"),
    "sum": lambda p: p.agg("sum"),
    "mean": lambda p: p.agg("mean"),
    "min": lambda p: p.agg("min"),
    "max": lambda p: p.agg("max"),
    "first": lambda p: p.agg("first"),
    "last": lambda p: p.agg("last"),
    "list": lambda p: p.agg(["sum", "max"]),
    "dict": lambda p: p.agg({"x": "sum", "s": "first"}),
    "dict_list": lambda p: p.agg({"x": ["sum", "min"]}),
    "named": lambda p: p.agg(total=("x", "sum"), n=("s", "count")),
    "expr": lambda p: p.agg(col("x").sum().alias("t")),
    "func_keyword": lambda p: p.agg(func="sum"),
    # The forms that gave the eager frame's columns before stay as they were.
    "group_by_count": lambda p: p.group_by(None, "count"),
    "group_by_sum": lambda p: p.group_by(None, "sum"),
    "reduce_sum": lambda p: p.sum(),
    "reduce_mean": lambda p: p.mean(),
    "reduce_count": lambda p: p.count(),
}


@pytest.mark.parametrize("form", sorted(INDEX_AGGS))
@pytest.mark.parametrize("index", sorted(INDEXED))
def test_an_agg_of_an_indexed_plan_gives_what_the_eager_frame_gives(index, form):
    want = _snap_frame(lambda: INDEX_AGGS[form](INDEXED[index](DataFrame(INDEX_ROWS))))
    for how, got in _runs(INDEX_AGGS[form](INDEXED[index](DataFrame(INDEX_ROWS).lazy()))):
        assert _agree(got, want), (how, got, want)


def test_an_agg_of_an_indexed_plan_names_no_index_column():
    plan = DataFrame(INDEX_ROWS).lazy().set_index("key").agg("count")
    assert plan.columns == ["g", "x", "s", "tag"]
    assert plan.collect().to_dicts() == [{"g": 3, "x": 3, "s": 2, "tag": 3}]


def test_an_agg_of_an_indexed_plan_with_no_form_is_refused_as_the_eager_frame_refuses_it():
    with pytest.raises(TypeError) as eager:
        DataFrame(INDEX_ROWS).set_index("key").agg()
    with pytest.raises(TypeError) as lazy:
        DataFrame(INDEX_ROWS).lazy().set_index("key").agg()
    assert str(lazy.value) == str(eager.value)
