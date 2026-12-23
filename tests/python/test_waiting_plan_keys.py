# SPDX-License-Identifier: MIT
"""A loc or iloc step on a plan that waits for its data (after a pivot or
to_dummies) takes a key or value only when every part of it is a plain type:
a clean TypeError at call time names anything else. A plain key or value gives
what the eager access gives, because the step calls the eager access, and a
step keeps no object the caller gave, so it cannot keep the plan alive."""

import datetime
import decimal
import gc
import weakref

import numpy as np
import pytest

from dftracer.utils import DataFrame, Series, col, collect_all
from dftracer.utils._apply import Row
from dftracer.utils._expr import Expr

BASE = {"k": [1, 2, 3], "g": ["a", "a", "a"], "v": [10, 20, 30]}
BATCHES = (0, 1, 4096)


def _eager():
    return DataFrame(BASE).pivot("k", "g", "v")


def _plan():
    return DataFrame(BASE).lazy().pivot("k", "g", "v")


class Text(str):
    pass


class Position(int):
    pass


class Name:
    def __str__(self):
        return "a"


class Bound:
    def __init__(self):
        self.calls = 0

    def __index__(self):
        self.calls += 1
        return self.calls


class SameAsA:
    def __eq__(self, other):
        return other == "a"

    __hash__ = None


def _pick(frame):
    return [1]


def _snap(thunk):
    try:
        out = thunk()
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__, ex.args)
    return ("ok", list(out.columns), out.to_dicts(), list(out.index_names()))


def _stream_snap(plan, batch):
    """The rows a stream yields. Its frames carry no index (an open item): the
    columns and index names are left out (None) and :func:`_agree` skips them,
    and a hidden default index, which a frame shows as a column, is dropped."""
    try:
        rows = [
            {k: v for k, v in row.items() if k != "__index_level_0__"}
            for frame in plan.stream(batch)
            for row in frame.to_dicts()
        ]
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__, ex.args)
    return ("ok", None, rows, None)


def _agree(got, want):
    if got[0] != "ok" or want[0] != "ok":
        return got == want
    return all(g is None or g == w for g, w in zip(got, want))


def _runs(plan):
    out = [(f"collect({b})", _snap(lambda b=b: plan.collect(b))) for b in BATCHES]
    out.append(("async", _snap(lambda: plan.collect_async().get())))
    out.append(("collect_all", _snap(lambda: collect_all([plan])[0])))
    out.extend((f"stream({b})", _stream_snap(plan, b)) for b in (1, 4096))
    return out


# -- anything that is not a plain type is refused when the step is added --------


def _get(accessor, key):
    return lambda plan: getattr(plan, accessor)[key]


def _set(accessor, key, value):
    def run(plan):
        getattr(plan, accessor)[key] = value

    return run


_REFUSED = {
    "str_subclass_column_write": _set("loc", (slice(None), Text("a")), 41),
    "str_subclass_column_read": _get("loc", (slice(None), Text("a"))),
    "str_subclass_in_column_list": _set("loc", (slice(None), [Text("a")]), 41),
    "int_subclass_row_label": _set("loc", (Position(10), "k"), 41),
    "int_subclass_row_position": _get("iloc", Position(1)),
    "int_subclass_in_row_list": _get("iloc", [Position(1)]),
    "str_subclass_value": _set("loc", (slice(None), "new"), Text("x")),
    "str_subclass_in_value_list": _set("loc", ([1], "a"), [Text("x")]),
    "index_bound_rows": _get("iloc", slice(Bound(), None)),
    "index_bound_columns": _get("iloc", (slice(None), slice(Bound(), None))),
    "index_bound_in_row_list": _get("iloc", [Bound()]),
    "equal_to_a_name_column_bound": _get("loc", (slice(None), slice(SameAsA(), None))),
    "dict_key_with_str": _set("loc", 4, {Name(): 42}),
    "dict_key_with_str_second": _set("loc", (slice(None), "a"), {Name(): "bad", "a": 42}),
    "dict_key_str_subclass": _set("loc", 4, {Text("a"): 42}),
    "dict_key_a_class": _set("loc", 4, {SameAsA: 7}),
    "dict_key_int": _set("loc", 4, {1: 42}),
    "dict_value_object": _set("loc", 4, {"a": Name()}),
    "callable_key": _get("loc", _pick),
    "lambda_key": _get("iloc", lambda frame: [0]),
    "numpy_scalar_key": _get("loc", np.int64(1)),
    "numpy_scalar_position": _get("iloc", np.int64(1)),
    "numpy_scalar_value": _set("loc", ([1], "a"), np.int64(5)),
    "object_value": _set("loc", ([1], "a"), object()),
    "set_with_a_subclass": _get("loc", {1, Position(2)}),
    "object_array_key": _get("loc", np.array([1, Text("x")], dtype=object)),
    "generator_key": _get("iloc", (i for i in range(2))),
    "str_subclass_in_tuple_key": _get("loc", (Text("a"), "k")),
}


@pytest.mark.parametrize("name", sorted(_REFUSED))
def test_a_step_refuses_what_is_not_a_plain_type_when_it_is_added(name):
    plan = _plan().set_index("k")
    ref = weakref.ref(plan)
    with pytest.raises(TypeError) as info:
        _REFUSED[name](plan)
    text = str(info.value)
    assert "plain" in text and "collect" in text, text
    del plan, info
    gc.collect()
    assert ref() is None


def test_a_refused_step_leaves_the_plan_as_it_was():
    plan = _plan().set_index("k")
    before = _snap(plan.collect)
    with pytest.raises(TypeError):
        plan.loc[4] = {Name(): 42}
    with pytest.raises(TypeError):
        plan.loc[:, Text("a")] = 41
    assert _snap(plan.collect) == before


# -- a plain key or value gives what the eager access gives ---------------------


def _row_value():
    return Row({"a": 42})


_READ = object()

_ACCEPTED = {
    "list": ("loc", lambda: [1, 3], _READ),
    "numpy_labels": ("loc", lambda: np.array([1, 2]), _READ),
    "range": ("loc", lambda: range(1, 3), _READ),
    "slice": ("loc", lambda: slice(1, 2), _READ),
    "bool_list": ("loc", lambda: [True, False, True], _READ),
    "bool_array": ("loc", lambda: np.array([True, False, True]), _READ),
    "mask_expr": ("loc", lambda: col("a") > 10, _READ),
    "rows_and_columns": ("loc", lambda: ([1, 2], ["a", "b"]), _READ),
    "column_slice": ("loc", lambda: (slice(None), slice("k", "a")), _READ),
    "label_tuple": ("loc", lambda: (2, 3), _READ),
    "missing_label": ("loc", lambda: [99], _READ),
    "missing_column": ("loc", lambda: (slice(None), "zz"), _READ),
    "series_key": ("loc", lambda: Series.from_list([1, 2]), _READ),
    "iloc_list": ("iloc", lambda: [2, 0], _READ),
    "iloc_array": ("iloc", lambda: np.array([0, 2]), _READ),
    "iloc_bool_array": ("iloc", lambda: np.array([False, True, True]), _READ),
    "iloc_range": ("iloc", lambda: range(0, 2), _READ),
    "iloc_slice": ("iloc", lambda: slice(0, 2), _READ),
    "iloc_columns": ("iloc", lambda: (slice(0, 2), [0]), _READ),
    "iloc_column_slice": ("iloc", lambda: (slice(None), slice(0, 1)), _READ),
    "iloc_out_of_range": ("iloc", lambda: [9], _READ),
    "iloc_bool_scalar": ("iloc", lambda: True, _READ),
    "iloc_column_name": ("iloc", lambda: (slice(None), "a"), _READ),
    "write_scalar": ("loc", lambda: ([1], "a"), 88),
    "write_float": ("loc", lambda: ([1], "a"), 1.5),
    "write_none": ("loc", lambda: ([1], "a"), None),
    "write_list": ("loc", lambda: ([1, 2], "a"), [7, 8]),
    "write_tuple": ("loc", lambda: ([1, 2], "a"), (7, 8)),
    "write_series": ("loc", lambda: ([1, 2], "a"), Series.from_list([7, 8])),
    "write_array": ("loc", lambda: ([1, 2], "a"), np.array([7, 8])),
    "write_frame": ("loc", lambda: ([1], ["a"]), DataFrame({"new": [88]})),
    "write_dict": ("loc", lambda: ([1], slice(None)), {"a": 66}),
    "write_new_column": ("loc", lambda: (slice(None), "new"), 5),
    "write_row": ("loc", lambda: 4, _row_value()),
    "write_dict_new_label": ("loc", lambda: 4, {"a": 42}),
    "write_dict_new_label_second": ("loc", lambda: (4, slice(None)), {"a": 42}),
    "iloc_write": ("iloc", lambda: ([0], [0]), 9),
    "iloc_write_dict": ("iloc", lambda: ([0], slice(None)), {"a": 3}),
    "iloc_write_array": ("iloc", lambda: ([0, 1], [0]), np.array([5, 6])),
}


def _apply(frame, accessor, key, value):
    if value is _READ:
        return getattr(frame, accessor)[key]
    getattr(frame, accessor)[key] = value
    return frame


@pytest.mark.parametrize("name", sorted(_ACCEPTED))
def test_a_plain_key_or_value_gives_what_the_eager_access_gives(name):
    accessor, key, value = _ACCEPTED[name]
    want = _snap(lambda: _apply(_eager().set_index("k"), accessor, key(), value))
    plan = _apply(_plan().set_index("k"), accessor, key(), value)
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("name", sorted(_ACCEPTED))
def test_a_plain_step_does_not_keep_the_plan_alive(name):
    accessor, key, value = _ACCEPTED[name]
    plan = _plan().set_index("k")
    ref = weakref.ref(plan)
    out = _apply(plan, accessor, key(), value)
    del plan, out
    gc.collect()
    assert ref() is None


def test_a_row_assigned_to_a_new_label_is_written_as_eager_writes_it():
    want = _eager().set_index("k")
    want.loc[4] = Row({"a": 42})
    plan = _plan().set_index("k")
    plan.loc[4] = Row({"a": 42})
    assert plan.collect().to_dicts() == want.to_dicts()
    assert plan.collect().to_dicts()[-1] == {"k": 4, "a": 42}


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_a_step_keeps_the_key_and_value_it_was_given_as_they_were(accessor):
    plan = _plan().set_index("k")
    want = _eager().set_index("k")
    rows = [1] if accessor == "loc" else [0]
    cols = ["a"] if accessor == "loc" else [0]
    value = [88]
    getattr(want, accessor)[list(rows), list(cols)] = list(value)
    getattr(plan, accessor)[rows, cols] = value
    rows[0] = 2
    cols[0] = "k" if accessor == "loc" else 5
    value[0] = 99
    assert plan.collect().to_dicts() == want.to_dicts()


# -- eager access and an access of a plain plan are as they were -----------------


def test_the_eager_iloc_reads_each_slice_bound_once():
    for key in (lambda b: slice(b, None), lambda b: (slice(None), slice(b, None))):
        bound = Bound()
        DataFrame(BASE).iloc[key(bound)]
        assert bound.calls == 1, key(bound)


def test_the_eager_iloc_reads_each_list_item_once():
    class Once:
        def __init__(self):
            self.calls = 0

        def __int__(self):
            self.calls += 1
            return 0

    item = Once()
    DataFrame(BASE).iloc[:, [item]]
    assert item.calls == 1


def test_the_eager_loc_takes_a_column_slice_bound_that_equals_a_name():
    frame = DataFrame({"a": [1, 2], "b": [3, 4], "c": [5, 6]})
    got = frame.loc[:, slice(SameAsA(), None)]
    assert list(got.columns) == ["a", "b", "c"]


def test_a_plain_plan_takes_a_column_slice_bound_that_equals_a_name():
    frame = DataFrame({"a": [1, 2], "b": [3, 4], "c": [5, 6]})
    want = frame.loc[:, slice(SameAsA(), None)]
    got = frame.lazy().loc[:, slice(SameAsA(), None)].collect()
    assert list(got.columns) == list(want.columns) == ["a", "b", "c"]
    assert got.to_dicts() == want.to_dicts()


def test_a_plain_plan_iloc_reads_rows_and_columns_as_eager_does():
    frame = DataFrame({"a": [1, 2], "b": [3, 4]})
    taken = frame.lazy().iloc[1:, [1]].collect()
    assert taken.to_dicts() == frame.iloc[1:, [1]].to_dicts() == [{"b": 4}]


# -- a step owns its key and value: nothing the caller changes later is read ------


def _scribble(node):
    """Change every part of an expression that the caller can reach."""
    for name, part in list(vars(node).items()):
        if isinstance(part, Expr):
            _scribble(part)
        elif isinstance(part, bool):
            setattr(node, name, not part)
        elif isinstance(part, (int, float)):
            setattr(node, name, part + 1000)
        elif isinstance(part, str):
            setattr(node, name, "zz")
        elif isinstance(part, (list, tuple)):
            setattr(node, name, [])


_EXPRS = {
    "compare": lambda: col("a") > 15,
    "and": lambda: (col("a") > 15) & (col("k") < 3),
    "not": lambda: ~(col("a") > 15),
    "is_in": lambda: col("a").is_in([10, 30]),
    "arith": lambda: (col("a") + 1) > 15,
}


@pytest.mark.parametrize("name", sorted(_EXPRS))
def test_an_expr_key_is_read_as_it_was_when_the_step_was_added(name):
    key = _EXPRS[name]()
    want = _snap(lambda: _eager().set_index("k").loc[key])
    plan = _plan().set_index("k").loc[key]
    _scribble(key)
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("name", sorted(_EXPRS))
def test_an_expr_key_of_a_write_is_read_as_it_was_when_the_step_was_added(name):
    key = _EXPRS[name]()
    want_frame = _eager().set_index("k")
    want_frame.loc[key, "a"] = 42
    want = _snap(lambda: want_frame)
    plan = _plan().set_index("k")
    plan.loc[key, "a"] = 42
    _scribble(key)
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


def test_an_expr_that_holds_the_plan_is_refused_and_does_not_keep_it_alive():
    plan = _plan().set_index("k")
    ref = weakref.ref(plan)
    key = col("a") > 15
    key.owner = plan
    with pytest.raises(TypeError) as info:
        plan.loc[key, "a"] = 42
    assert "plain" in str(info.value) and "collect" in str(info.value)
    del key, plan, info
    gc.collect()
    assert ref() is None


class _Spy:
    """Records every hook a step might call to read or convert a key."""

    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        self.calls.append(name)
        raise AttributeError(name)

    def __len__(self):
        self.calls.append("len")
        return 1

    def __iter__(self):
        self.calls.append("iter")
        return iter([1])

    def __getitem__(self, i):
        self.calls.append("getitem")
        return 1

    def __index__(self):
        self.calls.append("index")
        return 1

    def __int__(self):
        self.calls.append("int")
        return 1

    def __str__(self):
        self.calls.append("str")
        return "a"

    def __eq__(self, other):
        self.calls.append("eq")
        return False

    def __hash__(self):
        self.calls.append("hash")
        return 1

    def __array__(self, *args, **kwargs):
        self.calls.append("array")
        return np.array([1])


class _PretendsToBeAnExpr(_Spy):
    @property
    def __class__(self):
        self.calls.append("class")
        return type(col("a"))


class _Meta(type):
    calls = []

    def __hash__(cls):
        _Meta.calls.append("hash")
        return 1

    def __eq__(cls, other):
        _Meta.calls.append("eq")
        return False

    @property
    def __name__(cls):
        _Meta.calls.append("name")
        return "Plain"


class _HookedClass(metaclass=_Meta):
    pass


class _MyExpr(type(col("a"))):
    pass


class _MyList(list):
    pass


class _MyTuple(tuple):
    pass


class _MyDict(dict):
    pass


def _refused_forms():
    spy, fake, hooked = _Spy(), _PretendsToBeAnExpr(), _HookedClass()
    return {
        "spy": (spy, spy.calls),
        "pretends_to_be_an_expr": (fake, fake.calls),
        "metaclass_hooks": (hooked, _Meta.calls),
        "expr_subclass": (_MyExpr("a") > 15, []),
        "list_subclass": (_MyList([1]), []),
        "tuple_subclass": (_MyTuple((1,)), []),
        "dict_subclass": (_MyDict(a=1), []),
    }


@pytest.mark.parametrize("name", sorted(_refused_forms()))
@pytest.mark.parametrize("where", ["key", "value", "in_list", "in_dict"])
def test_a_step_runs_no_hook_of_what_it_refuses(name, where):
    _Meta.calls.clear()
    form, calls = _refused_forms()[name]
    plan = _plan().set_index("k")
    if where == "key":
        step = lambda: plan.loc.__getitem__(form)  # noqa: E731
    elif where == "value":
        step = lambda: plan.loc.__setitem__(([1], "a"), form)  # noqa: E731
    elif where == "in_list":
        step = lambda: plan.loc.__getitem__([1, form])  # noqa: E731
    else:
        step = lambda: plan.loc.__setitem__(4, {"a": form})  # noqa: E731
    with pytest.raises(TypeError) as info:
        step()
    assert "plain" in str(info.value) and "collect" in str(info.value)
    assert list(calls) == []


class _Zone(datetime.tzinfo):
    def __init__(self):
        self.calls = []

    def utcoffset(self, value):
        self.calls.append("utcoffset")
        return datetime.timedelta(hours=1)

    def tzname(self, value):
        self.calls.append("tzname")
        return "UTC"

    def dst(self, value):
        self.calls.append("dst")
        return datetime.timedelta(0)


@pytest.mark.parametrize("kind", ["datetime", "time"])
@pytest.mark.parametrize("where", ["value", "key"])
def test_a_time_with_a_time_zone_of_its_own_is_refused_and_not_read(kind, where):
    zone = _Zone()
    value = (
        datetime.datetime(2026, 1, 1, tzinfo=zone)
        if kind == "datetime"
        else datetime.time(1, 2, tzinfo=zone)
    )
    plan = _plan().set_index("k")
    with pytest.raises(TypeError) as info:
        if where == "value":
            plan.loc[:, "t"] = value
        else:
            plan.loc[[value]]
    assert "plain" in str(info.value) and "collect" in str(info.value)
    assert zone.calls == []


_TIMES = {
    "naive_datetime": datetime.datetime(2026, 1, 1, 2, 3, 4),
    "utc_datetime": datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
    "offset_datetime": datetime.datetime(
        2026, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=-5))
    ),
    "date": datetime.date(2026, 1, 1),
    "naive_time": datetime.time(1, 2, 3),
    "utc_time": datetime.time(1, 2, tzinfo=datetime.timezone.utc),
    "timedelta": datetime.timedelta(seconds=3),
    "decimal": decimal.Decimal("1.5"),
    "bytes": b"xy",
}


@pytest.mark.parametrize("name", sorted(_TIMES))
def test_a_date_time_or_decimal_value_gives_what_the_eager_access_gives(name):
    value = _TIMES[name]
    want_frame = _eager().set_index("k")
    try:
        want_frame.loc[:, "t"] = value
        want = _snap(lambda: want_frame)
    except Exception as ex:  # noqa: BLE001
        want = ("err", type(ex).__name__, ex.args)
    plan = _plan().set_index("k")
    plan.loc[:, "t"] = value
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


def _arrays():
    return {
        "int": np.array([1, 3]),
        "bool": np.array([True, False, True]),
        "float": np.array([1.0, 3.0]),
        "text": np.array(["a", "b"]),
        "datetime64": np.array(["2026-01-01", "2026-01-02"], dtype="datetime64[D]"),
        "object_ints": np.array([1, 3], dtype=object),
        "object_zero_dim": np.array(1, dtype=object),
    }


@pytest.mark.parametrize("name", sorted(_arrays()))
def test_a_numpy_key_is_read_as_it_was_when_the_step_was_added(name):
    key = _arrays()[name]
    want = _snap(lambda: _eager().set_index("k").loc[key])
    plan = _plan().set_index("k").loc[key]
    if key.dtype.kind in "iuf":
        key[...] = 2
    elif key.dtype.kind == "O":
        key[...] = 99
    elif key.dtype.kind == "M":
        key[...] = np.datetime64("2000-01-01")
    else:
        key[...] = True
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


def _dtype_holding(owner):
    return np.dtype("int64", metadata={"owner": owner})


def test_a_numpy_array_whose_dtype_holds_the_plan_does_not_keep_it_alive():
    plan = _plan().set_index("k")
    ref = weakref.ref(plan)
    key = np.array([1, 2], dtype=_dtype_holding(plan))
    want = _eager().set_index("k")
    want.loc[key, "a"] = 42
    plan.loc[key, "a"] = 42
    assert plan.collect().to_dicts() == want.to_dicts()
    del key, plan
    gc.collect()
    assert ref() is None


def test_a_numpy_array_value_is_read_as_it_was_when_the_step_was_added():
    value = np.array([7, 8, 9])
    want_frame = _eager().set_index("k")
    want_frame.loc[:, "new"] = value
    plan = _plan().set_index("k")
    plan.loc[:, "new"] = value
    value[...] = 0
    assert plan.collect().to_dicts() == want_frame.to_dicts()


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
@pytest.mark.parametrize("write", [False, True])
def test_a_zero_dimension_object_array_of_plain_values_is_the_eager_selector(accessor, write):
    key = np.array(1 if accessor == "iloc" else 0, dtype=object)
    if accessor == "loc":
        key = np.array("a", dtype=object)
    selector = (slice(None), [key])
    want = _eager().set_index("k")
    plan = _plan().set_index("k")
    try:
        if write:
            getattr(want, accessor)[selector] = 42
        else:
            want = getattr(want, accessor)[selector]
        want_snap = _snap(lambda: want)
    except Exception as ex:  # noqa: BLE001
        want_snap = ("err", type(ex).__name__, ex.args)
    if write:
        getattr(plan, accessor)[selector] = 42
    else:
        plan = getattr(plan, accessor)[selector]
    for how, got in _runs(plan):
        assert _agree(got, want_snap), (how, got, want_snap)


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_an_object_array_of_plain_values_is_the_eager_selector_and_is_copied(accessor):
    key = np.array([1, 3] if accessor == "loc" else [0, 2], dtype=object)
    want = _snap(lambda: getattr(_eager().set_index("k"), accessor)[key])
    plan = getattr(_plan().set_index("k"), accessor)[key]
    key[...] = 99
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize(
    "element", [Text("a"), Name(), object(), Position(1), np.int64(1), {Position(1)}, _Spy()]
)
def test_an_object_array_with_an_element_that_is_not_plain_is_refused(element):
    plan = _plan().set_index("k")
    key = np.empty(2, dtype=object)
    key[0], key[1] = 1, element
    with pytest.raises(TypeError) as info:
        plan.loc[key]
    assert "plain" in str(info.value) and "collect" in str(info.value)
    with pytest.raises(TypeError):
        plan.iloc[:, [key]] = 1


def test_a_column_bound_to_another_plan_is_kept_as_its_name_only():
    other = DataFrame({"a": [1, 2], "k": [3, 4]}).lazy()
    ref = weakref.ref(other)
    key = other["a"] > 15
    want = _snap(lambda: _eager().set_index("k").loc[col("a") > 15])
    plan = _plan().set_index("k").loc[key]
    del key, other
    gc.collect()
    assert ref() is None
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)


# -- every kind of waiting plan, every shape of index ----------------------------

_KINDS = {
    "pivot": (
        lambda lazy: _pivot_frame(lazy),
        ["k", "a"],
        "a",
        [1, 3],
    ),
    "to_dummies": (
        lambda lazy: _dummies_frame(lazy),
        ["k", "kind_x"],
        "kind_x",
        [1, 3],
    ),
    "describe": (
        lambda lazy: _describe_frame(lazy),
        ["statistic", "x"],
        "x",
        ["count", "min"],
    ),
}


def _pivot_frame(lazy):
    frame = DataFrame(BASE)
    return (frame.lazy() if lazy else frame).pivot("k", "g", "v")


def _dummies_frame(lazy):
    frame = DataFrame({"k": [1, 2, 3], "kind": ["x", "y", "x"]})
    return (frame.lazy() if lazy else frame).to_dummies("kind")


def _describe_frame(lazy):
    frame = DataFrame({"x": [1, 2, 3, 4], "y": [5, 6, 7, 8]})
    return (frame.lazy() if lazy else frame).describe()


_INDEXES = {
    "hidden": lambda frame, names: frame,
    "one": lambda frame, names: frame.set_index(names[0]),
    "two": lambda frame, names: frame.set_index(names),
}


def _forms(num, labels):
    """name -> (accessor, key, value, mutate); the key and value are built
    again for each call, and ``mutate`` changes what the caller still holds."""

    def expr_mask():
        key = col(num) > 1
        return "loc", key, _READ, lambda: _scribble(key)

    def expr_write():
        key = col(num) > 1
        return "loc", (key, num), 7, lambda: _scribble(key)

    def array_rows():
        key = np.array(labels)
        return "loc", key, _READ, lambda: key.__setitem__(slice(None), key[::-1].copy())

    def object_rows():
        key = np.array(labels, dtype=object)
        return "loc", key, _READ, lambda: key.__setitem__(slice(None), key[::-1].copy())

    def object_column():
        key = np.array(0, dtype=object)
        return "iloc", (slice(None), [key]), _READ, lambda: key.__setitem__((), 1)

    def object_column_write():
        key = np.array(0, dtype=object)
        return "iloc", (slice(None), [key]), 42, lambda: key.__setitem__((), 1)

    def labels_list():
        key = list(labels)
        return "loc", key, _READ, lambda: key.clear()

    def zone_write():
        value = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
        return "loc", (slice(None), "t"), value, lambda: None

    def array_write():
        value = np.array([7, 8, 9, 10][:3])
        return "loc", (slice(None), "new"), value, lambda: value.__setitem__(slice(None), 0)

    return {
        "expr_mask": expr_mask,
        "expr_write": expr_write,
        "array_rows": array_rows,
        "object_rows": object_rows,
        "object_column": object_column,
        "object_column_write": object_column_write,
        "labels_list": labels_list,
        "zone_write": zone_write,
        "array_write": array_write,
    }


@pytest.mark.parametrize("form", sorted(_forms("a", [1])))
@pytest.mark.parametrize("index", sorted(_INDEXES))
@pytest.mark.parametrize("kind", sorted(_KINDS))
def test_each_kind_of_waiting_plan_and_index_gives_the_eager_result(kind, index, form):
    make, names, num, labels = _KINDS[kind]
    shape = _INDEXES[index]
    rows = [0, 1] if index == "hidden" else labels
    accessor, key, value, mutate = _forms(num, rows)[form]()

    def done(frame):
        return _apply(shape(frame, names), accessor, key, value)

    want = _snap(lambda: done(make(False)))
    plan = done(make(True))
    mutate()
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)
    ref = weakref.ref(plan)
    del plan
    gc.collect()
    assert ref() is None


def test_a_write_to_a_series_by_label_says_how_to_assign():
    with pytest.raises(TypeError, match="a Series is immutable; assign through df.loc"):
        Series.from_list([1, 2]).loc[0] = 3


# -- a Series, a frame, a name and a set: each is owned by the step ----------------

_STR_BASE = {"k": ["x", "y", "z"], "g": ["a", "a", "a"], "v": [10, 20, 30]}
_COLLIDING = (8, 16, 24, 32, 40, 1, 9, 17)
_INT_BASE = {"k": list(_COLLIDING), "g": ["a"] * len(_COLLIDING), "v": list(range(8))}


def _str_eager():
    return DataFrame(_STR_BASE).pivot("k", "g", "v").set_index("k")


def _str_plan():
    return DataFrame(_STR_BASE).lazy().pivot("k", "g", "v").set_index("k")


def _by_a_eager():
    return _eager().set_index("a")


def _by_a_plan():
    return _plan().set_index("a")


def _agrees_with_eager(build, make_eager, make_plan):
    """Run the step on the eager frame and on a plan; the plan must read the
    key and value as they were when it was added, give what eager gives, and
    not be kept alive. Returns whether eager gave a result and not an error."""
    accessor, key, value, _ = build()
    want = _snap(lambda: _apply(make_eager(), accessor, key, value))
    accessor, key, value, mutate = build()
    plan = _apply(make_plan(), accessor, key, value)
    mutate()
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)
    ref = weakref.ref(plan)
    del plan
    gc.collect()
    assert ref() is None
    return want[0] == "ok"


def _numpy_series(values, dtype, change):
    array = np.array(values, dtype=dtype)
    return Series.from_numpy(array), lambda: change(array)


def _reverse(array):
    array[...] = array[::-1].copy()


_VALUE_SERIES = {
    "int64": lambda: _numpy_series([100, 200, 300], None, lambda a: a.__setitem__(0, 999)),
    "int32": lambda: _numpy_series([100, 200, 300], np.int32, lambda a: a.__setitem__(0, 999)),
    "uint8": lambda: _numpy_series([1, 2, 3], np.uint8, lambda a: a.__setitem__(0, 9)),
    "float64": lambda: _numpy_series([1.5, 2.5, 3.5], None, lambda a: a.__setitem__(0, 9.5)),
    "float32": lambda: _numpy_series([1.5, 2.5, 3.5], np.float32, lambda a: a.__setitem__(0, 9.5)),
    "bool": lambda: _numpy_series([True, False, True], None, lambda a: a.__setitem__(0, False)),
    "text": lambda: _numpy_series(["aa", "bb", "cc"], None, lambda a: a.__setitem__(0, "zz")),
    "datetime": lambda: _numpy_series(
        ["2020-01-01", "2021-01-01", "2022-01-01"],
        "M8[us]",
        lambda a: a.__setitem__(0, np.datetime64("2030-01-01")),
    ),
    "timedelta": lambda: _numpy_series([1, 2, 3], "m8[s]", lambda a: a.__setitem__(0, 99)),
    "object_of_plain": lambda: _numpy_series(
        [100, 200, 300], object, lambda a: a.__setitem__(0, 999)
    ),
    "nullable": lambda: (Series.from_list([100, None, 300]), lambda: None),
    "list_of_text": lambda: (Series.from_list(["p", "q", "r"]), lambda: None),
    "named": lambda: (Series.from_list([100, 200, 300]).rename("w"), lambda: None),
}


@pytest.mark.parametrize("kind", sorted(_VALUE_SERIES))
def test_a_series_value_is_read_as_it_was_when_the_step_was_added(kind):
    def build():
        series, change = _VALUE_SERIES[kind]()
        return "loc", (slice(None), "new"), series, change

    assert _agrees_with_eager(build, _eager, _plan)


_KEY_SERIES = {
    "int64": lambda: _numpy_series([10, 30], None, lambda a: a.__setitem__(0, 20)),
    "float64": lambda: _numpy_series([10.0, 30.0], None, lambda a: a.__setitem__(0, 20.0)),
    "object_of_plain": lambda: _numpy_series([10, 30], object, lambda a: a.__setitem__(0, 20)),
    "mask": lambda: _numpy_series([True, False, True], None, lambda a: a.__setitem__(0, False)),
    "from_list": lambda: (Series.from_list([10, 30]), lambda: None),
}


@pytest.mark.parametrize("kind", sorted(_KEY_SERIES))
@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_a_series_key_is_read_as_it_was_when_the_step_was_added(kind, accessor):
    def build():
        series, change = _KEY_SERIES[kind]()
        return accessor, series, _READ, change

    _agrees_with_eager(build, _by_a_eager, _by_a_plan)


def _numpy_frame(columns, change):
    arrays = {name: np.array(values) for name, values in columns.items()}
    frame = DataFrame.from_numpy(arrays, list(arrays))
    return frame, lambda: change(arrays)


_VALUE_FRAMES = {
    "one_column": lambda: _numpy_frame(
        {"new": [100, 200, 300]}, lambda a: a["new"].__setitem__(0, 999)
    ),
    "two_columns": lambda: _numpy_frame(
        {"new": [100, 200, 300], "also": [1.5, 2.5, 3.5]},
        lambda a: (a["new"].__setitem__(0, 999), a["also"].__setitem__(0, 9.5)),
    ),
    "text": lambda: _numpy_frame(
        {"new": ["aa", "bb", "cc"]}, lambda a: a["new"].__setitem__(0, "zz")
    ),
    "indexed": lambda: (
        DataFrame({"j": [1, 2, 3], "new": [100, 200, 300]}).set_index("j"),
        lambda: None,
    ),
}


@pytest.mark.parametrize("kind", sorted(_VALUE_FRAMES))
@pytest.mark.parametrize("target", ["one", "list"])
def test_a_frame_value_is_read_as_it_was_when_the_step_was_added(kind, target):
    def build():
        frame, change = _VALUE_FRAMES[kind]()
        columns = "new" if target == "one" else ["new"]
        return "loc", (slice(None), columns), frame, change

    _agrees_with_eager(build, _eager, _plan)


@pytest.mark.parametrize("role", ["key", "series_value", "frame_value"])
@pytest.mark.parametrize("dtype", ["int64", "float64"])
def test_an_array_whose_dtype_names_the_plan_does_not_keep_it_through_a_series_or_frame(
    role, dtype
):
    plan = _plan().set_index("a")
    ref = weakref.ref(plan)
    meta = np.dtype(dtype, metadata={"owner": plan})
    if role == "key":
        array = np.array([10, 30], dtype=meta)
        step = plan.loc[Series.from_numpy(array)]
    elif role == "series_value":
        array = np.array([100, 200, 300], dtype=meta)
        plan.loc[:, "new"] = Series.from_numpy(array)
        step = plan
    else:
        array = np.array([100, 200, 300], dtype=meta)
        plan.loc[:, "new"] = DataFrame.from_numpy({"new": array}, ["new"])
        step = plan
    del plan, step, array, meta
    gc.collect()
    assert ref() is None


class _Named(str):
    pass


def test_a_bound_column_whose_name_is_a_str_subclass_is_refused_and_does_not_keep_the_plan():
    plan = _plan()
    ref = weakref.ref(plan)
    name = _Named("v")
    name.owner = plan
    bound = DataFrame(BASE).lazy()["v"]
    bound.name = name
    with pytest.raises(TypeError, match="plain values only"):
        plan.loc[bound > 15, "a"] = 42
    del plan, bound, name
    gc.collect()
    assert ref() is None


def test_an_expression_attribute_key_is_never_hashed_or_compared():
    calls = []

    class Slot:
        def __hash__(self):
            calls.append("hash")
            return 100

        def __eq__(self, other):
            calls.append("eq")
            return False

    pred = col("a") > 15
    pred.__dict__[Slot()] = 1
    calls.clear()
    with pytest.raises(TypeError, match="plain values only"):
        _plan().loc[pred]
    assert calls == []


_TEXT_ARRAYS = {
    "fixed_width": lambda: np.array(["y"], dtype="U1"),
    "fixed_width_two": lambda: np.array(["x", "z"], dtype="U1"),
    "bytes": lambda: np.array([b"y"], dtype="S1"),
    "big_endian_text": lambda: np.array(["y"], dtype=">U1"),
}
if hasattr(np, "dtypes") and hasattr(np.dtypes, "StringDType"):
    _TEXT_ARRAYS["string_dtype"] = lambda: np.array(["y"], dtype=np.dtypes.StringDType())
    _TEXT_ARRAYS["string_dtype_two"] = lambda: np.array(["x", "z"], dtype=np.dtypes.StringDType())
    _TEXT_ARRAYS["string_dtype_with_na_object"] = lambda: np.array(
        ["x", "z"], dtype=np.dtypes.StringDType(na_object=None)
    )


@pytest.mark.parametrize("operation", ["get", "set"])
@pytest.mark.parametrize("kind", sorted(_TEXT_ARRAYS))
def test_a_numpy_text_array_is_a_label_key_as_it_is_for_the_eager_frame(kind, operation):
    def build():
        key = _TEXT_ARRAYS[kind]()
        if operation == "get":
            return "loc", key, _READ, lambda: key.__setitem__(0, "x")
        return "loc", (key, "a"), 42, lambda: key.__setitem__(0, "x")

    _agrees_with_eager(build, _str_eager, _str_plan)


def _colliding_set(kind):
    labels = set()
    for label in _COLLIDING:
        labels.add(label)
    labels.discard(16)
    return kind(labels)


@pytest.mark.parametrize("where", ["rows", "columns", "value", "pair"])
@pytest.mark.parametrize("kind", [set, frozenset])
def test_a_set_or_frozenset_is_read_in_the_order_eager_reads_it(kind, where):
    def build():
        key = _colliding_set(kind)
        change = key.clear if kind is set else (lambda: None)
        if where == "rows":
            return "loc", key, _READ, change
        if where == "columns":
            return "loc", (slice(None), key), _READ, change
        if where == "value":
            return "loc", (slice(None), "new"), key, change
        return "loc", (key, ["a"]), _READ, change

    def eager():
        return DataFrame(_INT_BASE).pivot("k", "g", "v").set_index("k")

    def plan():
        return DataFrame(_INT_BASE).lazy().pivot("k", "g", "v").set_index("k")

    _agrees_with_eager(build, eager, plan)


def test_a_set_with_an_element_that_is_not_plain_is_refused():
    key = {1, Position(2)}
    with pytest.raises(TypeError, match="plain values only"):
        _plan().set_index("k").loc[key]


@pytest.mark.skipif(
    not (hasattr(np, "dtypes") and hasattr(np.dtypes, "StringDType")), reason="NumPy 2 StringDType"
)
def test_a_numpy_text_array_with_a_missing_value_gives_the_eager_error():
    def key():
        return np.array(["y", None], dtype=np.dtypes.StringDType(na_object=None))

    want = _snap(lambda: _str_eager().loc[key()])
    assert want[:2] == ("err", "KeyError")
    plan = _str_plan().loc[key()]
    for how, got in _runs(plan):
        assert _agree(got, want), (how, got, want)
