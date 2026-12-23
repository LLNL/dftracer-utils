# SPDX-License-Identifier: MIT
"""Five ways a step on a plan that waits for its data (after a pivot) kept or
read a caller's object. Each one gave a wrong row order, kept the plan alive,
ran a hook of the caller's class, or read the caller's plan late."""

import datetime
import gc
import weakref

import numpy as np
import pytest

from dftracer.utils import DataFrame
from dftracer.utils._apply import Row

BASE = {"k": [1, 2, 3], "g": ["a", "a", "b"], "v": [10, 20, 30]}


def _pivot(source):
    return source.pivot(index="k", on="g", values="v", agg="sum")


def _plan():
    return _pivot(DataFrame(BASE).lazy())


def _frame():
    return _pivot(DataFrame(BASE))


def _read(thunk):
    try:
        out = thunk()
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__)
    return ("ok", out)


# -- 1: a set whose copy would iterate in another order ----------------------------


def _set_with_deletions(universe, drop_every):
    keep = set(universe)
    for item in list(keep)[::drop_every]:
        keep.discard(item)
    return keep


def _reordered_sets():
    """Sets of ints whose ``set.copy()`` iterates in another order than they do,
    as (the labels, how often a deletion is made) pairs."""
    found = []
    for step in (2, 3):
        for width in (3, 5, 6, 8, 11, 16):
            universe = [i * 3 for i in range(width)]
            keep = _set_with_deletions(universe, step)
            if len(keep) > 1 and list(keep) != list(keep.copy()):
                found.append((universe, step))
    return found


def _rows_of(frame):
    return [row["a"] for row in frame.to_dicts()]


def test_there_is_a_set_whose_copy_iterates_in_another_order():
    assert _reordered_sets()


@pytest.mark.parametrize("kind", [set, frozenset])
def test_a_set_that_a_copy_would_reorder_is_never_read_in_another_order(kind):
    for universe, step in _reordered_sets():
        size = len(universe)
        data = {"k": universe, "g": ["a"] * size, "v": [i * 10 for i in range(size)]}
        mutated = _set_with_deletions(universe, step)
        keep = mutated if kind is set else frozenset(mutated)
        eager = _pivot(DataFrame(data)).set_index("k")
        want = _rows_of(eager.loc[keep])
        assert len(want) == len(keep) > 1
        plan = _pivot(DataFrame(data).lazy()).set_index("k")
        try:
            step_plan = plan.loc[keep]
        except TypeError as ex:
            assert "plain" in str(ex)
            continue
        assert _rows_of(step_plan.collect()) == want, (list(keep), universe)


def test_a_set_with_deleted_items_gives_the_eager_rows_or_a_clean_error():
    keep = {0, 3, 6, 9, 12, 15}
    for item in list(keep)[::2]:
        keep.discard(item)
    data = {"k": [0, 3, 6, 9, 12, 15], "g": ["a"] * 6, "v": [0, 1, 2, 3, 4, 5]}
    eager = _pivot(DataFrame(data)).set_index("k")
    want = _rows_of(eager.loc[keep])
    plan = _pivot(DataFrame(data).lazy()).set_index("k")
    try:
        step = plan.loc[keep]
    except TypeError as ex:
        assert "plain" in str(ex)
        return
    assert _rows_of(step.collect()) == want


# -- 2: an indexed Series value shares its index buffers -----------------------------


def _indexed_values(owner):
    dtype = np.dtype("int64", metadata={"owner": owner})
    index = np.array([100, 200, 300], dtype=dtype)
    frame = DataFrame.from_numpy({"i": index, "val": np.array([10, 20, 30])}, ["i", "val"])
    return frame.set_index("i")


@pytest.mark.parametrize("shape", ["series", "frame"])
@pytest.mark.parametrize("place", ["value", "key"])
def test_a_series_or_frame_with_an_index_on_a_numpy_dtype_does_not_keep_the_plan(shape, place):
    plan = _plan()
    ref = weakref.ref(plan)
    indexed = _indexed_values(plan)
    value = indexed["val"] if shape == "series" else indexed
    if place == "value":
        plan.iloc[:, 1] = value
    else:
        plan.set_index("a").loc[value]
    del plan, indexed, value
    gc.collect()
    assert ref() is None


# -- 3: a Row key runs a hook before the key is checked ------------------------------


class _Counted(str):
    calls: list[str] = []

    def __hash__(self):
        _Counted.calls.append("hash")
        return str.__hash__(self)

    def __eq__(self, other):
        _Counted.calls.append("eq")
        return str.__eq__(self, other)


def test_a_row_with_a_str_subclass_key_is_refused_and_runs_no_hook():
    row = Row({_Counted("a"): 5})
    _Counted.calls.clear()
    plan = _plan().set_index("k")
    with pytest.raises(TypeError, match="plain"):
        plan.loc[4] = row
    assert _Counted.calls == []


# -- 4: a time zone whose name holds the plan -----------------------------------------


class _Name(str):
    pass


def test_a_time_zone_with_a_str_subclass_name_is_refused_and_does_not_keep_the_plan():
    plan = _plan()
    ref = weakref.ref(plan)
    name = _Name("UTC+03")
    name.plan = plan
    zone = datetime.timezone(datetime.timedelta(hours=3), name)
    stamp = datetime.datetime(2020, 1, 1, tzinfo=zone)
    with pytest.raises(TypeError, match="plain"):
        plan.loc[:, "t"] = stamp
    del plan, name, zone, stamp
    gc.collect()
    assert ref() is None


def test_a_time_zone_with_an_exact_name_is_read_as_the_eager_frame_reads_it():
    stamp = datetime.datetime(
        2020, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=3), "X")
    )
    eager = _frame()
    eager.loc[:, "t"] = stamp
    plan = _plan()
    plan.loc[:, "t"] = stamp
    assert plan.collect().to_dicts() == eager.to_dicts()


# -- 5: an asof keeps the plan it is given -------------------------------------------


@pytest.mark.parametrize("step", ["asof", "interval", "compare_agg"])
def test_a_waiting_step_with_a_plan_argument_reads_that_plan_as_it_was(step):
    if step == "compare_agg":
        other = _plan()
        joined = _plan().compare_agg(other, on="k")
        column = "a"
    else:
        other = DataFrame({"k": [1, 2, 3], "w": [100, 200, 300], "hi": [2, 3, 4]}).lazy()
        joined = (
            _plan().asof(other, on="k")
            if step == "asof"
            else _plan().interval(other, "k", "k", "hi")
        )
        column = "w"
    before = joined.collect().to_dicts()
    other.loc[:, column] = 999
    assert joined.collect().to_dicts() == before
