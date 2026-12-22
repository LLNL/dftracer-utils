# SPDX-License-Identifier: MIT
"""A plan whose columns the data names (after a pivot or to_dummies) runs its
ops after the first waiting one over the frame the head collects to. Each op
there gives what the eager op gives on that frame: the error of a builder, the
index a ``loc`` or ``iloc`` step leaves, the keys and values the step was
given, and what ``explain(analyze=True)`` reports."""

import os
import re
import subprocess
import sys

import numpy as np
import pytest

from dftracer.utils import DataFrame, col, collect_all

RAW = {"k": [1, 1, 2, 3, 3], "on": ["a", "b", "a", "c", "a"], "w": [5, 6, 7, 8, 9]}
PLAIN = {"k": [1, 2, 3, 9], "z": [100, 200, 300, 900]}
BATCHES = (0, 1, 4096)


def _eager(index=None):
    frame = DataFrame(RAW).pivot("k", "on", "w")
    return frame if index is None else frame.set_index(index)


def _plan(index=None):
    plan = DataFrame(RAW).lazy().pivot("k", "on", "w")
    return plan if index is None else plan.set_index(index)


def _snap(thunk):
    try:
        out = thunk()
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__, ex.args)
    return ("ok", list(out.columns), out.to_dicts(), list(out.index_names()))


def _runs(plan, batches=BATCHES):
    """The outcome of `plan` through each way to run it."""
    out = [(f"collect({b})", _snap(lambda b=b: plan.collect(b))) for b in batches]
    out.append(("async", _snap(lambda: plan.collect_async().get())))
    out.append(("collect_all", _snap(lambda: collect_all([plan])[0])))
    return out


# -- a builder error is the collect error --------------------------------------

_BUILDS = {
    "join_missing_left_key": lambda o, p: o.join(p, on="zz"),
    "join_missing_left_on": lambda o, p: o.join(p, left_on="zz", right_on="k"),
    "join_missing_right_on": lambda o, p: o.join(p, left_on="k", right_on="zz"),
    "join_semi_missing": lambda o, p: o.join(p, on="zz", how="semi"),
    "select_missing": lambda o, p: o.select("zz"),
    "sort_missing": lambda o, p: o.sort("zz"),
}


@pytest.mark.parametrize("index", [None, "a", "k"])
@pytest.mark.parametrize("name", sorted(_BUILDS))
def test_a_builder_error_after_a_waiting_op_is_the_error_collect_gives(name, index):
    build = _BUILDS[name]
    plain = DataFrame(PLAIN)
    want = _snap(lambda: build(_eager(index), plain))
    assert want[0] == "err", want
    plan = build(_plan(index), plain.lazy())
    for how, got in _runs(plan):
        assert got == want, (how, got, want)


# -- the index a loc or iloc step leaves ---------------------------------------

_STEPS = {
    "loc_mask": lambda o: o.loc[col("a") > 5],
    "iloc_rows": lambda o: o.iloc[1:3],
    "loc_slice": lambda o: o.loc[1:2],
    "loc_labels": lambda o: o.loc[[1, 3]],
}
_POSTS = {
    "none": lambda o: o,
    "shift": lambda o: o.shift(1),
    "reverse": lambda o: o.reverse(),
    "fill_null": lambda o: o.fill_null(0),
    "sort": lambda o: o.sort("a"),
    "head": lambda o: o.head(2),
    "tail": lambda o: o.tail(2),
    "unique": lambda o: o.unique(),
    "drop_nulls": lambda o: o.drop_nulls(),
    "with_column": lambda o: o.with_column("z", col("a") + 1),
    "select": lambda o: o.select("a", "b"),
    "rename": lambda o: o.rename({"a": "aa"}),
    "filter": lambda o: o.filter(col("a") > 1),
    "describe": lambda o: o.describe(),
    "null_count": lambda o: o.null_count(),
    "cast": lambda o: o.cast({"a": "float64"}),
    "reset_index": lambda o: o.reset_index(),
    "set_index": lambda o: o.set_index("a"),
    "slice": lambda o: o.slice(1, 2),
    "sum": lambda o: o.sum(),
    "count": lambda o: o.count(),
    "join": lambda o: o.join(
        DataFrame(PLAIN) if isinstance(o, DataFrame) else DataFrame(PLAIN).lazy(), on="k"
    ),
    "with_row_index": lambda o: o.with_row_index("pos"),
}


@pytest.mark.parametrize("index", [None, "k"])
@pytest.mark.parametrize("post", sorted(_POSTS))
@pytest.mark.parametrize("step", sorted(_STEPS))
def test_an_op_after_a_loc_or_iloc_step_sees_the_index_the_step_leaves(step, post, index):
    want = _snap(lambda: _POSTS[post](_STEPS[step](_eager(index))))
    plan = _POSTS[post](_STEPS[step](_plan(index)))
    for how, got in _runs(plan, batches=(0, 1)):
        assert got == want, (how, got, want)


def test_reset_index_after_a_step_names_the_hidden_index_as_eager_does():
    eager = _eager().iloc[[1, 0]].reset_index()
    plan = _plan().iloc[[1, 0]].reset_index().collect()
    assert list(plan.columns) == list(eager.columns) == ["index", "k", "a", "b", "c"]
    assert plan.to_dicts() == eager.to_dicts()


def test_set_index_after_a_step_drops_the_hidden_index_as_eager_does():
    eager = _eager().iloc[[1, 0]].set_index("k")
    plan = _plan().iloc[[1, 0]].set_index("k").collect()
    assert list(plan.columns) == list(eager.columns)
    assert plan.to_dicts() == eager.to_dicts()
    assert list(plan.index_names()) == ["k"]


# -- analyze reports what collect gives ----------------------------------------


def _pivot():
    raw = DataFrame({"k": [1, 2, 3], "g": ["a", "a", "b"], "v": [10, 20, 30]})
    return raw.lazy().pivot("k", "g", "v")


_ANALYZED = {
    "empty_count": lambda p: p.head(0).count(),
    "empty_count_budget": lambda p: p.head(0).count().memory_budget(4096),
    "empty_count_then_iloc": lambda p: p.head(0).count().iloc[[0]],
    "empty_count_then_loc": lambda p: p.head(0).count().loc[[0]],
    "empty_count_then_describe": lambda p: p.head(0).count().describe(),
    "empty_count_then_shift": lambda p: p.head(0).count().shift(1),
    "nested_right_count": lambda p: p.join(p.head(0).count(), on="k"),
    "nested_concat_count": lambda p: p.concat(p.head(0).count()),
    "shift_empty": lambda p: p.shift().head(0),
    "empty_describe": lambda p: p.head(0).describe(),
    "count_then_count": lambda p: p.head(0).count().count(),
    "step_then_count": lambda p: p.iloc[0:0].count(),
}


def _last_rows_out(text):
    lines = [ln for ln in text.splitlines() if "rows out" in ln]
    return int(re.search(r"rows out (\d+)", lines[-1]).group(1))


@pytest.mark.parametrize("budget", [None, 10**9])
@pytest.mark.parametrize("name", sorted(_ANALYZED))
def test_analyze_succeeds_where_collect_succeeds_and_reports_its_rows(name, budget):
    plan = _ANALYZED[name](_pivot())
    if budget is not None:
        plan = plan.memory_budget(budget)
    try:
        want = len(plan.collect())
    except Exception as ex:  # noqa: BLE001
        with pytest.raises(type(ex)):
            plan.explain(analyze=True)
        return
    text = plan.explain(analyze=True)
    assert _last_rows_out(text) == want, text


# -- a step gives what the eager access gives, for the key as it is given ------


def _frame_of(plan_or_frame):
    return plan_or_frame.collect() if hasattr(plan_or_frame, "collect") else plan_or_frame


def _rows(parts):
    return [row for part in parts for row in part.to_dicts()]


def _stream_outcome(plan):
    try:
        return ("ok", _rows(list(plan.stream(1))))
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__, ex.args)


def _source():
    raw = DataFrame({"k": [1, 2, 3], "g": ["a", "a", "b"], "v": [10, 20, 30]})
    return raw.lazy().pivot("k", "g", "v").set_index("k")


_KEYS = {
    "list": lambda: [1, 3],
    "numpy_labels": lambda: np.array([1, 2]),
    "range": lambda: range(1, 3),
    "slice": lambda: slice(1, 2),
    "bool_list": lambda: [True, False, True],
    "bool_array": lambda: np.array([True, False, True]),
    "mask_expr": lambda: col("a") > 10,
    "rows_and_columns": lambda: ([1, 2], ["a", "b"]),
    "label_and_column_list": lambda: ([3], ["b"]),
    "missing_label": lambda: [99],
    "missing_scalar": lambda: 99,
    "missing_column": lambda: (slice(None), "zz"),
    "three_items": lambda: (1, 2, 3),
}


@pytest.mark.parametrize("name", sorted(_KEYS))
def test_a_deferred_loc_gives_what_the_eager_loc_gives_for_the_same_key(name):
    plan = _source().loc[_KEYS[name]()]
    eager_frame = _source().collect()
    want = _snap(lambda: eager_frame.loc[_KEYS[name]()])
    for how, got in _runs(plan, batches=(0, 1)):
        assert got == want, (how, got, want)
    if want[0] == "ok":
        assert _stream_outcome(plan) == ("ok", want[2])
    else:
        assert _stream_outcome(plan) == want


_ILOC_KEYS = {
    "list": lambda: [2, 0],
    "numpy_positions": lambda: np.array([0, 2]),
    "range": lambda: range(0, 2),
    "slice": lambda: slice(0, 2),
    "bool_list": lambda: [True, False, True],
    "bool_array": lambda: np.array([False, True, True]),
    "rows_and_columns": lambda: (slice(0, 2), [0, 1]),
    "rows_and_column_list": lambda: ([1], [1]),
    "out_of_range": lambda: [9],
    "column_out_of_range": lambda: (slice(None), [9]),
}


@pytest.mark.parametrize("name", sorted(_ILOC_KEYS))
def test_a_deferred_iloc_gives_what_the_eager_iloc_gives_for_the_same_key(name):
    plan = _source().iloc[_ILOC_KEYS[name]()]
    eager_frame = _source().collect()
    want = _snap(lambda: eager_frame.iloc[_ILOC_KEYS[name]()])
    for how, got in _runs(plan, batches=(0, 1)):
        assert got == want, (how, got, want)
    if want[0] == "ok":
        assert _stream_outcome(plan) == ("ok", want[2])
    else:
        assert _stream_outcome(plan) == want


def test_a_deferred_loc_of_one_column_is_the_frame_of_that_column():
    plan = _source().loc[:, "a"]
    eager = _source().collect().loc[:, "a"]
    got = plan.collect()
    assert got["a"].to_list() == eager.to_list()
    assert list(got.columns) == ["a"]
    assert list(got.index_names()) == ["k"]


def test_a_deferred_loc_of_a_false_label_reads_the_row_of_that_label():
    raw = DataFrame({"k": [1, 2, 3], "g": ["a", "a", "b"], "v": [10, 20, 30]})
    plan = raw.lazy().pivot("k", "g", "v").with_column("flag", col("k") > 1).set_index("flag")
    got = plan.loc[False].collect()
    assert got.to_dicts() == [{"k": 1, "a": 10, "b": None, "flag": False}]
    assert list(got.index_names()) == ["flag"]


# -- a step keeps what it was given, as it was ----------------------------------


def _written(plan):
    return [row for row in plan.collect().to_dicts()]


def test_an_assignment_keeps_the_numpy_key_it_was_given():
    plan = _source()
    eager = plan.collect()
    key = np.array([1])
    plan.loc[key, "a"] = 88
    eager.loc[key, "a"] = 88
    key[0] = 2
    assert _written(plan) == eager.to_dicts()
    assert _snap(lambda: plan.collect()) == _snap(lambda: plan.collect_async().get())


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_an_assignment_keeps_the_frame_value_it_was_given(accessor):
    plan = _source()
    eager = plan.collect()
    value = DataFrame({"new": [88]})
    rows = [1] if accessor == "loc" else [0]
    cols = ["a"] if accessor == "loc" else [0]
    getattr(plan, accessor)[rows, cols] = value
    getattr(eager, accessor)[rows, cols] = value
    value["new"] = [99]
    assert _written(plan) == eager.to_dicts()
    assert _written(plan)[0]["a"] == 88


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_an_assignment_keeps_the_lists_it_was_given(accessor):
    plan = _source()
    expected = _source().collect()
    rows = [1] if accessor == "loc" else [0]
    cols = [["a"]] if accessor == "loc" else [[0]]
    value = [88]
    getattr(expected, accessor)[list(rows), cols[0]] = list(value)
    getattr(plan, accessor)[rows, cols[0]] = value
    rows[0] = 2
    cols[0][0] = "b" if accessor == "loc" else 1
    value[0] = 99
    assert _written(plan) == expected.to_dicts()


def test_a_read_keeps_the_numpy_key_it_was_given():
    plan = _source()
    key = np.array([1, 2])
    taken = plan.loc[key]
    key[0] = 3
    assert [row["k"] for row in taken.collect().to_dicts()] == [1, 2]


_INNER_PLAN_SCRIPT = """
import os
import signal
import sys
from concurrent.futures import ThreadPoolExecutor

import numpy as np

import dftracer.utils as dft
from dftracer.utils import DataFrame, LazyFrame, col, collect_all

frame = DataFrame({"a": [3, 1, 2] * 3, "b": [1.0, 2.0, 3.0] * 3})
runtime = dft.runtime.Runtime(threads=1)
LazyFrame(frame.lazy(), runtime).collect()


def inner(f):
    return f.lazy().filter(col("a") > 1)


def run_twice(f):
    handles = [inner(f).collect_async() for _ in range(2)]
    return [h.get() for h in handles][0]


def arrow(f):
    import pyarrow as pa

    return DataFrame.from_arrow(pa.RecordBatchReader.from_stream(inner(f)).read_all())


def fork(f):
    child = os.fork()
    if child == 0:
        signal.alarm(30)  # a hung child ends before the test gives up
        os._exit(0 if inner(frame).collect().height == 6 else 1)
    _, status = os.waitpid(child, 0)
    if status != 0:
        raise RuntimeError(f"the child ended with status {status}")
    return f


def transform_behind_a_step(f):
    waiting = f.lazy()._new(f.lazy()._defer_frame("ahead", lambda g: g)).collect_async()
    out = f.group_by("a").cummax()
    waiting.get()
    return out


def on_thread(f):
    with ThreadPoolExecutor(1) as pool:
        return pool.submit(lambda: inner(f).collect()).result()


@dft.udf(batch=True, returns=np.float64)
def total(b):
    return b * inner(frame).collect().height


steps = {
    "collect": lambda f: inner(f).collect(),
    "stream": lambda f: next(iter(inner(f).stream())),
    "collect_all": lambda f: collect_all([inner(f), f.lazy().head(2)])[0],
    "collect_async": run_twice,
    "explain": lambda f: (inner(f).explain(analyze=True), inner(f).collect())[1],
    "transform": lambda f: f.group_by("a").cummax(),
    "arrow": arrow,
    "runtime_submit": lambda f: runtime.submit(lambda: inner(f).collect()).get(),
    "thread_pool": on_thread,
    "fork": fork,
    "transform_behind_a_step": transform_behind_a_step,
}
mode = sys.argv[1]
plan = frame.lazy()
if mode == "udf":
    plan = plan.with_columns(n=total(col("b")))
else:
    plan = plan._new(plan._defer_frame("step", steps[mode]))
print(plan.collect().height)
"""


@pytest.mark.parametrize(
    ("mode", "rows"),
    [
        ("collect", 6),
        ("stream", 6),
        ("collect_all", 6),
        ("collect_async", 6),
        ("explain", 6),
        ("transform", 9),
        ("arrow", 6),
        ("udf", 9),
        ("runtime_submit", 6),
        ("thread_pool", 6),
        ("fork", 9),
        ("transform_behind_a_step", 9),
    ],
)
def test_a_step_that_runs_a_plan_ends_on_a_pool_of_one_thread(mode, rows):
    if mode == "arrow":
        pytest.importorskip("pyarrow")
    result = subprocess.run(
        [sys.executable, "-c", _INNER_PLAN_SCRIPT, mode],
        capture_output=True,
        text=True,
        timeout=60,
        env={**os.environ, "DFTRACER_UTILS_THREADS": "1"},
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(rows)
