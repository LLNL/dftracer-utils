# SPDX-License-Identifier: MIT
"""Whether a plan holds columns that its data names is kept as the ops are
added, so a plan builder that asks reads it in constant time and the answer is
the one the schema gives."""

import random
import time

import pytest

from dftracer.utils import DataFrame, col
from dftracer.utils import dftracer_utils_ext as _ext


def _packed(plan):
    return _ext.LazyFrame.holds_packed_columns(plan)


def _frame():
    return DataFrame({"a": [1, 2, 3, 4], "b": [4, 3, 2, 1], "c": ["x", "y", "x", "y"]})


def _deep(depth):
    plan = _frame().lazy()
    for _ in range(depth):
        plan = plan.filter(col("a") >= 0)
    return plan


def _deep_with_temporaries(depth):
    """A plan of ``depth`` steps that each add a column from a temporary and
    drop the temporary, as a column op of an expression does."""
    plan = _frame().lazy()
    for _ in range(depth):
        plan = plan.with_column("tmp", col("b")).with_column("n", col("tmp") + 1).drop("tmp")
    return plan


def _best(fn, calls, rounds=5):
    best = None
    for _ in range(rounds):
        start = time.perf_counter()
        for _ in range(calls):
            fn()
        took = (time.perf_counter() - start) / calls
        best = took if best is None else min(best, took)
    return best


@pytest.mark.serial
def test_the_packed_column_check_takes_the_same_time_at_any_depth():
    shallow, deep = _deep(10), _deep(4000)
    assert not _packed(shallow) and not _packed(deep)
    at_ten = _best(lambda: _packed(shallow), 2000)
    at_4000 = _best(lambda: _packed(deep), 2000)
    assert at_4000 < at_ten * 4 + 2e-6, (at_ten, at_4000)


@pytest.mark.serial
def test_the_packed_column_check_after_a_drop_of_temporaries_takes_the_same_time_at_any_depth():
    shallow, deep = _deep_with_temporaries(10), _deep_with_temporaries(1500)
    assert not _packed(shallow) and not _packed(deep)
    at_ten = _best(lambda: _packed(shallow), 2000)
    at_1500 = _best(lambda: _packed(deep), 2000)
    assert at_1500 < at_ten * 4 + 2e-6, (at_ten, at_1500)


def test_a_drop_of_the_added_column_or_of_every_column_leaves_the_schema_empty_or_not():
    added = _frame().lazy().with_column("n", col("a"))
    assert not _packed(added.drop("n"))
    assert not _packed(added.drop("a"))
    assert not _packed(added.drop("a", "b", "c"))
    emptied = added.drop("a", "b", "c", "n")
    assert not _ext.LazyFrame.schema(emptied)
    assert _packed(emptied)
    assert _packed(added.drop("n").drop("a", "b", "c"))
    assert not _packed(added.filter(col("a") > 0).drop("a", "b", "c"))


@pytest.mark.serial
def test_reset_index_of_a_deep_plan_costs_the_copy_of_its_ops_only():
    """Every builder copies the ops of its plan, which is linear in the depth.
    reset_index asks whether the plan holds packed columns and does nothing
    else that reads the plan, so it takes a small multiple of a step that only
    copies."""
    deep = _deep(1500)
    copy = _best(lambda: deep.slice(0, 1), 300)
    cost = _best(lambda: deep.reset_index(), 300)
    assert cost < copy * 4, (copy, cost)


_BUILDS = {
    "loc": lambda plan: plan.loc[0:10],
    "iloc": lambda plan: plan.iloc[0:10, 0],
    "reset_index": lambda plan: plan.reset_index(),
    "concat": lambda plan: plan.concat(plan),
    "resample": lambda plan: plan.set_index("a").resample(100).sum(),
}


@pytest.mark.serial
@pytest.mark.parametrize("name", sorted(_BUILDS))
def test_plan_build_cost_of_an_op_is_linear_in_the_depth(name):
    """A build copies the ops of its plan, so its cost grows with the depth
    in step with it: four times the depth is about four times the cost, not
    sixteen."""
    build = _BUILDS[name]
    shallow, deep = _deep(500), _deep(2000)
    at_500 = _best(lambda: build(shallow), 60, rounds=7)
    at_2000 = _best(lambda: build(deep), 60, rounds=7)
    assert at_2000 < at_500 * 10, (name, at_500, at_2000)


def _random_plan(rng):
    plan = _frame().lazy()
    steps = []
    for _ in range(rng.randint(1, 7)):
        names = list(plan.columns)
        kind = rng.choice(
            [
                "filter",
                "select",
                "drop",
                "drop_all",
                "select_none",
                "with_column",
                "rename",
                "slice",
                "sort",
                "unique",
                "group_by",
                "group_by_all",
                "reverse",
                "null_count",
                "with_row_index",
                "join",
                "concat",
                "unpivot",
                "shift",
            ]
        )
        try:
            if kind == "filter" and names:
                plan = plan.filter(col(names[0]).is_not_null())
            elif kind == "select" and names:
                plan = plan.select(*rng.sample(names, rng.randint(1, len(names))))
            elif kind == "drop" and names:
                plan = plan.drop(rng.choice(names))
            elif kind == "drop_all":
                plan = plan.drop(*names)
            elif kind == "select_none":
                plan = plan.select()
            elif kind == "with_column":
                plan = plan.with_column("n%d" % rng.randint(0, 3), col(names[0]) if names else 1)
            elif kind == "rename" and names:
                plan = plan.rename({names[0]: "r%d" % rng.randint(0, 3)})
            elif kind == "slice":
                plan = plan.slice(0, rng.randint(0, 3))
            elif kind == "sort" and names:
                plan = plan.sort_by(names[0])
            elif kind == "unique":
                plan = plan.unique()
            elif kind == "group_by" and names:
                plan = plan.group_by(names[0]).count()
            elif kind == "group_by_all" and names:
                plan = plan.group_by([]).count()
            elif kind == "reverse":
                plan = plan.reverse()
            elif kind == "null_count":
                plan = plan.null_count()
            elif kind == "with_row_index":
                plan = plan.with_row_index("i%d" % rng.randint(0, 3))
            elif kind == "join" and names:
                plan = plan.join(_frame().lazy(), on=names[0] if names[0] in "abc" else "a")
            elif kind == "concat":
                plan = plan.concat(plan)
            elif kind == "unpivot" and names:
                plan = plan.unpivot(names[:1])
            elif kind == "shift":
                plan = plan.shift(1)
        except (KeyError, ValueError, TypeError, AttributeError):
            continue
        steps.append(kind)
    return plan, steps


@pytest.mark.parametrize("seed", range(400))
def test_the_packed_column_flag_is_the_empty_schema_when_no_op_names_columns_by_data(seed):
    """A plan of ops that all name their output has packed columns exactly when
    it has ops and its schema lists no column."""
    rng = random.Random(seed)
    plan, steps = _random_plan(rng)
    columns = _ext.LazyFrame.schema(plan)
    want = bool(steps) and not columns
    assert _packed(plan) == want, (steps, columns)


def _random_drop_plan(rng):
    """A plan of with_column, drop and ops that keep the columns: every name it
    drops is the added column, a temporary, a source column, or all of them."""
    plan = _frame().lazy()
    steps = []
    for _ in range(rng.randint(1, 9)):
        names = list(plan.columns)
        kind = rng.choice(
            [
                "with_column",
                "with_temporary",
                "drop_one",
                "drop_all",
                "drop_others",
                "filter",
                "slice",
                "sort",
                "select",
                "rename",
                "with_row_index",
            ]
        )
        try:
            if kind == "with_column":
                plan = plan.with_column("n%d" % rng.randint(0, 2), col("a") + 1)
            elif kind == "with_temporary":
                plan = plan.with_column("t", col("b")).with_column("n", col("t")).drop("t")
            elif kind == "drop_one" and names:
                plan = plan.drop(rng.choice(names))
            elif kind == "drop_all":
                plan = plan.drop(*names)
            elif kind == "drop_others" and names:
                keep = rng.choice(names)
                plan = plan.drop(*[n for n in names if n != keep])
            elif kind == "filter" and names:
                plan = plan.filter(col(names[0]).is_not_null())
            elif kind == "slice":
                plan = plan.slice(0, rng.randint(0, 3))
            elif kind == "sort" and names:
                plan = plan.sort_by(names[0])
            elif kind == "select" and names:
                plan = plan.select(*rng.sample(names, rng.randint(1, len(names))))
            elif kind == "rename" and names:
                plan = plan.rename({names[0]: "r%d" % rng.randint(0, 3)})
            elif kind == "with_row_index":
                plan = plan.with_row_index("i%d" % rng.randint(0, 2))
        except (KeyError, ValueError, TypeError, AttributeError):
            continue
        steps.append(kind)
    return plan, steps


@pytest.mark.parametrize("seed", range(600))
def test_the_packed_column_flag_is_the_empty_schema_across_adds_and_drops(seed):
    rng = random.Random(seed)
    plan, steps = _random_drop_plan(rng)
    columns = _ext.LazyFrame.schema(plan)
    want = bool(steps) and not columns
    assert _packed(plan) == want, (steps, columns)
