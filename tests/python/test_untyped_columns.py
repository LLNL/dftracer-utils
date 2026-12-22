# SPDX-License-Identifier: MIT
"""A step that picks columns by type waits for the data of a plan that lists a
column without its type. After a group-by or an aggregate that names its
columns, or a select of names after a pivot, to_dummies or describe, the plan
lists the columns and not their types, so a sum, a mean, a window or a group-by
of "every numeric column" cannot tell a String column from a number. Before, it
took the String column for a number: the plan refused it when it ran, where the
eager frame leaves it out.

========================  =========================================================
what                      test
========================  =========================================================
a step reads the types    test_a_step_that_picks_columns_by_type_gives_what_the_eager_frame_gives
the plan says it lists    test_a_plan_says_when_it_lists_a_column_without_its_type
an other plan streams     test_a_plan_with_a_column_of_no_type_from_another_op_does_not_wait
the names stay known      test_an_aggregate_that_names_its_columns_still_lists_them
========================  =========================================================

Each step is read on a plan that leaves a String column in the frame, at batch
0, 1 and 4096, with collect_async, collect_all and stream.
"""

import pytest

from dftracer.utils import DataFrame

from .test_owned_arguments import _runs, _snap_frame

BASE = {
    "k": [1, 2, 3, 4, 1, 2],
    "g": ["a", "a", "b", "b", "a", "b"],
    "v": [10, 20, 30, 40, 50, 60],
    "w": ["p", "q", "p", "q", "p", "q"],
}
LEFT = {"s": ["x", "y", "x", "w"], "k": [1, 2, 3, 4], "t": [1.5, 2.5, 3.5, 4.5]}


def _joined(wrap):
    return wrap(DataFrame(LEFT)).join(wrap(DataFrame(BASE)).pivot("k", "g", "v", "sum"), on="k")


# name: (the plan or frame, a numeric column that is not a String, the String column)
FORMS = {
    "inline_spec": (lambda wrap: _joined(wrap).group_by("s", "sum:t:x", "count:t:n"), "n", "s"),
    "named_aggregate": (
        lambda wrap: _joined(wrap).group_by("s").agg(x=("t", "sum"), n=("t", "count")),
        "n",
        "s",
    ),
    "dict_aggregate": (
        lambda wrap: _joined(wrap).group_by("s").agg({"t": "sum", "k": "max"}),
        "t",
        "s",
    ),
    "select_after_describe": (
        lambda wrap: wrap(DataFrame(BASE)).describe().select("statistic", "k", "v"),
        "v",
        "statistic",
    ),
    "select_after_pivot": (
        lambda wrap: wrap(DataFrame(BASE)).pivot("g", "k", "v", "sum").select("g", "1", "2"),
        "1",
        "g",
    ),
    "select_after_to_dummies": (
        lambda wrap: wrap(DataFrame(BASE)).to_dummies("g").select("w", "v", "g_a"),
        "g_a",
        "w",
    ),
}


def _eager(frame):
    return frame


def _lazy(frame):
    return frame.lazy()


STEPS = {
    "agg_sum": lambda p, key: p.agg("sum"),
    "agg_mean": lambda p, key: p.agg("mean"),
    "agg_max": lambda p, key: p.agg("max"),
    "agg_count": lambda p, key: p.agg("count"),
    "agg_list": lambda p, key: p.agg(["sum", "max"]),
    "reduce_sum": lambda p, key: p.reduce("sum"),
    "reduce_first": lambda p, key: p.reduce("first"),
    "sum": lambda p, key: p.sum(),
    "mean": lambda p, key: p.mean(),
    "min": lambda p, key: p.min(),
    "max": lambda p, key: p.max(),
    "std": lambda p, key: p.std(),
    "var": lambda p, key: p.var(),
    "skew": lambda p, key: p.skew(),
    "kurt": lambda p, key: p.kurt(),
    "count": lambda p, key: p.count(),
    "describe": lambda p, key: p.describe(),
    "group_sum": lambda p, key: p.group_by(key).sum(),
    "group_mean": lambda p, key: p.group_by(key).mean(),
    "group_agg_sum": lambda p, key: p.group_by(key).agg("sum"),
    "group_agg_list": lambda p, key: p.group_by(key).agg(["sum", "max"]),
    "group_median": lambda p, key: p.group_by(key).median(),
    "group_std": lambda p, key: p.group_by(key).std(),
    "group_quantile": lambda p, key: p.group_by(key).quantile(0.5),
    "group_first": lambda p, key: p.group_by(key).first(),
    "group_size": lambda p, key: p.group_by(key).size(),
    "group_ohlc": lambda p, key: p.group_by(key).ohlc(),
    "group_cumsum": lambda p, key: p.group_by(key).cumsum(),
    "group_cummax": lambda p, key: p.group_by(key).cummax(),
    "group_rank": lambda p, key: p.group_by(key).rank(),
    "group_diff": lambda p, key: p.group_by(key).diff(),
    "group_pct_change": lambda p, key: p.group_by(key).pct_change(),
    "group_shift": lambda p, key: p.group_by(key).shift(1),
    "group_ffill": lambda p, key: p.group_by(key).ffill(),
    "group_rolling_sum": lambda p, key: p.group_by(key).rolling(2).sum(),
    "group_inline_count": lambda p, key: p.group_by(key, "count"),
    "keyless_inline_sum": lambda p, key: p.group_by(None, "sum"),
    "keyless_inline_count": lambda p, key: p.group_by(None, "count"),
    "resample_sum": lambda p, key: p.resample(10, on=key).agg("sum"),
    "group_resample_sum": lambda p, key: p.group_by(key).resample(10, on=key).agg("sum"),
}
CASES = [(form, step) for form in sorted(FORMS) for step in sorted(STEPS)]


@pytest.mark.parametrize(("form", "step"), CASES)
def test_a_step_that_picks_columns_by_type_gives_what_the_eager_frame_gives(form, step):
    make, key, _ = FORMS[form]
    want = _snap_frame(lambda: STEPS[step](make(_eager), key))
    try:
        plan = STEPS[step](make(_lazy), key)
    except Exception as ex:  # noqa: BLE001
        assert want[0] == "err", (ex, want)
        assert type(ex).__name__ == want[1], (ex, want)
        return
    for how, got in _runs(plan):
        assert got == want or (got[0] == "ok" == want[0] and _same_ok(got, want)), (
            how,
            got,
            want,
        )


def _same_ok(got, want):
    """The parts a run gives agree with the eager ones. A float agrees within
    rounding: a reduction sums in the order the chunks of the frame come in,
    and the plan's frame is not chunked as the eager one is."""
    if not all(got[i] is None or got[i] == want[i] for i in (0, 1, 3, 4)):
        return False
    return len(got[2]) == len(want[2]) and all(_same_row(g, w) for g, w in zip(got[2], want[2]))


def _same_row(got, want):
    return got.keys() == want.keys() and all(
        got[k] == want[k]
        or (
            isinstance(got[k], float)
            and isinstance(want[k], float)
            and abs(got[k] - want[k]) < 1e-9
        )
        for k in got
    )


@pytest.mark.parametrize("form", sorted(FORMS))
def test_a_plan_says_when_it_lists_a_column_without_its_type(form):
    make, _, text = FORMS[form]
    plan = make(_lazy)
    assert text in plan.columns
    assert plan.holds_untyped_columns()
    assert not plan.holds_packed_columns()
    # the plan the data settles has the types: nothing waits on it any more
    settled = plan.collect().lazy()
    assert not settled.holds_untyped_columns()


def test_a_plan_with_a_column_of_no_type_from_another_op_does_not_wait():
    plain = DataFrame(BASE).lazy().select("k", "v")
    assert not plain.holds_untyped_columns()
    assert not plain.holds_packed_columns()
    assert not plain.group_by("k").sum().holds_packed_columns()
    assert not plain.agg("sum").holds_packed_columns()
    described = DataFrame(BASE).lazy().describe()
    assert not described.holds_untyped_columns()
    assert described.holds_packed_columns()


@pytest.mark.parametrize("form", ["inline_spec", "named_aggregate", "dict_aggregate"])
def test_an_aggregate_that_names_its_columns_still_lists_them(form):
    make, key, text = FORMS[form]
    want = list(make(_eager).columns)
    plan = make(_lazy)
    assert plan.columns == want
    assert not plan.holds_packed_columns()
    named = plan.group_by(text).agg(total=(key, "sum"))
    assert named.columns == [text, "total"]
    assert not named.holds_packed_columns()
    assert named.holds_untyped_columns()
    assert _snap_frame(lambda: named.collect()) == _snap_frame(
        lambda: make(_eager).group_by(text).agg(total=(key, "sum"))
    )
