# SPDX-License-Identifier: MIT
"""A group-by with no key over no row gives one row, typed as the eager frame types it.

The plan binds its aggregates to the types of the columns it reads before it
makes the one group, so a plan that reads no row gives what a frame of no row
gives: the type of the column for a sum, a min, a max, a first or a last, the
error for a String column that a sum, a mean, a min or a max cannot read, and
the bound arguments of a plugin aggregate. At batch 0 it ran the eager group-by
and gave this already; at batch 1 or more, and in a stream, the group opened
with no types and gave Float64 for every column, a row for a String sum and an
internal error for a plugin aggregate.

========================  =========================================================
what                      test
========================  =========================================================
every op and column type  test_a_group_by_with_no_key_over_no_row_gives_what_the_eager_frame_gives
an aggregate by form      test_an_agg_over_no_row_gives_what_the_eager_frame_gives
a step after the row      test_a_step_after_a_group_by_with_no_key_over_no_row_gives_what_the_eager_frame_gives
a key stays as it was     test_a_group_by_with_a_key_over_no_row_gives_what_the_eager_frame_gives
little memory             test_a_group_by_with_no_key_over_no_row_under_a_small_budget_gives_what_the_eager_frame_gives
a plugin aggregate        test_a_plugin_aggregate_over_no_row_gives_what_the_eager_frame_gives
a plugin aggregate, rows  test_a_plugin_aggregate_over_rows_gives_what_the_eager_frame_gives
========================  =========================================================

Each plan is read at batch 0, 1 and 4096, with collect_async, collect_all and
stream; the stream is read with its columns and types, as the frames hold them.
"""

import datetime

import pytest

from dftracer.utils import DataFrame, col

from .common import installed_plugin
from .test_owned_arguments import _agree, _error, _rows, _runs, _snap_frame

ROWS = {
    "i": [3, 1, None, 2],
    "f": [1.5, None, 2.5, 0.5],
    "s": ["b", "a", None, "c"],
    "b": [True, None, False, True],
    "t": [
        datetime.datetime(2024, 1, 3),
        None,
        datetime.datetime(2024, 1, 1),
        datetime.datetime(2024, 1, 2),
    ],
    "u": [
        datetime.timedelta(seconds=3),
        datetime.timedelta(seconds=1),
        None,
        datetime.timedelta(seconds=2),
    ],
}

# Frames that leave no row: a head of none, a filter that drops every row, and
# the same behind an index.
FRAMES = {
    "head": lambda: DataFrame(ROWS).head(0),
    "filtered": lambda: DataFrame(ROWS).filter(col("i") > 9),
    "indexed": lambda: DataFrame(ROWS).set_index("i").head(0),
}
KEYS = {"none": None, "empty_list": []}

OPS = (
    "count",
    "count_valid",
    "sum",
    "mean",
    "min",
    "max",
    "first",
    "last",
    "std",
    "var",
)
COLUMNS = ("i", "f", "s", "b", "t", "u")


def _stream_typed(plan, batch):
    """What a stream gives, with the columns and the types of its frames; the
    index is not kept in a stream, so the index names are not read."""
    try:
        frames = list(plan.stream(batch))
    except Exception as ex:  # noqa: BLE001
        return _error(ex)
    rows = [row for frame in frames for row in _rows(frame)]
    if not frames:
        return ("ok", None, rows, None, None)
    first = frames[0]
    return ("ok", list(first.columns), rows, None, [str(d) for d in first.dtypes])


def _typed_runs(plan):
    """The runs of the plan; a stream is read with its types."""
    runs = [(how, got) for how, got in _runs(plan) if not how.startswith("stream")]
    runs.extend((f"stream({b})", _stream_typed(plan, b)) for b in (1, 4096))
    return runs


def _check(make_eager, make_plan):
    want = _snap_frame(make_eager)
    for how, got in _typed_runs(make_plan()):
        assert _agree(got, want), (how, got, want)
    return want


SPECS = [f"{op}:{name}:out" for op in OPS for name in COLUMNS]


@pytest.mark.parametrize("key", sorted(KEYS))
@pytest.mark.parametrize("frame", sorted(FRAMES))
@pytest.mark.parametrize("spec", [*OPS, *SPECS])
def test_a_group_by_with_no_key_over_no_row_gives_what_the_eager_frame_gives(spec, frame, key):
    _check(
        lambda: FRAMES[frame]().group_by(KEYS[key], spec),
        lambda: FRAMES[frame]().lazy().group_by(KEYS[key], spec),
    )


AGGS = {
    "string": lambda p: p.agg("sum"),
    "count": lambda p: p.agg("count"),
    "list": lambda p: p.agg(["min", "max"]),
    "dict": lambda p: p.agg({"f": "sum", "s": "first", "t": "last"}),
    "named": lambda p: p.agg(total=("f", "sum"), top=("s", "max")),
    "first": lambda p: p.agg("first"),
    "last": lambda p: p.agg("last"),
    "mean": lambda p: p.agg("mean"),
    "inline": lambda p: p.group_by(None).agg("first"),
    "reduce_sum": lambda p: p.sum(),
}


@pytest.mark.parametrize("frame", sorted(FRAMES))
@pytest.mark.parametrize("form", sorted(AGGS))
def test_an_agg_over_no_row_gives_what_the_eager_frame_gives(form, frame):
    _check(
        lambda: AGGS[form](FRAMES[frame]()),
        lambda: AGGS[form](FRAMES[frame]().lazy()),
    )


AFTER = {
    "sum_of_first": lambda p: p.group_by(None, "first").agg("sum"),
    "sum_of_min": lambda p: p.group_by(None, "min").agg("sum"),
    "select": lambda p: p.group_by(None, "first").select("i", "s"),
    "cast": lambda p: p.group_by(None, "last").cast({"i": "float64"}),
    "with_column": lambda p: p.group_by(None, "first").with_column("z", col("i") + 1),
    "filter": lambda p: p.group_by(None, "sum:i:t").filter(col("t") >= 0),
    "keyed_after": lambda p: p.group_by(None, "count").group_by("i", "sum:f:f"),
}


@pytest.mark.parametrize("frame", ["head", "filtered"])
@pytest.mark.parametrize("step", sorted(AFTER))
def test_a_step_after_a_group_by_with_no_key_over_no_row_gives_what_the_eager_frame_gives(
    step, frame
):
    _check(
        lambda: AFTER[step](FRAMES[frame]()),
        lambda: AFTER[step](FRAMES[frame]().lazy()),
    )


# A key makes no group over no row, so no state is bound to the column types: a
# sum of a String column gives the names and no row where the eager frame
# refuses it. A plan with no key is bound, and is read above.
KEYED_STRING_SUM = pytest.param(
    "sum:s:t",
    marks=pytest.mark.xfail(strict=True, reason="a keyed group-by binds no state over no row"),
)


@pytest.mark.parametrize("frame", sorted(FRAMES))
@pytest.mark.parametrize(
    "spec",
    ["count", "sum:f:t", "first:s:v", "min:t:m", KEYED_STRING_SUM, "last:i:v", "mean:u:m"],
)
def test_a_group_by_with_a_key_over_no_row_gives_what_the_eager_frame_gives(spec, frame):
    want = _snap_frame(lambda: FRAMES[frame]().group_by("b", spec))
    for how, got in _typed_runs(FRAMES[frame]().lazy().group_by("b", spec)):
        # No group is made, so a stream gives no frame where the eager frame
        # gives the names and no row.
        if how.startswith("stream") and got[0] == "ok" and not got[2]:
            assert want[0] != "ok" or not want[2], (how, got, want)
            continue
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("budget", [1, 4096])
@pytest.mark.parametrize(
    "spec", ["count", "sum:f:t", "first:s:v", "max:t:m", "sum:s:t", "last:i:v"]
)
def test_a_group_by_with_no_key_over_no_row_under_a_small_budget_gives_what_the_eager_frame_gives(
    spec, budget
):
    _check(
        lambda: FRAMES["head"]().group_by(None, spec),
        lambda: FRAMES["head"]().lazy().memory_budget(budget).group_by(None, spec),
    )


# -- a plugin aggregate over no row -------------------------------------------------------

_PLUGIN, _MARKS = installed_plugin("stats_udafs")


def needs_plugin(test):
    for mark in _MARKS:
        test = mark(test)
    return test


@needs_plugin
@pytest.mark.parametrize("name", ["f", "s", "i"])
@pytest.mark.parametrize("frame", ["head", "filtered"])
def test_a_plugin_aggregate_over_no_row_gives_what_the_eager_frame_gives(frame, name):
    pytest.importorskip("pyarrow")
    import dftracer.utils as dft
    from dftracer.utils.plugins import Plugins

    plugins = Plugins([_PLUGIN])

    def call(frame_or_plan):
        return frame_or_plan.group_by(None).agg(dft.udaf["p50"](col(name)))

    _check(lambda: call(FRAMES[frame]()), lambda: call(FRAMES[frame]().lazy()))
    del plugins


@needs_plugin
@pytest.mark.parametrize("name", ["f", "i"])
def test_a_plugin_aggregate_over_rows_gives_what_the_eager_frame_gives(name):
    pytest.importorskip("pyarrow")
    import dftracer.utils as dft
    from dftracer.utils.plugins import Plugins

    plugins = Plugins([_PLUGIN])

    def call(frame_or_plan):
        return frame_or_plan.group_by(None).agg(dft.udaf["p50"](col(name)))

    want = _check(lambda: call(DataFrame(ROWS)), lambda: call(DataFrame(ROWS).lazy()))
    assert want[0] == "ok", want
    del plugins
