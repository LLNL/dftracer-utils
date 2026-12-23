# SPDX-License-Identifier: MIT
"""A to_dummies of a frame with no rows gives the frame the eager one gives: the
other columns, typed, with no row and no dummy column. Before, a plan that read
no row ended the process when it ran (a null Series was read for its length).

Each plan is read after the plain frame, the filtered frame and an indexed frame,
with a step after it, at batch 0, 1 and 4096, with collect_async, collect_all and
stream.
"""

import pytest

from dftracer.utils import DataFrame, col

from .test_owned_arguments import _runs, _snap_frame

ROWS = {"k1": [1, 2, 3], "a": [1, 2, 3], "v": [4, 5, 6], "g": ["x", "y", "x"]}


def _typed_empty():
    return DataFrame(ROWS).filter(col("v") < 0)


# name: (the frame, the plan over it)
SOURCES = {
    "empty_frame": (_typed_empty, lambda: _typed_empty().lazy()),
    "filtered_plan": (_typed_empty, lambda: DataFrame(ROWS).lazy().filter(col("v") < 0)),
    "indexed_empty": (
        lambda: _typed_empty().set_index("k1"),
        lambda: _typed_empty().lazy().set_index("k1"),
    ),
    "indexed_filtered": (
        lambda: _typed_empty().set_index("k1"),
        lambda: DataFrame(ROWS).lazy().set_index("k1").filter(col("v") < 0),
    ),
    "head_zero": (
        lambda: DataFrame(ROWS).head(0),
        lambda: DataFrame(ROWS).lazy().head(0),
    ),
    # columns of no type, read as text: a step that reads one as a number is
    # refused by the eager frame, and a stream that reads no row never gets there
    "untyped": (
        lambda: DataFrame({"k1": [], "a": [], "v": [], "g": []}),
        lambda: DataFrame({"k1": [], "a": [], "v": [], "g": []}).lazy(),
    ),
}
READS_NUMBERS = {"filter", "with_column", "group_by_sum", "group_by_cumsum", "group_by_agg"}

AFTER = {
    "nothing": lambda f: f,
    "set_index": lambda f: f.set_index("k1"),
    "filter": lambda f: f.filter(col("v") > 0),
    "with_column": lambda f: f.with_column("z", col("v") + 1),
    "select": lambda f: f.select("v", "k1"),
    "sort": lambda f: f.sort("k1"),
    "head": lambda f: f.head(2),
    "rename": lambda f: f.rename({"v": "w"}),
    "drop": lambda f: f.drop(["v"]),
    "group_by_sum": lambda f: f.group_by("k1").sum(),
    "group_by_count": lambda f: f.group_by("k1", "count"),
    "group_by_agg": lambda f: f.group_by("k1").agg(x=("v", "sum")),
    "group_by_cumsum": lambda f: f.group_by("k1").cumsum(),
    "describe": lambda f: f.describe(),
    "to_dummies_again": lambda f: f.to_dummies("v"),
}


CASES = [
    (source, after)
    for source in sorted(SOURCES)
    for after in sorted(AFTER)
    if source != "untyped" or after not in READS_NUMBERS
]


@pytest.mark.parametrize(("source", "after"), CASES)
def test_a_to_dummies_of_no_rows_gives_what_the_eager_frame_gives(source, after):
    frame, plan = SOURCES[source]
    want = _snap_frame(lambda: AFTER[after](frame().to_dummies("g")))
    for how, got in _runs(AFTER[after](plan().to_dummies("g"))):
        assert got == want or (got[0] == "ok" == want[0] and _same_ok(got, want)), (
            how,
            got,
            want,
        )


def _same_ok(got, want):
    return all(g is None or g == w for g, w in zip(got, want))


def test_a_to_dummies_of_no_rows_has_the_other_columns_and_their_types():
    got = _typed_empty().lazy().to_dummies("g").collect()
    want = _typed_empty().to_dummies("g")
    assert list(got.columns) == list(want.columns) == ["k1", "a", "v"]
    assert [str(d) for d in got.dtypes] == [str(d) for d in want.dtypes]
    assert got.num_rows == want.num_rows == 0


# -- repeated names, and a column with no value to key on ------------------------------------


def _repeated(rows):
    return (
        DataFrame({"a": ["x", "y"], "b": ["w", "z"], "v": [7, 8]}).select("a", "a", "v").head(rows)
    )


@pytest.mark.parametrize("rows", [0, 2])
def test_a_to_dummies_of_repeated_names_replaces_only_the_first_as_the_eager_frame_does(rows):
    frame = _repeated(rows)
    want = _snap_frame(lambda: frame.to_dummies("a"))
    assert want[0] == "ok", want
    assert want[1] == (["a_x", "a_y", "a", "v"] if rows else ["a", "v"]), want
    for how, got in _runs(frame.lazy().to_dummies("a")):
        assert got == want or (got[0] == "ok" == want[0] and _same_ok(got, want)), (
            how,
            got,
            want,
        )


def _listed(rows):
    return DataFrame({"v": [1, 2], "q": [[1], [2, 3]], "a": ["x", "y"]}).head(rows)


LIST_PLANS = {
    "head": lambda rows: _listed(rows).lazy(),
    "filtered": lambda rows: (
        DataFrame({"v": [1, 2], "q": [[1], [2, 3]], "a": ["x", "y"]})
        .lazy()
        .filter(col("v") <= rows)
    ),
    "indexed": lambda rows: _listed(rows).lazy().set_index("v"),
}


@pytest.mark.parametrize("rows", [0, 2])
@pytest.mark.parametrize("name", ["q", "a"])
@pytest.mark.parametrize("source", sorted(LIST_PLANS))
def test_a_to_dummies_of_a_list_column_is_refused_with_no_row_as_it_is_with_rows(
    source, name, rows
):
    frame = _listed(rows)
    if source == "indexed":
        frame = frame.set_index("v")
    want = _snap_frame(lambda: frame.to_dummies(name))
    if name == "q":
        assert want[0] == "err", want
        assert "has type 'list' with no per-row value to key on" in want[2][0], want
    else:
        assert want[0] == "ok", want
    for how, got in _runs(LIST_PLANS[source](rows).to_dummies(name)):
        assert got == want or (got[0] == "ok" == want[0] and _same_ok(got, want)), (
            how,
            got,
            want,
        )
