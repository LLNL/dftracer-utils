# SPDX-License-Identifier: MIT
"""A group-by over a long frame gives what a plain fold gives, wherever its keys are.

The lanes that fold few groups at once look at the keys of the whole frame first:
a sample of its rows from head to tail, to count the groups and to see whether
they hold, then, for keys they hash or number by row, the groups counted over every
row and the length of every text cell. Keys that show only where the sample does
not look (a few distinct keys after a long stretch of two hot ones, one long text
cell among short ones), in any key type, with nulls, as short or long text, must
not change the result: the lanes take the frame or leave it to the other drivers,
and the counts, sums and extremes of every group are those of a fold with no lanes
(here, pyarrow's).
"""

import math

import numpy as np
import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 140_000  # past the row count the lanes start at
SPECS = ["count", "sum:v", "mean:v", "min:v", "max:v"]


def _keys(place, distinct):
    k = (np.arange(ROWS) % 2).astype(np.int64)
    if place == "tail":
        at = np.arange(ROWS - distinct, ROWS)
    elif place == "head":
        at = np.arange(0, distinct)
    elif place == "mid":
        start = ROWS // 2 - distinct // 2
        at = np.arange(start, start + distinct)
    else:
        at = np.linspace(0, ROWS - 1, distinct).astype(np.int64)
    k[at] = 2 + np.arange(len(at), dtype=np.int64) * 7
    return k


def _typed(k, ktype):
    if ktype == "i64":
        return pa.array(k, pa.int64())
    if ktype == "u64":
        return pa.array(k.astype(np.uint64), pa.uint64())
    if ktype == "i32":
        return pa.array(k.astype(np.int32), pa.int32())
    if ktype == "i16":
        return pa.array(k.astype(np.int16), pa.int16())
    if ktype == "short":
        return pa.array(["k%07d" % x for x in k])
    if ktype == "long":
        return pa.array(["a_rather_long_key_%012d" % x for x in k])
    nulls = np.zeros(ROWS, dtype=bool)
    nulls[::997] = True
    if ktype == "i64n":
        return pa.array([None if m else int(x) for m, x in zip(nulls, k)], pa.int64())
    return pa.array([None if m else "a_rather_long_key_%012d" % x for m, x in zip(nulls, k)])


def _by_key(rows):
    return {row["k"]: row for row in rows}


def _same_as_arrow(table):
    plain = table
    if table["k"].type == pa.string_view():
        # An older pyarrow groups by no string_view key, and casts none.
        plain = table.set_column(0, "k", pa.array(table["k"].to_pylist(), pa.string()))
    want = plain.group_by("k").aggregate(
        [("v", "count"), ("v", "sum"), ("v", "mean"), ("v", "min"), ("v", "max")]
    )
    want = _by_key(want.to_pylist())
    got = DataFrame.from_arrow(table).group_by("k", *SPECS, dropna=False).to_dicts()
    assert len(got) == len(want)
    for row in got:
        ref = want[row["k"]]
        assert row["count"] == ref["v_count"]
        assert row["min_v"] == ref["v_min"]
        assert row["max_v"] == ref["v_max"]
        assert math.isclose(row["sum_v"], ref["v_sum"], rel_tol=1e-9)
        assert math.isclose(row["mean_v"], ref["v_mean"], rel_tol=1e-9)


@pytest.mark.parametrize("ktype", ["i64", "u64", "i32", "i16", "short", "long", "i64n", "textn"])
@pytest.mark.parametrize(
    ("place", "distinct"),
    [("tail", 1500), ("tail", 4000), ("head", 3000), ("mid", 3000), ("spread", 2500)],
)
def test_distinct_keys_where_a_sample_may_miss_them_change_nothing(ktype, place, distinct):
    rng = np.random.default_rng(5)
    v = rng.random(ROWS)
    _same_as_arrow(pa.table({"k": _typed(_keys(place, distinct), ktype), "v": v}))


@pytest.mark.parametrize("place", ["head", "mid", "end"])
@pytest.mark.parametrize("view", [False, True])
def test_one_long_text_cell_among_short_keys_changes_nothing(place, view):
    rng = np.random.default_rng(6)
    text = ["k%d" % x for x in np.arange(ROWS) % 3000]
    at = {"head": 3, "mid": ROWS // 2 + 1, "end": ROWS - 2}[place]
    text[at] = "a_cell_of_more_than_sixteen_bytes_%d" % at
    k = pa.array(text, pa.string_view() if view else pa.string())
    _same_as_arrow(pa.table({"k": k, "v": rng.random(ROWS)}))


@pytest.mark.parametrize("hot", [3, 4, 8])
@pytest.mark.parametrize("tail", [3000, 6000, 12000, 30000])
def test_few_hot_keys_and_a_late_sparse_tail_change_nothing(hot, tail):
    rng = np.random.default_rng(7)
    k = (np.arange(ROWS) % hot).astype(np.int64)
    k[ROWS - tail :] = hot + np.arange(tail, dtype=np.int64) * 1_000_003
    _same_as_arrow(pa.table({"k": pa.array(k, pa.int64()), "v": rng.random(ROWS)}))
