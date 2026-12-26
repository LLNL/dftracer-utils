# SPDX-License-Identifier: MIT
"""A join whose right plan names its columns only when it runs (pivot,
to_dummies) or is a concat, under a slice: the rows are those of the whole
join, taken by place."""

import json
import os
import subprocess
import sys
import threading
import time

import pytest

from dftracer.utils import DataFrame, Series, col, collect_all
from dftracer.utils import dftracer_utils_ext as _ext

# Not from common: _in_a_child() runs this file on its own.
_TIMES = pytest.mark.skipif(
    bool(os.environ.get("DFTRACER_UTILS_VALGRIND")), reason="timings under Valgrind say nothing"
)


def _left():
    return DataFrame({"k": [1, 2, 3], "v": [10, 20, 30]}).lazy()


def _long():
    return DataFrame({"k": [1, 1, 2, 3], "on": ["a", "b", "a", "c"], "w": [5, 6, 7, 8]}).lazy()


def _right(kind):
    if kind == "pivot":
        return _long().pivot("k", "on", "w")
    if kind == "dummies":
        return _long().to_dummies("on")
    if kind == "concat":
        a = DataFrame({"k": [1, 2], "z": [100, 200]}).lazy()
        b = DataFrame({"k": [3, 1], "z": [300, 400]}).lazy()
        return a.concat(b)
    raise AssertionError(kind)


def _rows(frame):
    return frame.to_dicts()


@pytest.mark.parametrize("kind", ["pivot", "dummies", "concat"])
@pytest.mark.parametrize("how", ["inner", "left", "right", "outer"])
@pytest.mark.parametrize("take", ["head", "tail", "slice"])
def test_a_slice_after_a_join_takes_rows_of_the_whole_join(kind, how, take):
    def plan():
        return _left().join(_right(kind), on="k", how=how)

    whole = _rows(plan().collect())
    if take == "head":
        got, want = plan().head(2), whole[:2]
    elif take == "tail":
        got, want = plan().tail(2), whole[-2:]
    else:
        got, want = plan().slice(1, 2), whole[1:3]
    assert _rows(got.collect()) == want


def _plan(kind, how):
    if kind == "pivotcat":
        p = _long().pivot("k", "on", "w")
        return _left().join(p.concat(p), on="k", how=how)
    return _left().join(_right(kind), on="k", how=how)


def _uniq(rows):
    seen, out = set(), []
    for r in rows:
        key = tuple(r.items())
        if key not in seen:
            seen.add(key)
            out.append(r)
    return out


def _above(op, rows):
    """The rows an op above the join gives, from the rows of the join."""
    if op == "filter":
        return [r for r in rows if r["v"] > 15]
    if op == "unique":
        return _uniq(rows)
    if op == "drop_nulls":
        return [r for r in rows if None not in r.values()]
    if op == "fill_null":
        return [{k: (0 if v is None else v) for k, v in r.items()} for r in rows]
    if op == "rename":
        return [{("vv" if k == "v" else k): v for k, v in r.items()} for r in rows]
    if op == "with_row_index":
        return [{"i": i, **r} for i, r in enumerate(rows)]
    raise AssertionError(op)


def _apply(op, lazy):
    import dftracer.utils as dftu

    if op == "filter":
        return lazy.filter(dftu.col("v") > 15)
    if op == "sort":
        return lazy.sort("v", descending=True)
    if op == "unique":
        return lazy.unique()
    if op == "drop_nulls":
        return lazy.drop_nulls()
    if op == "fill_null":
        return lazy.fill_null(0)
    if op == "rename":
        return lazy.rename({"v": "vv"})
    if op == "with_row_index":
        return lazy.with_row_index("i")
    raise AssertionError(op)


def _key(r):
    return json.dumps(r, sort_keys=True)


@pytest.mark.parametrize("kind", ["pivot", "dummies", "pivotcat"])
@pytest.mark.parametrize("how", ["inner", "left", "outer"])
@pytest.mark.parametrize(
    "op", ["filter", "sort", "unique", "drop_nulls", "fill_null", "rename", "with_row_index"]
)
def test_an_op_above_a_join_keeps_the_columns_of_the_right_plan(kind, how, op):
    whole = _rows(_plan(kind, how).collect())
    assert len(whole[0]) > 2, whole[0]
    for _ in range(2):
        got = _rows(_apply(op, _plan(kind, how)).collect())
        if op == "sort":
            assert sorted(map(_key, got)) == sorted(map(_key, whole))
            assert [r["v"] for r in got] == sorted((r["v"] for r in whole), reverse=True)
        else:
            assert got == _above(op, whole)


def _pivot_of(rows):
    long = DataFrame(
        {"k": [r[0] for r in rows], "on": [r[1] for r in rows], "w": [r[2] for r in rows]}
    ).lazy()
    return long.pivot("k", "on", "w")


def _joined(rows):
    return _left().join(_pivot_of(rows), on="k")


def _twice(plan):
    first = _rows(plan().collect())
    assert _rows(plan().collect()) == first
    return first


def test_a_concat_of_two_pivot_joins_keeps_the_names_of_each_side():
    a, b = [(1, "a", 5)], [(2, "b", 10)]
    assert _twice(lambda: _joined(a).concat(_joined(b))) == [
        {"k": 1, "v": 10, "a": 5, "b": None},
        {"k": 2, "v": 20, "a": None, "b": 10},
    ]
    assert _twice(lambda: _joined(b).concat(_joined(a))) == [
        {"k": 2, "v": 20, "b": 10, "a": None},
        {"k": 1, "v": 10, "b": None, "a": 5},
    ]


def test_a_concat_of_two_pivot_plans_keeps_the_names_of_each_side():
    a, b = [(1, "a", 5)], [(2, "b", 10)]
    assert _twice(lambda: _pivot_of(a).concat(_pivot_of(b))) == [
        {"k": 1, "a": 5, "b": None},
        {"k": 2, "a": None, "b": 10},
    ]
    assert _twice(lambda: _pivot_of(b).concat(_pivot_of(a))) == [
        {"k": 2, "b": 10, "a": None},
        {"k": 1, "b": None, "a": 5},
    ]


@pytest.mark.parametrize("how", ["inner", "left"])
def test_a_join_whose_right_input_is_a_pivot_join_keeps_its_columns(how):
    rows = [(1, "a", 5), (2, "b", 6)]
    inner = [
        {"k": 1, "v": 10, "a": 5, "b": None},
        {"k": 2, "v": 20, "a": None, "b": 6},
    ]
    want = [{**r, "v_right": r["v"]} for r in inner]
    if how == "left":
        want.append({"k": 3, "v": 30, "a": None, "b": None, "v_right": None})
    assert _twice(lambda: _left().join(_joined(rows), on="k", how=how)) == want


def test_a_concat_with_a_pivot_join_keeps_its_columns():
    rows = [(1, "a", 5)]
    plain = [{"k": k, "v": v, "a": None} for k, v in ((1, 10), (2, 20), (3, 30))]
    joined = [{"k": 1, "v": 10, "a": 5}]
    assert _twice(lambda: _left().concat(_joined(rows))) == plain + joined
    assert _twice(lambda: _joined(rows).concat(_left())) == joined + plain


def _long_of(rows):
    return DataFrame(
        {"k": [r[0] for r in rows], "on": [r[1] for r in rows], "w": [r[2] for r in rows]}
    ).lazy()


def _wide():
    return DataFrame({"k": [1, 2, 3], "v": [10, 20, 30], "u": [7, 8, 9]}).lazy()


def _other():
    return DataFrame({"k": [7], "x": [1.5]}).lazy()


_A, _B = [(1, "a", 5)], [(2, "b", 10)]
REFUSED = "rename by a name list needs a known column list; pass a dict"


_SHAPE_NAMES = [
    "pivot",
    "dummies",
    "pivot-join",
    "dummies-join",
    "pivotjoin-concat",
    "pivotplan-concat",
    "plain-then-pivotjoin",
    "pivotjoin-then-plain",
    "dummiesjoin-concat",
    "plain-then-dummiesjoin",
    "three-way",
    "pivot-dummies",
    "two-plain-one-pivotjoin",
    "join-of-join",
    "join-then-join",
    "plain-then-pivot",
    "pivot-then-plain",
]


def _shapes():
    pa, pb = _pivot_of(_A), _pivot_of(_B)
    dummies = _long_of(_A).to_dummies("on")
    ja, jb = _joined(_A), _joined(_B)
    jd = _left().join(dummies, on="k")
    return {
        "pivot": pa,
        "dummies": dummies,
        "pivot-join": ja,
        "dummies-join": jd,
        "pivotjoin-concat": ja.concat(jb),
        "pivotplan-concat": pa.concat(pb),
        "plain-then-pivotjoin": _left().concat(ja),
        "pivotjoin-then-plain": ja.concat(_left()),
        "dummiesjoin-concat": jd.concat(jd),
        "plain-then-dummiesjoin": _left().concat(jd),
        "three-way": _left().concat(ja).concat(ja),
        "pivot-dummies": pa.concat(dummies),
        "two-plain-one-pivotjoin": _left().concat(_wide().select("k", "v")).concat(ja),
        "join-of-join": _left().join(ja, on="k"),
        "join-then-join": _left().join(_pivot_of(_A), on="k").join(_pivot_of(_B), on="k"),
        "plain-then-pivot": _left().concat(pa),
        "pivot-then-plain": pa.concat(_left()),
    }


@pytest.mark.parametrize("shape", _SHAPE_NAMES)
@pytest.mark.parametrize("count", [0, 1, 2, 3, 4, 5, 8])
def test_a_name_list_rename_of_a_plan_named_by_its_data_is_refused_when_built(shape, count):
    # A count per morsel cannot see the union of names of a whole run, so the
    # plan refuses the list; before, it crashed or merged columns.
    for _ in range(2):
        with pytest.raises(Exception, match=REFUSED):
            _shapes()[shape].rename(["c%d" % i for i in range(count)])


@pytest.mark.parametrize("shape", _SHAPE_NAMES)
def test_every_shape_of_a_plan_named_by_its_data_ends_in_rows_or_a_clean_error(shape):
    plan = _shapes()[shape]
    outcomes = []
    for _ in range(2):
        try:
            outcomes.append(("rows", _rows(plan.collect())))
        except Exception as e:
            outcomes.append(("error", str(e)))
    assert outcomes[0] == outcomes[1]
    assert outcomes[0][0] == "rows", outcomes[0]


def test_a_name_list_rename_of_a_plan_with_known_columns_still_works():
    got = _twice(lambda: _left().rename(["x", "y"]))
    assert got == [{"x": 1, "y": 10}, {"x": 2, "y": 20}, {"x": 3, "y": 30}]
    both = _left().concat(_left()).rename(["x", "y"])
    assert [list(r) for r in _rows(both.collect())] == [["x", "y"]] * 6


def test_a_dict_rename_reaches_the_columns_named_by_the_data():
    assert _twice(lambda: _pivot_of(_A).rename({"k": "kk", "a": "z"})) == [{"kk": 1, "z": 5}]
    assert _twice(lambda: _joined(_A).rename({"k": "kk", "v": "vv", "a": "z"})) == [
        {"kk": 1, "vv": 10, "z": 5}
    ]
    plan = _joined(_A).concat(_joined(_B)).rename({"a": "aa", "b": "bb"})
    assert _twice(lambda: plan) == [
        {"k": 1, "v": 10, "aa": 5, "bb": None},
        {"k": 2, "v": 20, "aa": None, "bb": 10},
    ]
    dummies = _long_of(_A).to_dummies("on").rename({"on_a": "has_a"})
    assert _twice(lambda: dummies) == [{"k": 1, "has_a": 1, "w": 5}]


def test_a_join_over_a_renamed_join_of_a_pivot_reads_the_renamed_key():
    # The same shape with a name list is refused; a dict gives the row.
    def plan():
        right = _joined(_A).rename({"k": "x", "v": "y", "a": "z"})
        return _left().join(right, left_on="k", right_on="x")

    assert _twice(plan) == [{"k": 1, "v": 10, "z": 5, "x": 1, "y": 10}]
    with pytest.raises(Exception, match=REFUSED):
        _left().join(_joined(_A).rename(["x", "y", "z"]), left_on="k", right_on="x")


def test_a_concat_of_two_pivot_joins_with_different_static_columns_is_by_name():
    wide = _wide().join(_pivot_of(_A), on="k")
    narrow = _joined(_B)
    want = [
        {"k": 1, "v": 10, "u": 7, "a": 5, "b": None},
        {"k": 2, "v": 20, "u": None, "a": None, "b": 10},
    ]
    assert _twice(lambda: wide.concat(narrow)) == want
    back = _twice(lambda: narrow.concat(wide))
    assert sorted(back, key=lambda r: r["k"]) == [
        {"k": 1, "v": 10, "u": 7, "b": None, "a": 5},
        {"k": 2, "v": 20, "u": None, "b": 10, "a": None},
    ]


def test_a_pivot_join_concat_a_plain_plan_with_other_columns_is_by_name():
    plan = lambda: _joined(_A).concat(_other())  # noqa: E731
    assert _twice(plan) == [
        {"k": 1, "v": 10, "a": 5, "x": None},
        {"k": 7, "v": None, "a": None, "x": 1.5},
    ]
    back = lambda: _other().concat(_joined(_A))  # noqa: E731
    assert _twice(back) == [
        {"k": 7, "x": 1.5, "v": None, "a": None},
        {"k": 1, "x": None, "v": 10, "a": 5},
    ]


def test_a_plain_plan_concat_a_pivot_plan_is_by_name_both_ways():
    rows = _twice(lambda: _left().concat(_pivot_of(_A)))
    assert rows == [{"k": k, "v": v, "a": None} for k, v in ((1, 10), (2, 20), (3, 30))] + [
        {"k": 1, "v": None, "a": 5}
    ]
    rows = _twice(lambda: _pivot_of(_A).concat(_left()))
    assert rows == [{"k": 1, "a": 5, "v": None}] + [
        {"k": k, "a": None, "v": v} for k, v in ((1, 10), (2, 20), (3, 30))
    ]


def test_a_concat_with_a_column_of_one_type_on_one_side_and_another_on_the_other_is_the_eager_union():
    # Round 33: the plan is the union of the collected inputs, as eager gives it.
    ints = _pivot_of([(1, "a", 5)])
    texts = _long_of([(2, "a", "x")]).pivot("k", "on", "w")
    for left, right in ((ints, texts), (texts, ints)):
        _agrees(left.concat(right), lambda: _union_of(left, right))  # noqa: B023
    joined_ints = _left().join(ints, on="k")
    joined_texts = _left().join(texts, on="k")
    for left, right in ((joined_ints, joined_texts), (joined_texts, joined_ints)):
        _agrees(left.concat(right), lambda: _union_of(left, right))  # noqa: B023
    _agrees(
        _left().concat(ints.concat(texts)),
        lambda: _union_of(_left(), ints, texts),
    )


def test_a_concat_of_pivots_of_one_type_has_no_type_error():
    a = _long_of([(1, "a", 5)]).pivot("k", "on", "w")
    b = _long_of([(2, "a", 6)]).pivot("k", "on", "w")
    assert _twice(lambda: a.concat(b)) == [{"k": 1, "a": 5}, {"k": 2, "a": 6}]


def test_a_second_pivot_join_that_adds_the_same_name_takes_the_suffix():
    def plan():
        return _left().join(_pivot_of(_A), on="k").join(_pivot_of(_A), on="k")

    assert _twice(plan) == [{"k": 1, "v": 10, "a": 5, "a_right": 5}]
    collected = _left().join(_pivot_of(_A), on="k").collect().lazy()
    assert _rows(collected.join(_pivot_of(_A).collect().lazy(), on="k").collect()) == [
        {"k": 1, "v": 10, "a": 5, "a_right": 5}
    ]
    custom = _left().join(_pivot_of(_A), on="k").join(_pivot_of(_A), on="k", suffix="_2")
    assert _twice(lambda: custom) == [{"k": 1, "v": 10, "a": 5, "a_2": 5}]
    third = _left().join(_pivot_of(_A), on="k").join(_pivot_of(_A), on="k")
    _agrees(
        third.join(_pivot_of(_A), on="k"),
        lambda: third.collect().join(_pivot_of(_A).collect(), on="k"),
    )


def test_a_packed_column_of_the_right_side_takes_the_suffix_only_on_a_clash():
    def over(a, b):
        return _joined(a).join(_joined(b), on="k")

    a, b = [(1, "a", 5), (2, "a", 6)], [(1, "b", 10), (2, "b", 11)]
    assert _twice(lambda: over(a, b)) == [
        {"k": 1, "v": 10, "a": 5, "b": 10, "v_right": 10},
        {"k": 2, "v": 20, "a": 6, "b": 11, "v_right": 20},
    ]
    assert _twice(lambda: over(a, a)) == [
        {"k": 1, "v": 10, "a": 5, "a_right": 5, "v_right": 10},
        {"k": 2, "v": 20, "a": 6, "a_right": 6, "v_right": 20},
    ]
    chained = _twice(lambda: _left().join(_pivot_of(a), on="k").join(_pivot_of(b), on="k"))
    assert chained == [
        {"k": 1, "v": 10, "a": 5, "b": 10},
        {"k": 2, "v": 20, "a": 6, "b": 11},
    ]


# -- round 31: windows, clashes, types, renames over plans named by their data --


def _lz(data):
    return DataFrame(data).lazy()


def _two(plan):
    """The rows and names of a plan, collected twice: both runs must agree."""
    first = plan.collect()
    second = plan.collect()
    assert first.to_dicts() == second.to_dicts()
    assert list(first.columns) == list(second.columns)
    return list(first.columns), first.to_dicts()


def _piv(rows):
    return _lz(
        {"k": [r[0] for r in rows], "on": [r[1] for r in rows], "w": [r[2] for r in rows]}
    ).pivot("k", "on", "w")


def _plain():
    return _lz({"k": [1, 2, 3], "v": [10, 20, 30]})


def _plain2():
    return _lz({"k": [1, 2], "w": [7, 8]})


def _pj(rows):
    return _plain().join(_piv(rows), on="k")


_PA = [(1, "a", 5), (3, "a", 7)]
_PB = [(2, "b", 10)]
_PC = [(1, "c", 50), (2, "d", 60), (1, "c", 70)]


def _diagonal(*parts):
    first, *rest = parts
    return first.concat(*rest, how="diagonal")


def _eager_piv(rows):
    return DataFrame(
        {"k": [r[0] for r in rows], "on": [r[1] for r in rows], "w": [r[2] for r in rows]}
    ).pivot("k", "on", "w")


def _eager_plain():
    return DataFrame({"k": [1, 2, 3], "v": [10, 20, 30]})


def _eager_pj(rows):
    return _eager_plain().join(_eager_piv(rows), on="k")


_WINDOWS = {
    "head1": (lambda f: f.head(1), lambda r: r[:1]),
    "head3": (lambda f: f.head(3), lambda r: r[:3]),
    "slice_2_1": (lambda f: f.slice(2, 1), lambda r: r[2:3]),
    "slice_1_4": (lambda f: f.slice(1, 4), lambda r: r[1:5]),
    "tail1": (lambda f: f.tail(1), lambda r: r[-1:]),
    "tail2": (lambda f: f.tail(2), lambda r: r[-2:]),
    "tail4": (lambda f: f.tail(4), lambda r: r[-4:]),
    "tail9": (lambda f: f.tail(9), lambda r: r[-9:]),
    "tail0": (lambda f: f.tail(0), lambda r: []),
}

_DIAGONAL_SHAPES = {
    "piv-concat-plain": (
        lambda: _piv(_PA).concat(_plain()),
        lambda: _diagonal(_eager_piv(_PA), _eager_plain()),
    ),
    "plain-concat-piv": (
        lambda: _plain().concat(_piv(_PA)),
        lambda: _diagonal(_eager_plain(), _eager_piv(_PA)),
    ),
    "piv-concat-piv": (
        lambda: _piv(_PA).concat(_piv(_PC)),
        lambda: _diagonal(_eager_piv(_PA), _eager_piv(_PC)),
    ),
    "pj-concat-pj": (
        lambda: _pj(_PA).concat(_pj(_PB)),
        lambda: _diagonal(_eager_pj(_PA), _eager_pj(_PB)),
    ),
    "three-way": (
        lambda: _plain().concat(_pj(_PA)).concat(_pj(_PB)),
        lambda: _diagonal(_eager_plain(), _eager_pj(_PA), _eager_pj(_PB)),
    ),
}


@pytest.mark.parametrize("window", sorted(_WINDOWS))
@pytest.mark.parametrize("shape", sorted(_DIAGONAL_SHAPES))
def test_a_window_over_a_diagonal_concat_is_the_window_of_the_union(shape, window):
    # K1: each kept batch keeps its own names, the result is the diagonal union.
    lazy_shape, eager_shape = _DIAGONAL_SHAPES[shape]
    cut, rows_of = _WINDOWS[window]
    whole_names, whole_rows = _two(lazy_shape())
    eager = eager_shape()
    assert whole_names == list(eager.columns)
    assert whole_rows == eager.to_dicts()
    names, rows = _two(cut(lazy_shape()))
    want = rows_of(eager.to_dicts())
    assert rows == want
    if want:
        # A window keeps the columns its rows have, in the union's order.
        assert names == whole_names


def _window_of_diagonal_union():
    return _piv(_PA).concat(_plain())


def test_a_tail_over_a_pivot_concat_has_no_value_under_another_name():
    names, rows = _two(_window_of_diagonal_union().tail(2))
    assert names == ["k", "a", "v"]
    assert rows == [{"k": 2, "a": None, "v": 20}, {"k": 3, "a": None, "v": 30}]


def test_a_window_over_two_pivots_of_other_values_keeps_both_names():
    names, rows = _two(_piv(_PA).concat(_piv(_PB)).tail(2))
    assert names == ["k", "a", "b"]
    assert rows == [{"k": 3, "a": 7, "b": None}, {"k": 2, "a": None, "b": 10}]


def _clash_plan():
    first = _pj([(1, "a", 5)])
    second = _plain().join(_piv([(2, "c", 1)]), on="k")
    return first.concat(second).join(_piv([(2, "a", 99)]), on="k", how="left")


def test_a_packed_right_name_that_clashes_in_some_rows_only_is_the_eager_join():
    # K2, round 33: the join of the collected inputs, as eager gives it.
    first = _pj([(1, "a", 5)])
    second = _plain().join(_piv([(2, "c", 1)]), on="k")
    right = _piv([(2, "a", 99)])
    _agrees(
        _clash_plan(),
        lambda: _union_of(first, second).join(right.collect(), on="k", how="left"),
    )


def test_a_packed_right_name_that_clashes_everywhere_takes_the_suffix():
    left = _plain().join(_piv([(1, "a", 5)]), on="k")
    plan = _plain().join(left.join(_piv([(2, "a", 99)]), on="k", how="left"), on="k")
    names, _ = _two(plan)
    assert "a" in names
    right = _eager_plain().join(
        _eager_pj([(1, "a", 5)]).join(_eager_piv([(2, "a", 99)]), on="k", how="left"),
        on="k",
    )
    assert names == list(right.columns)


def test_a_concat_of_a_typed_all_null_column_and_a_column_of_another_type_is_the_eager_union():
    # K3: the declared type of an all-null column counts.
    ints = _piv([(1, "a", 5)])
    text = _lz({"k": [2], "on": ["a"], "w": [None]}).cast({"w": "string"}).pivot("k", "on", "w")
    for left, right in ((ints, text), (text, ints)):
        _agrees(left.concat(right), lambda: _union_of(left, right))  # noqa: B023


def test_a_concat_of_two_all_null_columns_of_one_type_is_fine():
    text = _lz({"k": [2], "on": ["a"], "w": [None]}).cast({"w": "string"}).pivot("k", "on", "w")
    names, rows = _two(text.concat(text))
    assert names == ["k", "a"]
    assert rows == [{"k": 2, "a": None}, {"k": 2, "a": None}]


_CARRY = {
    "rename": (lambda f: f.rename({"a": "q"}), lambda e: e.rename({"a": "q"})),
    "drop": (lambda f: f.drop("a"), lambda e: e.drop("a")),
    "join": (
        lambda f: _plain2().join(f, on="k"),
        lambda e: DataFrame({"k": [1, 2], "w": [7, 8]}).join(e, on="k"),
    ),
    "join_left": (
        lambda f: _plain2().join(f, on="k", how="left"),
        lambda e: DataFrame({"k": [1, 2], "w": [7, 8]}).join(e, on="k", how="left"),
    ),
    "join_outer": (
        lambda f: _plain2().join(f, on="k", how="outer"),
        lambda e: DataFrame({"k": [1, 2], "w": [7, 8]}).join(e, on="k", how="outer"),
    ),
    "join_right_side": (
        lambda f: f.join(_plain2(), on="k", how="left"),
        lambda e: e.join(DataFrame({"k": [1, 2], "w": [7, 8]}), on="k", how="left"),
    ),
}


@pytest.mark.parametrize("op", sorted(_CARRY))
def test_a_plain_plan_concat_a_pivot_carries_its_names_through_ops(op):
    # K4: the names the pivot adds reach a rename, a drop and a join.
    on_plan, on_frame = _CARRY[op]
    lazy_in = _plain().concat(_piv(_PA))
    eager_in = _diagonal(_eager_plain(), _eager_piv(_PA))
    names, rows = _two(on_plan(lazy_in))
    want = on_frame(eager_in)
    assert names == list(want.columns)
    assert rows == want.to_dicts()


def test_an_empty_filter_over_a_plain_concat_pivot_keeps_the_column_names():
    names, rows = _two(_plain().concat(_piv(_PA)).filter(col("k") > 100))
    assert rows == []
    assert names == ["k", "v", "a"]


def test_a_dict_rename_and_a_drop_of_a_packed_column_after_a_pivot_join():
    names, rows = _two(_pj(_PA).rename({"a": "q"}))
    want = _eager_pj(_PA).rename({"a": "q"})
    assert (names, rows) == (list(want.columns), want.to_dicts())
    names, rows = _two(_pj(_PA).drop("a"))
    want = _eager_pj(_PA).drop("a")
    assert (names, rows) == (list(want.columns), want.to_dicts())


@pytest.mark.parametrize(
    "shape,want",
    [
        ("pivot", True),
        ("plain.concat(pivot)", True),
        ("pivot join", True),
        ("pivot join, then select", False),
        ("semi join", False),
        ("anti join", False),
        ("group_by agg", False),
        ("group_by agg, no output name", True),
        ("group_by agg of every column", True),
        ("plain", False),
    ],
)
def test_has_undeclared_columns_is_true_when_the_output_can_hold_a_column_not_in_the_schema(
    shape, want
):
    # K5.
    plans = {
        "pivot": lambda: _piv(_PA),
        "plain.concat(pivot)": lambda: _plain().concat(_piv(_PA)),
        "pivot join": lambda: _pj(_PA),
        "pivot join, then select": lambda: _pj(_PA).select("k", "v"),
        "semi join": lambda: _plain().join(_pj(_PA), on="k", how="semi"),
        "anti join": lambda: _plain().join(_pj(_PA), on="k", how="anti"),
        "group_by agg": lambda: _pj(_PA).group_by("k").agg(v=("v", "sum")),
        "group_by agg, no output name": lambda: _pj(_PA).group_by("k").agg(col("v").sum()),
        "group_by agg of every column": lambda: _pj(_PA).group_by("k").agg("sum"),
        "plain": _plain,
    }
    assert plans[shape]().has_undeclared_columns() is want


@pytest.mark.parametrize(
    "build,want",
    [
        (
            lambda: _pj(_PA).select("k", "v"),
            [{"p": 1, "q": 10}, {"p": 3, "q": 30}],
        ),
        (
            lambda: _plain().join(_pj(_PA), on="k", how="semi"),
            [{"p": 1, "q": 10}, {"p": 3, "q": 30}],
        ),
        (
            lambda: _plain().join(_pj(_PA), on="k", how="anti"),
            [{"p": 2, "q": 20}],
        ),
        (
            lambda: _pj(_PA).group_by("k").agg(v=("v", "sum")),
            [{"p": 1, "q": 10}, {"p": 3, "q": 30}],
        ),
    ],
)
def test_a_name_list_rename_works_again_after_an_op_that_names_its_whole_output(build, want):
    names, rows = _two(build().rename(["p", "q"]))
    assert names == ["p", "q"]
    assert sorted(rows, key=lambda r: r["p"]) == want


def test_a_join_of_a_plain_plan_over_a_pivot_join_puts_the_right_statics_first():
    # K6: [k, v, a, a_right], as the join of the collected inputs gives.
    plain_a = _lz({"k": [1, 2], "a": [111, 222]})
    names, rows = _two(_plain().join(plain_a.join(_piv([(1, "a", 5)]), on="k"), on="k"))
    eager = _eager_plain().join(
        DataFrame({"k": [1, 2], "a": [111, 222]}).join(_eager_piv([(1, "a", 5)]), on="k"),
        on="k",
    )
    assert names == list(eager.columns) == ["k", "v", "a", "a_right"]
    assert rows == eager.to_dicts()


def test_a_dict_rename_of_a_pivot_join_puts_the_packed_name_after_the_statics():
    renamed = _pj([(1, "a", 5)]).rename({"k": "x", "v": "y", "a": "z"})
    names, rows = _two(_plain().join(renamed, left_on="k", right_on="x"))
    eager = _eager_plain().join(
        _eager_pj([(1, "a", 5)]).rename({"k": "x", "v": "y", "a": "z"}),
        left_on="k",
        right_on="x",
    )
    assert names == list(eager.columns)
    assert names.index("z") > names.index("y") > names.index("x")
    assert rows == eager.to_dicts()


def test_a_name_list_rename_with_the_wrong_count_says_the_count_differs():
    # K7: the message fits a plan whose columns are known.
    plain = _plain2().concat(_plain2())
    with pytest.raises(Exception, match=r"name count must match columns \(1 names for 2 columns\)"):
        plain.rename(["x"])
    with pytest.raises(Exception, match="name count must match columns"):
        _plain2().rename(["x"]).collect()
    # A plan that names columns by its data keeps its own message.
    with pytest.raises(Exception, match="needs a known column list"):
        _piv(_PA).rename(["x"])
    with pytest.raises(Exception, match="needs a known column list"):
        _plain().concat(_piv(_PA)).rename(["x"])


def _shape_builders():
    return {
        "pivot": (lambda: _piv(_PA), lambda: _eager_piv(_PA), "a"),
        "dummies": (
            lambda: _lz({"k": [1, 3], "on": ["a", "a"], "w": [5, 7]}).to_dummies("on"),
            lambda: DataFrame({"k": [1, 3], "on": ["a", "a"], "w": [5, 7]}).to_dummies("on"),
            "on_a",
        ),
        "pivot-join": (lambda: _pj(_PA), lambda: _eager_pj(_PA), "a"),
        "pj-concat-pj": (
            lambda: _pj(_PA).concat(_pj(_PB)),
            lambda: _diagonal(_eager_pj(_PA), _eager_pj(_PB)),
            "a",
        ),
        "plain-concat-pj": (
            lambda: _plain().concat(_pj(_PA)),
            lambda: _diagonal(_eager_plain(), _eager_pj(_PA)),
            "a",
        ),
        "pj-concat-plain": (
            lambda: _pj(_PA).concat(_plain()),
            lambda: _diagonal(_eager_pj(_PA), _eager_plain()),
            "a",
        ),
        "piv-concat-piv": (
            lambda: _piv(_PA).concat(_piv(_PC)),
            lambda: _diagonal(_eager_piv(_PA), _eager_piv(_PC)),
            "a",
        ),
        "plain-concat-piv": (
            lambda: _plain().concat(_piv(_PA)),
            lambda: _diagonal(_eager_plain(), _eager_piv(_PA)),
            "a",
        ),
        "piv-concat-plain": (
            lambda: _piv(_PA).concat(_plain()),
            lambda: _diagonal(_eager_piv(_PA), _eager_plain()),
            "a",
        ),
        "three-way": (
            lambda: _plain().concat(_pj(_PA)).concat(_pj(_PB)),
            lambda: _diagonal(_eager_plain(), _eager_pj(_PA), _eager_pj(_PB)),
            "a",
        ),
        "join-right-join": (
            lambda: _plain().join(_pj(_PB), on="k", how="left"),
            lambda: _eager_plain().join(_eager_pj(_PB), on="k", how="left"),
            "b",
        ),
        "join-right-concat": (
            lambda: _plain().join(_piv(_PA).concat(_piv(_PB)), on="k", how="left"),
            lambda: _eager_plain().join(
                _diagonal(_eager_piv(_PA), _eager_piv(_PB)), on="k", how="left"
            ),
            "a",
        ),
        "join-over-concat": (
            lambda: _plain().concat(_pj(_PA)).join(_plain2(), on="k", how="left"),
            lambda: _diagonal(_eager_plain(), _eager_pj(_PA)).join(
                DataFrame({"k": [1, 2], "w": [7, 8]}), on="k", how="left"
            ),
            "a",
        ),
    }


def _alternate(count):
    return Series([i % 2 == 0 for i in range(count)])


def _row_count(frame):
    return len((frame.collect() if hasattr(frame, "collect") else frame).to_dicts())


def _span_lazy():
    return _lz({"k": [1, 2, 3], "lo": [0, 1, 2], "hi": [5, 5, 5]})


def _span_eager():
    return DataFrame({"k": [1, 2, 3], "lo": [0, 1, 2], "hi": [5, 5, 5]})


def _right_lazy():
    return _lz({"k": [1, 2, 9], "z": [100, 200, 900]})


def _right_eager():
    return DataFrame({"k": [1, 2, 9], "z": [100, 200, 900]})


# A right side that clashes with a static column (v) and with a packed one (a).
def _clash_lazy():
    return _lz({"k": [1, 2, 9], "v": [1, 2, 3], "a": [7, 8, 9]})


def _clash_eager():
    return DataFrame({"k": [1, 2, 9], "v": [1, 2, 3], "a": [7, 8, 9]})


_MATRIX_OPS = {
    "head2": (lambda f, p: f.head(2), lambda f, p: f.head(2)),
    "head1": (lambda f, p: f.head(1), lambda f, p: f.head(1)),
    "tail2": (lambda f, p: f.tail(2), lambda f, p: f.tail(2)),
    "tail5": (lambda f, p: f.tail(5), lambda f, p: f.tail(5)),
    "slice": (lambda f, p: f.slice(1, 2), lambda f, p: f.slice(1, 2)),
    "slice_mid": (lambda f, p: f.slice(2, 2), lambda f, p: f.slice(2, 2)),
    "sort": (lambda f, p: f.sort("k"), lambda f, p: f.sort("k")),
    "filter": (lambda f, p: f.filter(col("k") > 1), lambda f, p: f.filter(f["k"] > 1)),
    "empty_filter": (lambda f, p: f.filter(col("k") > 99), lambda f, p: f.filter(f["k"] > 99)),
    "drop": (lambda f, p: f.drop(p), lambda f, p: f.drop(p)),
    "rename": (lambda f, p: f.rename({p: "q"}), lambda f, p: f.rename({p: "q"})),
    "select": (lambda f, p: f.select("k"), lambda f, p: f.select("k")),
    "join_left": (
        lambda f, p: f.join(_right_lazy(), on="k", how="left"),
        lambda f, p: f.join(_right_eager(), on="k", how="left"),
    ),
    "join_inner": (
        lambda f, p: f.join(_right_lazy(), on="k", how="inner"),
        lambda f, p: f.join(_right_eager(), on="k", how="inner"),
    ),
    "join_outer": (
        lambda f, p: f.join(_right_lazy(), on="k", how="outer"),
        lambda f, p: f.join(_right_eager(), on="k", how="outer"),
    ),
    "group_count": (lambda f, p: f.group_by("k").count(), lambda f, p: f.group_by("k").count()),
    # Round 32: every op that reads all the columns or drops rows.
    "tail0": (lambda f, p: f.tail(0), lambda f, p: f.tail(0)),
    "filter_mask": (
        lambda f, p: f.filter_mask(_alternate(_row_count(f))),
        lambda f, p: f.filter(_alternate(_row_count(f))),
    ),
    "shift": (lambda f, p: f.shift(1), lambda f, p: f.shift(1)),
    "shift_back": (lambda f, p: f.shift(-1), lambda f, p: f.shift(-1)),
    "gather_every": (lambda f, p: f.gather_every(2), lambda f, p: f.gather_every(2)),
    "sum": (lambda f, p: f.sum(), lambda f, p: f.sum()),
    "max": (lambda f, p: f.max(), lambda f, p: f.max()),
    "min": (lambda f, p: f.min(), lambda f, p: f.min()),
    "mean": (lambda f, p: f.mean(), lambda f, p: f.mean()),
    "count": (lambda f, p: f.count(), lambda f, p: f.count()),
    "null_count": (lambda f, p: f.null_count(), lambda f, p: f.null_count()),
    "describe": (lambda f, p: f.describe(), lambda f, p: f.describe()),
    "unique": (lambda f, p: f.unique(), lambda f, p: f.unique()),
    "cast_all": (lambda f, p: f.cast("float64"), lambda f, p: f.cast("float64")),
    "window": (
        lambda f, p: f.window([], ["k"], [("row_number", "rn")]),
        lambda f, p: f.window([], ["k"], [("row_number", "rn")]),
    ),
    "gap_fill": (
        lambda f, p: f.gap_fill([], "k", 1, "v", "none"),
        lambda f, p: f.gap_fill([], "k", 1, "v", "none"),
    ),
    "asof": (
        lambda f, p: f.asof(_span_lazy(), "k"),
        lambda f, p: f.asof(_span_eager(), "k"),
    ),
    "interval": (
        lambda f, p: f.interval(_span_lazy(), "k", "lo", "hi"),
        lambda f, p: f.interval(_span_eager(), "k", "lo", "hi"),
    ),
    "compare_agg": (
        lambda f, p: f.compare_agg(_plain(), "k"),
        lambda f, p: f.compare_agg(_eager_plain(), "k"),
    ),
    "group_transform": (
        lambda f, p: f.group_by("k").transform("sum"),
        lambda f, p: f.group_by("k").transform("sum"),
    ),
    "with_column_cum": (
        lambda f, p: f.with_column("q", col("k").cum_sum()),
        lambda f, p: f.with_column("q", f["k"].cum_sum()),
    ),
    # Round 33: the rest of the ops a plan can take after one.
    "head0": (lambda f, p: f.head(0), lambda f, p: f.head(0)),
    "slice00": (lambda f, p: f.slice(0, 0), lambda f, p: f.slice(0, 0)),
    "drop_duplicates": (lambda f, p: f.drop_duplicates(), lambda f, p: f.drop_duplicates()),
    "unique_k": (lambda f, p: f.unique("k"), lambda f, p: f.unique("k")),
    "head_by": (lambda f, p: f.head_by("k", 1), lambda f, p: f.group_by("k").head(1)),
    "head_by0": (lambda f, p: f.head_by("k", 0), lambda f, p: f.group_by("k").head(0)),
    "sample": (lambda f, p: f.sample(2, seed=3), lambda f, p: f.sample(2, seed=3)),
    "cast_map": (
        lambda f, p: f.cast({"k": "float64"}),
        lambda f, p: f.cast({"k": "float64"}),
    ),
    "join_semi": (
        lambda f, p: f.join(_clash_lazy(), on="k", how="semi"),
        lambda f, p: f.join(_clash_eager(), on="k", how="semi"),
    ),
    "join_anti": (
        lambda f, p: f.join(_clash_lazy(), on="k", how="anti"),
        lambda f, p: f.join(_clash_eager(), on="k", how="anti"),
    ),
    "join_static_and_packed_clash": (
        lambda f, p: f.join(_clash_lazy(), on="k", how="left"),
        lambda f, p: f.join(_clash_eager(), on="k", how="left"),
    ),
    "join_clash_inner": (
        lambda f, p: f.join(_clash_lazy(), on="k", how="inner"),
        lambda f, p: f.join(_clash_eager(), on="k", how="inner"),
    ),
    "concat_plain": (
        lambda f, p: f.concat(_plain()),
        lambda f, p: f.concat(_eager_plain(), how="diagonal"),
    ),
    "group_agg": (
        lambda f, p: f.group_by("k").agg(col("k").count()),
        lambda f, p: f.group_by("k").agg(col("k").count()),
    ),
}


def _outcome(run):
    try:
        out = run()
        return ("ok", list(out.columns), repr(out.to_dicts()), [str(d) for d in out.dtypes])
    except Exception as e:  # noqa: BLE001
        return ("err", str(e))


BUDGET_ERROR = "collect() first or raise the budget"


def _agrees(plan, want, batches=(0, 1, 4096)):
    """The plan collects, at each batch size and twice, to what `want` runs to:
    the same names in the same order, values and dtypes, or both raise."""
    expected = _outcome(want)
    for batch in batches:
        for _ in range(2):
            got = _outcome(lambda: plan.collect(batch))  # noqa: B023
            if expected[0] == "err":
                assert got[0] == "err", got
            else:
                assert got == expected, (batch, got, expected)


def _union_of(*parts):
    """The eager union of the collected plans."""
    first, *rest = [p.collect() for p in parts]
    return first.concat(*rest, how="diagonal")


def _op_over(shape, op, budget=None):
    lazy_build, eager_build, packed = _shape_builders()[shape]
    on_lazy, on_eager = _MATRIX_OPS[op]
    want = _outcome(lambda: on_eager(eager_build(), packed))
    start = lazy_build()
    if budget is not None:
        start = start.memory_budget(budget)
    try:
        return want, on_lazy(start, packed)
    except Exception as e:  # noqa: BLE001
        return want, e


@pytest.mark.parametrize("batch", [0, 1, 4096])
@pytest.mark.parametrize("op", sorted(_MATRIX_OPS))
@pytest.mark.parametrize("shape", sorted(_shape_builders()))
def test_an_op_over_a_plan_named_by_its_data_is_the_op_on_the_collected_inputs(shape, op, batch):
    # Round 33: names, order, values and dtypes of the op on the collected
    # inputs, or both raise; never a refusal the eager op does not make.
    want, plan = _op_over(shape, op)
    if isinstance(plan, Exception):
        assert want[0] == "err", (str(plan), want)
        return
    first = _outcome(lambda: plan.collect(batch))
    second = _outcome(lambda: plan.collect(batch))
    assert first == second
    if want[0] == "err":
        assert first[0] == "err"
    else:
        assert first == want


@pytest.mark.parametrize("op", sorted(_MATRIX_OPS))
@pytest.mark.parametrize("shape", sorted(_shape_builders()))
def test_an_op_over_a_plan_named_by_its_data_under_a_budget_of_one_byte(shape, op):
    # An op that needs the whole input runs on the frame the plan before it
    # collects to, which has to fit the budget: it gives the op's result or
    # says so; it never gives a part of it.
    want, plan = _op_over(shape, op, budget=1)
    if isinstance(plan, Exception):
        assert want[0] == "err" or BUDGET_ERROR in str(plan), (str(plan), want)
        return
    got = _outcome(plan.collect)
    if got[0] == "err" and BUDGET_ERROR in got[1]:
        return
    if want[0] == "err":
        assert got[0] == "err"
        return
    assert got[0] == "ok", got
    # A join that spills hands its rows out in no particular order.
    ordered = not any(m in shape for m in ("join", "pj", "three-way"))
    assert got[1] == want[1] and got[3] == want[3], (got, want)
    if ordered:
        assert got == want


def test_a_plain_plan_concat_dummies_carries_the_dummy_names_through_a_rename_and_a_join():
    def dummies():
        return _lz({"k": [1, 3], "on": ["a", "a"]}).to_dummies("on")

    def eager_dummies():
        return DataFrame({"k": [1, 3], "on": ["a", "a"]}).to_dummies("on")

    lazy_in = _plain().concat(dummies())
    eager_in = _diagonal(_eager_plain(), eager_dummies())
    names, rows = _two(lazy_in.rename({"on_a": "q"}))
    want = eager_in.rename({"on_a": "q"})
    assert (names, rows) == (list(want.columns), want.to_dicts())
    names, rows = _two(_plain2().join(lazy_in, on="k", how="left"))
    want = DataFrame({"k": [1, 2], "w": [7, 8]}).join(eager_in, on="k", how="left")
    assert (names, rows) == (list(want.columns), want.to_dicts())


# -- round 32: tail(0), row-dropping cursors, types, order, whole-frame ops --


def _diag_plain_pivot():
    return _plain().concat(_piv(_PA))


def test_tail_zero_keeps_the_names_of_the_union_as_head_zero_and_slice_do():
    shapes = {
        "plain.concat(pivot)": (
            _diag_plain_pivot,
            _diagonal(_eager_plain(), _eager_piv(_PA)),
        ),
        "pivot.concat(plain)": (
            lambda: _piv(_PA).concat(_plain()),
            _diagonal(_eager_piv(_PA), _eager_plain()),
        ),
        "pivot.concat(pivot)": (
            lambda: _piv(_PA).concat(_piv(_PB)),
            _diagonal(_eager_piv(_PA), _eager_piv(_PB)),
        ),
        "pivot": (lambda: _piv(_PA), _eager_piv(_PA)),
    }
    for build, eager in shapes.values():
        want = list(eager.tail(0).columns)
        assert want
        for plan in (build().tail(0), build().head(0), build().slice(0, 0)):
            names, rows = _two(plan)
            assert (names, rows) == (want, [])


def test_filter_mask_that_keeps_only_the_plain_row_keeps_the_packed_names():
    plan = _diag_plain_pivot()
    rows = plan.collect().to_dicts()
    keep = Series([i == 0 for i in range(len(rows))])
    names, got = _two(plan.filter_mask(keep))
    want = _diagonal(_eager_plain(), _eager_piv(_PA)).filter(keep)
    assert names == ["k", "v", "a"]
    assert (names, got) == (list(want.columns), want.to_dicts())
    assert got == [{"k": 1, "v": 10, "a": None}]


def test_filter_mask_that_keeps_only_the_packed_rows_keeps_the_static_names():
    plan = _diag_plain_pivot()
    count = len(plan.collect().to_dicts())
    keep = Series([i >= 3 for i in range(count)])
    names, got = _two(plan.filter_mask(keep))
    want = _diagonal(_eager_plain(), _eager_piv(_PA)).filter(keep)
    assert (names, got) == (list(want.columns), want.to_dicts())
    assert names == ["k", "v", "a"]


_DROPPERS = {
    "unique_k": lambda f: f.unique("k"),
    "drop_duplicates_k": lambda f: f.drop_duplicates(subset=["k"]),
    "head_by": lambda f: f.head_by("k", 1),
}


@pytest.mark.parametrize("op", sorted(_DROPPERS))
def test_an_op_that_keeps_one_row_per_key_keeps_the_names_of_the_rows_it_dropped(op):
    # The rows of the pivot part repeat keys of the plain part, so every one of
    # them goes; their column is still in the result, as null.
    pivot = _piv([(1, "a", 5), (2, "a", 6)])
    plan = _lz({"k": [1, 2], "v": [10, 20]}).concat(pivot)
    names, rows = _two(_DROPPERS[op](plan))
    assert names == ["k", "v", "a"]
    assert rows == [{"k": 1, "v": 10, "a": None}, {"k": 2, "v": 20, "a": None}]


def test_a_head_by_that_drops_nothing_of_a_layout_adds_no_empty_rows():
    pivot = _piv([(3, "a", 5), (4, "a", 6)])
    plan = _lz({"k": [1, 2], "v": [10, 20]}).concat(pivot)
    names, rows = _two(plan.head_by("k", 1))
    assert names == ["k", "v", "a"]
    assert len(rows) == 4


def _typed_pivot(key, name, value, dtype):
    return (
        DataFrame({"k": [key], "on": [name], "w": [value]})
        .cast({"w": dtype})
        .lazy()
        .pivot("k", "on", "w")
    )


def test_a_typed_all_null_static_column_and_a_packed_column_of_another_type_is_the_eager_union():
    text = DataFrame({"k": [1], "a": [None]}).cast({"a": "string"}).lazy()
    ints = _typed_pivot(2, "a", 5, "int64")
    for left, right in ((text, ints), (ints, text)):
        _agrees(left.concat(right), lambda: _union_of(left, right))  # noqa: B023


def test_a_zero_row_pivot_of_one_type_and_a_pivot_of_another_type_is_the_eager_union():
    ints = _typed_pivot(1, "a", 5, "int64")
    empty = _typed_pivot(1, "a", None, "string").head(0)
    for left, right in ((ints, empty), (empty, ints)):
        _agrees(left.concat(right), lambda: _union_of(left, right))  # noqa: B023


def test_a_placeholder_static_column_of_no_type_takes_the_type_of_the_packed_one():
    plain = DataFrame({"k": [1], "a": [None]}).cast({"a": "int64"}).lazy()
    names, rows = _two(plain.concat(_typed_pivot(2, "a", 5, "int64")))
    assert names == ["k", "a"]
    assert rows == [{"k": 1, "a": None}, {"k": 2, "a": 5}]


_LY = [(1, "y", 7), (2, "y", 8)]
_RP = [(1, "a", 50), (2, "a", 60), (3, "b", 70), (1, "b", 80)]
_CP = [(1, "c", 5), (3, "c", 6)]
_U = {"k": [1, 2, 3], "u": [1, 2, 3]}
_T = {"k": [1, 2, 3], "t": [4, 5, 6]}


def _right_join(rows, extra=_U):
    return _lz(extra).join(_piv(rows), on="k")


def _eager_right_join(rows, extra=_U):
    return DataFrame(extra).join(_eager_piv(rows), on="k")


_ORDER_CASES = {
    "join twice": (
        lambda how: _pj(_LY).join(_right_join(_RP), on="k", how=how),
        lambda how: _eager_pj(_LY).join(_eager_right_join(_RP), on="k", how=how),
    ),
    "join twice with a clash": (
        lambda how: _pj(_RP).join(_right_join(_RP), on="k", how=how),
        lambda how: _eager_pj(_RP).join(_eager_right_join(_RP), on="k", how=how),
    ),
    "three joins": (
        lambda how: (
            _pj(_LY)
            .join(_right_join(_RP), on="k", how=how)
            .join(_right_join(_CP, _T), on="k", how=how)
        ),
        lambda how: (
            _eager_pj(_LY)
            .join(_eager_right_join(_RP), on="k", how=how)
            .join(_eager_right_join(_CP, _T), on="k", how=how)
        ),
    ),
    "a column added between": (
        lambda how: _pj(_LY).with_column("q", col("k") + 1).join(_right_join(_RP), on="k", how=how),
        lambda how: (lambda f: f.with_column("q", f["k"] + 1))(_eager_pj(_LY)).join(
            _eager_right_join(_RP), on="k", how=how
        ),
    ),
    "a rename between": (
        lambda how: _pj(_LY).rename({"y": "yy"}).join(_right_join(_RP), on="k", how=how),
        lambda how: (
            _eager_pj(_LY).rename({"y": "yy"}).join(_eager_right_join(_RP), on="k", how=how)
        ),
    ),
    "a rename after": (
        lambda how: _pj(_LY).join(_right_join(_RP), on="k", how=how).rename({"a": "aa"}),
        lambda how: (
            _eager_pj(_LY).join(_eager_right_join(_RP), on="k", how=how).rename({"a": "aa"})
        ),
    ),
    "a drop after": (
        lambda how: _pj(_LY).join(_right_join(_RP), on="k", how=how).drop("y"),
        lambda how: _eager_pj(_LY).join(_eager_right_join(_RP), on="k", how=how).drop("y"),
    ),
    "a plain join after": (
        lambda how: _pj(_LY).join(_lz(_T), on="k", how=how),
        lambda how: _eager_pj(_LY).join(DataFrame(_T), on="k", how=how),
    ),
    "plain concat pivot then pivot join": (
        lambda how: _plain().concat(_piv(_LY)).join(_piv(_RP), on="k", how=how),
        lambda how: _diagonal(_eager_plain(), _eager_piv(_LY)).join(
            _eager_piv(_RP), on="k", how=how
        ),
    ),
    "plain concat pivot then join of a join": (
        lambda how: _plain().concat(_piv(_LY)).join(_right_join(_RP), on="k", how=how),
        lambda how: _diagonal(_eager_plain(), _eager_piv(_LY)).join(
            _eager_right_join(_RP), on="k", how=how
        ),
    ),
}


@pytest.mark.parametrize("how", ["left", "inner"])
@pytest.mark.parametrize("case", sorted(_ORDER_CASES))
def test_a_join_over_a_plan_that_holds_packed_names_puts_the_columns_in_the_eager_order(case, how):
    lazy, eager = _ORDER_CASES[case]
    names, rows = _two(lazy(how))
    want = eager(how)
    assert names == list(want.columns)
    assert sorted(map(_key, rows)) == sorted(map(_key, want.to_dicts()))


def test_the_columns_of_a_join_of_a_join_come_in_the_order_left_statics_then_right_statics_then_right_packed():
    names, _ = _two(_ORDER_CASES["join twice"][0]("left"))
    assert names == ["k", "v", "y", "u", "a", "b"]
    names, _ = _two(_ORDER_CASES["join twice with a clash"][0]("left"))
    assert names == ["k", "v", "a", "b", "u", "a_right", "b_right"]
    names, _ = _two(_ORDER_CASES["plain concat pivot then pivot join"][0]("left"))
    assert names == ["k", "v", "y", "a", "b"]


def test_a_concat_after_a_pivot_join_keeps_the_order_the_parts_bring_their_columns_in():
    names, _ = _two(_pj(_PA).concat(_pj(_PB)))
    assert names == ["k", "v", "a", "b"]


def test_unique_of_a_pivot_plan_is_the_unique_of_its_collected_input():
    for lazy, eager in (
        (_piv(_PA), _eager_piv(_PA)),
        (_piv(_PA).concat(_piv(_PB)), _diagonal(_eager_piv(_PA), _eager_piv(_PB))),
        (_piv(_PA).concat(_piv(_PA)), _diagonal(_eager_piv(_PA), _eager_piv(_PA))),
    ):
        names, rows = _two(lazy.unique())
        want = eager.unique()
        assert (names, rows) == (list(want.columns), want.to_dicts())


def test_a_group_by_of_a_pivot_plan_is_the_group_by_of_its_collected_input():
    plan = _piv(_PA)
    _agrees(plan.group_by("k").count(), lambda: plan.collect().group_by("k").count())
    _agrees(plan.group_by("k").sum(), lambda: plan.collect().group_by("k").sum())
    _agrees(
        plan.group_by("k", "sum:a:total"),
        lambda: plan.collect().group_by("k", "sum:a:total"),
    )


_WHOLE_FRAME = {
    "shift": lambda f: f.shift(1),
    "shift_back": lambda f: f.shift(-1),
    "gather_every": lambda f: f.gather_every(2),
    "sum": lambda f: f.sum(),
    "max": lambda f: f.max(),
    "min": lambda f: f.min(),
    "mean": lambda f: f.mean(),
    "count": lambda f: f.count(),
    "null_count": lambda f: f.null_count(),
    "cast_all": lambda f: f.cast("float64"),
    "group_transform": lambda f: f.group_by("k").transform("sum"),
}

_PACKED_SHAPES = {
    "pivot": lambda: _piv(_PA),
    "pivot.concat(plain)": lambda: _piv(_PA).concat(_plain()),
    "pivot.concat(pivot)": lambda: _piv(_PA).concat(_piv(_PB)),
    "plain.concat(pivot)": lambda: _plain().concat(_piv(_PA)),
    "plain.join(pivot)": lambda: _pj(_PA),
}


@pytest.mark.parametrize("shape", sorted(_PACKED_SHAPES))
@pytest.mark.parametrize("op", sorted(_WHOLE_FRAME))
def test_an_op_that_reads_every_column_is_the_op_of_the_collected_plan(shape, op):
    # Round 33: no refusal; the op runs on the frame the plan collects to.
    plan = _PACKED_SHAPES[shape]()
    _agrees(_WHOLE_FRAME[op](plan), lambda: _WHOLE_FRAME[op](plan.collect()))


def _compared(frame):
    plain = _plain() if hasattr(frame, "collect") else _eager_plain()
    return frame.compare_agg(plain, "k")


@pytest.mark.parametrize("shape", sorted(_PACKED_SHAPES))
def test_compare_agg_of_a_plan_named_by_its_data_is_the_compare_agg_of_its_collected_input(shape):
    plan = _PACKED_SHAPES[shape]()
    _agrees(_compared(plan), lambda: _compared(plan.collect()))


@pytest.mark.parametrize("op", sorted(_WHOLE_FRAME) + ["describe"])
def test_an_op_that_reads_every_column_still_works_on_a_plan_of_known_columns(op):
    plain = _plain().concat(_plain())
    eager = _diagonal(_eager_plain(), _eager_plain())
    ops = {**_WHOLE_FRAME, "describe": lambda f: f.describe()}
    want = ops[op](eager)
    got = ops[op](plain).collect()
    assert list(got.columns) == list(want.columns)
    assert got.to_dicts() == want.to_dicts()


def test_compare_agg_of_plans_of_known_columns_still_works():
    plain = _plain().concat(_plain())
    eager = _diagonal(_eager_plain(), _eager_plain())
    got = _compared(plain).collect()
    want = _compared(eager)
    assert list(got.columns) == list(want.columns)
    assert got.to_dicts() == want.to_dicts()


_DESCRIBE_SHAPES = [
    "piv",
    "dummies",
    "piv.cat(plain)",
    "plain.cat(piv)",
    "piv.cat(piv)",
    "L.join(piv)",
    "piv.cat(plain) tail",
    "plain.cat(piv).cat(piv)",
]


@pytest.mark.parametrize("shape", _DESCRIBE_SHAPES)
def test_describe_of_a_plan_named_by_its_data_is_the_describe_of_its_collected_input(shape):
    # Run in its own process: this op once crashed the interpreter.
    import json
    import subprocess
    import sys

    code = (
        "import json, sys\n"
        "from dftracer.utils import DataFrame\n"
        "A = {'k': [0, 1, 2], 'on': ['a', 'b', 'c'], 'w': [5, 6, 7]}\n"
        "B = {'k': [0, 1, 2], 'on': ['c', 'd', 'e'], 'w': [1, 2, 3]}\n"
        "piv = lambda: DataFrame(A).lazy().pivot('k', 'on', 'w')\n"
        "piv2 = lambda: DataFrame(B).lazy().pivot('k', 'on', 'w')\n"
        "pl = lambda: DataFrame({'k': [0, 1], 'v': [100, 200]}).lazy()\n"
        "L = lambda: DataFrame({'k': [0, 1, 2], 'v': [100, 200, 300]}).lazy()\n"
        "dm = lambda: DataFrame({'k': [1, 3], 'on': ['a', 'b']}).lazy().to_dummies('on')\n"
        "shapes = {\n"
        "    'piv': piv,\n"
        "    'dummies': dm,\n"
        "    'piv.cat(plain)': lambda: piv().concat(pl()),\n"
        "    'plain.cat(piv)': lambda: pl().concat(piv()),\n"
        "    'piv.cat(piv)': lambda: piv().concat(piv2()),\n"
        "    'L.join(piv)': lambda: L().join(piv(), on='k'),\n"
        "    'piv.cat(plain) tail': lambda: piv().concat(pl()).tail(3),\n"
        "    'plain.cat(piv).cat(piv)': lambda: pl().concat(piv()).concat(piv2()),\n"
        "}\n"
        "make = shapes[sys.argv[1]]\n"
        "got = make().describe().collect()\n"
        "want = make().collect().describe()\n"
        "print('RESULT' + json.dumps([list(got.columns), got.to_dicts(),"
        " list(want.columns), want.to_dicts()]))\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code, shape], capture_output=True, text=True, timeout=300
    )
    assert done.returncode == 0, done.stderr
    line = next(ln for ln in done.stdout.splitlines() if ln.startswith("RESULT"))
    got_cols, got_rows, want_cols, want_rows = json.loads(line[len("RESULT") :])
    assert got_cols == want_cols
    assert got_rows == want_rows


@pytest.mark.parametrize(
    "shape,want",
    [
        ("pivot", True),
        ("dummies", True),
        ("pivot.concat(plain)", True),
        ("plain.concat(pivot)", True),
        ("plain.join(pivot)", True),
        ("plain.join(pivot) then select", False),
        ("semi join", False),
        ("group_by agg", False),
        ("group_by agg, no output name", True),
        ("group_by agg of every column", True),
        ("plain", False),
        ("plain.concat(plain)", False),
    ],
)
def test_holds_packed_columns_is_true_only_for_columns_named_by_the_data(shape, want):
    plans = {
        "pivot": lambda: _piv(_PA),
        "dummies": lambda: _lz({"k": [1], "on": ["a"]}).to_dummies("on"),
        "pivot.concat(plain)": lambda: _piv(_PA).concat(_plain()),
        "plain.concat(pivot)": lambda: _plain().concat(_piv(_PA)),
        "plain.join(pivot)": lambda: _pj(_PA),
        "plain.join(pivot) then select": lambda: _pj(_PA).select("k", "v"),
        "semi join": lambda: _plain().join(_pj(_PA), on="k", how="semi"),
        "group_by agg": lambda: _pj(_PA).group_by("k").agg(v=("v", "sum")),
        "group_by agg, no output name": lambda: _pj(_PA).group_by("k").agg(col("v").sum()),
        "group_by agg of every column": lambda: _pj(_PA).group_by("k").agg("sum"),
        "plain": _plain,
        "plain.concat(plain)": lambda: _plain().concat(_plain()),
    }
    assert plans[shape]().holds_packed_columns() is want


def test_the_whole_frame_ops_of_a_trace_plan_with_undeclared_columns_still_run(tmp_path):
    # A source with columns beyond its schema is not a plan of packed columns:
    # the ops read the columns it declares, as before.
    import gzip

    import dftracer.utils as dftu

    path = str(tmp_path / "g.ndjson.gz")
    with gzip.open(path, "wt") as out:
        for i in range(9):
            rec = {"gtype": "func", "run": "ab", "ts": i, "v": {"p50": i}, "count": i % 7}
            out.write(json.dumps(rec) + "\n")
    plan = dftu.trace.TraceViewer(path, record_schema="genesis").duql('gtype == "func"').lazy()
    assert plan.has_undeclared_columns()
    assert not plan.holds_packed_columns()
    assert plan.sum().collect().to_dicts() == [{"ts": 36}]
    assert list(plan.null_count().collect().columns)[:3] == ["gtype", "run", "ts"]
    assert list(plan.describe().collect().columns) == ["statistic", "ts"]


# -- round 33: the findings of round 32, and the trees of plans ---------------


def _pv(name, values, start=0):
    return (
        DataFrame(
            {
                "k": list(range(start, start + len(values))),
                "on": [name] * len(values),
                "w": values,
            }
        )
        .lazy()
        .pivot("k", "on", "w")
    )


@pytest.mark.parametrize("budget", [None, 1 << 20, 4096])
def test_a_unique_of_two_pivots_keeps_each_value_under_its_name_with_and_without_a_budget(budget):
    both = _pv("a", [5] * 100).concat(_pv("b", [5] * 100, 100))
    plan = both.unique() if budget is None else both.unique().memory_budget(budget)
    want = _outcome(lambda: both.collect().unique())
    got = _outcome(lambda: plan.collect(8))
    assert got == want or (budget == 4096 and BUDGET_ERROR in got[1])


def test_a_unique_keeps_two_rows_of_one_key_that_hold_a_value_under_two_names():
    both = _pv("a", [5]).concat(_pv("b", [5]))
    _agrees(both.unique(), lambda: both.collect().unique())
    assert len(both.unique().collect().to_dicts()) == 2
    _agrees(both.drop_duplicates(), lambda: both.collect().drop_duplicates())


def test_a_describe_over_a_join_that_adds_a_column_named_statistic_is_the_eager_describe():
    left = DataFrame({"k": [0], "v": [1]}).lazy()
    right = DataFrame({"k": [0], "statistic": [1000]}).lazy()
    plan = left.join(_pv("a", [5]), on="k").join(right, on="k")
    _agrees(plan.describe(), lambda: plan.collect().describe())


def test_a_describe_of_a_pivot_with_a_nan_is_the_describe_of_the_collected_pivot():
    plan = _pv("a", [float("nan"), 1.0, 2.0])
    for batch in (0, 1, 2, 4096):
        # The frame a plan collects to depends on the batch size, so does its describe.
        _agrees(plan.describe(), lambda: plan.collect(batch).describe(), batches=(batch,))  # noqa: B023


def test_a_head_by_of_zero_keeps_the_columns_of_the_union():
    plan = DataFrame({"k": [0], "v": [1]}).lazy().concat(_pv("a", [5], 1))
    _agrees(plan.head_by("k", 0), lambda: plan.collect().group_by("k").head(0))
    assert list(plan.head_by("k", 0).collect().columns) == ["k", "v", "a"]


def _pair(data):
    return DataFrame(data).lazy(), DataFrame(data)


def _pair_pivot(rows):
    data = {"k": [r[0] for r in rows], "on": [r[1] for r in rows], "w": [r[2] for r in rows]}
    return DataFrame(data).lazy().pivot("k", "on", "w"), DataFrame(data).pivot("k", "on", "w")


def _pair_join(a, b, how="left"):
    return a[0].join(b[0], on="k", how=how), a[1].join(b[1], on="k", how=how)


def _pair_concat(a, b):
    return a[0].concat(b[0]), a[1].concat(b[1], how="diagonal")


_PKV = lambda: _pair({"k": [1, 2, 3], "v": [10, 20, 30]})  # noqa: E731
_PKT = lambda: _pair({"k": [1, 2, 3], "t": [4, 5, 6]})  # noqa: E731
_PKU = lambda: _pair({"k": [1, 2, 3], "u": [1, 2, 3]})  # noqa: E731
_PKA = lambda: _pair({"k": [2, 3], "a": [100, 200]})  # noqa: E731
_VY = lambda: _pair_pivot([(1, "y", 7), (2, "y", 8)])  # noqa: E731
_VB = lambda: _pair_pivot([(2, "b", 10)])  # noqa: E731
_VA = lambda: _pair_pivot([(1, "a", 5), (3, "a", 7)])  # noqa: E731
_VAB = lambda: _pair_pivot([(1, "a", 50), (2, "a", 60), (3, "b", 70), (1, "b", 80)])  # noqa: E731

_TREES = {
    "wrong-suffix": lambda: _pair_join(
        _pair_join(_PKT(), _pair_concat(_PKU(), _VY())),
        _pair_join(_PKT(), _VB()),
    ),
    "wrong-suffix-2": lambda: _pair_join(
        _pair_join(_PKT(), _pair_concat(_PKU(), _VY())), _pair_concat(_PKT(), _VB())
    ),
    "right-is-a-join": lambda: _pair_join(_PKV(), _pair_join(_PKT(), _VAB()), "inner"),
    "right-is-a-concat": lambda: _pair_join(_PKV(), _pair_concat(_PKT(), _VAB()), "inner"),
    "right-is-a-join-over-a-concat": lambda: _pair_join(
        _PKT(), _pair_join(_pair_concat(_PKV(), _PKV()), _VB()), "inner"
    ),
    "concat-over-join": lambda: _pair_concat(_PKT(), _pair_join(_pair_join(_PKV(), _VA()), _PKV())),
    "clash-with-a-plain-a": lambda: _pair_join(_pair_join(_PKV(), _VA()), _PKA()),
    "clash-concat": lambda: _pair_join(_pair_concat(_PKV(), _VA()), _PKA()),
    "order-5a": lambda: _pair_join(_PKT(), _pair_join(_pair_join(_PKV(), _VY()), _PKU())),
    "order-5b": lambda: _pair_concat(_PKT(), _pair_join(_pair_join(_PKV(), _VA()), _PKU())),
}

_TREE_OPS = {
    "collect": lambda f: f,
    "describe": lambda f: f.describe(),
    "head0": lambda f: f.head(0),
    "tail0": lambda f: f.tail(0),
    "slice00": lambda f: f.slice(0, 0),
    "tail1": lambda f: f.tail(1),
    "head2": lambda f: f.head(2),
    "unique": lambda f: f.unique(),
}


@pytest.mark.parametrize("op", sorted(_TREE_OPS))
@pytest.mark.parametrize("tree", sorted(_TREES))
def test_an_op_over_a_tree_of_joins_and_concats_is_the_op_on_the_collected_inputs(tree, op):
    lazy, eager = _TREES[tree]()
    _agrees(_TREE_OPS[op](lazy), lambda: _TREE_OPS[op](eager))


def test_a_describe_of_a_zero_row_plan_named_by_its_data_is_the_describe_of_the_collected_input():
    text = _lz({"k": [1, 2], "v": ["x", "y"]})
    plan = text.concat(_piv(_PA)).head(0)
    _agrees(plan.describe(), lambda: plan.collect().describe())


def _tree(depth, rng):
    leaves = ["p1", "p2", "p3", "q1", "q2", "q3", "d"]
    plain = {
        "p1": {"k": [0, 1, 2, 3], "v": [10, 20, 30, 40]},
        "p2": {"k": [1, 2, 3, 4], "u": [100, 200, 300, 400]},
        "p3": {"k": [0, 2, 3], "v": [1, 2, 3]},
    }
    longs = {
        "q1": {"k": [0, 1, 2, 3], "on": ["a", "b", "a", "c"], "w": [5, 6, 7, 8]},
        "q2": {"k": [1, 2, 3], "on": ["b", "d", "b"], "w": [50, 60, 70]},
        "q3": {"k": [0, 3], "on": ["a", "a"], "w": [9, 9]},
    }
    if depth == 0 or rng.random() < 0.35:
        name = rng.choice(leaves)
        if name in plain:
            return _pair(plain[name])
        if name in longs:
            lazy = DataFrame(longs[name]).lazy().pivot("k", "on", "w")
            return lazy, DataFrame(longs[name]).pivot("k", "on", "w")
        data = {"k": [0, 3], "g": ["x", "y"]}
        return DataFrame(data).lazy().to_dummies("g"), DataFrame(data).to_dummies("g")
    kind = rng.choice(["concat", "concat", "join"])
    a, b = _tree(depth - 1, rng), _tree(depth - 1, rng)
    how = rng.choice(["inner", "left", "outer"])
    if kind == "concat" or "k" not in a[1].columns or "k" not in b[1].columns:
        return _pair_concat(a, b)
    return _pair_join(a, b, how)


def test_a_random_tree_of_joins_and_concats_over_pivots_is_the_tree_of_the_collected_leaves():
    import random

    compared = 0
    for seed in range(160):
        rng = random.Random(seed)
        try:
            lazy, eager = _tree(3, rng)
        except ValueError:
            continue  # a concat of two plain plans of other schemas is an error, as eager vertical
        op = rng.choice(["none", "head2", "tail2", "unique", "slice", "describe"])
        apply = {
            "none": lambda f: f,
            "head2": lambda f: f.head(2),
            "tail2": lambda f: f.tail(2),
            "unique": lambda f: f.unique(),
            "slice": lambda f: f.slice(1, 2),
            "describe": lambda f: f.describe(),
        }[op]
        if op == "describe":
            # The eager tree sums in another order: the last digit of a std differs.
            for batch in (0, 3):
                _agrees(lazy.describe(), lambda: lazy.collect(batch).describe(), batches=(batch,))  # noqa: B023
        else:
            _agrees(apply(lazy), lambda: apply(eager), batches=(0, 3))  # noqa: B023
        compared += 1
    assert compared >= 40


# -- round 34: an op after a waiting op is rebuilt over the frame it runs on --


def _snapshot(frame):
    return [
        list(frame.columns),
        sorted(repr(r) for r in frame.to_dicts()),
        [str(d) for d in frame.dtypes],
    ]


def _long_plain():
    return {"k": [0, 1, 2, 3, 3], "v": [10, 20, 30, 40, 50]}


def _zero_row_inputs():
    dummy = {"k": [0, 3, 1], "g": ["x", "y", "x"]}
    long = {"k": [0, 1, 2, 3], "on": ["a", "b", "a", "c"], "w": [5, 6, 7, 8]}

    def dummies():
        return DataFrame(dummy).lazy().to_dummies("g")

    def pivot():
        return DataFrame(long).lazy().pivot("k", "on", "w")

    return {
        "dummies-head0": lambda: dummies().head(0),
        "dummies-tail0": lambda: dummies().tail(0),
        "dummies-filter-none": lambda: dummies().filter(col("k") > 100),
        "dummies-anti-all": lambda: dummies().join(_lz({"k": [0, 1, 3]}), on="k", how="anti"),
        "pivot-head0": lambda: pivot().head(0),
        "pivot-drop-nulls": lambda: pivot().drop_nulls(),
    }


_HOWS = ("left", "right", "outer", "inner")


def _zero_row_join_results():
    """Run in a child process: a join whose left input has no rows, at each
    join kind and batch size, as snapshots."""
    out = {}
    for name, make in _zero_row_inputs().items():
        for how in _HOWS:
            for batch in (0, 1, 4096):
                plan = make().join(_lz(_long_plain()), on="k", how=how)
                out[f"{name}/{how}/{batch}"] = _snapshot(plan.collect(batch))
                if batch == 1:
                    frames = list(plan.stream(batch))
                    merged = frames[0].concat(*frames[1:]) if frames else None
                    out[f"{name}/{how}/stream"] = _snapshot(merged) if frames else None
    return out


def _in_a_child(function):
    """`function` of this module run in another process, so a process abort
    fails the test instead of ending the run. Its result is a JSON value."""
    code = (
        "import json, runpy; "
        f"m = runpy.run_path({__file__!r}); "
        f"print('RESULT ' + json.dumps(m[{function!r}]()))"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=600, check=False
    )
    assert done.returncode == 0, (done.returncode, done.stderr[-1500:])
    line = next(ln for ln in done.stdout.splitlines() if ln.startswith("RESULT "))
    return json.loads(line[len("RESULT ") :])


def test_a_join_after_a_zero_row_plan_named_by_its_data_is_the_eager_join():
    got = _in_a_child("_zero_row_join_results")
    for name, make in _zero_row_inputs().items():
        for how in _HOWS:
            want = _snapshot(make().collect().join(DataFrame(_long_plain()), on="k", how=how))
            for batch in ("0", "1", "4096"):
                assert got[f"{name}/{how}/{batch}"] == want, (name, how, batch)
            if got[f"{name}/{how}/stream"] is not None:
                assert got[f"{name}/{how}/stream"] == want, (name, how, "stream")


def _z_side(how="left"):
    a = _lz({"k": [1, 2, 3], "v": [10, 20, 30]})
    b = _lz({"k": [1, 2, 3], "z": [0, 1, 0]})
    return a.join(_piv([(1, "a", 50), (2, "b", 60), (3, "a", 70)]), on="k", how=how).join(
        b, on="k", how=how
    )


def _z_side_eager(how="left"):
    a = DataFrame({"k": [1, 2, 3], "v": [10, 20, 30]})
    b = DataFrame({"k": [1, 2, 3], "z": [0, 1, 0]})
    piv = _eager_piv([(1, "a", 50), (2, "b", 60), (3, "a", 70)])
    return a.join(piv, on="k", how=how).join(b, on="k", how=how)


@pytest.mark.parametrize("how", ["inner", "left", "outer"])
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_a_filter_after_a_second_join_reads_the_column_it_names_not_the_one_in_its_place(
    how, batch
):
    plan = _z_side(how)
    whole = _z_side_eager(how)
    want = _snapshot(whole.filter(whole["z"] == 1))
    got = plan.filter(col("z") == 1)
    assert _snapshot(got.collect(batch)) == want
    parts = list(got.stream(batch))
    assert len(parts) >= 1
    merged = parts[0].concat(*parts[1:]) if len(parts) > 1 else parts[0]
    assert _snapshot(merged) == want


@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_a_with_column_after_a_second_join_reads_the_columns_it_names(batch):
    plan = _z_side().with_column("y", col("z") + col("v"))
    whole = _z_side_eager()
    want = _snapshot(whole.with_column("y", whole["z"] + whole["v"]))
    assert _snapshot(plan.collect(batch)) == want


def _right_nested(kind, depth):
    leaf = {"k": [0, 1, 2], "v": [1, 2, 3]}
    plan = _lz(leaf)
    for level in range(1, depth + 1):
        if kind == "concat":
            plan = _lz(leaf).concat(plan)
        else:
            plan = _lz(leaf).join(plan, on="k", suffix=f"_{level}")
    return plan


@_TIMES
@pytest.mark.serial
@pytest.mark.parametrize("kind", ["concat", "join"])
def test_a_right_nested_plain_plan_of_depth_60_collects_in_under_50_ms(kind):
    plan = _right_nested(kind, 60)
    best = min(_timed(plan.collect) for _ in range(3))
    assert best < 0.05, best
    out = plan.collect()
    assert len(out) == (183 if kind == "concat" else 3)
    assert len(out.columns) == (2 if kind == "concat" else 61 + 1)


def _timed(run):
    start = time.monotonic()
    run()
    return time.monotonic() - start


@_TIMES
@pytest.mark.serial
@pytest.mark.parametrize("kind", ["concat", "join"])
def test_a_right_nested_plan_over_a_pivot_of_depth_40_collects_once_each_way(kind):
    leaf = {"k": [0, 1, 2], "v": [1, 2, 3]}
    plan = _piv([(0, "a", 5), (1, "b", 6)])
    for level in range(1, 41):
        if kind == "concat":
            plan = _lz(leaf).concat(plan)
        else:
            plan = _lz(leaf).join(plan, on="k", suffix=f"_{level}")
    assert _timed(plan.collect) < 2.0
    assert len(plan.collect()) > 0


_N_BIG = 100_000


def _big_pivot(rows=_N_BIG):
    data = {
        "k": list(range(rows)),
        "on": ["a" if i % 2 else "b" for i in range(rows)],
        "w": list(range(rows)),
    }
    return _lz(data).pivot("k", "on", "w")


def _big_plain(rows=_N_BIG):
    return _lz({"k": list(range(rows)), "v": list(range(rows))})


@pytest.mark.parametrize(("budget", "rows"), [(1, 1_000), (1_000_000, _N_BIG)])
def test_a_join_checks_the_budget_for_each_side_it_collects(budget, rows):
    for plan in (
        _big_pivot(rows).join(_big_plain(rows), on="k"),
        _big_plain(rows).join(_big_pivot(rows), on="k"),
    ):
        with pytest.raises(ValueError, match="collect\\(\\) first or raise the budget"):
            plan.memory_budget(budget).collect()


def test_a_join_of_a_collected_side_that_fits_the_budget_returns_all_its_rows():
    plan = _big_plain().join(_big_pivot(), on="k").memory_budget(1 << 30)
    assert len(plan.collect()) == _N_BIG


def test_the_budget_error_says_one_byte_in_the_singular():
    plan = _piv(_PA).shift(1).memory_budget(1)
    with pytest.raises(ValueError, match="budget of 1 byte,") as raised:
        plan.collect()
    assert "1 bytes" not in str(raised.value)


_LONG_PIVOT = [(0, "a", 5), (1, "b", 6), (2, "a", 7), (3, "c", 8)]


def _nested_plans():
    pivot = _piv(_LONG_PIVOT)
    eager = _eager_piv(_LONG_PIVOT)
    plain = _lz({"k": [0, 1, 2, 3], "v": [1, 2, 3, 4]})
    plain_eager = DataFrame({"k": [0, 1, 2, 3], "v": [1, 2, 3, 4]})
    return {
        "pivot-group-sum-rename": (
            lambda: pivot.group_by("k").sum().rename({"a": "q"}),
            lambda: eager.group_by("k").sum().rename({"a": "q"}),
        ),
        "pivot-group-mean-rename": (
            lambda: pivot.group_by("k").mean().rename({"a": "q"}),
            lambda: eager.group_by("k").mean().rename({"a": "q"}),
        ),
        "pivot-mean-rename": (
            lambda: pivot.mean().rename({"k": "kk"}),
            lambda: eager.mean().rename({"k": "kk"}),
        ),
        "plain-group-sum-rename": (
            lambda: plain.group_by("k").sum().rename({"v": "q"}),
            lambda: plain_eager.group_by("k").sum().rename({"v": "q"}),
        ),
        "plain-mean-rename": (
            lambda: plain.mean().rename({"v": "q"}),
            lambda: plain_eager.mean().rename({"v": "q"}),
        ),
        "pivot-shift-head0": (
            lambda: pivot.shift().head(0),
            lambda: eager.shift().head(0),
        ),
        "pivot-head0-count": (
            lambda: pivot.head(0).count(),
            lambda: eager.head(0).count(),
        ),
        "pivot-head0-shift": (
            lambda: pivot.head(0).shift(),
            lambda: eager.head(0).shift(),
        ),
        "pivot-tail0-max": (
            lambda: pivot.tail(0).max(),
            lambda: eager.tail(0).max(),
        ),
        "pivot-filter-none-sum": (
            lambda: pivot.filter(col("k") > 99).sum(),
            lambda: eager.filter(eager["k"] > 99).sum(),
        ),
    }


@pytest.mark.parametrize("batch", [0, 1, 4096])
@pytest.mark.parametrize("name", sorted(_nested_plans()))
def test_a_lazy_step_after_a_deferred_op_is_the_eager_step_at_each_batch_size(name, batch):
    lazy, eager = _nested_plans()[name]
    want = _outcome(eager)
    got = _outcome(lambda: lazy().collect(batch))
    assert got == want, (batch, got, want)


_AFTER_ZERO_ROWS = {
    "count": lambda frame: frame.count(),
    "head0": lambda frame: frame.head(0),
    "shift": lambda frame: frame.shift(),
}


@pytest.mark.parametrize("batch", [0, 1, 4096])
@pytest.mark.parametrize("step", sorted(_AFTER_ZERO_ROWS))
@pytest.mark.parametrize("name", sorted(_zero_row_inputs()))
def test_an_op_after_a_zero_row_plan_named_by_its_data_is_the_eager_op_at_each_batch_size(
    name, step, batch
):
    make = _zero_row_inputs()[name]
    apply = _AFTER_ZERO_ROWS[step]
    want = _outcome(lambda: apply(make().collect()))
    got = _outcome(lambda: apply(make()).collect(batch))
    assert got == want, (batch, got, want)


def test_a_projection_of_a_pivot_concat_a_plain_plan_is_the_eager_diagonal_union():
    plain = DataFrame({"v": [10, 20]})
    for keep in (["k"], ["k", "a"], ["a"]):
        lazy = _piv(_PA).select(keep).concat(plain.lazy())
        eager = _eager_piv(_PA).select(keep).concat(plain, how="diagonal")
        _agrees(lazy, lambda: eager)  # noqa: B023


class _Mutable:
    def __init__(self):
        self.window = {"partition_by": ["k"], "order_by": ["k"], "specs": [("row_number", "rn")]}
        self.cast = {"a": "float64"}
        self.keys = ["k"]
        self.aggs = ["sum:a"]
        self.on = ["k"]
        self.values = ["a"]


def _mutated_plans():
    state = _Mutable()
    pivot = _piv(_PA)
    plans = {
        "cast": pivot.cast(state.cast),
        "window": pivot.window(**state.window),
        "group_by": pivot.group_by(state.keys, *state.aggs),
        "group_by_agg": pivot.group_by(state.keys).agg(*state.aggs),
        "compare_agg": pivot.compare_agg(_plain(), state.on),
        "gap_fill": pivot.gap_fill(state.on, "k", 1, state.values),
        "set_index": pivot.set_index(state.keys),
    }
    return state, plans


def _damage(state):
    state.window["partition_by"][:] = ["a"]
    state.window["order_by"][:] = ["a"]
    state.window["specs"][:] = [("rank", "zz")]
    state.cast["a"] = "string"
    state.keys[:] = ["a"]
    state.aggs[:] = ["max:k"]
    state.on[:] = ["a"]
    state.values[:] = ["k"]


@pytest.mark.parametrize(
    "name", ["cast", "window", "group_by", "group_by_agg", "compare_agg", "gap_fill", "set_index"]
)
def test_a_deferred_op_keeps_the_arguments_it_was_built_with(name):
    state, plans = _mutated_plans()
    plan = plans[name]
    before = _outcome(plan.collect)
    assert before[0] == "ok", before
    _damage(state)
    assert _outcome(plan.collect) == before


def test_a_python_exception_in_a_plan_builder_keeps_its_type():
    from dftracer.utils import dftracer_utils_ext as ext

    pivot = _piv(_PA)

    def raises(exc):
        def build(plan):
            raise exc

        return ext.LazyFrame._defer(pivot, "boom", build)

    with pytest.raises(KeyError):
        raises(KeyError("nope")).collect()
    with pytest.raises(AttributeError, match="no such attribute"):
        raises(AttributeError("no such attribute")).collect()
    with pytest.raises(ZeroDivisionError):
        raises(ZeroDivisionError("zero")).collect()
    with pytest.raises(KeyboardInterrupt):
        raises(KeyboardInterrupt()).collect()
    with pytest.raises(SystemExit) as stopped:
        raises(SystemExit(3)).collect()
    assert stopped.value.code == 3
    with pytest.raises(KeyError):
        list(raises(KeyError("nope")).stream(1))


def test_a_plan_builder_error_is_the_same_error_each_collect():
    from dftracer.utils import dftracer_utils_ext as ext

    def build(plan):
        raise KeyError("again")

    plan = ext.LazyFrame._defer(_piv(_PA), "boom", build)
    for _ in range(3):
        with pytest.raises(KeyError):
            plan.collect()


def test_a_plan_builder_error_nobody_collects_is_not_kept_for_ever():
    import gc
    import weakref

    from dftracer.utils import dftracer_utils_ext as ext

    class Boom(Exception):
        pass

    made = []

    def build(plan):
        error = Boom("nobody asked")
        made.append(weakref.ref(error))
        raise error

    plan = ext.LazyFrame._defer(_piv(_PA), "boom", build)
    runs = 48
    for _ in range(runs):
        plan.collect_async()  # the handle is dropped: the error never reaches Python
    deadline = time.monotonic() + 30
    while len(made) < runs and time.monotonic() < deadline:
        time.sleep(0.01)
    assert len(made) == runs
    alive = runs
    while alive and time.monotonic() < deadline:
        gc.collect()  # a worker lets go of the last handle state a moment later
        alive = sum(1 for ref in made if ref() is not None)
        time.sleep(0.01)
    assert alive == 0


def _index_outcome(run):
    try:
        out = run()
        return ("ok", list(out.columns), repr(out.to_dicts()), list(out.index_names()))
    except Exception as e:  # noqa: BLE001
        return ("err", str(e))


@pytest.mark.parametrize(
    "keys,append",
    [("k", False), (["k", "a"], False), ("k", True), (["a"], True)],
)
@pytest.mark.parametrize("batch", [0, 1])
def test_set_index_of_a_plan_named_by_its_data_is_the_eager_set_index(keys, append, batch):
    pivot = _piv(_PA)
    eager = _eager_piv(_PA)
    want = _index_outcome(lambda: eager.set_index(keys, append=append))
    got = _index_outcome(lambda: pivot.set_index(keys, append=append).collect(batch))
    assert got == want


def test_set_index_of_a_missing_column_after_a_pivot_is_an_error_when_the_plan_runs():
    with pytest.raises((KeyError, ValueError)):
        _piv(_PA).set_index("nope").collect()


def test_explain_analyze_of_a_waiting_plan_reports_the_head_the_deferred_op_and_the_tail():
    plan = _piv(_PA).shift(1)
    text = plan.explain(analyze=True)
    lines = text.splitlines()
    assert any(ln.startswith("scan [k, on, w]") for ln in lines), text
    assert any("pivot" in ln for ln in lines), text
    assert any("deferred shift" in ln for ln in lines), text
    assert any("rows out" in ln for ln in lines), text
    assert text.index("pivot") < text.index("deferred shift") < text.rindex("scan [")
    plain = _plain().filter(col("k") > 1).explain(analyze=True)
    assert "deferred" not in plain and "rows out" in plain


_ANALYZED = {
    "head0_count": lambda p: p.head(0).count(),
    "shift_head0": lambda p: p.shift().head(0),
    "head0_describe": lambda p: p.head(0).describe(),
    "head0_sum": lambda p: p.head(0).sum(),
    "count": lambda p: p.count(),
    "shift_count": lambda p: p.shift().count(),
}


@pytest.mark.parametrize("name", sorted(_ANALYZED))
@pytest.mark.parametrize("budget", [None, 10**9])
def test_explain_analyze_of_a_waiting_plan_reports_the_rows_collect_gives(name, budget):
    plan = _ANALYZED[name](_piv(_PA))
    if budget is not None:
        plan = plan.memory_budget(budget)
    want = len(plan.collect())
    lines = [ln for ln in plan.explain(analyze=True).splitlines() if "rows out" in ln]
    got = int(lines[-1].split("rows out ")[1].split(",")[0])
    assert got == want, plan.explain(analyze=True)


# -- round 35 --

_P1 = {"k": [0, 1, 2, 3, 3], "v": [10, 20, 30, 40, 50]}
_P2 = {"k": [1, 2, 3, 4], "u": [100, 200, 300, 400]}
_Q2 = {"k": [1, 2, 3], "on": ["b", "d", "b"], "w": [50, 60, 70]}
_G = {"k": [0, 3, 1], "g": ["x", "y", "x"]}


def _named_operand(kind):
    """A plan whose columns are named by its data, and its eager frame."""
    if kind == "pivot":
        return _lz(_Q2).pivot("k", "on", "w"), DataFrame(_Q2).pivot("k", "on", "w")
    return _lz(_G).to_dummies("g"), DataFrame(_G).to_dummies("g")


def _stream_union(plan, batch):
    frames = list(plan.stream(batch))
    return frames[0].concat(*frames[1:], how="diagonal") if len(frames) > 1 else frames[0]


def _agrees_streamed(plan, want, batches=(0, 1, 4096)):
    """`plan` collects and streams, at each batch size, to what `want` runs to."""
    expected = _outcome(want)
    assert expected[0] == "ok", expected
    for batch in batches:
        assert _outcome(lambda: plan.collect(batch)) == expected, ("collect", batch)  # noqa: B023
        assert _outcome(lambda: _stream_union(plan, batch)) == expected, ("stream", batch)  # noqa: B023


@pytest.mark.parametrize("how", ["semi", "anti"])
@pytest.mark.parametrize("kind", ["pivot", "dummies"])
@pytest.mark.parametrize("joined_first", [True, False])
def test_a_concat_of_a_semi_or_anti_join_of_a_data_named_plan_is_the_diagonal_union(
    how, kind, joined_first
):
    named, named_eager = _named_operand(kind)
    joined = _lz(_P1).join(named, on="k", how=how)
    joined_eager = DataFrame(_P1).join(named_eager, on="k", how=how)
    other, other_eager = _lz(_P2), DataFrame(_P2)
    if joined_first:
        plan = joined.concat(other)
        want = lambda: joined_eager.concat(other_eager, how="diagonal")  # noqa: E731
    else:
        plan = other.concat(joined)
        want = lambda: other_eager.concat(joined_eager, how="diagonal")  # noqa: E731
    _agrees_streamed(plan, want)


def test_a_concat_after_a_semi_or_anti_join_of_a_pivot_deep_in_a_chain_keeps_the_union():
    q = _lz(_Q2).pivot("k", "on", "w")
    q_eager = DataFrame(_Q2).pivot("k", "on", "w")
    p1, p1_eager = _lz(_P1), DataFrame(_P1)
    p2, p2_eager = _lz(_P2), DataFrame(_P2)
    plan = p1.concat(p1).join(q, on="k", how="anti").concat(p2)
    want = lambda: (  # noqa: E731
        p1_eager.concat(p1_eager, how="diagonal")
        .join(q_eager, on="k", how="anti")
        .concat(p2_eager, how="diagonal")
    )
    _agrees_streamed(plan, want)
    assert list(plan.collect().columns) == ["k", "v", "u"]


_AFTER_INDEX = {
    "none": lambda x: x,
    "head": lambda x: x.head(2),
    "sort": lambda x: x.sort("k"),
    "filter": lambda x: x.filter(col("k") > 0),
    "shift": lambda x: x.shift(1),
    "select": lambda x: x.select(["k", "a"]),
}


@pytest.mark.parametrize("after", sorted(_AFTER_INDEX))
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_the_index_of_a_plan_named_by_its_data_is_that_of_its_collected_frame(after, batch):
    """collect, collect_async and collect_all give the index that the same ops
    give to the collected pivot, and to the eager frame when it keeps one."""

    def over(frame):
        return _AFTER_INDEX[after](frame.set_index("k"))

    named = over(_piv(_PA))
    plain = over(_piv(_PA).collect().lazy())
    want = _index_outcome(lambda: plain.collect(batch))
    assert want[0] == "ok", want
    assert _index_outcome(lambda: named.collect(batch)) == want
    assert _index_outcome(lambda: named.collect_async(batch).get()) == want
    assert _index_outcome(lambda: collect_all([named])[0]) == want
    if after == "none":
        assert want[3] == ["k"]
        assert _index_outcome(lambda: over(_eager_piv(_PA))) == want


def _declared(plan, names):
    return plan._new(_ext.LazyFrame.with_index(plan, names))


_DECLARED = {
    "end": lambda x: _declared(x.shift(1), ["k"]),
    "cleared": lambda x: _declared(x.shift(1).set_index("k"), []),
    "mid": lambda x: _declared(x, ["k"]).shift(1),
    "mid_head": lambda x: _declared(x, ["k"]).head(2),
    "before_deferred": lambda x: _declared(x, ["k"]).shift(1).set_index("a"),
    "then_filter": lambda x: _declared(x.shift(1), ["k"]).filter(col("k") > 0),
}


@pytest.mark.parametrize("where", sorted(_DECLARED))
@pytest.mark.parametrize("batch", [0, 1])
def test_a_declared_index_of_a_plan_named_by_its_data_is_that_of_its_collected_frame(where, batch):
    named = _DECLARED[where](_piv(_PA))
    want = _index_outcome(lambda: _DECLARED[where](_piv(_PA).collect().lazy()).collect(batch))
    assert want[0] == "ok", want
    assert _index_outcome(lambda: named.collect(batch)) == want
    assert _index_outcome(lambda: named.collect_async(batch).get()) == want
    assert _index_outcome(lambda: collect_all([named])[0]) == want


@pytest.mark.parametrize("drop", [False, True])
@pytest.mark.parametrize("batch", [0, 1])
def test_reset_index_of_a_plan_named_by_its_data_is_the_eager_reset_index(drop, batch):
    named = _piv(_PA).shift(1).set_index("k").reset_index(drop=drop)
    want = _index_outcome(lambda: _eager_piv(_PA).shift(1).set_index("k").reset_index(drop=drop))
    assert want[0] == "ok", want
    assert _index_outcome(lambda: named.collect(batch)) == want
    assert _index_outcome(lambda: named.collect_async(batch).get()) == want


@pytest.mark.parametrize("keep_exception", [False, True])
@pytest.mark.parametrize("read", ["get", "wait", "await"])
def test_a_failed_handle_in_a_frame_is_freed_by_the_collector(read, keep_exception):
    """The handle owns the exception, and the exception's traceback reaches the
    frame that holds the handle: the collector must see the whole cycle."""
    import asyncio
    import gc
    import weakref

    class Payload:
        pass

    def run():
        payload = Payload()
        ref = weakref.ref(payload)
        try:
            handle = _piv(_PA).set_index("missing").collect_async()
            if read == "get":
                handle.get()
            elif read == "wait":
                handle.wait()
            else:
                asyncio.run(_await(handle))
        except (KeyError, ValueError) as error:
            if keep_exception:
                caught = error  # noqa: F841
        return ref

    ref = run()
    # The pool worker holds the handle until its done callback returns, which can
    # be after the loop has the result.
    until = time.monotonic() + 30
    gc.collect()
    while ref() is not None and time.monotonic() < until:
        time.sleep(0.01)
        gc.collect()
    assert ref() is None


async def _await(handle):
    return await handle


_IX_DATA = {"k": [1, 1, 2, 3], "on": ["a", "b", "a", "c"], "w": [5, 6, 7, 8]}
_IX_OTHER = {"k": [1, 2, 3, 9], "z": [100, 200, 300, 900]}
_IX_SHAPES = {
    "pivot": (
        lambda: DataFrame(_IX_DATA).pivot("k", "on", "w"),
        lambda: DataFrame(_IX_DATA).lazy().pivot("k", "on", "w"),
        ["a", ["a", "b"], "k"],
    ),
    "dummies": (
        lambda: DataFrame(_IX_DATA).to_dummies("on"),
        lambda: DataFrame(_IX_DATA).lazy().to_dummies("on"),
        ["w", ["on_a", "w"], "k"],
    ),
}
_IX_OPS = {
    "describe": lambda f, p: f.describe(),
    "null_count": lambda f, p: f.null_count(),
    "with_row_index": lambda f, p: f.with_row_index("n"),
}
for _how in ["inner", "left", "right", "outer", "semi", "anti"]:
    _IX_OPS[f"join_{_how}"] = lambda f, p, _how=_how: f.join(p, on="k", how=_how)
    _IX_OPS[f"join_from_{_how}"] = lambda f, p, _how=_how: p.join(f, on="k", how=_how)
    _IX_OPS[f"self_join_{_how}"] = lambda f, p, _how=_how: f.join(f, on="k", how=_how)


@pytest.mark.parametrize("op", sorted(_IX_OPS))
@pytest.mark.parametrize("shape", sorted(_IX_SHAPES))
@pytest.mark.parametrize("which", [0, 1, 2])
def test_an_op_after_a_deferred_set_index_leaves_out_the_index_columns_as_eager_does(
    shape, which, op
):
    make_eager, make_lazy, key_sets = _IX_SHAPES[shape]
    keys = key_sets[which]
    step = _IX_OPS[op]
    want = _index_outcome(lambda: step(make_eager().set_index(keys), DataFrame(_IX_OTHER)))
    named = step(make_lazy().set_index(keys), DataFrame(_IX_OTHER).lazy())
    for batch in (0, 1, 4096):
        for run in _each_path(named, batch):
            assert _index_outcome(run) == want


_IDX = [(1, "a", 5), (3, "a", 7), (2, "b", 9)]


def _each_path(named, batch):
    return [
        lambda: named.collect(batch),
        lambda: named.collect_async(batch).get(),
        lambda: collect_all([named])[0],
    ]


# The key a plan is given, and the key of an eager access that gives the same
# rows and columns as a frame: an eager access reads a key that names one row
# or column as a value or a Series, and a plan gives a frame. The plan step
# runs the key as it was given, so its error is the eager error of that key
# (a missing label raises ``KeyError`` with the label).
_LOC_CASES = {
    "label": (1, [1]),
    "labels": ([1, 3], [1, 3]),
    "repeated_labels": ([3, 1, 3], [3, 1, 3]),
    "reversed_labels": ([3, 2, 1], [3, 2, 1]),
    "missing_labels": ([99], [99]),
    "missing_label": (99, 99),
    "slice": (slice(1, 2), slice(1, 2)),
    "mask": (col("k") > 1, col("k") > 1),
    "columns": ((slice(None), ["a"]), (slice(None), ["a"])),
    "column": ((slice(None), "a"), (slice(None), ["a"])),
    "label_and_column": ((3, "a"), ([3], ["a"])),
}


@pytest.mark.parametrize("name", sorted(_LOC_CASES))
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_loc_of_a_plan_named_by_its_data_is_the_eager_loc(name, batch):
    key, eager_key = _LOC_CASES[name]
    want = _index_outcome(lambda: _eager_piv(_IDX).set_index("k").loc[eager_key])
    assert want[0] == "ok" or name.startswith("missing"), want
    named = _piv(_IDX).set_index("k").loc[key]
    for run in _each_path(named, batch):
        assert _index_outcome(run) == want


@pytest.mark.parametrize("key", [[2, 1], [2, 1, 2], slice(1, 2), col("k") > 1])
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_loc_after_a_deferred_step_gives_the_rows_in_the_order_asked(key, batch):
    named = _piv(_IDX).shift(1).set_index("k").loc[key]
    want = _index_outcome(lambda: _eager_piv(_IDX).shift(1).set_index("k").loc[key])
    assert want[0] == "ok", want
    for run in _each_path(named, batch):
        assert _index_outcome(run) == want


_ILOC_CASES = {
    "rows": (slice(0, 2), slice(0, 2)),
    "reversed": (slice(None, None, -1), slice(None, None, -1)),
    "negative_slice": (slice(-2, None), slice(-2, None)),
    "step": (slice(None, None, 2), slice(None, None, 2)),
    "row": (0, slice(0, 1)),
    "negative_row": (-1, [-1]),
    "rows_list": ([2, 0, 2], [2, 0, 2]),
    "out_of_range": ([9], [9]),
    "column_list": ((slice(None), [0]), (slice(None), [0])),
    "column": ((slice(None), 1), (slice(None), [1])),
    "rows_and_columns": ((slice(0, 2), [0, 1]), (slice(0, 2), [0, 1])),
    "cell": ((0, 1), (slice(0, 1), [1])),
}


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("name", sorted(_ILOC_CASES))
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_iloc_of_a_plan_named_by_its_data_is_the_eager_iloc(indexed, name, batch):
    key, eager_key = _ILOC_CASES[name]

    def over(frame):
        return frame.set_index("k") if indexed else frame

    want = _index_outcome(lambda: over(_eager_piv(_IDX)).iloc[eager_key])
    assert want[0] == "ok" or name == "out_of_range", want
    named = over(_piv(_IDX)).iloc[key]
    for run in _each_path(named, batch):
        assert _index_outcome(run) == want


_SET_CASES = {
    "loc_cell": ("loc", (2, "a"), 100),
    "loc_mask": ("loc", (col("k") > 1, "b"), 7),
    "loc_new_label": ("loc", (99, "a"), 1),
    "loc_series": ("loc", ([1, 2], "a"), Series.from_list([40, 50])),
    "iloc_cell": ("iloc", (0, 1), 100),
    "iloc_rows": ("iloc", (slice(0, 2), [1]), 5),
    "iloc_negative": ("iloc", (-1, 1), 6),
}


@pytest.mark.parametrize("name", sorted(_SET_CASES))
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_assignment_to_a_plan_named_by_its_data_is_the_eager_assignment(name, batch):
    accessor, key, value = _SET_CASES[name]

    def over(frame):
        out = frame.set_index("k")
        getattr(out, accessor)[key] = value
        return out

    want = _index_outcome(lambda: over(_eager_piv(_IDX)))
    assert want[0] == "ok", want
    named = over(_piv(_IDX))
    for run in _each_path(named, batch):
        assert _index_outcome(run) == want


def test_loc_of_a_plan_named_by_its_data_keeps_the_key_it_was_given():
    labels = [1, 3]
    named = _piv(_IDX).set_index("k").loc[labels]
    labels.append(2)
    got = [row["k"] for row in named.collect().to_dicts()]
    assert got == [1, 3]


@pytest.mark.parametrize("collect_first", [False, True])
@pytest.mark.parametrize("accessor,key", [("loc", (1, "a")), ("iloc", (0, 1))])
def test_a_plan_with_a_deferred_assignment_is_freed_by_the_collector(accessor, key, collect_first):
    import gc
    import weakref

    plan = _piv(_IDX).set_index("k")
    getattr(plan, accessor)[key] = 12
    if collect_first:
        assert plan.collect().height == 3
    ref = weakref.ref(plan)
    del plan
    gc.collect()
    assert ref() is None


_RESAMPLES = ["sum", "mean", "count", "size", "first", "last", "min", "max"]


@pytest.mark.parametrize("how", _RESAMPLES)
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_resample_of_a_plan_named_by_its_data_is_the_eager_resample(how, batch):
    want = _index_outcome(lambda: getattr(_eager_piv(_IDX).set_index("k").resample(2), how)())
    assert want[0] == "ok", want
    named = getattr(_piv(_IDX).set_index("k").resample(2), how)()
    plain = getattr(_piv(_IDX).collect().lazy().set_index("k").resample(2), how)()
    assert _index_outcome(lambda: plain.collect(batch)) == want
    for run in _each_path(named, batch):
        assert _index_outcome(run) == want


@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_resample_on_a_column_of_a_plan_named_by_its_data_is_the_eager_resample(batch):
    want = _index_outcome(lambda: _eager_piv(_IDX).resample(2, on="k").sum())
    assert want[0] == "ok", want
    named = _piv(_IDX).resample(2, on="k").sum()
    for run in _each_path(named, batch):
        assert _index_outcome(run) == want


@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_resample_agg_of_a_plan_named_by_its_data_is_the_eager_resample_agg(batch):
    want = _index_outcome(lambda: _eager_piv(_IDX).set_index("k").resample(2).agg({"a": "sum"}))
    assert want[0] == "ok", want
    named = _piv(_IDX).set_index("k").resample(2).agg({"a": "sum"})
    for run in _each_path(named, batch):
        assert _index_outcome(run) == want


def test_resample_of_a_plan_named_by_its_data_has_the_methods_of_the_resampler_only():
    windows = _piv(_IDX).set_index("k").resample(2)
    with pytest.raises(AttributeError):
        windows.nope  # noqa: B018
    with pytest.raises(AttributeError):
        windows.nope()


@pytest.mark.parametrize("batch", [0, 1, 4096])
@pytest.mark.parametrize("on", [None, "k"])
@pytest.mark.parametrize("named", [True, False])
def test_resample_agg_of_a_missing_column_gives_the_message_eager_gives(named, on, batch):
    def windows(frame):
        frame = frame.concat(frame)
        return (frame if on else frame.set_index("k")).resample(2, on=on)

    want = _index_outcome(lambda: windows(_eager_piv(_IDX)).agg({"w": "sum"}))
    assert want[0] != "ok" and "group_by_dynamic: no column named w" in want[1], want
    start = _piv(_IDX) if named else _piv(_IDX).collect().lazy()
    plan = windows(start).agg({"w": "sum"})
    for run in _each_path(plan, batch):
        assert _index_outcome(run) == want


def test_resample_of_a_missing_column_after_a_pivot_is_an_error_when_the_plan_runs():
    plan = _piv(_IDX).resample(2, on="nope").sum()
    with pytest.raises((KeyError, ValueError)):
        plan.collect()


_EXIT_SCRIPT = """
import sys
from dftracer.utils import DataFrame
case = sys.argv[1]
frame = DataFrame({"k": [0, 1, 2, 3], "on": ["a", "b", "a", "c"], "w": [5, 6, 7, 8]})
plan = frame.lazy().pivot("k", "on", "w").shift(1) if case != "plain" else frame.lazy().shift(1)
if case in ("stream", "both", "wait"):
    stream = plan.stream(1)
    next(stream)
if case in ("async", "both", "wait", "plain"):
    handle = plan.collect_async()
    if case == "wait":
        handle.get()
print("done")
"""


@pytest.mark.parametrize("case", ["plain", "stream", "async", "both", "wait"])
def test_the_process_exits_with_a_plan_that_waits_still_running(case):
    """A plan whose deferred op was started and never read to the end must not
    keep the process from exiting: the op that has not begun is refused, and
    the one that runs is waited for."""
    try:
        done = subprocess.run(
            [sys.executable, "-u", "-c", _EXIT_SCRIPT, case],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        pytest.fail(f"the process did not exit: {case}: {exc.stdout!r}")
    assert done.returncode == 0, (done.returncode, done.stderr[-1500:])
    assert done.stdout.strip().endswith("done"), done.stdout


def _concat_doubling_time(depth, make_base):
    """Seconds to build `plan = plan.concat(plan)`, `depth` times over."""
    best = None
    for _ in range(5):
        plan = make_base()
        start = time.perf_counter()
        for _ in range(depth):
            plan = plan.concat(plan)
        took = time.perf_counter() - start
        best = took if best is None else min(best, took)
    return best


@_TIMES
@pytest.mark.serial
@pytest.mark.parametrize("kind", ["plain", "pivot"])
def test_building_a_plan_that_concatenates_itself_costs_no_more_than_its_size(kind):
    """Each level reads the plan below it once, however many paths reach it:
    eight more levels cost a small multiple, not 256 times, of the cost."""

    def base():
        if kind == "plain":
            return _plain()
        return _piv(_PA)

    shallow = _concat_doubling_time(16, base)
    deep = _concat_doubling_time(24, base)
    assert deep < 20 * shallow + 0.02, (shallow, deep)


_PS = {"k": [1, 2, 3], "a": [7, 8, 9]}


def _twice_joined_pivot():
    """A plan named by its data with two columns of one name: `a_right` twice."""
    pivot = _lz({"k": [0, 1, 2, 3], "on": ["a", "b", "a", "c"], "w": [5, 6, 7, 8]}).pivot(
        "k", "on", "w"
    )
    return pivot.join(_lz(_PS), on="k", how="outer").join(_lz(_PS), on="k", how="left")


def _runs_of(plan):
    """Every way to run `plan` to a frame, by name."""
    return {
        "c0": lambda: plan.collect(),
        "c1": lambda: plan.collect(1),
        "c2": lambda: plan.collect(2),
        "async": lambda: plan.collect_async(2).get(),
        "all": lambda: collect_all([plan])[0],
        "budget0": lambda: plan.memory_budget(10**9).collect(),
        "budget2": lambda: plan.memory_budget(10**9).collect(2),
        "stream": lambda: _stream_union(plan, 2),
        "budget_stream": lambda: _stream_union(plan.memory_budget(10**9), 2),
    }


def test_a_rename_that_leaves_two_columns_of_one_name_is_the_same_error_on_every_path():
    renamed = _twice_joined_pivot().rename({"k": "kk"})
    messages = {}
    for name, run in _runs_of(renamed).items():
        with pytest.raises(ValueError, match="used by two columns") as raised:
            run()
        messages[name] = str(raised.value)
    assert len(set(messages.values())) == 1, messages
    assert "a_right" in next(iter(messages.values()))


def _counted_builder(limit=1):
    """A plan builder that returns its plan the first `limit` times and raises
    after that, and the list that counts its calls."""
    calls = []

    def build(plan):
        calls.append(1)
        if len(calls) > limit:
            raise RuntimeError("the builder ran more than once")
        return plan

    return build, calls


def test_explain_analyze_runs_the_deferred_right_side_of_a_plan_once():
    build, calls = _counted_builder()
    plan = _plain().join(_piv(_PA)._later("count right", build), on="k").shift()
    plan.collect()
    assert len(calls) == 1
    calls.clear()
    text = plan.explain(analyze=True)
    assert len(calls) == 1, text
    assert "rows out" in text


def test_explain_analyze_of_a_concat_runs_the_deferred_other_side_once():
    build, calls = _counted_builder()
    plan = _piv(_PA).concat(_piv(_PB)._later("count other", build)).shift()
    plan.collect()
    assert len(calls) == 1
    calls.clear()
    text = plan.explain(analyze=True)
    assert len(calls) == 1, text


def test_explain_analyze_reports_each_side_that_the_plan_collects():
    joined = _plain().join(_piv(_PA), on="k")
    text = joined.explain(analyze=True)
    assert "side of join" in text, text
    side = text[text.index("side of join") :]
    assert "pivot" in side and "scan [k, on, w]" in side and "rows out" in side, text
    concat = _piv(_PA).concat(_piv(_PB)).shift().explain(analyze=True)
    assert "side of concat" in concat, concat
    assert concat.count("scan [k, on, w]") >= 2, concat


def _nested_concat(depth, right, first=None):
    """`depth` concats nested to the right (the new leaf first) or to the left.
    `first` is the leaf that the deepest concat adds."""
    plan = _plain()
    for at in range(depth):
        leaf = first if at == 0 and first is not None else _plain()
        plan = leaf.concat(plan) if right else plan.concat(leaf)
    return plan


def _nested_concat_times(right):
    """The best seconds to collect 500 and 8000 nested concats. The runs take
    turns, and more follow while a busy machine keeps the ratio high."""
    plans = {depth: _nested_concat(depth, right) for depth in (500, 8000)}
    best = dict.fromkeys(plans, float("inf"))
    for run in range(40):
        for depth, plan in plans.items():
            start = time.perf_counter()
            frame = plan.collect()
            best[depth] = min(best[depth], time.perf_counter() - start)
            assert frame.num_rows == 3 * (depth + 1)
        if run >= 4 and best[8000] < 64 * best[500]:
            break
    return [best[500], best[8000]]


def _nested_concat_times_right():
    return _nested_concat_times(True)


def _nested_concat_times_left():
    return _nested_concat_times(False)


@_TIMES
@pytest.mark.serial
@pytest.mark.parametrize("side", ["right", "left"])
def test_collecting_a_deeply_nested_concat_grows_with_its_depth_not_faster(side):
    """Sixteen times the depth is 16 times the work, and 256 times when the work
    grows with the square of the depth."""
    shallow, deep = _in_a_child(f"_nested_concat_times_{side}")
    assert deep < 64 * shallow, (shallow, deep)


def _deep_concat_runs():
    import weakref

    import numpy as np

    out = {}
    for right in (True, False):
        # The leaf of the deepest concat reads this array in place, so the
        # array goes only with the native ops of the plan.
        keys = np.arange(3)
        buffer = weakref.ref(keys)
        leaf = _lz({"k": Series.from_numpy(keys), "v": [10, 20, 30]})
        plan = _nested_concat(10000, right, leaf)
        del keys, leaf
        text = plan.explain(analyze=True)
        done = [
            plan.collect().num_rows,
            plan.head(4).collect().num_rows,
            sum(frame.num_rows for frame in plan.stream()),
            plan.explain().count("concat"),
            "rows out 30003," in text,
        ]
        done.append(buffer() is not None)
        # The plan goes on a thread of the default stack size.
        held = [plan]
        del plan
        thread = threading.Thread(target=held.clear)
        thread.start()
        thread.join()
        done.append(buffer() is None)
        out["right" if right else "left"] = done
    return out


def test_a_plan_of_ten_thousand_nested_concats_runs_explains_and_is_freed():
    pytest.importorskip("numpy")
    assert _in_a_child("_deep_concat_runs") == {
        "right": [30003, 4, 30003, 1, True, True, True],
        "left": [30003, 4, 30003, 10000, True, True, True],
    }


class _Marker(Exception):
    pass


class _Other(Exception):
    pass


def _failing_plan(raise_one):
    """A plan named by its data whose deferred step raises what `raise_one` makes."""

    def build(plan):
        raise raise_one()

    return _piv(_PA)._later("fail", build)


def _wait_done(handle, seconds=30):
    deadline = time.monotonic() + seconds
    while not handle.done():
        assert time.monotonic() < deadline, "the task did not end"
        time.sleep(0.001)


def test_a_failed_handle_raises_the_same_exception_every_time_it_is_read():
    handle = _failing_plan(lambda: _Marker("kept")).collect_async()
    _wait_done(handle)
    seen = []
    for _ in range(3):
        with pytest.raises(_Marker) as raised:
            handle.get()
        seen.append(raised.value)
    assert seen[0] is seen[1] is seen[2]
    assert seen[0].args == ("kept",)
    with pytest.raises(_Marker):
        handle.wait()


def test_a_failed_handle_keeps_its_exception_while_other_plans_fail():
    first = _failing_plan(lambda: _Marker("first")).collect_async()
    _wait_done(first)
    others = [_failing_plan(lambda: _Other("other")).collect_async() for _ in range(40)]
    for task in others:
        _wait_done(task)
    with pytest.raises(_Marker) as raised:
        first.get()
    assert raised.value.args == ("first",)
    for task in others:
        with pytest.raises(_Other):
            task.get()


def _failing_with_payloads(refs, gate=None):
    import weakref

    class Payload:
        pass

    def build(plan):
        payload = Payload()
        refs.append(weakref.ref(payload))
        if gate is not None:
            gate.wait(30)
        raise _Marker(payload)

    return _piv(_PA)._later("fail", build)


def _wait_until(true, what, seconds=30):
    deadline = time.monotonic() + seconds
    while not true():
        assert time.monotonic() < deadline, what
        time.sleep(0.001)


@pytest.mark.parametrize(
    "start",
    [lambda plan: plan.stream(), lambda plan: plan.__arrow_c_stream__()],
    ids=["stream", "arrow"],
)
def test_a_dropped_failed_stream_frees_what_its_exception_captured(start):
    refs = []
    count = 40
    streams = [start(_failing_with_payloads(refs)) for _ in range(count)]
    _wait_until(lambda: len(refs) == count, "a stream did not fail")
    del streams
    _wait_until(lambda: not any(ref() for ref in refs), "a dropped stream kept its exception")


def test_a_stream_dropped_before_it_fails_frees_what_its_exception_captured():
    refs = []
    gate = threading.Event()
    stream = _failing_with_payloads(refs, gate).stream()
    _wait_until(lambda: refs, "the callback did not run")
    del stream
    gate.set()
    _wait_until(lambda: refs[0]() is None, "the dropped stream kept its exception")


def test_a_dropped_failed_handle_frees_what_its_exception_captured():
    import gc
    import weakref

    class Payload:
        pass

    refs = []

    def build(plan):
        payload = Payload()
        refs.append(weakref.ref(payload))
        raise _Marker(payload)

    handle = _piv(_PA)._later("fail", build).collect_async()
    _wait_done(handle)
    assert refs[0]() is not None  # kept for as long as the handle lives
    del handle
    gc.collect()
    assert refs[0]() is None
