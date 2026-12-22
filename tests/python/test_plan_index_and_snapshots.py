# SPDX-License-Identifier: MIT
"""A plan gives what the eager frame gives for the index ops (`reset_index`,
`set_index`, `gather_every`, `drop_duplicates`), whether it is plain or waits
on a pivot, and a plan step keeps its key and value as they were when it was
added: copies, never an object the caller can change."""

import pytest

from dftracer.utils import DataFrame, Series, collect_all

RAW = {"k": [1, 1, 2, 3, 3], "on": ["a", "b", "a", "c", "a"], "w": [5, 6, 7, 8, 9]}
PLAIN = {"k": [1, 2, 3], "g": [4, 5, 6], "x": [7, 8, 9]}
DUPLICATED = {"k": [1, 2, 3, 4], "g": [1, 1, 2, 2], "x": [5, 5, 6, 7]}
DUPLICATED_RAW = {"k": [1, 2, 3, 4], "on": ["a", "a", "a", "a"], "w": [5, 5, 6, 5]}
BATCHES = (0, 1, 4096)


def _snap(thunk):
    try:
        out = thunk()
    except Exception as ex:  # noqa: BLE001
        return ("err", type(ex).__name__, ex.args)
    return ("ok", list(out.columns), out.to_dicts(), list(out.index_names()))


def _runs(plan, batches=BATCHES):
    out = [(f"collect({b})", _snap(lambda b=b: plan.collect(b))) for b in batches]
    out.append(("async", _snap(lambda: plan.collect_async().get())))
    out.append(("collect_all", _snap(lambda: collect_all([plan])[0])))
    return out


def _same_as_eager(eager, plan):
    want = _snap(eager)
    for how, got in _runs(plan):
        assert got == want, (how, got, want)
    return want


def _pivot(raw=RAW):
    return DataFrame(raw).pivot("k", "on", "w"), DataFrame(raw).lazy().pivot("k", "on", "w")


# -- reset_index puts the index columns first, in level order -------------------

_SHAPES = {
    "plain_one": lambda f: f.set_index("g"),
    "plain_two": lambda f: f.set_index(["x", "k"]),
    "plain_two_reversed": lambda f: f.set_index(["g", "k"]),
    "plain_hidden_and_named": lambda f: f.set_index("g", append=True),
    "plain_hidden_one": lambda f: f,
}


@pytest.mark.parametrize("name", sorted(_SHAPES))
def test_reset_index_of_a_plain_plan_puts_the_index_columns_first(name):
    shape = _SHAPES[name]
    _same_as_eager(
        lambda: shape(DataFrame(PLAIN)).reset_index(),
        shape(DataFrame(PLAIN).lazy()).reset_index(),
    )


@pytest.mark.parametrize("name", sorted(set(_SHAPES) - {"plain_hidden_one"}))
def test_reset_index_after_a_selection_puts_the_index_columns_first(name):
    shape = _SHAPES[name]
    _same_as_eager(
        lambda: shape(DataFrame(PLAIN)).iloc[[2, 0]].reset_index(),
        shape(DataFrame(PLAIN).lazy()).iloc[[2, 0]].reset_index(),
    )


_WAITING = {
    "one": lambda f: f.set_index("a"),
    "two": lambda f: f.set_index(["b", "k"]),
    "one_after_loc": lambda f: f.set_index("k").loc[[1, 3], ["a"]],
    "two_after_iloc": lambda f: f.set_index(["k", "a"]).iloc[[1, 0]],
    "hidden_and_named": lambda f: f.iloc[[1, 0]].set_index("k", append=True),
}


@pytest.mark.parametrize("name", sorted(_WAITING))
def test_reset_index_of_a_waiting_plan_puts_the_index_columns_first(name):
    shape = _WAITING[name]
    eager, plan = _pivot()
    _same_as_eager(lambda: shape(eager).reset_index(), shape(plan).reset_index())


def test_reset_index_names_the_index_columns_first_not_where_they_sit():
    plan = DataFrame(PLAIN).lazy().set_index("g").reset_index()
    assert list(plan.columns) == ["g", "k", "x"]
    assert list(plan.collect().columns) == ["g", "k", "x"]


# -- set_index checks its keys against the data columns -------------------------


def _refused(thunk):
    with pytest.raises(KeyError) as info:
        thunk()
    return info.value.args


def test_set_index_of_the_column_that_is_the_index_is_the_error_eager_gives():
    want = _refused(lambda: DataFrame(PLAIN).set_index("k").set_index("k"))
    assert want == ("None of ['k'] are in the columns",)
    plan = DataFrame(PLAIN).lazy()
    assert _refused(lambda: plan.set_index("k").set_index("k")) == want


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("keys", ["k", ["x"], ["g", "k"]])
def test_set_index_of_an_index_level_is_the_error_eager_gives(keys, append):
    base = DataFrame(PLAIN).set_index(["k", "x"])
    want = _snap(lambda: base.set_index(keys, append=append))
    assert want[0] == "err" and want[1] == "KeyError"
    plan = DataFrame(PLAIN).lazy().set_index(["k", "x"])
    assert _snap(lambda: plan.set_index(keys, append=append).collect()) == want


@pytest.mark.parametrize("append", [False, True])
def test_set_index_of_an_index_level_of_a_waiting_plan_is_the_error_eager_gives(append):
    eager, plan = _pivot()
    want = _snap(lambda: eager.set_index("k").set_index("k", append=append))
    assert want[:2] == ("err", "KeyError")
    deferred = plan.set_index("k").set_index("k", append=append)
    for how, got in _runs(deferred):
        assert got == want, (how, got, want)


# -- gather_every and drop_duplicates keep the index ----------------------------


@pytest.mark.parametrize("keys", ["k", ["k", "g"]])
def test_gather_every_keeps_the_index_of_a_plain_plan(keys):
    got = _same_as_eager(
        lambda: DataFrame(DUPLICATED).set_index(keys).gather_every(2),
        DataFrame(DUPLICATED).lazy().set_index(keys).gather_every(2),
    )
    assert got[3] == ([keys] if isinstance(keys, str) else keys)


def test_gather_every_keeps_the_index_of_a_waiting_plan():
    eager, plan = _pivot(DUPLICATED_RAW)
    got = _same_as_eager(
        lambda: eager.set_index("k").gather_every(2), plan.set_index("k").gather_every(2)
    )
    assert got[3] == ["k"]


@pytest.mark.parametrize("keys", ["k", ["k", "g"]])
def test_drop_duplicates_of_a_plain_plan_compares_the_data_columns_only(keys):
    got = _same_as_eager(
        lambda: DataFrame(DUPLICATED).set_index(keys).drop_duplicates(),
        DataFrame(DUPLICATED).lazy().set_index(keys).drop_duplicates(),
    )
    assert got[0] == "ok" and len(got[2]) < len(DUPLICATED["k"])


def test_drop_duplicates_of_a_waiting_plan_compares_the_data_columns_only():
    eager, plan = _pivot(DUPLICATED_RAW)
    got = _same_as_eager(
        lambda: eager.set_index("k").drop_duplicates(), plan.set_index("k").drop_duplicates()
    )
    assert len(got[2]) == 2


def test_drop_duplicates_with_a_subset_and_unique_are_unchanged():
    frame = DataFrame(DUPLICATED)
    plan = frame.lazy()
    _same_as_eager(
        lambda: frame.set_index("k").drop_duplicates(subset=["g"]),
        plan.set_index("k").drop_duplicates(subset=["g"]),
    )
    _same_as_eager(lambda: frame.set_index("k").unique(), plan.set_index("k").unique())


# -- a step keeps the Series it was given, as it was ----------------------------


def _source():
    raw = DataFrame({"k": [1, 2, 3], "g": ["a", "a", "b"], "v": [10, 20, 30]})
    return raw.lazy().pivot("k", "g", "v").set_index("k")


def _written(plan):
    return plan.collect().to_dicts()


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_an_assignment_keeps_the_series_value_it_was_given(accessor):
    plan = _source()
    eager = plan.collect()
    value = Series.from_list([88])
    key = ([1], ["a"]) if accessor == "loc" else ([0], [0])
    getattr(plan, accessor)[key] = value
    getattr(eager, accessor)[key] = value
    value[1] = 99
    assert _written(plan) == eager.to_dicts()
    assert _written(plan)[0]["a"] == 88
    assert _snap(plan.collect) == _snap(lambda: plan.collect_async().get())


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_a_read_keeps_the_series_key_it_was_given(accessor):
    plan = _source()
    eager_frame = plan.collect()
    key = Series.from_list([1] if accessor == "loc" else [0])
    taken = getattr(plan, accessor)[key]
    want = getattr(eager_frame, accessor)[key].to_dicts()
    key[1] = 2
    assert taken.collect().to_dicts() == want
    assert len(want) == 1


@pytest.mark.parametrize("accessor", ["loc", "iloc"])
def test_an_assignment_keeps_the_series_key_it_was_given(accessor):
    plan = _source()
    eager = plan.collect()
    key = Series.from_list([1] if accessor == "loc" else [0])
    getattr(plan, accessor)[key, "a" if accessor == "loc" else 0] = 5
    getattr(eager, accessor)[key, "a" if accessor == "loc" else 0] = 5
    key[1] = 2
    assert _written(plan) == eager.to_dicts()


# -- drop_duplicates of a waiting plan runs the eager op -------------------------


def _dummies(frame, subset=None):
    return frame.to_dummies("kind").drop_duplicates(subset)


@pytest.mark.parametrize("subset", [None, "kind_a", ["kind_a", "kind_b"]])
def test_drop_duplicates_of_a_waiting_plan_keeps_the_index_of_the_rows_it_keeps(subset):
    raw = DataFrame({"k": [1, 2, 3], "kind": ["a", "a", "b"]})
    got = _same_as_eager(
        lambda: _dummies(raw.select("kind"), subset),
        _dummies(raw.lazy().select("kind"), subset),
    )
    assert got[0] == "ok"
    assert got[3] == ["__index_level_0__"]
    assert [row["kind_a"] for row in got[2]] == [1, 0]


def test_drop_duplicates_of_a_waiting_plan_with_only_index_columns_is_the_eager_result():
    raw = DataFrame({"k": [1, 2, 3], "kind": ["a", "a", "b"], "v": [5, 5, 5]})
    pivot = lambda x: x.pivot(index="k", on="kind", values="v", agg="sum")  # noqa: E731
    got = _same_as_eager(
        lambda: pivot(raw).set_index(["k", "a", "b"]).drop_duplicates(),
        pivot(raw.lazy()).set_index(["k", "a", "b"]).drop_duplicates(),
    )
    assert got[0] == "ok"


def test_drop_duplicates_of_a_plain_plan_with_only_index_columns_is_the_eager_result():
    raw = DataFrame({"k": [1, 2, 3], "kind": ["a", "a", "b"], "v": [5, 5, 5]})
    _same_as_eager(
        lambda: raw.set_index(["k", "kind", "v"]).drop_duplicates(),
        raw.lazy().set_index(["k", "kind", "v"]).drop_duplicates(),
    )


def test_unique_keys_on_the_index_columns_and_drop_duplicates_does_not():
    raw = DataFrame({"k": [1, 2, 3], "v": [5, 5, 6]})
    indexed = raw.lazy().set_index("k")
    assert len(indexed.unique().collect()) == 3
    assert len(indexed.drop_duplicates().collect()) == 2
    assert len(raw.set_index("k").unique()) == 3
    assert len(raw.set_index("k").drop_duplicates()) == 2


def test_the_native_drop_duplicates_does_not_compare_the_index_columns():
    from dftracer.utils import dftracer_utils_ext as ext

    frame = DataFrame({"k": [1, 2, 3], "v": [4, 4, 5]})
    indexed = frame.set_index("k")
    lazy = indexed.lazy().drop_duplicates().collect()
    assert indexed.drop_duplicates().to_dicts() == lazy.to_dicts()
    assert len(ext.DataFrame.drop_duplicates(indexed)) == len(lazy) == 2
    assert len(ext.DataFrame.unique(indexed)) == 3
    assert len(ext.DataFrame.drop_duplicates(frame)) == 3
    assert len(ext.DataFrame.drop_duplicates(indexed, ["k"])) == 3
