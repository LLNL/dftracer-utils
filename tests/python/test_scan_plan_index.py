# SPDX-License-Identifier: MIT
"""Index steps on a plan over a scan whose columns the schema does not declare.

The genesis scan declares ``gtype``, ``run`` and ``ts``; ``count``, ``v.p50``
and ``v.p99`` come back from the file. A step that uses the index must keep
those columns, order them as the eager frame does, and keep the scan
streaming (no step that waits for the whole result).
"""

import gzip
import json

import pytest

import dftracer.utils as dftu
from dftracer.utils import col

BATCHES = (0, 1, 4096)


def _write(path, row):
    with gzip.open(path, "wt") as out:
        for i in range(12):
            out.write(json.dumps(row(i)) + "\n")
    return str(path)


@pytest.fixture(scope="module")
def distinct(tmp_path_factory):
    """Rows that differ only in columns the schema does not declare."""
    path = tmp_path_factory.mktemp("scan") / "distinct.ndjson.gz"
    return _write(
        path,
        lambda i: {
            "gtype": "func",
            "run": "ab",
            "ts": i // 2,
            "v": {"p50": i, "p99": 1},
            "count": i,
        },
    )


@pytest.fixture(scope="module")
def pairs(tmp_path_factory):
    """Rows that come in identical pairs."""
    path = tmp_path_factory.mktemp("scan") / "pairs.ndjson.gz"
    return _write(
        path,
        lambda i: {
            "gtype": "func",
            "run": "ab",
            "ts": i // 2,
            "v": {"p50": i // 2, "p99": 1},
            "count": i // 2,
        },
    )


def _viewer(path):
    return dftu.trace.TraceViewer(path, record_schema="genesis").duql('gtype == "func"')


def _sources(path):
    return {"viewer": _viewer(path), "lazy": _viewer(path).lazy()}


def _rows(frame):
    return sorted(json.dumps(r, sort_keys=True) for r in frame.to_dicts())


def _same(plan, want, *, ordered, index=True):
    """The plan result equals the eager one for every batch size."""
    for batch in BATCHES:
        got = plan.collect(batch)
        if index:
            assert list(got.index_names()) == list(want.index_names()), batch
        if ordered:
            assert list(got.columns) == list(want.columns), batch
        else:
            assert sorted(got.columns) == sorted(want.columns), batch
        assert _rows(got) == _rows(want), batch


_SOURCE = pytest.mark.parametrize("source", ["viewer", "lazy"])


# -- drop_duplicates compares every column the scan returns --------------------


@_SOURCE
@pytest.mark.parametrize("data", ["distinct", "pairs"])
@pytest.mark.parametrize(
    "step",
    [
        pytest.param(lambda x: x.set_index("ts").drop_duplicates(), id="set_index"),
        pytest.param(lambda x: x.set_index(["run", "ts"]).drop_duplicates(), id="set_index_two"),
        pytest.param(lambda x: x.set_index("ts").drop_duplicates(["gtype"]), id="subset"),
        pytest.param(lambda x: x.set_index("ts").drop_duplicates("count"), id="subset_scan_column"),
    ],
)
def test_drop_duplicates_keys_on_every_column_the_scan_returns(request, source, data, step):
    path = request.getfixturevalue(data)
    full = _viewer(path).collect()
    _same(step(_sources(path)[source]), step(full), ordered=False)


@_SOURCE
@pytest.mark.parametrize("data", ["distinct", "pairs"])
def test_a_plain_drop_duplicates_keys_on_every_column_the_scan_returns(request, source, data):
    path = request.getfixturevalue(data)
    want = _viewer(path).collect().drop_duplicates()
    _same(_sources(path)[source].drop_duplicates(), want, ordered=False, index=False)


@_SOURCE
def test_drop_duplicates_of_pairs_drops_one_row_of_each(pairs, source):
    plan = _sources(pairs)[source].set_index("ts").drop_duplicates()
    assert len(plan.collect()) == 6


@_SOURCE
def test_drop_duplicates_of_distinct_rows_keeps_every_row(distinct, source):
    plan = _sources(distinct)[source].set_index("ts").drop_duplicates()
    assert len(plan.collect()) == 12


# -- set_index and reset_index keep the columns the scan returns ---------------

_STEPS = {
    "set_replace": lambda x: x.set_index("ts").set_index("run"),
    "set_replace_two": lambda x: x.set_index(["run", "ts"]).set_index("gtype"),
    "set_append": lambda x: x.set_index("ts").set_index("run", append=True),
    "reset_drop": lambda x: x.set_index("ts").reset_index(drop=True),
    "reset_drop_appended": lambda x: x.set_index("ts", append=True).reset_index(drop=True),
    "reset_drop_two": lambda x: x.set_index(["run", "ts"]).reset_index(drop=True),
}

# The plan before the reset_index step: the step moves its index to the front.
_BEFORE_RESET = {
    "reset": lambda x: x.set_index("ts"),
    "reset_scan_column": lambda x: x.set_index("gtype"),
    "reset_two": lambda x: x.set_index(["run", "ts"]),
    "reset_hidden_name": lambda x: x.set_index("ts", append=True),
    "reset_after_set": lambda x: x.set_index("ts").set_index("run"),
    "reset_after_head": lambda x: x.set_index("ts").head(5),
    "reset_after_iloc": lambda x: x.set_index("ts").iloc[2:9],
    "reset_after_filter": lambda x: x.set_index("ts").filter(col("count") > 3),
    "reset_after_drop": lambda x: x.set_index("ts").drop("run"),
    "reset_after_drop_scan_column": lambda x: x.set_index("ts").drop("count"),
}


@_SOURCE
@pytest.mark.parametrize("name", sorted(_STEPS))
def test_an_index_step_keeps_the_columns_the_scan_returns(distinct, source, name):
    full = _viewer(distinct).collect()
    _same(_STEPS[name](_sources(distinct)[source]), _STEPS[name](full), ordered=False)


@_SOURCE
@pytest.mark.parametrize("name", sorted(_BEFORE_RESET))
def test_reset_index_puts_the_index_first_and_keeps_the_other_columns_in_order(
    distinct, source, name
):
    """The index levels come first as the eager frame shows them, then every
    other column in the order the plan gives it without the step. A plan with
    one more step that passes the rows on (a head over every row) stands for
    the plan without the step: a bare scan lists its columns by name, a scan
    with a step lists the declared columns and then the others, and that
    difference is not the step under test."""
    before = _BEFORE_RESET[name]
    full = _viewer(distinct).collect()
    want = before(full).reset_index()
    levels = len(before(full).index_names())
    src = _sources(distinct)[source]
    for batch in BATCHES:
        got = before(src).reset_index().collect(batch)
        assert list(got.columns) == list(want.columns)[:levels] + list(
            before(src).head(10**9).collect(batch).columns
        ), batch
        assert list(got.index_names()) == list(want.index_names()), batch
        assert _rows(got) == _rows(want), batch


# -- they stream ----------------------------------------------------------------

_STREAMING = {
    "reset": lambda x: x.set_index("ts").reset_index(),
    "reset_drop": lambda x: x.set_index("ts").reset_index(drop=True),
    "reset_hidden_name": lambda x: x.set_index("ts", append=True).reset_index(),
    "set_replace": lambda x: x.set_index("ts").set_index("run"),
    "drop_duplicates": lambda x: x.set_index("ts").drop_duplicates(),
    "drop_duplicates_subset": lambda x: x.set_index("ts").drop_duplicates(["gtype", "count"]),
}


@_SOURCE
@pytest.mark.parametrize("name", sorted(_STREAMING))
def test_the_plan_streams_and_defers_no_step(distinct, source, name):
    plan = _STREAMING[name](_sources(distinct)[source])
    chunks = list(plan.stream(1))
    assert len(chunks) > 1
    assert sum(len(c) for c in chunks) == len(plan.collect())
    assert "deferred" not in plan.explain()
