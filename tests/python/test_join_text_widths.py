# SPDX-License-Identifier: MIT
"""A join of text columns that differ in the width of their offsets, or that
spills: each column has one type in every batch of its Arrow stream."""

import functools

import pytest

from dftracer.utils import DataFrame

pa = pytest.importorskip("pyarrow")

_LEFT = range(0, 300)
_RIGHT = range(200, 900)
_SMALL_BUDGET = 16384


def _text(i, kind):
    text = f"the key of row {i}"
    binary = pa.types.is_binary(kind) or pa.types.is_large_binary(kind)
    return text.encode() if binary else text


def _scan(rows, kind, name, morsel=50):
    """The rows as a plan that gives them `morsel` at a time."""
    parts = []
    for at in range(0, len(rows), morsel):
        some = rows[at : at + morsel]
        keys = pa.array([_text(i, kind) for i in some], kind)
        parts.append(DataFrame.from_arrow(pa.table({"k": keys, name: list(some)})).lazy())
    return functools.reduce(lambda a, b: a.concat(b), parts)


def _want(kind, how):
    first = 0 if how == "outer" else _RIGHT[0]
    return [
        (_text(i, kind), i if i in _LEFT else None, i if i in _RIGHT else None)
        for i in range(first, _RIGHT[-1] + 1)
    ]


@pytest.mark.parametrize("how", ["right", "outer"])
@pytest.mark.parametrize("morsel", [50, 1000], ids=["morsels", "one_morsel"])
@pytest.mark.parametrize("spills", [False, True], ids=["memory", "spilled"])
@pytest.mark.parametrize(
    "left, right",
    [
        (pa.large_string(), pa.string()),
        (pa.string(), pa.large_string()),
        (pa.large_string(), pa.large_string()),
        (pa.large_binary(), pa.binary()),
        (pa.binary(), pa.large_binary()),
        (pa.large_binary(), pa.large_binary()),
    ],
    ids=str,
)
def test_a_join_streams_its_key_in_the_left_type(
    left, right, spills, morsel, how, tmp_path, monkeypatch
):
    def plan():
        lazy = _scan(_LEFT, left, "l")
        if spills:
            lazy = lazy.memory_budget(_SMALL_BUDGET)
        return lazy.join(_scan(_RIGHT, right, "r", morsel), on="k", how=how)

    # Only a join that writes to disk asks for the folder, which is a file here.
    (tmp_path / "file").write_text("x")
    monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(tmp_path / "file" / "sub"))
    if spills:
        with pytest.raises(Exception, match="DFTRACER_UTILS_SPILL_DIR"):
            plan().collect()
        monkeypatch.setenv("DFTRACER_UTILS_SPILL_DIR", str(tmp_path))

    reader = pa.RecordBatchReader.from_stream(plan())
    batches = list(reader)
    assert len(batches) > 1
    assert {b.schema.field("k").type for b in batches} == {reader.schema.field("k").type}
    # Text joined from several morsels may leave as views of the same text.
    views = {pa.string(): pa.string_view(), pa.binary(): pa.binary_view()}
    assert reader.schema.field("k").type in (left, views.get(left))
    table = pa.Table.from_batches(batches)
    table.validate(full=True)
    rows = sorted(zip(*(table.column(c).to_pylist() for c in ("k", "l", "r"))), key=lambda r: r[0])
    assert rows == sorted(_want(left, how), key=lambda r: r[0])


def test_a_spooled_cross_join_streams_its_right_text_in_one_type():
    def right(at, rows):
        text = [f"{i:080d}" for i in range(at, at + rows)]
        return DataFrame.from_arrow(pa.table({"r": pa.array(text, pa.large_string())})).lazy()

    # The last two morsels are a chunk of the spool alone, with nothing to join.
    morsels = right(0, 10).concat(right(10, 2)).concat(right(12, 2))
    left = DataFrame.from_arrow(pa.table({"l": [1]})).lazy().memory_budget(1024)
    reader = pa.RecordBatchReader.from_stream(left.join(morsels, how="cross"))
    batches = list(reader)
    assert len(batches) > 1
    assert {b.schema.field("r").type for b in batches} == {pa.large_string()}
    rows = pa.Table.from_batches(batches).column("r").to_pylist()
    assert sorted(rows) == [f"{i:080d}" for i in range(14)]


@pytest.mark.parametrize("how", ["right", "outer"])
@pytest.mark.parametrize(
    "left, right",
    [(pa.large_string(), pa.string()), (pa.large_binary(), pa.binary())],
    ids=str,
)
def test_an_eager_join_gives_its_key_in_the_left_type(left, right, how):
    def frame(keys, kind):
        values = [k.encode() if pa.types.is_large_binary(left) else k for k in keys]
        return DataFrame.from_arrow(pa.table({"k": pa.array(values, kind)}))

    out = pa.table(frame(["a"], left).join(frame(["a", "b"], right), on="k", how=how))
    assert out.schema.field("k").type == left
    want = frame(["a", "b"], left)
    assert sorted(out.column("k").to_pylist()) == want["k"].to_list()
