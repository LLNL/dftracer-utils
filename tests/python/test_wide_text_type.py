# SPDX-License-Identifier: MIT
"""Text with 64-bit offsets keeps its type where the engine joins columns, so a
stream has one schema and the text works as narrow text does."""

from __future__ import annotations

import io

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, DType, Series, col, lit, when  # noqa: E402

ROWS = 40_000
WIDE = {pa.large_string(): pa.string(), pa.large_binary(): pa.binary()}
wide_types = pytest.mark.parametrize("wide", list(WIDE), ids=str)


def _values(rows, wide, keys=700):
    text = [
        None if i % 97 == 0 else ("k%d" if i % 2 else "a value longer than twelve %d") % (i % keys)
        for i in range(rows)
    ]
    if wide == pa.large_binary():
        return [None if x is None else x.encode() for x in text]
    return text


def _frame(rows, wide, dtype=None, name="v", chunk=None, keys=700):
    text = pa.array(_values(rows, wide, keys), dtype or wide)
    table = pa.table({"s": text, name: range(rows)})
    if chunk:
        table = pa.Table.from_batches(table.to_batches(max_chunksize=chunk))
    return DataFrame.from_arrow(table)


def _stream(lazy):
    """The Arrow type of ``s`` and the rows that ``lazy`` streams, valid throughout."""
    table = pa.RecordBatchReader.from_stream(lazy).read_all()
    table.validate(full=True)
    return table.schema.field("s").type, table.to_pylist()


def _sorted(rows):
    return sorted(rows, key=repr)


@wide_types
def test_a_concat_is_wide_when_a_part_is(wide):
    part, narrow = _frame(500, wide), _frame(500, wide, WIDE[wide])
    values = _values(500, wide)
    for a, b in ((part, part), (part, narrow), (narrow, part)):
        for out in (a.concat(b), a.lazy().concat(b.lazy()).collect()):
            table = out.to_arrow()
            table.validate(full=True)
            assert table.schema.field("s").type == wide
            assert table["s"].to_pylist() == values * 2
    assert narrow.concat(narrow)["s"].dtype in (DType.STRING, DType.BINARY)


@wide_types
def test_a_lazy_concat_streams_one_type(wide):
    part, narrow = _frame(500, wide), _frame(500, wide, WIDE[wide])
    joined = part.concat(part)
    want = part.to_arrow().to_pylist()
    for first, second in ((narrow, part), (part, narrow), (part, joined), (joined, part)):
        plan = first.lazy().concat(second.lazy())
        assert plan.schema["s"] == part["s"].dtype
        dtype, rows = _stream(plan)
        assert dtype == wide
        assert rows == want * (len(rows) // len(want))
        assert len(rows) == len(first) + len(second)


@wide_types
@pytest.mark.parametrize("how", ["inner", "left", "right", "outer"])
def test_a_lazy_join_streams_the_wide_key(wide, how):
    # The build side is large enough that the join concatenates its chunks.
    def plan(dtype):
        left = _frame(90, wide, dtype)
        right = _frame(70_000, wide, dtype, name="w", chunk=35_000, keys=70_000)
        return left.lazy().join(right.lazy(), on="s", how=how)

    want = _sorted(_stream(plan(WIDE[wide]))[1])
    dtype, rows = _stream(plan(wide))
    assert dtype == wide
    assert _sorted(rows) == want


@wide_types
@pytest.mark.parametrize("by", ["v", "s"])
def test_a_sort_that_spills_keeps_the_type(wide, by):
    chunks = _frame(ROWS, wide, chunk=9000)
    want = chunks.sort(by, descending=True).to_arrow()["s"].to_pylist()
    plan = chunks.lazy().sort(by, descending=True)
    for lazy in (plan, plan.memory_budget(1 << 20)):
        assert lazy.collect().to_arrow().schema.field("s").type == wide
        dtype, rows = _stream(lazy)
        assert dtype == wide
        assert [r["s"] for r in rows] == want


@wide_types
def test_unpivot_keeps_the_type(wide):
    s = _frame(300, wide)["s"]
    out = DataFrame({"v": range(300), "a": s, "b": s}).unpivot(["v"], ["a", "b"]).to_arrow()
    assert out.schema.field("value").type == wide
    assert out["value"].to_pylist() == _values(300, wide) * 2


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()], ids=str)
def test_joined_slices_of_one_column_export_every_byte(dtype):
    frame = DataFrame.from_arrow(
        pa.table({"s": pa.array([f"ROW {i} is longer than twelve" for i in range(1000)], dtype)})
    ).with_columns(col("s").str.lower().alias("s"))
    for first, second in ((0, 500), (500, 0)):
        table = frame.slice(first, 10).concat(frame.slice(second, 10)).to_arrow()
        table.validate(full=True)
        sink = io.BytesIO()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        back = pa.ipc.open_stream(sink.getvalue()).read_all()
        back.validate(full=True)
        assert back["s"].to_pylist() == [
            f"row {i} is longer than twelve"
            for start in (first, second)
            for i in range(start, start + 10)
        ]


TEXT = ["a", None, "a value longer than twelve", "b", "", "a"]


def _text(dtype, joined):
    if not joined:
        return DataFrame.from_arrow(pa.table({"s": pa.array(TEXT, dtype), "v": range(6)}))
    parts = [
        DataFrame.from_arrow(pa.table({"s": pa.array(TEXT[lo:hi], dtype), "v": range(lo, hi)}))
        for lo, hi in ((0, 3), (3, 6))
    ]
    return parts[0].concat(parts[1])


OPS = {
    "fillna": lambda f: f["s"].fillna("fill"),
    "fill_null": lambda f: f["s"].fill_null("a fill longer than twelve"),
    "frame fillna": lambda f: f.fillna("fill")["s"],
    "expression fill_null": lambda f: f.with_columns(col("s").fill_null("fill").alias("s"))["s"],
    "lazy fill_null": lambda f: (
        f.lazy().with_columns(col("s").fill_null("fill").alias("s")).collect()["s"]
    ),
    "when with a literal": lambda f: f.with_columns(
        when(col("v") > 2).then(col("s")).otherwise(lit("other")).alias("s")
    )["s"],
    "replace": lambda f: f["s"].replace("a", "z"),
    "replace by dict": lambda f: f["s"].replace({"a": "z", "b": None}),
    "frame replace": lambda f: f.replace("a", "z")["s"],
    "frame isin": lambda f: f.isin(["a", "b"])["s"],
    "frame eq": lambda f: f[["s"]].eq("a")["s"],
    "cast to binary": lambda f: f["s"].cast(DType.BINARY),
    "encode": lambda f: f["s"].str.encode(),
}


@pytest.mark.parametrize("joined", [False, True], ids=["flat", "joined"])
@pytest.mark.parametrize("op", list(OPS))
def test_wide_text_gives_what_narrow_text_gives(op, joined):
    want = OPS[op](_text(pa.string(), joined))
    got = OPS[op](_text(pa.large_string(), joined))
    assert got.to_list() == want.to_list()
    assert got.dtype == (DType.LARGE_STRING if want.dtype == DType.STRING else want.dtype)


@wide_types
def test_where_takes_text_of_both_widths(wide):
    values = _values(4, wide, 4)
    a, b = pa.array(values, wide), pa.array(values[::-1], WIDE[wide])
    mask = Series([True, False, False, True])
    for left, right in ((a, b), (b, a)):
        out = Series.from_arrow(left).where(mask, Series.from_arrow(right))
        x, y = left.to_pylist(), right.to_pylist()
        assert out.to_list() == [x[0], y[1], y[2], x[3]]
        assert out.dtype in (DType.LARGE_STRING, DType.LARGE_BINARY)


def test_wide_text_is_selected_as_text():
    assert _text(pa.large_string(), False).select_dtypes(include="string").columns == ["s"]


@pytest.mark.parametrize("joined", [False, True], ids=["flat", "joined"])
def test_a_text_key_of_either_width_goes_to_one_partition(joined):
    def keys(dtype):
        parts = _text(dtype, joined).hash_partition(["s"], 4)
        return [p["s"].to_list() for p in parts]

    want = keys(pa.string())
    assert sum(bool(p) for p in want) > 1
    assert keys(pa.large_string()) == want


def test_a_wide_text_list_filters_a_column():
    wanted = _text(pa.large_string(), True)["s"].drop_nulls()
    assert isinstance(wanted, Series)
    frame = _text(pa.string(), False)
    assert frame.filter(frame["s"].is_in(wanted))["v"].to_list() == [0, 2, 3, 4, 5]
