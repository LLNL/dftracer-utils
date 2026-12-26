# SPDX-License-Identifier: MIT
"""Columns of several Arrow batches export under a schema that describes them,
join binary, dictionary and nested children, and give null rows of their own
nested type."""

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series  # noqa: E402

LONG_A = "hello world long str"
LONG_B = "another rather long string"
SELECTION = 3
CHUNKED = 5


def _two(first, second, type_):
    return pa.chunked_array([pa.array(first, type=type_), pa.array(second, type=type_)])


def test_a_list_of_string_views_in_two_batches_keeps_its_text():
    t = pa.list_(pa.string_view())
    col = _two([[LONG_A], None], [["x"]], t)
    out = Series.from_arrow(col).to_arrow()
    assert out.to_pylist() == [[LONG_A], None, ["x"]]


def test_a_struct_of_string_views_in_two_batches_keeps_its_text():
    t = pa.struct([("a", pa.string_view())])
    col = _two([{"a": LONG_A}, None], [{"a": LONG_B}], t)
    out = Series.from_arrow(col).to_arrow()
    assert out.to_pylist() == [{"a": LONG_A}, None, {"a": LONG_B}]


def test_a_table_of_two_batches_with_string_views_round_trips():
    st = pa.struct([("a", pa.string_view())])
    first = pa.table(
        {
            "s": pa.array([LONG_A, "short"], pa.string_view()),
            "st": pa.array([{"a": LONG_A}, None], st),
        }
    )
    second = pa.table(
        {
            "s": pa.array([LONG_B], pa.string_view()),
            "st": pa.array([{"a": LONG_B}], st),
        }
    )
    table = pa.concat_tables([first, second])
    assert table.column("s").num_chunks == 2
    out = pa.table(DataFrame.from_arrow(table))
    assert out.column("s").to_pylist() == [LONG_A, "short", LONG_B]
    assert out.column("st").to_pylist() == [{"a": LONG_A}, None, {"a": LONG_B}]


@pytest.mark.parametrize(
    "type_, first, second",
    [
        (pa.list_(pa.binary()), [[b"ab", None], None], [[b"cd"]]),
        (pa.list_(pa.large_binary()), [[b"ab"], None], [[b"cd", b""]]),
        (pa.list_(pa.binary(4)), [[b"abcd", None], None], [[b"wxyz"]]),
        (pa.binary(4), [b"abcd", None], [b"wxyz"]),
    ],
    ids=["list_binary", "list_large_binary", "list_fixed_size_binary", "fixed_size_binary"],
)
def test_binary_children_of_two_batches_join(type_, first, second):
    s = Series.from_arrow(_two(first, second, type_))
    want = first + second
    assert s.encoding == CHUNKED
    out = s.to_arrow()
    assert out.type == type_
    assert out.to_pylist() == want
    assert s.to_list() == want


def test_a_null_column_like_a_filtered_list_has_the_list_type():
    s = Series.from_arrow(pa.array([[1, 2], [3, 4], [5]]))
    picked = s.filter(Series([True, False, True]))
    assert picked._nulls_like(2).to_arrow().type == pa.list_(pa.int64())


def test_a_null_column_like_a_filtered_struct_has_the_struct_type():
    t = pa.struct([("a", pa.int64())])
    s = Series.from_arrow(pa.array([{"a": 1}, {"a": 2}, {"a": 3}], t))
    picked = s.filter(Series([True, False, True]))
    assert picked._nulls_like(2).to_arrow().type == t


def test_a_null_column_like_a_filtered_map_has_the_map_type():
    t = pa.map_(pa.string(), pa.int64())
    s = Series.from_arrow(pa.array([[("a", 1)], [("b", 2)], [("c", 3)]], t))
    picked = s.filter(Series([True, False, True]))
    assert picked._nulls_like(2).to_arrow().type == t


def test_a_null_column_like_a_fixed_size_binary_keeps_the_width():
    s = Series.from_arrow(pa.array([b"abcd", b"efgh"], pa.binary(4)))
    assert s._nulls_like(3).to_arrow().type == pa.binary(4)


def test_a_diagonal_concat_of_an_all_null_part_and_a_list_works():
    nulls = DataFrame({"x": [None, None]})
    lists = DataFrame({"x": [[1], [2]]})
    out = nulls.concat(lists, how="diagonal").to_arrow().column("x").to_pylist()
    assert out == [None, None, [1], [2]]
    back = lists.concat(nulls, how="diagonal").to_arrow().column("x").to_pylist()
    assert back == [[1], [2], None, None]


def test_a_diagonal_concat_of_a_nested_and_a_scalar_column_fails():
    big = pa.table({"x": pa.array([[1], [2]], pa.large_list(pa.int64()))})
    with pytest.raises(Exception, match="incompatible"):
        DataFrame.from_arrow(big).concat(DataFrame({"x": [1, 2]}), how="diagonal")


def test_filtered_struct_parts_of_a_small_batch_collect_are_flat_chunks():
    t = pa.struct([("a", pa.int64())])
    column = Series.from_arrow(pa.array([{"a": i} for i in range(6)], t))
    picked = column.filter(Series([True, True, True, False, True, True]))
    assert picked.encoding == SELECTION
    df = DataFrame({"s": picked})
    assert df["s"].encoding == SELECTION
    out = df.lazy().collect(batch_size=1)
    assert out["s"].encoding == CHUNKED
    assert pa.table(out).column("s").to_pylist() == [{"a": i} for i in range(6) if i != 3]


DICT = pa.dictionary(pa.int32(), pa.string())


def _dictionary_children():
    return [
        pa.list_(DICT),
        pa.large_list(DICT),
        pa.list_(DICT, 2),
        pa.map_(pa.string(), DICT),
    ]


def _rows(type_, first):
    if pa.types.is_fixed_size_list(type_):
        return [["p", None]] if first else [["q", "q"]]
    if pa.types.is_map(type_):
        return [[("k", "p"), ("l", None)]] if first else [[("k", "q"), ("l", "q")]]
    return [["p", None]] if first else [["q", "q"]]


@pytest.mark.parametrize("type_", _dictionary_children(), ids=str)
def test_a_nested_dictionary_child_exports_a_schema_that_matches(type_):
    one = pa.chunked_array([pa.array(_rows(type_, True), type_)])
    out = Series.from_arrow(one).to_arrow()
    out.validate(full=True)
    assert out.to_pylist() == _rows(type_, True)
    two = pa.chunked_array(
        [pa.array(_rows(type_, True), type_), pa.array(_rows(type_, False), type_)]
    )
    out = Series.from_arrow(two).to_arrow()
    out.validate(full=True)
    assert out.to_pylist() == _rows(type_, True) + _rows(type_, False)


def test_struct_dictionary_children_of_two_batches_keep_their_text_type():
    t = pa.struct([("a", DICT)])
    col = _two([{"a": "p"}, None], [{"a": "q"}], t)
    out = Series.from_arrow(col).to_arrow()
    out.validate(full=True)
    assert out.to_pylist() == [{"a": "p"}, None, {"a": "q"}]
    assert out.type.field("a").type.value_type == pa.string()


def test_a_chunked_dictionary_exports_as_one_dictionary():
    col = _two(["x", "y", None], ["z", "x"], DICT)
    out = Series.from_arrow(col).to_arrow()
    out.validate(full=True)
    assert pa.types.is_dictionary(out.type)
    assert out.to_pylist() == ["x", "y", None, "z", "x"]


def _lazy_concat(first, second):
    return first.lazy().concat(second.lazy())


def test_a_lazy_concat_of_lists_with_two_child_layouts_streams_one_schema():
    rows = 65536
    views = DataFrame.from_arrow(
        pa.table({"l": pa.array([[LONG_A]] * rows, pa.list_(pa.string_view()))})
    )
    plain = DataFrame.from_arrow(pa.table({"l": pa.array([["x"]] * 10, pa.list_(pa.string()))}))
    for first, second in ((views, plain), (plain, views)):
        table = pa.table(_lazy_concat(first, second))
        table.validate(full=True)
        assert table.num_rows == rows + 10
        values = table.column("l").to_pylist()
        assert sorted({v[0] for v in values}) == sorted({LONG_A, "x"})
        assert values[-1] == ([LONG_A] if first is plain else ["x"])


def test_a_lazy_concat_of_structs_with_two_child_layouts_streams_one_schema():
    views = DataFrame.from_arrow(
        pa.table({"s": pa.array([{"a": LONG_A}, {"a": "x"}], pa.struct([("a", pa.string_view())]))})
    )
    plain = DataFrame.from_arrow(
        pa.table({"s": pa.array([{"a": LONG_B}, {"a": "y"}], pa.struct([("a", pa.string())]))})
    )
    table = pa.table(_lazy_concat(views, plain))
    table.validate(full=True)
    assert [r["a"] for r in table.column("s").to_pylist()] == [LONG_A, "x", LONG_B, "y"]


def _nested_frame(shape, values, type_):
    if shape == "struct":
        column = pa.array([{"a": v} for v in values], pa.struct([("a", type_)]))
    else:
        column = pa.array([[v] for v in values], pa.list_(type_))
    return DataFrame.from_arrow(pa.table({"c": column}))


@pytest.mark.parametrize("shape", ["list", "struct"])
def test_a_collected_concat_of_dictionary_and_plain_children_exports(shape):
    rows = 65536
    dictionary = _nested_frame(shape, ["p"] * rows, DICT)
    plain = _nested_frame(shape, ["q", "r"], pa.string())
    for first, second in ((dictionary, plain), (plain, dictionary)):
        collected = _lazy_concat(first, second).collect()
        table = pa.table(collected.to_arrow())
        table.validate(full=True)
        assert table.num_rows == rows + 2
        texts = [v["a"] if shape == "struct" else v[0] for v in table.column("c").to_pylist()]
        assert texts == (
            ["p"] * rows + ["q", "r"] if first is dictionary else ["q", "r"] + ["p"] * rows
        )


def test_a_lazy_concat_of_dictionary_and_plain_text_streams_one_schema():
    rows = 65536
    dictionary = DataFrame.from_arrow(pa.table({"s": pa.array(["p"] * rows, DICT)}))
    plain = DataFrame.from_arrow(pa.table({"s": pa.array(["q", "r"], pa.string())}))
    for first, second in ((dictionary, plain), (plain, dictionary)):
        table = pa.table(_lazy_concat(first, second))
        table.validate(full=True)
        got = table.column("s").to_pylist()
        assert got == (
            ["p"] * rows + ["q", "r"] if first is dictionary else ["q", "r"] + ["p"] * rows
        )


def test_chunks_that_are_slices_of_one_dictionary_array_export_it():
    values = pa.array([LONG_A, "y", LONG_B, "y"]).dictionary_encode()
    col = pa.chunked_array([values.slice(0, 1), values.slice(1, 2), values.slice(3)])
    out = Series.from_arrow(col).to_arrow()
    out.validate(full=True)
    assert pa.types.is_dictionary(out.type)
    assert out.to_pylist() == [LONG_A, "y", LONG_B, "y"]
    nested = pa.chunked_array(
        [
            pa.array([[LONG_A], None, [LONG_B]], pa.list_(DICT)).slice(0, 2),
            pa.array([[LONG_B]], pa.list_(DICT)),
        ]
    )
    got = Series.from_arrow(nested).to_arrow()
    got.validate(full=True)
    assert got.to_pylist() == [[LONG_A], None, [LONG_B]]


def test_a_diagonal_concat_of_binary_and_large_binary_keeps_the_bytes():
    narrow = DataFrame.from_arrow(pa.table({"x": pa.array([b"ab", b"cd"], pa.binary())}))
    wide = DataFrame.from_arrow(pa.table({"x": pa.array([b"ef"], pa.large_binary())}))
    for first, second, want in (
        (narrow, wide, [b"ab", b"cd", b"ef"]),
        (wide, narrow, [b"ef", b"ab", b"cd"]),
    ):
        out = first.concat(second, how="diagonal").to_arrow().column("x")
        assert out.to_pylist() == want


def test_a_diagonal_concat_of_fixed_size_binary_and_int64_is_a_type_error():
    fixed = DataFrame.from_arrow(pa.table({"x": pa.array([b"abcd"], pa.binary(4))}))
    ints = DataFrame({"x": [1, 2]})
    for first, second in ((fixed, ints), (ints, fixed)):
        with pytest.raises(Exception, match="incompatible"):
            first.concat(second, how="diagonal")


def test_where_refuses_fixed_size_binary_of_different_widths():
    wide = Series.from_arrow(pa.array([b"abcd", b"efgh"], pa.binary(4)))
    narrow = Series.from_arrow(pa.array([b"ab", b"cd"], pa.binary(2)))
    with pytest.raises(Exception):
        wide.where(Series([True, False]), narrow)


def test_lazy_column_ops_over_a_chunked_text_column_keep_every_column():
    table = pa.table(
        {
            "n": pa.chunked_array([pa.array([1, 2, 3]), pa.array([4, 5])]),
            "s": _two(["a", LONG_A, "c"], [LONG_B, "e"], pa.string()),
        }
    )
    frame = DataFrame.from_arrow(table)
    from dftracer.utils import col

    out = frame.lazy().with_column("c", col("n").cum_sum()).collect()
    assert out["c"].to_list() == [1, 3, 6, 10, 15]
    assert out["s"].to_list() == ["a", LONG_A, "c", LONG_B, "e"]
    rolled = frame.lazy().select(col("n").rolling_sum(2).alias("r")).collect()
    assert rolled["r"].to_list()[1:] == [3.0, 5.0, 7.0, 9.0]


def test_a_group_by_over_chunks_that_split_a_morsel_matches_one_chunk():
    from dftracer.utils import col

    n = 600_000
    cuts = [0, 100_001, 350_001, n]
    keys = [i % 200_000 for i in range(n)]
    xs = list(range(n))
    sets = [[f"s{i % 7}"] for i in range(n)]

    def chunked(values, type_=None):
        return pa.chunked_array([pa.array(values[a:b], type=type_) for a, b in zip(cuts, cuts[1:])])

    table = pa.table(
        {"k": chunked(keys), "x": chunked(xs), "s": chunked(sets, pa.list_(pa.string()))}
    )
    frame = DataFrame.from_arrow(table, rechunk=False)
    assert frame["k"].encoding == CHUNKED
    flat = DataFrame.from_arrow(table.combine_chunks())

    def run(f):
        out = f.group_by("k").agg(t=col("x").sum(), u=col("s").set_union()).sort("k")
        return out["k"].to_list(), out["t"].to_list(), [sorted(u) for u in out["u"].to_list()]

    assert run(frame) == run(flat)

    def by_key(f):
        out = f.group_by("k").agg(t=col("x").sum(), m=col("x").max()).sort("k")
        return out["t"].to_list(), out["m"].to_list()

    assert by_key(frame) == by_key(flat)


def test_from_arrow_joins_the_batches_of_a_column_unless_told_to_keep_them():
    table = pa.table(
        {
            "n": pa.chunked_array([pa.array([1, 2, 3]), pa.array([4, 5])]),
            "s": _two(["a", LONG_A, "c"], [LONG_B, "e"], pa.string()),
            "l": _two([[1], [2, 3], []], [[4], None], pa.list_(pa.int64())),
        }
    )
    joined = DataFrame.from_arrow(table)
    assert joined["n"].encoding != CHUNKED
    assert joined["s"].encoding != CHUNKED
    assert joined["l"].encoding == CHUNKED
    assert joined["n"].to_list() == [1, 2, 3, 4, 5]
    assert joined["s"].to_list() == ["a", LONG_A, "c", LONG_B, "e"]
    kept = DataFrame.from_arrow(table, rechunk=False)
    assert kept["n"].encoding == CHUNKED
    assert kept["s"].to_list() == joined["s"].to_list()


def test_a_keyless_reduction_matches_the_same_reduction_by_one_group():
    import math

    from dftracer.utils import col

    table = pa.table(
        {
            "i": pa.array([3, 1, None, 7, 5, -2], pa.int64()),
            "w": pa.array([3, 1, None, 7, 5, -2], pa.int32()),
            "u": pa.array([1, 2, 3, 4, 5, 6], pa.uint32()),
            "U": pa.array([1, 2, 3, 4, 5, 6], pa.uint64()),
            "d": pa.array([1.5, None, float("nan"), 0.5, 9.0, 2.0]),
            "e": pa.array([None] * 6, pa.int64()),
            "big": pa.array([2**62] * 6, pa.int64()),
            "g": pa.array([0] * 6, pa.int64()),
        }
    )
    frame = DataFrame.from_arrow(table)
    ops = {
        "sum": lambda c: col(c).sum(),
        "min": lambda c: col(c).min(),
        "max": lambda c: col(c).max(),
        "count": lambda c: col(c).count(),
        "med": lambda c: col(c).median(),
        "q99": lambda c: col(c).quantile(0.99),
        "q30": lambda c: col(c).quantile(0.3),
    }
    for c in ("i", "w", "u", "U", "d", "e", "big"):
        for name, op in ops.items():
            whole = frame.select(op(c).alias(name))
            grouped = frame.group_by("g").agg(op(c).alias(name)).drop("g")
            a, b = whole[name], grouped[name]
            assert a.dtype == b.dtype, (c, name)
            x, y = a.to_list(), b.to_list()
            same = [
                p == q or (isinstance(p, float) and math.isnan(p) and math.isnan(q))
                for p, q in zip(x, y)
            ]
            assert all(same), (c, name, x, y)


@pytest.mark.parametrize("interp", ["linear", "lower", "higher", "nearest", "midpoint"])
def test_a_quantile_of_a_large_column_picks_the_rank_numpy_picks(interp):
    np = pytest.importorskip("numpy")
    n = 300_001
    rng = np.random.default_rng(7)
    ints = rng.integers(-(10**9), 10**9, n)
    floats = rng.random(n) * 1e6
    for values in (ints, floats):
        s = Series(pa.array(values))
        for q in (0.0, 0.013, 0.3, 0.5, 0.99, 1.0):
            want = float(np.quantile(values, q, method=interp))
            assert s.quantile(q, interpolation=interp) == pytest.approx(want, rel=1e-12), (
                q,
                interp,
            )


@pytest.mark.parametrize("kind", [pa.timestamp, pa.duration])
@pytest.mark.parametrize("units", [("ms", "ns"), ("ns", "ms")])
def test_concat_time_units_keep_pandas_values_in_each_batch(kind, units):
    pd = pytest.importorskip("pandas")
    chunks = [_two([2, None], [-3], kind(unit)) for unit in units]
    want = pd.concat([c.to_pandas() for c in chunks], ignore_index=True)
    expected = pa.array(want, type=kind("ns"))
    left, right = [DataFrame.from_arrow(pa.table({"x": c})) for c in chunks]
    for how in ("vertical", "diagonal"):
        out = left.concat(right, how=how).to_arrow().column("x")
        assert out.combine_chunks().equals(expected)
    plan = _lazy_concat(left, right)
    assert plan.collect().to_arrow().column("x").combine_chunks().equals(expected)
    batches = [df.to_arrow() for df in plan.stream(1)]
    assert len(batches) > 1
    assert pa.concat_tables(batches).column("x").combine_chunks().equals(expected)


@pytest.mark.parametrize("shape", ["list", "struct"])
def test_nested_concat_rescales_child_values(shape):
    a = _nested_frame(shape, [2], pa.timestamp("ms"))
    b = _nested_frame(shape, [3], pa.timestamp("ns"))
    expected = _nested_frame(shape, [2000000, 3], pa.timestamp("ns")).to_arrow().column("c")
    assert a.concat(b).to_arrow().column("c").equals(expected)
    assert _lazy_concat(a, b).collect().to_arrow().column("c").equals(expected)


def test_concat_decimals_and_dictionary_times():
    from decimal import Decimal

    for dtype in (pa.decimal128, pa.decimal256):
        a = pa.array([Decimal("-1.2"), None], dtype(6, 1))
        b = pa.array([Decimal("3.456")], dtype(6, 3))
        left, right = [DataFrame.from_arrow(pa.table({"x": c})) for c in (a, b)]
        out = left.concat(right).to_arrow().column("x")
        assert out.type == dtype(8, 3)
        assert out.to_pylist() == a.to_pylist() + b.to_pylist()
    left, right = [
        DataFrame.from_arrow(
            pa.table({"x": pa.array([2, None], pa.timestamp(u)).dictionary_encode()})
        )
        for u in ("ms", "ns")
    ]
    out = left.concat(right).to_arrow().column("x")
    assert out.cast(pa.int64()).to_pylist() == [2000000, None, 2, None]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("shape", ["struct", "list", "large_list", "fixed_size_list"])
def test_concat_ignores_times_hidden_by_null_rows(shape, lazy):
    child = pa.array([2, 2**63 - 1], pa.timestamp("ms"))
    mask = pa.array([False, True])
    ns = pa.timestamp("ns")
    if shape == "struct":
        right = pa.StructArray.from_arrays([child], names=["a"], mask=mask)
        want = pa.array([{"a": 3}, {"a": 2000000}, None], pa.struct([("a", ns)]))
    else:
        if shape == "fixed_size_list":
            right = pa.FixedSizeListArray.from_arrays(child, 1, mask=mask)
            dtype = pa.list_(ns, 1)
        else:
            large = shape == "large_list"
            array = pa.LargeListArray if large else pa.ListArray
            right = array.from_arrays([0, 1, 2], child, mask=mask)
            dtype = pa.large_list(ns) if large else pa.list_(ns)
        want = pa.array([[3], [2000000], None], dtype)
    a, b = [DataFrame.from_arrow(pa.table({"c": c})) for c in (want.slice(0, 1), right)]
    out = _lazy_concat(a, b).collect() if lazy else a.concat(b)
    assert out.to_arrow().column("c").combine_chunks().equals(want)


@pytest.mark.parametrize("dask", [False, True])
@pytest.mark.parametrize("start", [0, 1])
def test_concat_ignores_times_outside_an_arrow_list_slice(dask, start):
    from dftracer.utils.dask import DaskFrame

    a = _nested_frame("list", [3], pa.timestamp("ns"))
    rows = [[0], [2**63 - 1]]
    values = pa.array(rows[::-1] if start else rows, pa.list_(pa.timestamp("ms")))
    b = DataFrame.from_arrow(pa.table({"c": values.slice(start, 1)}))
    out = DaskFrame.from_frames([a, b]).to_frame() if dask else _lazy_concat(a, b).collect()
    want = pa.array([[3], [0]], pa.list_(pa.timestamp("ns")))
    assert out.to_arrow().column("c").combine_chunks().equals(want)
