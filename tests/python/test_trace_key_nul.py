# SPDX-License-Identifier: MIT
"""A NUL byte in a trace JSON key: the scan keeps the value and names it."""

import gzip
import json
import time

import pytest

import dftracer.utils as dftu
from dftracer.utils.schemas import Json, RecordSchema, field

LINE = (
    '{"id":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":10,"dur":5,"ph":"X",'
    '"args":{"items":[{"a\\u0000b":1}],"k\\u0000z":2,"k\\\\u0000z":7,'
    '"j\\\\\\u0000y":8,"m\\\\\\\\\\u0000n":9,"m\\\\\\\\u0000n":10,'
    '"a[0]b":11,"p\\\\[q":12,"e\\\\":13,"]":14,"obj":{"x[0]":5},"plain":3}}'
)


def _trace(tmp_path):
    path = tmp_path / "nul.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n" + LINE + "\n]\n")
    return str(path)


def test_a_nul_in_a_key_is_written_as_its_json_escape_in_the_column_name(tmp_path):
    frame = dftu.scan_file(_trace(tmp_path)).collect()
    assert "\0" not in "".join(frame.columns)
    assert frame["args.k\\u0000z"].to_list() == [2]
    assert frame["args.items.0.a\\u0000b"].to_list() == [1]
    assert frame["args.plain"].to_list() == [3]


def test_a_column_named_with_the_escape_selects_the_key(tmp_path):
    lazy = dftu.scan_file(_trace(tmp_path))
    frame = lazy.select(["args.k\\u0000z", "args.plain"]).collect()
    assert frame["args.k\\u0000z"].to_list() == [2]
    assert frame["args.plain"].to_list() == [3]


def test_a_key_that_holds_the_text_of_the_escape_keeps_its_own_column(tmp_path):
    lazy = dftu.scan_file(_trace(tmp_path))
    frame = lazy.collect()
    assert len(set(frame.columns)) == len(frame.columns)
    assert frame["args.k\\\\u0000z"].to_list() == [7]
    assert frame["args.j\\\\\\u0000y"].to_list() == [8]
    picked = lazy.select(["args.k\\u0000z", "args.k\\\\u0000z", "args.j\\\\\\u0000y"])
    out = picked.collect()
    assert out["args.k\\u0000z"].to_list() == [2]
    assert out["args.k\\\\u0000z"].to_list() == [7]
    assert out["args.j\\\\\\u0000y"].to_list() == [8]


def test_a_backslash_run_or_a_bracket_in_a_key_keeps_its_own_column(tmp_path):
    names = {
        "args.m\\\\\\\\\\u0000n": 9,
        "args.m\\\\\\\\u0000n": 10,
        "args.a\\[0\\]b": 11,
        "args.p\\\\\\[q": 12,
        "args.e\\": 13,
        "args.\\]": 14,
    }
    lazy = dftu.scan_file(_trace(tmp_path))
    frame = lazy.collect()
    assert len(set(frame.columns)) == len(frame.columns)
    for name, value in names.items():
        assert frame[name].to_list() == [value], name
    picked = lazy.select(list(names)).collect()
    for name, value in names.items():
        assert picked[name].to_list() == [value], name


def test_the_lazy_schema_names_each_key_as_a_scan_does(tmp_path):
    # Only an indexed scan lists the arg columns before it reads the rows.
    trace, index = _trace(tmp_path), tmp_path / "index"
    index.mkdir()
    with dftu.index.Indexer([trace], index_dir=str(index)) as indexer:
        indexer.build()
    lazy = dftu.scan_file(trace, str(index))
    assert sorted(lazy.columns) == sorted(lazy.collect().columns)
    for key in ("args.a\\[0\\]b", "args.k\\u0000z", "args.\\]"):
        assert lazy.schema[key] == dftu.DType.INT64, key
    name = "args.a\\[0\\]b"
    assert lazy.select([name]).collect()[name].to_list() == [11]
    kept = lazy.filter(dftu.col(name) == 11).collect()
    assert kept[name].to_list() == [11]


# Only an indexed scan lists the arg columns before it reads the rows, so only
# it takes a filter on one.
@pytest.mark.parametrize("kind", ["pfw", "jsonl"])
@pytest.mark.parametrize("route", ["view", "scan_file"])
@pytest.mark.parametrize(
    ("name", "value"),
    [("args.a\\[0\\]b", 11), ("args.\\]", 14), ("args.k\\u0000z", 2), ("args.k\\\\u0000z", 7)],
)
def test_a_scan_filter_on_an_escaped_column_keeps_the_row_of_its_key(
    tmp_path, kind, route, name, value
):
    path = tmp_path / f"nul.{kind}.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n" + LINE + "\n]\n" if kind == "pfw" else LINE + "\n")
    index = str(tmp_path / "index")
    (tmp_path / "index").mkdir()
    with dftu.index.Indexer([str(path)], index_dir=index) as indexer:
        indexer.build()
    if route == "view":
        lazy = dftu.trace.TraceViewer(str(path), index_dir=index).lazy()
    else:
        lazy = dftu.scan_file(str(path), index)
    kept = lazy.filter(dftu.col(name) == value).collect()
    assert kept.height == 1, name
    assert lazy.filter(dftu.col(name) == value + 1000).collect().height == 0, name


TOP_KEYS = '"meta":{"a[0]b":11,"]":14,"k\\u0000z":2,"k\\\\u0000z":7},"args":{"x":1}'


# A select names a top-level nested key by its column name, which escapes the
# bracket, backslash and NUL of the key; the capture reads the key itself.
@pytest.mark.parametrize("kind", ["pfw", "jsonl"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    ("name", "value"),
    [("meta.a\\[0\\]b", 11), ("meta.\\]", 14), ("meta.k\\u0000z", 2), ("meta.k\\\\u0000z", 7)],
)
def test_a_select_of_an_escaped_top_level_column_reads_its_key(
    tmp_path, kind, indexed, name, value
):
    path = tmp_path / f"top.{kind}.gz"
    with gzip.open(path, "wt") as f:
        if kind == "pfw":
            head = '{"id":1,"name":"r","cat":"c","pid":1,"tid":1,"ts":1,"dur":1,"ph":"X",'
            f.write("[\n" + head + TOP_KEYS + "}\n]\n")
        else:
            f.write('{"pid":1,' + TOP_KEYS + "}\n")
    index = None
    if indexed:
        index = str(tmp_path / "index")
        (tmp_path / "index").mkdir()
        with dftu.index.Indexer([str(path)], index_dir=index) as indexer:
            indexer.build()
    viewer = dftu.trace.TraceViewer(str(path), index_dir=index)
    for _ in range(2):
        frame = viewer.select(name).collect()
        assert [frame[c].to_list() for c in frame.columns] == [[value]], frame.columns


def test_a_duql_select_reads_a_key_with_a_bracket(tmp_path):
    viewer = dftu.trace.TraceViewer(_trace(tmp_path))
    frame = viewer.duql("select `a[0]b`").collect()
    assert [frame[c].to_list() for c in frame.columns] == [[11]]


@pytest.mark.parametrize(
    "where", ["`a[0]b` == 11", "`]` == 14", "`p\\[q` == 12", "obj.`x[0]` == 5"]
)
def test_a_duql_filter_reads_a_key_with_a_bracket(tmp_path, where):
    viewer = dftu.trace.TraceViewer(_trace(tmp_path))
    frame = viewer.duql(f"where {where} | select plain").collect()
    assert frame["args.plain"].to_list() == [3]


def test_a_duql_filter_on_a_selected_bracket_column_finds_it(tmp_path):
    viewer = dftu.trace.TraceViewer(_trace(tmp_path))
    frame = viewer.duql("select `a[0]b`, plain | where `a[0]b` == 11").collect()
    assert frame["args.plain"].to_list() == [3]


def test_duql_keys_give_a_bracket_key_as_the_event_holds_it(tmp_path):
    trace, index = _trace(tmp_path), tmp_path / "index"
    index.mkdir()
    with dftu.index.Indexer([trace], index_dir=str(index)) as indexer:
        indexer.build()
    viewer = dftu.trace.TraceViewer(trace, index_dir=str(index))
    frame = viewer.duql("derive ks = keys(obj) | select ks").collect()
    assert frame["ks"].to_list() == [["x[0]"]]


def test_a_written_trace_keeps_each_key(tmp_path):
    # A partitioned sink writes each event from its columns, not its line.
    out = tmp_path / "out"
    viewer = dftu.trace.TraceViewer(_trace(tmp_path))
    viewer.sink_trace(str(out), partition_by=["cat"])
    written = []
    for part in sorted(out.rglob("*.gz")):
        with gzip.open(part, "rt") as f:
            written += [json.loads(line) for line in f if line.startswith("{")]
    # The writer flattens a nested object or list into dotted keys.
    want = {k: v for k, v in json.loads(LINE)["args"].items() if k not in ("items", "obj")}
    got = {k: v for k, v in written[0]["args"].items() if not k.startswith(("items", "obj"))}
    assert got == want


def test_a_path_decoded_scan_lists_its_columns_as_it_names_them(tmp_path):
    path = tmp_path / "rows.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write('{"a[0]":1,"k\\u0000z":2,"plain":3}\n')
    index = tmp_path / "index"
    index.mkdir()
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        indexer.build()
    lazy = dftu.scan_file(str(path), str(index))
    assert sorted(lazy.columns) == sorted(lazy.collect().columns)


def test_a_bracket_key_of_mixed_types_streams_as_its_schema_says(tmp_path):
    # A path-decoded file names its columns by path, with no "args." prefix.
    trace = tmp_path / "mixed.jsonl.gz"
    with gzip.open(trace, "wt") as f:
        for pid, value in ((1, 1), (2, "x")):
            f.write(json.dumps({"pid": pid, "a[0]": value}) + "\n")
    index = tmp_path / "index"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    name = "a\\[0\\]"
    lazy = dftu.scan_file(str(trace), str(index)).filter(dftu.col("pid") == 1)
    lazy = lazy.select([name])
    frame = lazy.collect()
    assert frame[name].dtype == lazy.schema[name]
    assert [str(v) for v in frame[name].to_list()] == ["1"]


def test_a_dftracer_bracket_arg_of_mixed_types_streams_as_its_schema_says(tmp_path):
    trace = tmp_path / "mixed.pfw.gz"
    with gzip.open(trace, "wt") as f:
        f.write("[\n")
        for pid, value in ((1, 1), (2, "x")):
            event = {"id": pid, "name": "read", "cat": "POSIX", "pid": pid, "tid": 1}
            event.update({"ts": 10 * pid, "dur": 5, "ph": "X", "args": {"a[0]": value}})
            f.write(json.dumps(event) + "\n")
        f.write("]\n")
    index = tmp_path / "index"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    name = "args.a\\[0\\]"
    lazy = dftu.scan_file(str(trace), str(index)).filter(dftu.col("pid") == 1)
    lazy = lazy.select([name])
    frame = lazy.collect()
    assert frame[name].dtype == lazy.schema[name]
    assert [str(v) for v in frame[name].to_list()] == ["1"]


# An escaped key that holds a number in one record and a string in the other
# is a JSON column, as a plain key of the same values is; its series converts
# by the escaped column name. An object value flattens to its own columns.
@pytest.mark.parametrize("kind", ["pfw", "jsonl"])
@pytest.mark.parametrize(
    ("key", "column"), [("a[0]b", "a\\[0\\]b"), ("]", "\\]"), ("k\0z", "k\\u0000z")]
)
def test_an_escaped_key_of_mixed_scalars_is_one_json_column(tmp_path, kind, key, column):
    trace = tmp_path / f"mixed.{kind}.gz"
    with gzip.open(trace, "wt") as f:
        if kind == "pfw":
            f.write("[\n")
        for pid, value in ((1, 1), (2, "s")):
            if kind == "pfw":
                event = {"id": pid, "name": "read", "cat": "POSIX", "pid": pid, "tid": 1}
                event.update(
                    {"ts": 10 * pid, "dur": 5, "ph": "X", "args": {key: value, "plain": value}}
                )
            else:
                event = {"pid": pid, key: value, "plain": value}
            f.write(json.dumps(event) + "\n")
    index = tmp_path / "index"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    prefix = "args." if kind == "pfw" else ""
    name, plain = prefix + column, prefix + "plain"
    lazy = dftu.scan_file(str(trace), str(index))
    assert lazy.schema[name] == lazy.schema[plain] != lazy.schema["pid"]
    frame = lazy.select(["pid", name, plain]).collect()
    assert frame[name].dtype == frame[plain].dtype
    assert frame[name].to_list() == frame[plain].to_list()
    assert frame[name].to_list() == [1, "s"]


# JSON may spell any byte of a key or a string value as an escape; a `%` here
# stands for the backslash. The where of each keeps the row its select reads.
ESCAPED_ARGS = [
    ('{"%u0061":3}', "a", "3"),
    ('{"%u0061":3,"b":1}', "a", "3"),
    ('{"x":{"%u0061":3}}', "x.a", "3"),
    ('{"k%u0031":3}', "k1", "3"),
    ('{"a%u002eb":3}', "a.b", "3"),
    ('{"k":"%u0061bc"}', "k", '"abc"'),
]


@pytest.mark.parametrize("kind", ["pfw", "jsonl"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(("args", "path", "literal"), ESCAPED_ARGS)
def test_a_where_on_an_escaped_spelling_keeps_the_row_its_select_reads(
    tmp_path, kind, indexed, args, path, literal
):
    args = args.replace("%", "\\")
    trace = tmp_path / f"escaped.{kind}.gz"
    with gzip.open(trace, "wt") as f:
        if kind == "pfw":
            event = (
                '{"id":1,"name":"r","cat":"c","pid":1,"tid":1,"ts":1,"dur":1,"ph":"X","args":%s}'
                % args
            )
            f.write("[\n" + event + "\n]\n")
        else:
            f.write('{"pid":1,"args":%s}\n' % args)
    kwargs = {}
    if indexed:
        index = tmp_path / "index"
        index.mkdir()
        bloom = dftu.index.BloomConfig(fields=["args." + path])
        with dftu.index.Indexer([str(trace)], index_dir=str(index), require_bloom=bloom) as indexer:
            indexer.build()
        kwargs["index_dir"] = str(index)
    viewer = dftu.trace.TraceViewer(str(trace), **kwargs)
    value = json.loads(literal)
    selected = viewer.duql(f"select `args.{path}` as c").collect()
    assert selected["c"].to_list() == [value]
    queries = [f"where `args.{path}` == {literal}", f"where `args.{path}` in [{literal}, 77777]"]
    if isinstance(value, int):
        queries.append(f"where `args.{path}` > {value - 1} and `args.{path}` <= {value}")
    else:
        queries.append(f'where `args.{path}` ~ "^{value}$"')
    for query in queries:
        assert viewer.duql(query + " | select pid").collect()["pid"].to_list() == [1], query


LIST_LINE = (
    '{"id":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":10,"dur":5,"ph":"X",'
    '"args":{"a":[5,[6]],"a[0]":11,"k\\u0000z":2,"k\\\\u0000z":7}}'
)


def _list_files(tmp_path, indexed):
    path = tmp_path / "list.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n" + LIST_LINE + "\n]\n")
    if not indexed:
        return str(path), None
    index = tmp_path / "index"
    index.mkdir()
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        indexer.build()
    return str(path), str(index)


def _list_trace(tmp_path, indexed):
    path, index = _list_files(tmp_path, indexed)
    return dftu.trace.TraceViewer(path, index_dir=index)


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    ("where", "kept"),
    [
        ("`a[0]` == 11", 1),
        ("`a[0]` == 5", 0),
        ("a[0] == 5", 1),
        ("a[0] == 11", 0),
        ("`a[0]` == 11 and a[0] == 5", 1),
        ("`k\\u0000z` == 7", 1),
        ("`k\\u0000z` == 2", 0),
        ("any(a[1]) == 6", 1),
        ("any(a[1]) == 5", 0),
    ],
)
def test_a_literal_bracket_key_and_a_list_item_stay_apart(tmp_path, indexed, where, kept):
    viewer = _list_trace(tmp_path, indexed)
    # A backtick name is the raw key, so `k\u0000z` is the escape text.
    assert viewer.duql(f"where {where} | select pid").collect().height == kept
    # A group filters the folded events, not the lines.
    grouped = viewer.duql(f"where {where} | group name {{ n = count() }}").collect()
    assert sum(grouped.to_dict().get("n", [])) == kept


def test_a_scan_filter_reads_a_literal_bracket_key_and_a_list_item(tmp_path):
    # Only an indexed scan lists the arg columns before it reads the rows.
    lazy = dftu.scan_file(*_list_files(tmp_path, True))
    both = (dftu.col("args.a\\[0\\]") == 11) & (dftu.col("args.a.0") == 5)
    assert lazy.filter(both).collect().height == 1
    nul = dftu.col("args.k\\u0000z") == 2
    assert lazy.filter(nul).collect().height == 1
    text = dftu.col("args.k\\\\u0000z") == 7
    assert lazy.filter(text).collect().height == 1
    assert lazy.filter(dftu.col("args.k\\u0000z") == 7).collect().height == 0


@pytest.mark.parametrize("indexed", [False, True])
def test_a_group_on_a_literal_bracket_key_reads_that_key(tmp_path, indexed):
    viewer = _list_trace(tmp_path, indexed)
    frame = viewer.duql("group `a[0]` { n = count() }").collect()
    assert frame.to_dict() == {"a\\[0\\]": [11], "n": [1]}
    frame = viewer.duql("group a[0] { n = count() }").collect()
    assert frame.to_dict() == {"a[0]": [5], "n": [1]}


@pytest.mark.parametrize("indexed", [False, True])
def test_a_top_level_nul_key_and_its_escape_text_stay_apart(tmp_path, indexed):
    path = tmp_path / "top.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write('{"pid":1,"x\\u0000":2,"x\\\\u0000":1}\n')
    index = None
    if indexed:
        index = tmp_path / "index"
        index.mkdir()
        with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
            indexer.build()
        index = str(index)
    viewer = dftu.trace.TraceViewer(str(path), index_dir=index)
    # A backtick name is the raw key, so `x\u0000` is the escape text.
    assert viewer.duql("where `x\\u0000` == 1 | select pid").collect().height == 1
    assert viewer.duql("where `x\\u0000` == 2 | select pid").collect().height == 0
    frame = viewer.duql("select `x\\u0000`").collect()
    assert frame.to_dict() == {"x\\\\u0000": [1]}


def test_a_group_key_reads_a_raw_arg_key_or_a_column_name(tmp_path):
    viewer = _list_trace(tmp_path, False)
    # arg: names the raw args key; a field names a column.
    cases = {"arg:a[0]": ("a\\[0\\]", "11"), "args.a\\[0\\]": ("args.a\\[0\\]", "11")}
    cases["args.a[0]"] = ("args.a[0]", "5")
    for key, (column, value) in cases.items():
        frame = viewer.group_by([key]).agg("count").collect()
        assert frame.to_dict() == {column: [value], "count": [1]}, key


def test_a_call_tree_partitions_on_a_list_item(tmp_path):
    path = tmp_path / "tree.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i, lane in enumerate([5, 6]):
            event = {"id": i, "name": f"op{i}", "cat": "c", "pid": 1, "tid": 1}
            event.update({"ts": 10, "dur": 5, "ph": "X", "args": {"a": [lane]}})
            f.write(json.dumps(event) + "\n")
        f.write("]\n")
    viewer = dftu.trace.TraceViewer(str(path))
    # Two lanes keep the overlapping events apart; one lane nests them.
    assert viewer.call_tree(partition=["a[0]"]).collect()["level"].to_list() == [0, 0]
    assert sorted(viewer.call_tree(partition=["zz"]).collect()["level"].to_list()) == [0, 1]


def test_a_call_tree_partitions_on_a_top_level_nul_key(tmp_path):
    path = tmp_path / "tree.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i in range(2):
            head = f'{{"id":{i},"name":"op{i}","cat":"c","pid":1,"tid":1,"ts":10'
            f.write(head + f',"dur":5,"ph":"X","lane\\u0000":{i}}}\n')
        f.write("]\n")
    viewer = dftu.trace.TraceViewer(str(path))
    assert viewer.call_tree(partition=["lane\\u0000"]).collect()["level"].to_list() == [0, 0]


@pytest.mark.parametrize("field", ["a[0]", "a.0", "a\\[0\\]"])
@pytest.mark.parametrize(
    ("where", "kept"),
    [("`a[0]` == 11", 1), ("`a[0]` == 5", 0), ("a[0] == 5", 1), ("a[0] == 11", 0)],
)
def test_a_bloom_field_with_a_bracket_keeps_the_rows_it_matches(tmp_path, field, where, kept):
    path, _ = _list_files(tmp_path, False)
    index = tmp_path / "index"
    index.mkdir()
    bloom = dftu.index.BloomConfig(fields=[field])
    with dftu.index.Indexer([path], index_dir=str(index), require_bloom=bloom) as indexer:
        indexer.build()
        assert indexer.status().needs_work == []
    viewer = dftu.trace.TraceViewer(path, index_dir=str(index))
    assert viewer.duql(f"where {where} | select pid").collect().height == kept


def _bloom_index(path, index, field):
    bloom = dftu.index.BloomConfig(fields=[field])
    with dftu.index.Indexer([path], index_dir=str(index), require_bloom=bloom) as indexer:
        indexer.build()
    return dftu.trace.TraceViewer(path, index_dir=str(index))


@pytest.mark.parametrize("field", ["a[0]", "a.0"])
def test_a_bloom_field_with_a_list_step_keeps_rows_after_an_append(tmp_path, field):
    path = tmp_path / "grow.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    with gzip.open(path, "wt") as f:
        f.write("[\n" + json.dumps({**event, "args": {"a": ["old"]}}) + "\n")
    index = tmp_path / "index"
    index.mkdir()
    _bloom_index(str(path), index, field)
    with gzip.open(path, "at") as f:
        f.write(json.dumps({**event, "id": 2, "args": {"a": [7]}}) + "\n]\n")
    viewer = _bloom_index(str(path), index, field)
    assert viewer.duql('where a[0] == "old" | select pid').collect().height == 1
    assert viewer.duql("where a[0] == 7 | select pid").collect().height == 1


@pytest.mark.parametrize("field", ["a[0]", "a.0"])
def test_a_bloom_field_with_a_list_step_reads_a_path_decoded_record(tmp_path, field):
    path = tmp_path / "rec.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write('{"pid":1,"a":[5]}\n')
    index = tmp_path / "index"
    index.mkdir()
    viewer = _bloom_index(str(path), index, field)
    assert viewer.duql("where a[0] == 5 | select pid").collect().height == 1


def test_a_bloom_field_with_an_escaped_bracket_reads_that_key(tmp_path):
    path, _ = _list_files(tmp_path, False)
    with gzip.open(path, "wt") as f:
        f.write("[\n" + LIST_LINE.replace('"a[0]":11', '"]":14') + "\n]\n")
    viewer = _bloom_index(path, tmp_path / "index", "\\]")
    assert viewer.duql("where `]` == 14 | select pid").collect().height == 1
    with dftu.index.Indexer([path], index_dir=str(tmp_path / "index")) as indexer:
        assert "]" in indexer.summaries(path).to_dict()["path"]
        assert indexer.explain("`]` == 99")[0]["read"] == []


@pytest.mark.parametrize("line", ['{"pid":1,"a.0":5,"a":[11]}', '{"pid":1,"a":[11],"a.0":5}'])
def test_a_bloom_field_keeps_each_value_of_a_shared_flat_key(tmp_path, line):
    path = tmp_path / "rec.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write(line + "\n")
    index = tmp_path / "index"
    index.mkdir()
    viewer = _bloom_index(str(path), index, "a[0]")
    assert viewer.duql("where a[0] == 11 | select pid").collect().height == 1


def test_a_bloom_list_field_reads_a_path_decoded_record_with_a_bracket_key(tmp_path):
    path = tmp_path / "rec.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write('{"pid":1,"a":[5],"a[0]":11}\n')
    index = tmp_path / "index"
    index.mkdir()
    viewer = _bloom_index(str(path), index, "a[0]")
    assert viewer.duql("where a[0] == 5 | select pid").collect().height == 1
    assert viewer.duql("where `a[0]` == 11 | select pid").collect().height == 1


def test_a_shared_flat_key_counts_its_event_once(tmp_path):
    path = tmp_path / "rec.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write('{"pid":1,"a.0":5,"a":[11],"b":1}\n{"pid":1,"b":2}\n')
    index = tmp_path / "index"
    index.mkdir()
    _bloom_index(str(path), index, "a[0]")
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        assert indexer.explain("not (a[0] > 0)")[0]["read"] == [0]


@pytest.mark.parametrize(
    "line", ['{"pid":1,"a.0":5,"a":[11],"b":1}', '{"pid":1,"a":[11],"a.0":5,"b":1}']
)
def test_a_shared_flat_key_keeps_the_other_columns_of_a_scan(tmp_path, line):
    path = tmp_path / "rec.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write(line + "\n")
    viewer = dftu.trace.TraceViewer(str(path))
    assert viewer.duql("where a[0] > 0 | select b").collect().to_dict() == {"b": [1]}


def test_an_auto_indexed_shared_flat_key_counts_its_event_once(tmp_path):
    path = tmp_path / "rec.pfw.gz"
    with open(path, "wb") as f:
        for m in range(4):
            lines = ""
            for i in range(300):
                v = m * 100 + i % 3 + 1
                args = {"a.0": v, "a": [v]} if i % 2 == 0 else {"b": i}
                event = {"ph": 1, "name": "r", "pid": 1, "tid": 1, "ts": m * 1000 + i, "args": args}
                lines += json.dumps(event) + "\n"
            f.write(gzip.compress(lines.encode()))
    with dftu.index.Indexer(
        files=[str(path)], require_bloom=dftu.index.BloomConfig(), checkpoint_size="4KB"
    ) as indexer:
        indexer.ensure()
        assert "a.0" in indexer.summaries(str(path)).to_dict()["path"]
        assert indexer.explain("not (a[0] > 0)")[0]["read"] == [0, 1, 2, 3]


# Each record holds 5 at the flat key its path names; a literal dotted key
# beside a nested value holds 1, which no read gives.
NESTED_WINS = {
    "literal": ('{"a.0":5}', ["a[0]", "a.0"]),
    "list": ('{"a":[5]}', ["a[0]", "a.0"]),
    "member": ('{"a":{"0":5}}', ["a[0]", "a.0"]),
    "literal_first": ('{"a.0":1,"a":[5]}', ["a[0]", "a.0"]),
    "list_first": ('{"a":[5],"a.0":1}', ["a[0]", "a.0"]),
    "shadow": ('{"a.b":5,"a":{"c":1}}', ["a.b"]),
    "shadow_after": ('{"a":{"c":1},"a.b":5}', ["a.b"]),
    "twin_literal_first": ('{"a.b":1,"a":{"b":5}}', ["a.b"]),
    "twin_nested_first": ('{"a":{"b":5},"a.b":1}', ["a.b"]),
}


def _nested_trace(tmp_path, fmt, args, field):
    path = tmp_path / f"rec.{fmt}.gz"
    with gzip.open(path, "wt") as f:
        if fmt == "pfw":
            event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1}
            # The raw text keeps a repeated key that json.loads would drop.
            f.write("[\n" + json.dumps({**event, "ph": "X"})[:-1] + ',"args":' + args + "}\n]\n")
        else:
            f.write('{"pid":1,' + args[1:] + "\n")
    if field is None:
        return dftu.trace.TraceViewer(str(path))
    index = tmp_path / "index"
    index.mkdir()
    return _bloom_index(str(path), index, field)


def _cells(viewer, query):
    frame = viewer.duql(query).collect()
    return [frame[c].to_list() for c in frame.columns]


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("shape", list(NESTED_WINS))
def test_every_read_of_a_flat_key_gives_the_nested_value(tmp_path, fmt, indexed, shape):
    args, paths = NESTED_WINS[shape]
    field = paths[0] if indexed else None
    viewer = _nested_trace(tmp_path, fmt, args, field)
    for path in paths:
        assert _cells(viewer, f"select {path}") == [[5]], path
        assert viewer.duql(f"where {path} == 5 | select pid").collect().height == 1, path
        assert viewer.duql(f"where {path} == 1 | select pid").collect().height == 0, path
        assert _cells(viewer, f"derive x = {path} | select x") == [[5]], path
        frame = viewer.duql(f"group {path} {{ n = count() }}").collect()
        assert [str(v) for v in frame.to_dict()[frame.columns[0]]] == ["5"], path
    for path in paths:
        frame = viewer.duql(f"group pid {{ m = max({path}) }}").collect()
        assert frame.to_dict() == {"pid": [1], "m": [5]}, path


def _outcome(viewer, query):
    try:
        return _cells(viewer, query)
    except Exception as error:
        return type(error).__name__


def _mkdir(path):
    path.mkdir()
    return path


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("args", ['{"a":[5],"a.00":1}', '{"a.00":1,"a":[5]}'])
def test_a_number_with_a_leading_zero_names_a_member_and_no_list_item(tmp_path, fmt, indexed, args):
    viewer = _nested_trace(tmp_path, fmt, args, "a.00" if indexed else None)
    assert viewer.duql("where a.00 == 1 | select pid").collect().height == 1
    assert viewer.duql("where a.00 == 5 | select pid").collect().height == 0
    assert _cells(viewer, "select a.00") == [[1]]


# A list past the 256 children a decoder flattens is kept whole.
BIG_LIST = json.dumps(list(range(257)))


def _dotted_beside(inner, literal_first):
    nested = '"a":{"b":' + inner + "}"
    return "{" + ('"a.b":1,' + nested if literal_first else nested + ',"a.b":1') + "}"


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("inner", ['{"c":2}', "[]", "{}", "[1,2]", BIG_LIST])
@pytest.mark.parametrize("literal_first", [False, True])
def test_a_nested_container_beats_the_dotted_key_that_spells_it(
    tmp_path, fmt, indexed, inner, literal_first
):
    field = "a.b" if indexed else None
    viewer = _nested_trace(
        _mkdir(tmp_path / "dotted"), fmt, _dotted_beside(inner, literal_first), field
    )
    plain = _nested_trace(_mkdir(tmp_path / "plain"), fmt, '{"a":{"b":' + inner + "}}", field)
    for query in (
        "select a.b",
        "derive x = a.b | select x",
        "select a.b.c",
        "derive x = type(a.b) | select x",
        "derive x = len(a.b) | select x",
    ):
        assert _outcome(viewer, query) == _outcome(plain, query), query
    value = json.loads(inner)
    kind = "array" if isinstance(value, list) else "object"
    assert viewer.duql("where a.b == 1 | select pid").collect().height == 0
    assert viewer.duql(f'where type(a.b) == "{kind}" | select pid').collect().height == 1
    assert viewer.duql(f"where len(a.b) == {len(value)} | select pid").collect().height == 1


@pytest.mark.parametrize(
    ("fmt", "indexed", "inner"),
    [
        ("jsonl", True, "[1,2]"),
        ("pfw", True, "[1,2]"),
        ("pfw", True, BIG_LIST),
        ("jsonl", True, BIG_LIST),
        ("jsonl", False, "[1,2]"),
        ("pfw", False, "[1,2]"),
    ],
)
@pytest.mark.parametrize("literal_first", [False, True])
def test_a_derive_of_a_list_beside_its_dotted_key_reads_the_list(
    tmp_path, fmt, indexed, inner, literal_first
):
    viewer = _nested_trace(
        tmp_path, fmt, _dotted_beside(inner, literal_first), "a.b" if indexed else None
    )
    assert _cells(viewer, "derive x = type(a.b) | select x") == [["array"]]
    assert _cells(viewer, "derive x = len(a.b) | select x") == [[len(json.loads(inner))]]


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("args", ['{"a..b":1,"a":{"":{"b":5}}}', '{"a":{"":{"b":5}},"a..b":1}'])
def test_an_empty_member_name_reads_the_same_in_each_step(tmp_path, fmt, indexed, args):
    viewer = _nested_trace(tmp_path, fmt, args, "a..b" if indexed else None)
    assert _cells(viewer, "select `a..b`") == [[5]]
    assert viewer.duql("where `a..b` == 5 | select pid").collect().height == 1
    assert viewer.duql("where `a..b` == 1 | select pid").collect().height == 0


def _read_time(path):
    viewer = dftu.trace.TraceViewer(str(path))
    best = float("inf")
    for _ in range(3):
        start = time.perf_counter()
        assert viewer.collect().height == 8
        best = min(best, time.perf_counter() - start)
    return best


@pytest.mark.serial
def test_many_dotted_keys_read_about_as_fast_as_plain_keys(tmp_path):
    times = {}
    for sep in (".", "_"):
        path = tmp_path / f"wide{len(times)}.jsonl.gz"
        row = '{"pid":1,' + ",".join(f'"k{i}{sep}v":{i}' for i in range(20000)) + "}\n"
        with gzip.open(path, "wt") as f:
            f.write(row * 8)
        times[sep] = _read_time(path)
    assert times["."] < 10 * times["_"], times


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
def test_a_raw_arg_group_key_has_one_column_name_in_each_format(tmp_path, fmt):
    viewer = _nested_trace(tmp_path, fmt, '{"a":[5],"a[0]":11}', None)
    # A group key column has the name a select of that column gives, with no
    # "args." prefix on a dftracer event.
    raw = "a\\[0\\]"
    prefix = "args." if fmt == "pfw" else ""
    assert viewer.duql("select `a[0]`").collect().columns[0] == prefix + raw
    for frame in (
        viewer.group_by(["arg:a[0]"]).agg("count").collect(),
        viewer.duql("group `a[0]` { n = count() }").collect(),
    ):
        assert frame.columns[0] == raw
        assert [str(v) for v in frame.to_dict()[raw]] == ["11"]
    assert viewer.duql("select a[0]").collect().columns[0] == prefix + "a[0]"
    assert viewer.duql("group a[0] { n = count() }").collect().columns[0] == "a[0]"


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("key, column", [("a[0]", "a\\[0\\]"), ("b]", "b\\]")])
def test_an_indexed_raw_arg_group_key_reads_its_value(tmp_path, fmt, key, column):
    viewer = _nested_trace(tmp_path, fmt, '{"a":[5],"a[0]":11,"b]":12}', "pid")
    frame = viewer.group_by(["arg:" + key]).agg("count").collect()
    value = "11" if key == "a[0]" else "12"
    assert frame.to_dict() == {column: [value], "count": [1]}


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("value", ["a[0]", "a.0", "a.0 + 0"])
def test_a_group_on_pid_keeps_the_pid_type_and_gives_the_max(tmp_path, fmt, value):
    path = tmp_path / f"rec.{fmt}.gz"
    lines = [
        {"pid": 1, "tid": 1, "ts": i, "dur": 1, "args": {"a": [v]}} for i, v in [(1, 3), (2, 7)]
    ]
    with gzip.open(path, "wt") as f:
        if fmt == "pfw":
            f.write("[\n")
            for line in lines:
                f.write(json.dumps({**line, "id": line["ts"], "name": "r", "cat": "c", "ph": "X"}))
                f.write("\n")
            f.write("]\n")
        else:
            for line in lines:
                f.write(json.dumps({"pid": 1, **line["args"]}) + "\n")
    viewer = dftu.trace.TraceViewer(str(path))
    frame = viewer.duql(f"group pid {{ m = max({value}) }}").collect()
    assert frame.to_dict() == {"pid": [1], "m": [7]}


@pytest.mark.parametrize("key", ["t[0]", "t.x"])
def test_a_time_role_on_a_raw_key_keeps_the_rows_of_its_window(tmp_path, key):
    class PyRawTime(RecordSchema, id=f"py_raw_time_{key[1] == '.'}"):
        k: int
        t: int = field(path=key, role="time")

    path = tmp_path / "rec.ndjson.gz"
    with gzip.open(path, "wt") as f:
        for i in range(10):
            # The nested value at the path holds no time in the window.
            f.write(json.dumps({"k": i, key: i * 10, "t": [999] if "[" in key else {"y": 999}}))
            f.write("\n")
    viewer = dftu.trace.TraceViewer(str(path), record_schema=PyRawTime)
    assert sorted(viewer.time_range(20, 50).collect()["k"].to_list()) == [2, 3, 4]


@pytest.mark.parametrize("arg_first", [False, True])
def test_a_list_capture_beside_an_arg_of_its_key_keeps_its_row(tmp_path, arg_first):
    # The arg `args.a].0` and item 0 of list `a]` share the flat key args.a].0.
    path = tmp_path / "rec.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    pair = [("args.a].0", 5), ("a]", [11])]
    args = dict(pair if arg_first else pair[::-1])
    with gzip.open(path, "wt") as f:
        f.write("[\n" + json.dumps({**event, "args": args}) + "\n]\n")
    plain = dftu.trace.TraceViewer(str(path))
    index = tmp_path / "index"
    index.mkdir()
    viewer = _bloom_index(str(path), index, "a\\][0]")
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        assert indexer.explain("`a]`[0] == 11")[0]["read"] == [0]
    for v in (plain, viewer):
        for _ in range(2):
            assert v.duql("where `a]`[0] == 11 | select pid").collect().height == 1
            assert v.duql("where `a]`[0] == 5 | select pid").collect().height == 0
            assert _cells(v, "derive z = `a]`[0] + 1 | select z") == [[12]]
            assert _cells(v, "group pid { m = max(`a]`[0]) }") == [[1], [11]]
            assert _cells(v, "group `a]`[0] { n = count() }")[0] == [11]


# A member name that repeats in one object: the first member is its value on
# every route. Each shape gives the members, the column, the first value, a
# filter that holds and one that does not.
REPEATS = {
    "fhash": (
        '"args":{"fhash":"first","fhash":"last","x":1}',
        "fhash",
        "first",
        'fhash == "first"',
        'fhash == "last"',
    ),
    "hhash": (
        '"args":{"hhash":"first","hhash":"last"}',
        "hhash",
        "first",
        'hhash == "first"',
        'hhash == "last"',
    ),
    "arg": ('"args":{"x":1,"x":"s"}', "x", 1, "x == 1", 'x == "s"'),
    "object": ('"args":{"a":{"b":1},"a":{"b":2,"c":3}}', "a.b", 1, "a.b == 1", "a.c == 3"),
    "container": ('"args":{"a":{"b":{},"b":1}}', "a.b", None, "exists(a.b)", "a.b == 1"),
    "dotted": ('"args":{"a.b":1,"a.b":2}', "`a.b`", 1, "`a.b` == 1", "`a.b` == 2"),
    "args": ('"args":{"x":1},"args":{"x":2,"y":3}', "x", 1, "x == 1", "y == 3"),
    "args_scalar": ('"args":5,"args":{"x":2}', "args", 5, "args == 5", "x == 2"),
    "args_list": ('"args":[5],"args":{"x":2}', "args[0]", 5, "args[0] == 5", "x == 2"),
    "pid": ('"pid":5,"args":{}', "pid", 1, "pid == 1", "pid == 5"),
    "cat": ('"cat":"d","args":{}', "cat", "c", 'cat == "c"', 'cat == "d"'),
    "dur": ('"dur":9,"args":{}', "dur", 1, "dur == 1", "dur == 9"),
}


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("shape", list(REPEATS))
def test_the_first_member_of_a_repeated_name_is_its_value(tmp_path, indexed, shape):
    members, column, first, holds, fails = REPEATS[shape]
    path = tmp_path / "rep.pfw.gz"
    head = '{"id":1,"name":"r","cat":"c","pid":1,"tid":1,"ts":1,"dur":1,"ph":"X",'
    with gzip.open(path, "wt") as f:
        f.write("[\n" + head + members + "}\n]\n")
    viewer = dftu.trace.TraceViewer(str(path))
    if indexed:
        index = tmp_path / "index"
        index.mkdir()
        field = column.strip("`") if shape in ("fhash", "hhash", "arg", "pid", "cat") else None
        bloom = dftu.index.BloomConfig(fields=[field] if field else [])
        with dftu.index.Indexer([str(path)], index_dir=str(index), require_bloom=bloom) as ix:
            ix.build()
            assert ix.explain(holds)[0]["read"] == [0], holds
        viewer = dftu.trace.TraceViewer(str(path), index_dir=str(index))
    for _ in range(2):
        assert _cells(viewer, f"select {column}") == [[first]]
        assert viewer.duql(f"where {holds} | select name").collect().height == 1, holds
        assert viewer.duql(f"where {fails} | select name").collect().height == 0, fails
        assert _cells(viewer, f"group {column} {{ n = count() }}") == [[first], [1]]


# A top-level object and a top-level dotted name that spell one flattened key:
# the shorter member name is reached first, so the object's value is the key's.
MEETS = {
    "object_first": ('"o":{"z":1},"o.z":5', "`o.z`"),
    "dotted_first": ('"o.z":5,"o":{"z":1}', "`o.z`"),
    "deep": ('"o":{"z":{"w":1}},"o.z.w":5', "`o.z.w`"),
    "past_64": ('"o":{"z":1},' + ",".join(f'"k{i}":{i}' for i in range(70)) + ',"o.z":5', "`o.z`"),
}


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("kind", ["pfw", "jsonl"])
@pytest.mark.parametrize("shape", list(MEETS))
def test_a_top_level_name_that_meets_a_dotted_one_reads_the_shorter(tmp_path, indexed, kind, shape):
    members, column = MEETS[shape]
    path = tmp_path / f"meet.{kind}.gz"
    with gzip.open(path, "wt") as f:
        if kind == "pfw":
            head = '{"id":1,"name":"r","cat":"c","pid":1,"tid":1,"ts":1,"dur":1,"ph":"X",'
            f.write("[\n" + head + members + ',"args":{"a":1}}\n]\n')
        else:
            f.write('{"pid":1,' + members + "}\n")
    viewer = dftu.trace.TraceViewer(str(path))
    if indexed:
        index = tmp_path / "index"
        index.mkdir()
        with dftu.index.Indexer([str(path)], index_dir=str(index)) as ix:
            ix.build()
        viewer = dftu.trace.TraceViewer(str(path), index_dir=str(index))
    for _ in range(2):
        assert _cells(viewer, f"select {column}") == [[1]]
        assert viewer.duql(f"where {column} == 1 | select pid").collect().height == 1
        assert viewer.duql(f"where {column} == 5 | select pid").collect().height == 0


def test_a_repeated_role_member_gives_its_first_value(tmp_path):
    class PyRepeatedRole(RecordSchema, id="py_repeated_role"):
        pid: int
        time: int = field(path="t", role="time")
        duration: int = field(path="d", role="duration")

    path = tmp_path / "rep.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write('{"pid":1,"t":500,"d":120,"d":50,"x":1,"x":"s"}\n')
    viewer = dftu.trace.TraceViewer(str(path), record_schema=PyRepeatedRole)
    assert viewer.time_range(400, 800).group_by().agg("busy").collect()["busy"].to_list() == [120]
    assert _cells(viewer, "select x") == [[1]]
    assert viewer.collect_schema()["x"] == dftu.DType.INT64


@pytest.mark.parametrize(
    ("field", "holds"),
    [
        ("fhash", 'fhash == "f1"'),
        ("hhash", 'hhash == "h1"'),
        ("args.fhash", 'fhash == "f1"'),
        ("name", 'name == "r"'),
        ("cat", 'cat == "c"'),
        ("pid", "pid == 1"),
        ("args.pid", "pid == 1"),
        ("tid", "tid == 1"),
        ("ts", "ts == 1"),
        ("dur", "dur == 1"),
    ],
)
def test_a_bloom_field_named_like_a_fixed_field_keeps_its_rows(tmp_path, field, holds):
    path = tmp_path / "hash.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    with gzip.open(path, "wt") as f:
        f.write(
            "[\n"
            + json.dumps({**event, "args": {"fhash": "f1", "hhash": "h1", "pid": 7}})
            + "\n]\n"
        )
    index = tmp_path / "idx"
    index.mkdir()
    viewer = _bloom_index(str(path), index, field)
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        assert indexer.explain(holds)[0]["read"] == [0]
        assert indexer.explain("args.pid == 7")[0]["read"] == [0]
    assert viewer.duql(f"where {holds} | select name").collect().height == 1


def test_a_path_decoded_group_on_a_raw_arg_key_reads_that_key(tmp_path):
    path = tmp_path / "rec.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write('{"pid":1,"a":[5],"a[0]":11}\n')
    viewer = dftu.trace.TraceViewer(str(path))
    frame = viewer.group_by(["arg:a[0]"]).agg("count").collect()
    assert [str(v) for v in frame.to_dict()[frame.columns[0]]] == ["11"]
    frame = viewer.group_by(["a[0]"]).agg("count").collect()
    assert [str(v) for v in frame.to_dict()[frame.columns[0]]] == ["5"]


@pytest.mark.parametrize("with_list", [False, True])
def test_a_required_schema_path_with_a_bracket_is_a_raw_key(tmp_path, with_list):
    trace = tmp_path / "rec.ndjson.gz"
    with gzip.open(trace, "wt") as f:
        for i in range(50):
            record = {"pid": 1, "a": 1, "b": 2, "z[0]": i}
            if with_list:
                record["z"] = [999999]
            f.write(json.dumps(record) + "\n")
    index_dir = tmp_path / "idx"
    (index_dir / "schemas").mkdir(parents=True)
    (index_dir / "schemas" / "rec.yaml").write_text(
        f"id: py_idx_bracket_key_{int(with_list)}\n"
        "fields:\n"
        "  pid: {type: int}\n"
        "  a: {type: int}\n"
        "  b: {type: int}\n"
        '  k: {type: int, path: "z[0]", always_index: true}\n'
        "index: {path_budget: 1}\n"
    )
    with dftu.index.Indexer(files=[str(trace)], index_dir=str(index_dir)) as ix:
        ix.ensure()
        assert ix.explain("`z[0]` == 999999")[0]["read"] == []
        assert ix.explain("`z[0]` == 7")[0]["read"] == [0]
    viewer = dftu.trace.TraceViewer(str(trace), index_dir=str(index_dir / ".dftindex"))
    assert viewer.duql("where `z[0]` == 7 | select pid").collect().height == 1
    assert viewer.duql("where z[0] == 999999 | select pid").collect().height == (
        50 if with_list else 0
    )


def test_an_auto_indexed_flat_key_holds_the_nested_value(tmp_path):
    path = tmp_path / "rec.pfw.gz"
    with open(path, "wb") as f:
        for m in range(4):
            lines = ""
            for i in range(300):
                v = m * 100 + i % 3 + 2
                args = {"a.0": 1, "a": [v]} if i % 2 == 0 else {"b": i}
                event = {"ph": 1, "name": "r", "pid": 1, "tid": 1, "ts": m * 1000 + i, "args": args}
                lines += json.dumps(event) + "\n"
            f.write(gzip.compress(lines.encode()))
    with dftu.index.Indexer(
        files=[str(path)], require_bloom=dftu.index.BloomConfig(), checkpoint_size="4KB"
    ) as indexer:
        indexer.ensure()
        assert indexer.explain("a[0] == 1")[0]["read"] == []
        assert indexer.explain("a[0] == 102")[0]["read"] != []
    viewer = dftu.trace.TraceViewer(str(path))
    assert viewer.duql("where a[0] == 1 | select pid").collect().height == 0
    assert viewer.duql("where a[0] == 102 | select pid").collect().height == 50


# Tricky keys, each read by where, select and derive on every route. A row
# count is the rows `where` keeps, cells are the frame, and None asks only
# that the query run and give its row.
TRICKY_KEYS = {
    "non_canonical_member": (
        '{"a":{"1":2,"01":3}}',
        "a.01",
        [
            ("where a.01 == 3", 1),
            ("where a[1] == 2", 1),
            ("select a.01", [[3]]),
            ("derive x = a.01 | select x", [[3]]),
            ("derive x = a | select x", None),
        ],
    ),
    "non_canonical_item": (
        '{"a.b.0":[{"0":22,"00":49}]}',
        "a.b.0.0.0",
        [
            ("where `a.b.0.0.0` == 22", 1),
            ("select `a.b.0.0.00`", [[49]]),
            ("derive x = a.b[0][0] | select x", None),
        ],
    ),
    "dot_key": (
        '{".a":5,"a":1}',
        ".a",
        [
            ("where `.a` == 5", 1),
            ("where `.a` == 1", 0),
            ("select `.a`", [[5]]),
            ("select a", [[1]]),
            ("derive x = `.a` | select x", [[5]]),
        ],
    ),
    "empty_member": (
        '{"":{"a":5},"a":1}',
        ".a",
        [
            ("where a == 1", 1),
            ("where a == 5", 0),
            ("where `.a` == 5", 1),
            ("select a", [[1]]),
            ("select `.a`", [[5]]),
            ("derive x = `.a` | select x", [[5]]),
        ],
    ),
    "empty_member_after": (
        '{"a":1,"":{"a":5}}',
        ".a",
        [
            ("where a == 1", 1),
            ("where a == 5", 0),
            ("where `.a` == 5", 1),
            ("select a", [[1]]),
            ("select `.a`", [[5]]),
        ],
    ),
    "index_past_size_t": (
        '{"a":[5],"a.18446744073709551616":1}',
        "a.18446744073709551616",
        [
            ("where a.18446744073709551616 == 1", 1),
            ("select a.18446744073709551616", [[1]]),
            ("derive x = a.18446744073709551616 | select x", [[1]]),
        ],
    ),
    "repeated_member": (
        '{"a":{"c":1},"a":{"b":5,"c":2}}',
        "a.c",
        [
            ("where a.c == 1", 1),
            ("where a.c == 2", 0),
            ("where a.b == 5", 0),
            ("select a.c", [[1]]),
            ("derive x = a.c | select x", [[1]]),
        ],
    ),
    "list_beside_dotted_key": (
        '{"a":[46],"a.0.b":1}',
        "a[0]",
        [
            ("where a[0] == 46", 1),
            ("select a[0]", [[46]]),
            ("select a.0.b", [[1]]),
            ("derive x = a[0] | select x", [[46]]),
            ("derive x = a.0 | select x", [[46]]),
        ],
    ),
}


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("shape", list(TRICKY_KEYS))
def test_each_route_reads_a_tricky_key_the_same(tmp_path, fmt, indexed, shape):
    args, field, checks = TRICKY_KEYS[shape]
    viewer = _nested_trace(tmp_path, fmt, args, field if indexed else None)
    for query, want in checks:
        if isinstance(want, int):
            assert viewer.duql(f"{query} | select pid").collect().height == want, query
        elif want is None:
            assert viewer.duql(query).collect().height == 1, query
        else:
            assert _cells(viewer, query) == want, query


@pytest.mark.parametrize("bloom", [None, "a.b"])
def test_a_root_value_beats_the_arg_that_spells_its_path(tmp_path, bloom):
    path = tmp_path / "rec.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    with gzip.open(path, "wt") as f:
        f.write("[\n" + json.dumps({**event, "a": {"b": 5}, "args": {"a.b": 1}}) + "\n]\n")
    if bloom is None:
        viewer = dftu.trace.TraceViewer(str(path))
    else:
        viewer = _bloom_index(str(path), _mkdir(tmp_path / "index"), bloom)
    assert viewer.duql("where a.b == 5 | select pid").collect().height == 1
    assert viewer.duql("where a.b == 1 | select pid").collect().height == 0
    assert _cells(viewer, "select a.b") == [[5]]
    assert _cells(viewer, "derive x = a.b | select x") == [[5]]
    assert viewer.duql("group pid { m = max(a.b) }").collect().to_dict() == {"pid": [1], "m": [5]}


def _time_view(tmp_path, schema, lines, indexed, name="rec.ndjson.gz"):
    path = tmp_path / name
    with gzip.open(path, "wt") as f:
        for line in lines:
            f.write(line + "\n")
    if not indexed:
        return dftu.trace.TraceViewer(str(path), record_schema=schema)
    index = _mkdir(tmp_path / "index")
    with dftu.index.Indexer([str(path)], index_dir=str(index), schema=schema.id) as indexer:
        indexer.build()
    return dftu.trace.TraceViewer(str(path), record_schema=schema, index_dir=str(index))


_ISO = "1970-01-01T00:00:01Z"

# Records, the raw time path, its type and a window that holds the time at
# that path (kept) or a time the path does not reach (dropped).
TIME_PATHS = {
    "nested_null_first": ('{"k":1,"t":{"x":null},"t.x":"%s"}' % _ISO, "t.x", str, 0),
    "nested_null_after": ('{"k":1,"t.x":"%s","t":{"x":null}}' % _ISO, "t.x", str, 0),
    "nested_null_number": ('{"k":1,"t.x":1000000,"t":{"x":null}}', "t.x", int, 0),
    "quote": ('{"k":1,"t\\"x":1000000}', 't"x', int, 1),
    "backslash": ('{"k":1,"t\\\\x":1000000}', "t\\x", int, 1),
    "repeated_member": ('{"k":1,"t":{"x":1000000},"t":{"x":5}}', "t.x", int, 1),
    "empty_member": ('{"k":1,"":{"x":1000000}}', ".x", int, 1),
    "dot_key": ('{"k":1,".x":1000000}', ".x", int, 1),
    "non_canonical_index": ('{"k":1,"t":{"00":1000000}}', "t.00", int, 1),
    "list_item": ('{"k":1,"t":[1000000]}', "t.0", int, 1),
}


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("shape", list(TIME_PATHS))
def test_a_time_role_reads_the_value_its_raw_path_reaches(tmp_path, indexed, shape):
    line, key, kind, kept = TIME_PATHS[shape]

    class PyTimePath(RecordSchema, id=f"py_time_path_{shape}"):
        k: int
        t: kind = field(path=key, role="time")

    viewer = _time_view(tmp_path, PyTimePath, [line], indexed)
    assert viewer.time_range(999999, 1000001).collect().height == kept
    assert viewer.collect().height == 1


def test_a_time_role_on_an_arg_with_a_backslash_keeps_its_rows(tmp_path):
    class PyArgBackslash(RecordSchema, id="py_time_arg_backslash"):
        k: int
        t: int = field(path="args.t\\x", role="time")

    event = {"id": 0, "name": "r", "cat": "c", "pid": 0, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    line = json.dumps({**event, "args": {"t\\x": 200}})
    viewer = _time_view(tmp_path, PyArgBackslash, ["[", line, "]"], False, "rec.pfw.gz")
    assert viewer.time_range(0, 1e9).collect().height == 1


def test_a_time_range_on_a_path_with_a_backtick_fails_loudly(tmp_path):
    class PyTimeBacktick(RecordSchema, id="py_time_backtick"):
        k: int
        t: int = field(path="t`x", role="time")

    viewer = _time_view(tmp_path, PyTimeBacktick, ['{"k":0,"t`x":200}'], False)
    with pytest.raises(dftu.errors.DFTUtilsError, match="backtick"):
        viewer.time_range(0, 1000).collect()


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("winner", ["null", "{}", "[1]", '"x"'])
@pytest.mark.parametrize("literal_first", [False, True])
def test_a_dropped_role_leaf_sets_no_role(tmp_path, indexed, winner, literal_first):
    class PyLostRoles(RecordSchema, id="py_lost_roles"):
        k: int
        t: int = field(path="a.0", role="time")
        d: int = field(path="b.0", role="duration")

    literal = '"a.0":500,"b.0":999'
    nested = f'"a":{{"0":{winner}}},"b":{{"0":{winner}}}'
    line = '{"k":0,' + (literal + "," + nested if literal_first else nested + "," + literal) + "}"
    viewer = _time_view(tmp_path, PyLostRoles, [line], indexed)
    assert viewer.time_range(400, 600).collect().height == 0
    frame = viewer.time_range(400, 600).group_by().agg("busy").collect()
    assert frame.to_dict()["busy"] == []


# A repeated member name: the first member of the name is its value, and a
# later one is skipped with all it holds, so a path goes on to a longer name.
REPEATED_MEMBERS = {
    "dotted_in_first": ('{"a":{"b.c":5},"a":{"b":{"c":1}}}', "a.b.c", 5, 1),
    "dotted_twice": ('{"a.b":{"a.b":{"c":5}},"a.b":{"a":{"b.c":1}}}', "a.b.a.b.c", 5, 1),
    "nested_in_second": ('{"a":{"x":1},"a.b":{"c":5},"a":{"b":{"c":1}}}', "a.b.c", 5, 1),
}


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("shape", list(REPEATED_MEMBERS))
def test_a_repeated_member_gives_the_value_its_first_member_reaches(tmp_path, fmt, indexed, shape):
    args, path, want, skipped = REPEATED_MEMBERS[shape]
    viewer = _nested_trace(tmp_path, fmt, args, path if indexed else None)
    name = f"`{path}`"
    assert _cells(viewer, f"select {name}") == [[want]]
    assert _cells(viewer, f"derive x = {name} | select x") == [[want]]
    assert viewer.duql(f"group pid {{ m = max({name}) }}").collect()["m"].to_list() == [want]
    assert viewer.duql(f"where {name} == {want} | select pid").collect().height == 1
    assert viewer.duql(f"where {name} == {skipped} | select pid").collect().height == 0
    if indexed:
        with dftu.index.Indexer(
            [str(tmp_path / f"rec.{fmt}.gz")], index_dir=str(tmp_path / "index")
        ) as ix:
            assert ix.explain(f"{name} == {want}")[0]["read"] == [0]


@pytest.mark.parametrize("bloom", [None, "a.b"])
def test_a_root_value_and_its_args_twin_do_not_mix_in_one_query(tmp_path, bloom):
    path = tmp_path / "rec.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    with gzip.open(path, "wt") as f:
        f.write("[\n" + json.dumps({**event, "a": {"b": 5}, "args": {"a.b": 1}}) + "\n]\n")
    if bloom is None:
        viewer = dftu.trace.TraceViewer(str(path))
    else:
        viewer = _bloom_index(str(path), _mkdir(tmp_path / "index"), bloom)
    with pytest.raises(dftu.errors.DFTUtilsError, match="one column"):
        viewer.duql("select a.b, args.a.b").collect()
    assert _cells(viewer, "derive x = a.b + args.a.b | select x") == [[6]]
    assert _cells(viewer, "select a.b") == [[5]]
    assert _cells(viewer, "select args.a.b") == [[1]]


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("args", ['{"a.b":"s","a":{"b":5}}', '{"a":{"b":5},"a.b":"s"}'])
def test_a_losing_value_leaves_no_type(tmp_path, fmt, indexed, args):
    viewer = _nested_trace(tmp_path, fmt, args, "a.b" if indexed else None)
    assert _cells(viewer, "derive x = a.b + 0 | select x") == [[5]]
    assert _cells(viewer, "derive x = type(a.b) | select x") == [["number"]]
    assert viewer.duql("group pid { m = max(a.b) }").collect()["m"].to_list() == [5]


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("literal_first", [False, True])
def test_a_losing_duration_adds_no_busy_time_to_a_kept_row(tmp_path, indexed, literal_first):
    class PyLostDuration(RecordSchema, id="py_lost_duration"):
        k: int
        t: int = field(path="t", role="time")
        d: int = field(path="d.x", role="duration")

    pair = ('"d.x":120', '"d":{"x":null}')
    line = '{"k":1,"t":500,' + ",".join(pair if literal_first else pair[::-1]) + "}"
    viewer = _time_view(tmp_path, PyLostDuration, [line], indexed)
    assert viewer.time_range(400, 800).collect().height == 1
    frame = viewer.time_range(400, 800).group_by().agg("busy").collect()
    assert frame.to_dict()["busy"] == [0]


@pytest.mark.parametrize("kind", [int, str])
@pytest.mark.parametrize("indexed", [False, True])
def test_a_time_range_on_any_path_with_a_backtick_fails_loudly(tmp_path, kind, indexed):
    class PyTimeBacktickKind(RecordSchema, id=f"py_time_backtick_{kind.__name__}"):
        k: int
        t: kind = field(path="t`x", role="time")

    value = "200" if kind is int else '"1970-01-01T00:00:01Z"'
    viewer = _time_view(tmp_path, PyTimeBacktickKind, ['{"k":0,"t`x":' + value + "}"], indexed)
    with pytest.raises(dftu.errors.DFTUtilsError, match="backtick"):
        viewer.time_range(0, 1e9).collect()


SHARED_READS = [
    "select b.c, args.b.c",
    "group pid { m = max(b.c), n = max(args.b.c) }",
    "where b.c == 7 | group pid { m = max(b.c), n = max(args.b.c) }",
    "group pid { m = max(a[0]), n = max(args.a.0) }",
    "group b.c, args.b.c { n = count() }",
]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("query", SHARED_READS)
def test_two_names_of_one_column_fail_loudly_on_every_route(tmp_path, warm, indexed, query):
    viewer = _nested_trace(tmp_path, "pfw", '{"a":[5],"b":{"c":7}}', "b.c" if indexed else None)
    if warm:
        assert _cells(viewer, "select b.c") == [[7]]
    for _ in range(2):
        with pytest.raises(dftu.errors.DFTUtilsError, match="one column"):
            viewer.duql(query).collect()
    assert _cells(viewer, "group pid { m = max(b.c), n = min(b.c) }") == [[1], [7], [7]]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    ("query", "want"),
    [
        ("derive x = b.c + args.b.c | select x", [[12]]),
        ("derive x = b.c + args.b.c, y = len(name) | select x, y", [[12], [1]]),
        ("derive y = type(b.c) | derive x = b.c + args.b.c | select x, y", [[12], ["number"]]),
        ("group pid { x = max(b.c + 0), y = max(args.b.c + 0) }", [[1], [5], [7]]),
    ],
)
def test_two_names_of_one_column_read_apart_after_the_scan(tmp_path, warm, indexed, query, want):
    field = "b.c" if indexed else None
    viewer = _root_trace(tmp_path, '"b":{"c":5}', '{"b":{"c":7}}', field)
    if warm:
        assert _cells(viewer, "select b.c") == [[5]]
    for _ in range(2):
        assert _cells(viewer, query) == want


def _root_trace(tmp_path, root, args, field):
    path = tmp_path / "root.pfw.gz"
    event = '{"id":1,"name":"r","cat":"c","pid":1,"tid":1,"ts":1,"dur":1,"ph":"X",'
    with gzip.open(path, "wt") as f:
        f.write("[\n" + event + root + ',"args":' + args + "}\n]\n")
    if field is None:
        return dftu.trace.TraceViewer(str(path))
    return _bloom_index(str(path), _mkdir(tmp_path / "index"), field)


@pytest.mark.parametrize("indexed", [False, True])
def test_the_reads_one_name_spells_out_do_not_fail(tmp_path, indexed):
    field = "a.0.b" if indexed else None
    viewer = _root_trace(tmp_path, '"a":[{"b":5}]', '{"a":[{"b":7}]}', field)
    alone = _root_trace(_mkdir(tmp_path / "alone"), '"a":[{"b":5}]', "{}", field)
    assert _cells(viewer, "derive x = a[0].b | select x") == [[5]]
    for query in ("derive x = len(a[0]) | select x", "derive x = type(a[0]) | select x"):
        assert _cells(viewer, query) == _cells(alone, query), query


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("root", ['"a.b":"s","a":{"b":5}', '"a":{"b":5},"a.b":"s"'])
def test_a_losing_top_level_value_leaves_no_type(tmp_path, indexed, root):
    viewer = _root_trace(tmp_path, root, "{}", "a.b" if indexed else None)
    assert _cells(viewer, "select a.b") == [[5]]
    assert _cells(viewer, "derive x = a.b + 0 | select x") == [[5]]
    assert viewer.duql("group pid { m = max(a.b) }").collect()["m"].to_list() == [5]


@pytest.mark.parametrize("where", ["root", "args"])
def test_the_catalog_lists_the_type_of_the_value_a_read_gives(tmp_path, where):
    root, args = (
        ('"a.b":"s","a":{"b":5}', "{}") if where == "root" else ('"k":1', '{"a.b":"s","a":{"b":5}}')
    )
    tree = _root_trace(tmp_path, root, args, None).schema_tree()
    node = tree["a"] if where == "root" else tree["args"]["children"]["a"]
    assert node["children"]["b"] == {"type": "int", "count": 1}


@pytest.mark.parametrize("indexed", [False, True])
def test_records_that_repeat_a_shape_then_clash_keep_the_nested_value(tmp_path, indexed):
    # The decoder skips the per-key work on a record that repeats the keys of
    # the last one; a record that adds a clash after the same start must
    # still keep the nested value.
    path = tmp_path / "shapes.pfw.gz"
    want = []
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i in range(60):
            args = {"x.y": 1, "io.size": i, "o": {"a.b": i}}
            if i % 7 == 3:
                args["io"] = {"size": 1000 + i}
            elif i % 7 == 5:
                args = {"x.y": 1, "io": {"size": 1000 + i}, "io.size": i, "o": {"a.b": i}}
            want.append(1000 + i if "io" in args else i)
            event = {
                "id": i,
                "name": "r",
                "cat": "c",
                "pid": 1,
                "tid": 1,
                "ts": i,
                "dur": 1,
                "ph": "X",
                "args": args,
            }
            f.write(json.dumps(event) + "\n")
        f.write("]\n")
    viewer = (
        _bloom_index(str(path), _mkdir(tmp_path / "index"), "io.size")
        if indexed
        else dftu.trace.TraceViewer(str(path))
    )
    for _ in range(2):
        got = _cells(viewer, "select ts, io.size, o.a.b")
        rows = sorted(zip(*got))
        assert rows == [(i, want[i], i) for i in range(60)]
        assert viewer.duql("group pid { s = sum(io.size) }").collect()["s"].to_list() == [sum(want)]
        assert _cells(viewer, "where io.size >= 1000 | group pid { n = count() }") == [
            [1],
            [sum(w >= 1000 for w in want)],
        ]


def _rows_trace(tmp_path, fmt, argses):
    path = tmp_path / f"rows.{fmt}.gz"
    with gzip.open(path, "wt") as f:
        if fmt == "pfw":
            f.write("[\n")
            for i, args in enumerate(argses):
                event = {
                    "id": i,
                    "name": "r",
                    "cat": "c",
                    "pid": 1,
                    "tid": 1,
                    "ts": i,
                    "dur": 1,
                    "ph": "X",
                }
                f.write(json.dumps(event)[:-1] + ',"args":' + args + "}\n")
            f.write("]\n")
        else:
            for args in argses:
                f.write('{"pid":1,' + args[1:] + "\n")
    return dftu.trace.TraceViewer(str(path))


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("first", ['{"a":{"b":[5]}}', '{"a":{"b":{"0":5}}}'])
@pytest.mark.parametrize("dotted", [False, True])
def test_a_viewer_gives_the_same_group_after_its_scan_builds_the_index(
    tmp_path, fmt, first, dotted
):
    # The first scan of a viewer with no index builds one; the later queries
    # of the same viewer must read the column as the first one did.
    rest = ['{"a.b":4}', '{"a.b":6}'] if dotted else ['{"a":{"b":4}}', '{"a":{"b":6}}']
    viewer = _rows_trace(tmp_path, fmt, [first, *rest])
    for _ in range(3):
        got = viewer.duql("group pid { m = max(a.b), c = count(a.b) }").collect()
        assert (got["m"].to_list(), got["c"].to_list()) == ([6], [2])


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("value", ["1", "null"])
def test_a_top_level_empty_key_makes_no_column(tmp_path, fmt, indexed, value):
    # No read can name a column with an empty name; a container under the
    # empty key keeps its paths, such as `.a`.
    path = tmp_path / f"top.{fmt}.gz"
    with gzip.open(path, "wt") as f:
        if fmt == "pfw":
            event = {
                "id": 1,
                "name": "r",
                "cat": "c",
                "pid": 1,
                "tid": 1,
                "ts": 1,
                "dur": 1,
                "ph": "X",
            }
            f.write("[\n" + json.dumps(event)[:-1] + ',"":' + value + ',"args":{"x":2}}\n]\n')
        else:
            f.write('{"pid":1,"":' + value + ',"x":2}\n')
    if indexed:
        index = _mkdir(tmp_path / "index")
        with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
            indexer.build()
        viewer = dftu.trace.TraceViewer(str(path), index_dir=str(index))
    else:
        viewer = dftu.trace.TraceViewer(str(path))
    x = "x" if fmt == "jsonl" else "args.x"
    for _ in range(2):
        rows = viewer.collect().to_dict()
        assert "" not in rows
        assert rows[x] == [2]
        assert "" not in viewer.collect_schema()
        assert "" not in viewer.schema_tree()


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
def test_a_filter_reads_more_dotted_paths_than_a_record_keeps_joined(tmp_path, fmt):
    names = [f"k{i}" for i in range(12)]
    # Rows 0 to 2 each hold one 2, at k0, k4 and k8, and rows 3 to 5 none.
    argses = [
        json.dumps({"a": {n: 2 if j == 4 * i else 0 for j, n in enumerate(names)}})
        for i in range(6)
    ]
    viewer = _rows_trace(tmp_path, fmt, argses)
    for k in range(len(names)):
        picked = names[k:] + names[:k]
        where = " or ".join(f"a.{n} == 2" for n in picked)
        for _ in range(2):
            assert viewer.duql(f"where {where} | select pid").collect().height == 3
    for j, n in enumerate(names):
        frame = viewer.duql(f"where a.{n} == 2 | select pid").collect()
        assert frame.height == (1 if j in (0, 4, 8) else 0)


# An aggregate skips a list or object value, as count_distinct does.
_LIST_AGGS = {
    "max": None,
    "min": None,
    "sum": None,
    "mean": None,
    "var": None,
    "std": None,
    "first": None,
    "last": None,
    "count": 0,
    "count_distinct": 0,
    "collect": [],
}


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("agg", list(_LIST_AGGS))
def test_an_aggregate_of_a_list_column_skips_the_lists(tmp_path, fmt, indexed, agg):
    viewer = _rows_trace(tmp_path, fmt, ['{"a":{"b":[5]}}', '{"a":{"b":[4,9]}}'])
    if indexed:
        path = str(tmp_path / f"rows.{fmt}.gz")
        index = _mkdir(tmp_path / "index")
        with dftu.index.Indexer([path], index_dir=str(index)) as indexer:
            indexer.build()
        viewer = dftu.trace.TraceViewer(path, index_dir=str(index))
    for _ in range(2):
        assert _cells(viewer, f"group pid {{ m = {agg}(a.b) }}") == [[1], [_LIST_AGGS[agg]]]
    assert _cells(viewer, "group pid { m = quantile(a.b, 0.5) }") == [[1], [None]]


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize(
    "rows, query, want",
    [
        (['{"a":{"b":[5]}}', '{"a":{"b":4}}'], "group pid { m = sum(a.b) }", [[1], [4]]),
        (
            ['{"a":{"b":[5]}}', '{"a":{"b":4}}'],
            "group pid { m = count(a.b), n = max(a.b) }",
            [[1], [1], [4]],
        ),
        (
            ['{"a":{"b":[5]}}', '{"a":{"b":[4,9]}}'],
            "derive n = len(a.b) | group pid { m = sum(a.b), k = sum(n) }",
            [[1], [None], [3]],
        ),
    ],
)
def test_a_first_group_skips_the_lists_of_a_field_rows_hold_as_a_list(
    tmp_path, fmt, rows, query, want
):
    viewer = _rows_trace(tmp_path, fmt, rows)
    assert _cells(viewer, query) == want
    assert _cells(viewer, query) == want


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
def test_a_first_group_of_a_field_it_reads_only_in_aggregates_folds_in_the_scan(tmp_path, fmt):
    viewer = _rows_trace(tmp_path, fmt, ['{"a":{"b":[5]}}', '{"a":{"b":4}}'])
    plan = viewer.duql("group pid { m = sum(a.b) }").explain()
    assert "__duql_agg_0" in plan.splitlines()[0]
    assert "without lists" not in viewer.explain_duql("group pid { m = sum(a.b) }")


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("query", ["derive n = len(a.b) | select n", "group pid { c = count() }"])
def test_a_viewer_lists_its_columns_after_a_query_builds_its_index(tmp_path, fmt, query):
    viewer = _rows_trace(tmp_path, fmt, ['{"x":1,"a":{"b":[5]}}', '{"x":2,"a":{"b":[4,9]}}'])
    viewer.duql(query).collect()
    fresh = dftu.trace.TraceViewer(str(tmp_path / f"rows.{fmt}.gz"))
    assert ("x" if fmt == "jsonl" else "args.x") in fresh.collect_schema()
    assert viewer.collect_schema() == fresh.collect_schema()
    assert viewer.columns == fresh.columns


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("early", ["collect_schema", "dtypes", "plan", "repr"])
def test_a_viewer_lists_its_columns_after_an_early_schema_call(tmp_path, fmt, early):
    viewer = _rows_trace(tmp_path, fmt, ['{"x":1}', '{"x":2}'])
    if early == "collect_schema":
        assert ("x" if fmt == "jsonl" else "args.x") in viewer.collect_schema()
    elif early == "dtypes":
        assert dftu.DType.INT64 in viewer.dtypes
    elif early == "plan":
        viewer.lazy().collect_schema()
    else:
        repr(viewer)
    viewer.duql("derive y = x | select y").collect()
    fresh = dftu.trace.TraceViewer(str(tmp_path / f"rows.{fmt}.gz"))
    assert ("x" if fmt == "jsonl" else "args.x") in fresh.collect_schema()
    assert viewer.collect_schema() == fresh.collect_schema()


COLD_READS = {
    "list_type": ('{"a":{"b":[3,1,2]}}', "derive x = type(a.b) | select x", [["array"]]),
    "list_len": ('{"a":{"b":[3,1,2]}}', "derive x = len(a.b) | select x", [[3]]),
    "list_value": ('{"a":{"b":[3,1,2]}}', "derive x = a.b | select x", [[[3, 1, 2]]]),
    "list_slice": ('{"a":{"b":[3,1,2]}}', "derive x = slice(a.b, 0, 1) | select x", [[[3]]]),
    "list_sort": ('{"a":{"b":[3,1,2]}}', "derive x = sort(a.b) | select x", [[[1, 2, 3]]]),
    "list_where": ('{"a":{"b":[3,1,2]}}', "where len(a.b) == 3 | select pid", [[1]]),
    "list_keys": ('{"a":{"b":[3,1,2]}}', "derive x = keys(a.b) | select x", [[None]]),
    "list_parent_keys": ('{"a":{"b":[3,1,2]}}', "derive x = keys(a) | select x", [[["b"]]]),
    "object_keys": ('{"a":{"b":{"c":2,"d":3}}}', "derive x = keys(a.b) | select x", [[["c", "d"]]]),
    "object_values": ('{"a":{"b":{"c":2,"d":3}}}', "derive x = values(a.b) | select x", [[[2, 3]]]),
    "object_parent_keys": ('{"a":{"b":{"c":2}}}', "derive x = keys(a) | select x", [[["b"]]]),
}


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("shape", list(COLD_READS))
def test_the_first_query_reads_a_list_or_object_as_later_queries_do(tmp_path, fmt, shape):
    args, query, want = COLD_READS[shape]
    cold = _nested_trace(tmp_path, fmt, args, None)
    assert _cells(cold, query) == want
    warm = dftu.trace.TraceViewer(str(tmp_path / f"rec.{fmt}.gz"))
    assert _cells(warm, query) == want


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    "rows",
    [
        ['{"pid":0,"a":1,"c":null}', '{"pid":1,"c":null}'],
        ['{"pid":0,"a":1,"c":{}}', '{"pid":1,"c":[]}'],
    ],
)
def test_a_field_with_no_value_resolves_after_the_scan(tmp_path, indexed, rows):
    path = tmp_path / "r.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write("\n".join(rows) + "\n")
    if indexed:
        viewer = dftu.trace.TraceViewer(str(path), index_dir=str(tmp_path / "index"))
    else:
        viewer = dftu.trace.TraceViewer(str(path))
    assert _cells(viewer, "sort pid | select pid, a") == [[0, 1], [1, None]]
    for _ in range(2):
        assert _cells(viewer, "sort pid | select pid, c") == [[0, 1], [None, None]]


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("agg", ["count", "max", "min", "sum", "mean", "first", "last"])
def test_a_window_aggregate_of_a_list_column_skips_the_lists(tmp_path, fmt, indexed, agg):
    viewer = _rows_trace(tmp_path, fmt, ['{"x":[1,2]}', '{"x":[3]}'])
    if indexed:
        path = str(tmp_path / f"rows.{fmt}.gz")
        index = _mkdir(tmp_path / "index")
        with dftu.index.Indexer([path], index_dir=str(index)) as indexer:
            indexer.build()
        viewer = dftu.trace.TraceViewer(path, index_dir=str(index))
    want = [0, 0] if agg == "count" else [None, None]
    for _ in range(2):
        cells = _cells(viewer, f"window pid {{ k = {agg}(x) }} | select k")
        assert cells == [want]


@pytest.mark.parametrize("fmt", ["jsonl", "pfw"])
@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("fn", ["arg_max", "arg_min"])
def test_a_window_arg_max_by_a_list_column_skips_the_lists(tmp_path, fmt, indexed, fn):
    viewer = _rows_trace(tmp_path, fmt, ['{"x":[1,2]}', '{"x":[3]}'])
    if indexed:
        path = str(tmp_path / f"rows.{fmt}.gz")
        index = _mkdir(tmp_path / "index")
        with dftu.index.Indexer([path], index_dir=str(index)) as indexer:
            indexer.build()
        viewer = dftu.trace.TraceViewer(path, index_dir=str(index))
    for _ in range(2):
        assert _cells(viewer, f"window pid {{ k = {fn}(pid, x) }} | select k") == [[None, None]]
        assert _cells(viewer, f"group pid {{ k = {fn}(pid, x) }}")[1] == [None]


@pytest.mark.parametrize("sep", [",\n", "\n"])
@pytest.mark.parametrize("first", [[98], 1])
def test_an_index_reads_each_record_of_a_comma_separated_trace(tmp_path, sep, first):
    path = tmp_path / "r.pfw.gz"
    argsets = [{"a": first}, {"a": 1 if first != 1 else [98]}, {}]
    rows = [
        dict(id=i, ts=i, dur=1, pid=1, tid=1, name="r", cat="c", ph="X", args=a)
        for i, a in enumerate(argsets, 1)
    ]
    with gzip.open(path, "wt") as f:
        f.write("[\n" + sep.join(map(json.dumps, rows)) + "\n]\n")
    index = _mkdir(tmp_path / "index")
    bloom = dftu.index.BloomConfig(fields=["a"])
    with dftu.index.Indexer([str(path)], index_dir=str(index), require_bloom=bloom) as indexer:
        indexer.build()
    scan = dftu.trace.TraceViewer(str(path))
    indexed = dftu.trace.TraceViewer(str(path), index_dir=str(index))
    for query in ["where a == 1 | select ts", "group pid { n = count(a), m = max(a) }"]:
        want = _cells(scan, query)
        assert want != [[]]
        assert _cells(indexed, query) == want
    node = indexed.schema_tree()["args"]["children"]["a"]
    assert node["type"] == "int"
    assert node["children"]["0"]["count"] == 1


@pytest.mark.parametrize("comma", [",", " , ", ",\t"])
@pytest.mark.parametrize("first", [False, True])
def test_every_record_of_a_leading_comma_trace_is_read(tmp_path, comma, first):
    path = tmp_path / "r.pfw.gz"
    rows = [
        json.dumps(dict(id=i, ts=i, dur=1, pid=1, tid=1, name="r", cat="c", ph="X", args={"x": i}))
        for i in (1, 2, 3)
    ]
    lines = [(comma if first or i else "") + row for i, row in enumerate(rows)]
    with gzip.open(path, "wt") as f:
        f.write("[\n" + "\n".join(lines) + "\n]\n")
    index = _mkdir(tmp_path / "index")
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        indexer.build()
    for viewer in (
        dftu.trace.TraceViewer(str(path)),
        dftu.trace.TraceViewer(str(path), index_dir=str(index)),
    ):
        assert viewer.collect().height == 3
        assert _cells(viewer, "where x == 3 | select ts") == [[3]]
        assert _cells(viewer, "group pid { n = count(x) }") == [[1], [3]]


def test_a_failed_per_batch_term_names_its_text(tmp_path):
    class PyJsonOperand(RecordSchema, id="py_json_operand"):
        k: int
        blob: Json = field(path="blob")

    lines = ['{"k":1,"u":null,"blob":{"a":1}}', '{"k":2,"u":"s","blob":[1]}']
    viewer = _time_view(tmp_path, PyJsonOperand, lines, False)
    for query in ("derive a = k + 1, b = u + blob | select a, b", "derive b = u + blob | select b"):
        for _ in range(3):
            with pytest.raises(dftu.errors.DFTUtilsError) as err:
                viewer.duql(query).collect()
            assert str(err.value).startswith("View::duql "), str(err.value)
            assert str(err.value).endswith("'blob' is a json field in 'u + blob'")


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("literal_first", [False, True])
def test_a_nested_value_that_does_not_convert_still_wins_its_key(tmp_path, indexed, literal_first):
    class PyUnconvertedWinner(RecordSchema, id="py_unconverted_winner"):
        k: int
        t: int = field(path="a.0", role="time")
        p: int = field(path="b.0", role="entity")

    pair = ('"a.0":500,"b.0":42', '"a":{"0":"bad"},"b":{"0":"bad"}')
    line = '{"k":0,' + ",".join(pair if literal_first else pair[::-1]) + "}"
    viewer = _time_view(tmp_path, PyUnconvertedWinner, [line], indexed)
    assert _cells(viewer, "select `a.0`, `b.0`") == [[None], [None]]
    for key in ("k", "pid"):
        query = f"group {key} {{ m = max(`a.0`) }}"
        assert viewer.duql(query).collect()["m"].to_list() == [None], query
    assert viewer.duql("where `a.0` == 500 | select k").collect().height == 0


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("literal_first", [False, True])
def test_a_top_level_args_key_loses_to_the_arg_in_the_index(tmp_path, indexed, literal_first):
    path = tmp_path / "r.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    rows = []
    for value in (2, 3):
        pair = [("args.a", "x"), ("args", {"a": value})]
        rows.append({**event, **dict(pair if literal_first else pair[::-1])})
    with gzip.open(path, "wt") as f:
        f.write("[\n" + ",\n".join(map(json.dumps, rows)) + "\n]\n")
    if indexed:
        viewer = _bloom_index(str(path), _mkdir(tmp_path / "index"), "a")
    else:
        viewer = dftu.trace.TraceViewer(str(path))
    for _ in range(2):
        assert _cells(viewer, "derive z = a + 1 | select z") == [[3, 4]]
        assert _cells(viewer, "group pid { s = sum(a) }") == [[1], [5]]
    assert viewer.schema_tree()["args"]["children"]["a"]["type"] == "int"


_ROOT_TWIN_QUERIES = [
    ("group pid { m = max(b), n = min(b), s = sum(b), c = count(b) }", [[1], [6], [5], [11], [2]]),
    ("group pid { m = max(`b`) }", [[1], [6]]),
    ("window pid sort ts { m = max(b) over 2 rows } | select m", [[5, 6]]),
    ("window pid sort ts { s = sum(b) over 2 rows } | select s", [[5, 11]]),
    ("derive c0 = b | select c0", [[5, 6]]),
    ("derive c0 = b, c1 = zzz | select c0", [[5, 6]]),
    ("derive c0 = b, c1 = pid + 0 | select c0", [[5, 6]]),
    ("where b == 5 | select pid", [[1]]),
    ("sort b | select b", [[5, 6]]),
]


def _root_twin_viewer(folder, twin, warm):
    path = _mkdir(folder) / "r.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "dur": 1, "ph": "X"}
    rows = [
        {**event, "ts": ts, "b": b, **({"args": {"b": b + 2}} if twin else {})}
        for ts, b in ((1, 5), (20, 6))
    ]
    with gzip.open(path, "wt") as f:
        f.write("[\n" + "\n".join(map(json.dumps, rows)) + "\n]\n")
    if warm:
        dftu.trace.TraceViewer(str(path)).duql("select pid").collect()
    return dftu.trace.TraceViewer(str(path))


_COLD_NAMED = ("window", "derive", "sort")


@pytest.mark.parametrize("twin", [False, True])
@pytest.mark.parametrize(
    "query, want, warm",
    [
        (q, w, warm)
        for q, w in _ROOT_TWIN_QUERIES
        for warm in (False, True)
        if warm or not q.startswith(_COLD_NAMED)
    ],
)
def test_a_root_value_beats_its_args_twin_on_every_route(tmp_path, warm, twin, query, want):
    viewer = _root_twin_viewer(tmp_path / "t", twin, warm)
    for _ in range(2):
        assert _cells(viewer, query) == want


@pytest.mark.parametrize("twin", [False, True])
@pytest.mark.parametrize(
    "query, want", [q for q in _ROOT_TWIN_QUERIES if q[0].startswith(_COLD_NAMED)]
)
def test_a_cold_per_batch_read_gives_the_root_value(tmp_path, twin, query, want):
    viewer = _root_twin_viewer(tmp_path / "t", twin, False)
    assert _cells(viewer, query) == want


def test_a_projection_onto_two_names_of_one_column_fails_loudly(tmp_path):
    viewer = _root_twin_viewer(tmp_path / "t", True, False)
    with pytest.raises(dftu.errors.DFTUtilsError, match="one column"):
        viewer.select(["b", "args.b"]).collect()


@pytest.mark.parametrize("flat", [None, "first", "last"])
@pytest.mark.parametrize("field", ["a.b", "a.c.0"])
def test_a_bloom_field_under_a_wide_object_keeps_its_row(tmp_path, flat, field):
    wide = {f"k{i}": i for i in range(257)}
    inner = {"b": 5, "c": [5], **wide}
    record = {"pid": 1, "a": inner}
    if flat == "first":
        record = {"pid": 1, field: 1, "a": inner}
    elif flat == "last":
        record[field] = 1
    path = tmp_path / "rec.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write(json.dumps(record) + "\n")
    index = tmp_path / "index"
    index.mkdir()
    viewer = _bloom_index(str(path), index, field)
    query = f"where {field.replace('.0', '[0]')} == 5 | select pid"
    assert dftu.trace.TraceViewer(str(path)).duql(query).collect().height == 1
    assert viewer.duql(query).collect().height == 1


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    "query, want",
    [
        ("group pid { m = max(b.c) } | select m", {"m": [5]}),
        ("derive z = b.c + 1 | select z", {"z": [6]}),
        ("select b.c", {"args.b.c": [5]}),
    ],
)
def test_a_root_read_takes_the_root_type_beside_a_string_twin(tmp_path, indexed, query, want):
    path = _mkdir(tmp_path / "t") / "r.pfw.gz"
    event = {"id": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": 1, "dur": 1, "ph": "X"}
    with gzip.open(path, "wt") as f:
        f.write(json.dumps({**event, "b": {"c": 5}, "args": {"b": {"c": "s"}}}) + "\n")
    kw = {}
    if indexed:
        index = _mkdir(tmp_path / "i")
        with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
            indexer.build()
        kw["index_dir"] = str(index)
    else:
        dftu.trace.TraceViewer(str(path)).duql("select pid").collect()
    viewer = dftu.trace.TraceViewer(str(path), **kw)
    assert viewer.duql(query).collect().to_dict() == want


def test_a_collect_all_with_a_shared_column_projection_fails_loudly(tmp_path):
    viewer = _root_twin_viewer(tmp_path / "t", True, False)
    with pytest.raises(dftu.errors.DFTUtilsError, match="one column"):
        dftu.collect_all([viewer.select(["b", "args.b"]), viewer.select(["pid"])])


def _index_time(path):
    best = float("inf")
    for i in range(3):
        index = _mkdir(path.parent / f"index{i}")
        start = time.perf_counter()
        with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
            indexer.build()
        best = min(best, time.perf_counter() - start)
    return best


@pytest.mark.serial
def test_an_index_of_a_long_array_takes_linear_time(tmp_path):
    # An array 8 times longer takes about 8 times as long, 64 if quadratic.
    event = '{"id":1,"name":"r","cat":"c","pid":1,"tid":1,"ts":1,"dur":1,"ph":"X","args":{"v":['
    times = {}
    for size in (16384, 131072):
        path = _mkdir(tmp_path / f"t{size}") / "r.pfw.gz"
        with gzip.open(path, "wt") as f:
            f.write(event + ",".join(["0.5"] * size) + "]}}\n")
        times[size] = _index_time(path)
    assert times[131072] < 24 * times[16384], times
