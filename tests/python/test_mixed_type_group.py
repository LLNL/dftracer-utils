# SPDX-License-Identifier: MIT
"""A group-by over an arg that changes type part way through a trace: every
route keys and sums it as the indexed scan does, and none reads one type's
bits as another's."""

import gzip
import json
import os
import subprocess
import sys
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import dftracer.utils as dftu
from dftracer.utils import col

# Enough rows for the scan to fold the arg in several batches.
ROWS = 30000


def _mix(kind: str, i: int) -> int | float | str:
    """The arg of row ``i``: one type for the first third, another after."""
    first, then = kind.split("-")
    pick = first if i < ROWS // 3 else then
    if pick == "int":
        return i % 7
    if pick == "float":
        return i % 7 + 0.5
    return "s%d" % (i % 7)


def _write(path: Path, kind: str) -> None:
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i in range(ROWS):
            row = {
                "id": i,
                "name": "r%d" % (i % 2),
                "cat": "c",
                "pid": 1,
                "tid": 1,
                "ts": i,
                "dur": 1,
                "ph": "X",
                "args": {"mix": _mix(kind, i), "k": 1},
            }
            f.write(json.dumps(row) + "\n")


KINDS = ["int-float", "float-int", "int-str"]


@pytest.fixture(scope="module", params=KINDS)
def trace(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> tuple[str, Path, Path]:
    kind: str = request.param
    d = tmp_path_factory.mktemp(kind)
    path = d / "t.pfw.gz"
    _write(path, kind)
    index = d / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        indexer.build()
    return kind, path, index


def _rows(result: Any) -> list[dict[str, Any]]:
    frame = result.collect() if hasattr(result, "collect") else result
    return list(frame.to_dicts())


ByKey = Callable[[Path, Path], Any]
KEY_ROUTES: dict[str, ByKey] = {
    "scan_file": lambda p, i: dftu.scan_file(str(p)).group_by("args.mix").agg(col("args.k").sum()),
    "indexed": lambda p, i: (
        dftu.scan_file(str(p), index_dir=str(i)).group_by("args.mix").agg(col("args.k").sum())
    ),
    "select": lambda p, i: (
        dftu.scan_file(str(p))
        .select("args.mix", "args.k")
        .group_by("args.mix")
        .agg(col("args.k").sum())
    ),
    "viewer": lambda p, i: dftu.trace.TraceViewer(str(p)).group_by("args.mix").agg("sum:args.k"),
    "lazy": lambda p, i: (
        dftu.trace.TraceViewer(str(p)).lazy().group_by("args.mix").agg(col("args.k").sum())
    ),
}

VALUE_ROUTES: dict[str, ByKey] = {
    "scan_file": lambda p, i: dftu.scan_file(str(p)).group_by(
        "name", "sum:args.mix", "max:args.mix"
    ),
    "indexed": lambda p, i: dftu.scan_file(str(p), index_dir=str(i)).group_by(
        "name", "sum:args.mix", "max:args.mix"
    ),
    "select": lambda p, i: (
        dftu.scan_file(str(p))
        .select("name", "args.mix")
        .group_by("name", "sum:args.mix", "max:args.mix")
    ),
    "viewer": lambda p, i: (
        dftu.trace.TraceViewer(str(p)).group_by("name").agg("sum:args.mix", "max:args.mix")
    ),
    "lazy": lambda p, i: (
        dftu.trace.TraceViewer(str(p)).lazy().group_by("name", "sum:args.mix", "max:args.mix")
    ),
}


@pytest.mark.parametrize("route", list(KEY_ROUTES))
def test_a_key_that_changes_type_keys_by_value(trace: tuple[str, Path, Path], route: str) -> None:
    kind, path, index = trace
    rows = _rows(KEY_ROUTES[route](path, index))
    want = Counter(_mix(kind, i) for i in range(ROWS))
    got = {r["args.mix"]: r["sum_args.k"] for r in rows}
    assert len(rows) == len(want)
    if route == "viewer":
        # The view's own group-by keys an arg by its text, for one type too.
        assert got == {str(k): n for k, n in want.items()}
        return
    assert got == dict(want)
    if kind != "int-str":
        assert all(isinstance(r["args.mix"], float) for r in rows)


@pytest.mark.parametrize("route", list(VALUE_ROUTES))
def test_an_aggregate_over_an_arg_that_changes_type_matches_the_index(
    trace: tuple[str, Path, Path], route: str
) -> None:
    kind, path, index = trace
    if kind == "int-str":
        with pytest.raises(ValueError, match="reduces a String column numerically"):
            _rows(VALUE_ROUTES[route](path, index))
        return
    rows = {r["name"]: r for r in _rows(VALUE_ROUTES[route](path, index))}
    for name in ("r0", "r1"):
        values = [_mix(kind, i) for i in range(ROWS) if "r%d" % (i % 2) == name]
        assert rows[name]["sum_args.mix"] == pytest.approx(sum(values))
        assert isinstance(rows[name]["sum_args.mix"], float)
        assert rows[name]["max_args.mix"] == max(values)


def _write_args(path: Path, args: list[dict[str, Any]]) -> None:
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i, a in enumerate(args):
            row = {"id": i, "name": "read", "cat": "c", "pid": 1, "tid": 1, "ts": i, "dur": 1}
            f.write(json.dumps({**row, "ph": "X", "args": a}) + "\n")


def _two_files(d: Path, first: list[dict[str, Any]], second: list[dict[str, Any]]) -> str:
    _write_args(d / "a.pfw.gz", first)
    _write_args(d / "b.pfw.gz", second)
    return str(d)


@pytest.mark.parametrize("lacks_first", [False, True])
def test_an_arg_one_file_lacks_takes_the_type_of_the_other(
    tmp_path: Path, lacks_first: bool
) -> None:
    has, lacks = [{"fname": "/x"}] * 3, [{"other": 1}] * 3
    d = _two_files(tmp_path, *((lacks, has) if lacks_first else (has, lacks)))
    q = "group name { c = count(args.fname), f = first(args.fname) }"
    assert _rows(dftu.trace.TraceViewer(d).duql(q)) == [{"name": "read", "c": 3, "f": "/x"}]
    lazy = dftu.trace.TraceViewer(d).lazy().group_by("name").agg(col("args.fname").first())
    assert [[v for k, v in r.items() if k != "name"] for r in _rows(lazy)] == [["/x"]]


@pytest.mark.parametrize("lacks_first", [False, True])
def test_a_uint64_arg_one_file_lacks_stays_exact(tmp_path: Path, lacks_first: bool) -> None:
    big = 2**63 + 5
    has, lacks = [{"k": big}] * 2, [{"other": 1}] * 2
    d = _two_files(tmp_path, *((lacks, has) if lacks_first else (has, lacks)))
    rows = _rows(dftu.trace.TraceViewer(d).duql("group name { f = first(args.k) }"))
    assert rows == [{"name": "read", "f": big}]


@pytest.mark.parametrize("int_first", [False, True])
def test_int64_and_uint64_args_in_two_files_stay_integers(tmp_path: Path, int_first: bool) -> None:
    big = 2**63 + 5
    small, large = [{"k": 7}] * 2, [{"k": big}] * 2
    d = _two_files(tmp_path, *((small, large) if int_first else (large, small)))
    keys = _rows(dftu.trace.TraceViewer(d).duql("group args.k { n = count() }"))
    assert {r["args.k"]: r["n"] for r in keys} == {7: 2, big: 2}
    assert all(isinstance(r["args.k"], int) for r in keys)
    q = "group name { f = first(args.k), l = last(args.k), m = max(args.k), lo = min(args.k) }"
    (row,) = _rows(dftu.trace.TraceViewer(d).duql(q))
    assert (row["f"], row["l"]) == ((7, big) if int_first else (big, 7))
    assert (row["m"], row["lo"]) == (big, 7)


@pytest.mark.parametrize("negative_first", [False, True])
@pytest.mark.parametrize("query", ["m = max(args.k)", "s = sum(args.k)", "lo = min(args.k)"])
def test_a_negative_int64_and_a_large_uint64_meet_as_floats(
    tmp_path: Path, negative_first: bool, query: str
) -> None:
    # A light reducer alone keeps no word that shows the sign, so none may
    # read one type's bits as the other's.
    big = 2**63 + 5
    neg, large = [{"k": -1}] * 2, [{"k": big}] * 2
    d = _two_files(tmp_path, *((neg, large) if negative_first else (large, neg)))
    (row,) = _rows(dftu.trace.TraceViewer(d).duql("group name { %s }" % query))
    want = {"m": float(big), "s": 2.0 * big - 2.0, "lo": -1.0}
    out = query.split(" ")[0]
    assert row[out] == pytest.approx(want[out])
    assert isinstance(row[out], float)


@pytest.mark.parametrize("int_first", [False, True])
@pytest.mark.parametrize("big", [2**53, 2**53 + 1, -(2**53), 2**60])
def test_an_integer_key_past_2_53_meets_a_float_key_as_one_file_does(
    tmp_path: Path, int_first: bool, big: int
) -> None:
    ints, floats = [{"k": big}], [{"k": 2.5}]
    q = "group args.k { c = count() }"
    one = tmp_path / "one"
    one.mkdir()
    _write_args(one / "a.pfw.gz", ints + floats if int_first else floats + ints)
    two = tmp_path / "two"
    two.mkdir()
    d = _two_files(two, *((ints, floats) if int_first else (floats, ints)))
    want = sorted(_rows(dftu.trace.TraceViewer(str(one)).duql(q)), key=lambda r: r["args.k"])
    assert want == sorted(
        [{"args.k": 2.5, "c": 1}, {"args.k": float(big), "c": 1}], key=lambda r: r["args.k"]
    )
    got = sorted(_rows(dftu.trace.TraceViewer(d).duql(q)), key=lambda r: r["args.k"])
    assert got == want


@pytest.mark.parametrize("int_first", [False, True])
@pytest.mark.parametrize("query", ["m = max(args.k)", "s = sum(args.k)", "lo = min(args.k)"])
@pytest.mark.parametrize(("ints", "uints"), [([7, 9], [2**63 + 5, 3]), ([-1, 9], [5, 3])])
def test_one_light_reducer_over_int64_and_uint64_stays_an_integer(
    tmp_path: Path, int_first: bool, query: str, ints: list[int], uints: list[int]
) -> None:
    a, b = [{"k": v} for v in ints], [{"k": v} for v in uints]
    one = tmp_path / "one"
    one.mkdir()
    _write_args(one / "a.pfw.gz", a + b if int_first else b + a)
    two = tmp_path / "two"
    two.mkdir()
    d = _two_files(two, *((a, b) if int_first else (b, a)))
    q = "group name { %s }" % query
    (want,) = _rows(dftu.trace.TraceViewer(str(one)).duql(q))
    (row,) = _rows(dftu.trace.TraceViewer(d).duql(q))
    out = query.split(" ")[0]
    assert row[out] == want[out]
    assert type(row[out]) is type(want[out])
    if out != "s" or max(uints) < 2**63:
        assert isinstance(row[out], int)


_ORDERED_RUNS = """
import json, sys
import dftracer.utils as dftu
from dftracer.utils import col
paths = sys.argv[1:]
out = []
for _ in range(20):
    lazy = dftu.trace.TraceViewer(paths).lazy().group_by("name").agg(
        col("args.k").first().alias("f"),
        col("args.k").last().alias("l"),
        col("args.k").arg_max().alias("am"),
        col("args.k").arg_min().alias("an"),
    )
    q = "group name { f = first(args.k), l = last(args.k) }"
    duql = dftu.trace.TraceViewer(paths).duql(q).collect().to_dicts()
    # first and last alone fold inside the scan.
    absorbed = dftu.trace.TraceViewer(paths).lazy().group_by("name").agg(
        col("args.k").first().alias("f"), col("args.k").last().alias("l")
    )
    out.append([lazy.collect().to_dicts(), duql, absorbed.collect().to_dicts()])
print(json.dumps(out))
"""


def test_first_last_and_arg_max_over_files_keep_the_input_order(tmp_path: Path) -> None:
    # Files in input order, then rows in each file: on every run and with
    # more threads than files, as one file of the same rows gives.
    parts = [[{"k": 100 * f + i % 3} for i in range(4)] for f in (0, 3, 1, 2)]
    one = tmp_path / "one.pfw.gz"
    _write_args(one, [a for p in parts for a in p])
    paths = []
    for n, p in enumerate(parts):
        paths.append(str(tmp_path / ("p%d.pfw.gz" % n)))
        _write_args(Path(paths[-1]), p)
    want = subprocess.run(
        [sys.executable, "-c", _ORDERED_RUNS, str(one)],
        env=dict(os.environ, DFTRACER_UTILS_THREADS="1"),
        capture_output=True,
        text=True,
        check=True,
    )
    (first, *_) = json.loads(want.stdout.strip().splitlines()[-1])
    assert first[0] == [{"name": "read", "f": 0, "l": 200, "am": 6, "an": 0}]
    got = subprocess.run(
        [sys.executable, "-c", _ORDERED_RUNS, *paths],
        env=dict(os.environ, DFTRACER_UTILS_THREADS="4"),
        capture_output=True,
        text=True,
        check=True,
    )
    runs = json.loads(got.stdout.strip().splitlines()[-1])
    assert all(r == first for r in runs), runs


_UNORDERED_RUNS = """
import json, sys
import dftracer.utils as dftu
from dftracer.utils import col
paths = sys.argv[1:]
out = []
for _ in range(10):
    lazy = dftu.trace.TraceViewer(paths).lazy().filter(col("dur") > 0).group_by(
        "name").agg(col("args.k").first().alias("f"), col("args.k").last().alias("l"))
    # Every dur ties, so the arg goes to the first row.
    top = dftu.trace.TraceViewer(paths).group_by("name").agg("argmax:dur:args.k")
    out.append([lazy.collect().to_dicts(), top.collect().to_dicts()])
print(json.dumps(out))
"""


def test_first_last_and_a_tied_arg_max_over_many_files_keep_the_input_order(
    tmp_path: Path,
) -> None:
    # The scan hands these files out in any order; the rows keep their place
    # by file and row, as one file of the same rows gives.
    parts = [[{"k": 100 * f + i} for i in range(3)] for f in (5, 0, 9, 3, 7, 1, 8, 2, 6, 4)]
    one = tmp_path / "one.pfw.gz"
    _write_args(one, [a for p in parts for a in p])
    paths = []
    for n, p in enumerate(parts):
        paths.append(str(tmp_path / ("p%d.pfw.gz" % n)))
        _write_args(Path(paths[-1]), p)

    def runs(files: list[str], threads: str) -> list[Any]:
        got = subprocess.run(
            [sys.executable, "-c", _UNORDERED_RUNS, *files],
            env=dict(os.environ, DFTRACER_UTILS_THREADS=threads),
            capture_output=True,
            text=True,
            check=True,
        )
        return json.loads(got.stdout.strip().splitlines()[-1])

    (want, *_) = runs([str(one)], "1")
    assert want[0] == [{"name": "read", "f": 500, "l": 402}]
    assert all(r == want for r in runs(paths, "8"))


def _split_and_whole(tmp_path: Path, parts: list[list[Any]]) -> tuple[list[str], str]:
    """The values of ``args.v`` as one file per part, and as one file."""
    whole = tmp_path / "whole.pfw.gz"
    _write_args(whole, [{"k": 1, "v": v} for p in parts for v in p])
    paths = []
    for n, p in enumerate(parts):
        paths.append(str(tmp_path / ("part%d.pfw.gz" % n)))
        _write_args(Path(paths[-1]), [{"k": 1, "v": v} for v in p])
    return paths, str(whole)


def _agg_or_error(paths: list[str] | str, agg: Any) -> list[Any]:
    """The result of two collects (the second reads the index the first
    built), or each one's error. Run the split files first: a scan of the
    whole file before them warms what a cold scan of theirs reads."""
    out: list[Any] = []
    plan = dftu.trace.TraceViewer(paths).lazy().group_by("args.k").agg(agg.alias("r"))
    for _ in range(2):
        try:
            out.append(plan.collect().to_dicts()[0]["r"])
        except ValueError as e:
            out.append(("error", str(e)))
    return out


@pytest.mark.parametrize("bad_first", [False, True])
@pytest.mark.parametrize(
    ("op", "bad"),
    [("bitwise_or", 1.5), ("bitwise_and", 1.5), ("bitwise_xor", 1.5), ("arg_max", "a")],
)
def test_a_part_of_a_type_the_op_refuses_raises_as_one_file(
    tmp_path: Path, op: str, bad: Any, bad_first: bool
) -> None:
    good: list[Any] = [1, 2, 4]
    parts = [[bad], good] if bad_first else [good, [bad]]
    paths, whole = _split_and_whole(tmp_path, parts)
    agg = getattr(col("args.v"), op)()
    got = _agg_or_error(paths, agg)
    want = _agg_or_error(whole, agg)
    assert all(isinstance(w, tuple) for w in want), want
    assert got == want


@pytest.mark.parametrize("null_first", [False, True])
@pytest.mark.parametrize("op", ["bitwise_or", "arg_max"])
def test_a_part_of_nulls_only_does_not_raise(tmp_path: Path, op: str, null_first: bool) -> None:
    good: list[Any] = [1, 2, 4]
    parts = [[None, None], good] if null_first else [good, [None, None]]
    paths, whole = _split_and_whole(tmp_path, parts)
    agg = getattr(col("args.v"), op)()
    got = _agg_or_error(paths, agg)
    want = _agg_or_error(whole, agg)
    flat = [v for p in parts for v in p]
    assert want == [7 if op == "bitwise_or" else flat.index(4)] * 2
    assert got == want


def _as_set(v: Any) -> Any:
    return sorted(map(repr, v)) if isinstance(v, list) else v


@pytest.mark.parametrize("swap", [False, True])
@pytest.mark.parametrize(
    "parts",
    [[[1, 2], [1.0, 2.0]], [[1, 2], ["1", "2"]], [[1.0, 2.5], [1, 3]], [[1, 2.5], ["1", "x"]]],
)
@pytest.mark.parametrize("op", ["n_unique", "set_union", "approx_topk", "sample"])
def test_a_value_set_counts_values_equal_after_widening_once(
    tmp_path: Path, op: str, parts: list[list[Any]], swap: bool
) -> None:
    if swap:
        parts = parts[::-1]
    paths, whole = _split_and_whole(tmp_path, parts)
    agg = getattr(col("args.v"), op)()
    got = [_as_set(v) for v in _agg_or_error(paths, agg)]
    assert got == [_as_set(v) for v in _agg_or_error(whole, agg)]


@pytest.mark.parametrize("text_first", [False, True])
@pytest.mark.parametrize("op", ["first", "last", "count"])
def test_first_and_last_over_text_and_numbers_read_json_as_one_file(
    tmp_path: Path, op: str, text_first: bool
) -> None:
    parts: list[list[Any]] = [["a"], [1, 2.5]] if text_first else [[1, 2.5], ["a"]]
    paths, whole = _split_and_whole(tmp_path, parts)
    agg = getattr(col("args.v"), op)()
    got = _agg_or_error(paths, agg)
    want = _agg_or_error(whole, agg)
    assert not any(isinstance(w, tuple) for w in want), want
    assert got == want


BIG = 2**63 + 5


@pytest.mark.parametrize("swap", [False, True])
@pytest.mark.parametrize(
    ("op", "parts"),
    [
        ("bitwise_or", [[1, 2], [BIG]]),
        ("bitwise_xor", [[1], [3, BIG]]),
        ("bitwise_or", [[BIG], [True]]),
        ("bitwise_or", [[-1], [BIG]]),
        ("bitwise_and", [[-1], [5]]),
        ("bitwise_or", [[True], [4]]),
    ],
)
def test_bitwise_over_signed_and_unsigned_parts_types_as_one_file(
    tmp_path: Path, op: str, parts: list[list[Any]], swap: bool
) -> None:
    if swap:
        parts = parts[::-1]
    paths, whole = _split_and_whole(tmp_path, parts)
    agg = getattr(col("args.v"), op)()
    want = _agg_or_error(whole, agg)
    for _ in range(3):
        assert _agg_or_error(paths, agg) == want


@pytest.mark.parametrize("order", [(0, 1, 2), (1, 0, 2), (2, 1, 0), (1, 2, 0)])
@pytest.mark.parametrize("op", ["n_unique", "bitwise_or", "set_union"])
def test_a_negative_and_a_uint64_part_meet_as_floats_with_rounding(
    tmp_path: Path, op: str, order: tuple[int, int, int]
) -> None:
    base: list[list[Any]] = [[2**63 + 5, 2**63 + 6], [-1], [7]]
    parts = [base[i] for i in order]
    paths, whole = _split_and_whole(tmp_path, parts)
    agg = getattr(col("args.v"), op)()
    want = [_as_set(v) for v in _agg_or_error(whole, agg)]
    if op == "n_unique":
        assert want == [3, 3]
    for _ in range(3):
        assert [_as_set(v) for v in _agg_or_error(paths, agg)] == want
