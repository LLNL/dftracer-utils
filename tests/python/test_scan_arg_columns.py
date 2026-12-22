# SPDX-License-Identifier: MIT
"""A filter on an arg column of a trace with no index reads the column, as
the indexed scan does: rows that lack the arg hold null and drop out."""

import gzip
import json
from collections.abc import Callable
from pathlib import Path

import pytest

import dftracer.utils as dftu
from dftracer.utils import LazyFrame, col

ROWS = 60
# Rows with `args.n`: every third one.
KEPT = [i for i in range(ROWS) if i % 3 == 0 and i > 10]


def _write(path: Path, head: str) -> None:
    with gzip.open(path, "wt") as f:
        f.write(head)
        for i in range(ROWS):
            args = {"k": i, "n": i} if i % 3 == 0 else {"k": i}
            row = {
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
            f.write(json.dumps(row) + "\n")


@pytest.fixture(params=["pfw", "jsonl"])
def trace(request: pytest.FixtureRequest, tmp_path: Path) -> Path:
    if request.param == "pfw":
        path = tmp_path / "t.pfw.gz"
        _write(path, "[\n")
    else:
        path = tmp_path / "t.jsonl.gz"
        _write(path, "")
    return path


def _ks(plan: LazyFrame) -> list[int]:
    frame = plan.collect()
    return sorted(frame["args.k"].to_list()) if frame.height else []


ROUTES: dict[str, Callable[[Path], LazyFrame]] = {
    "scan_file": lambda p: dftu.scan_file(str(p)),
    "view": lambda p: dftu.trace.TraceViewer(str(p)).lazy(),
}


@pytest.mark.parametrize("route", ROUTES)
def test_a_filter_reads_a_sparse_arg_with_no_index(trace: Path, route: str) -> None:
    open_plan = ROUTES[route]
    plan = open_plan(trace)
    assert "args.n" not in plan.schema
    # Cold: no index yet. Warm: a collect has built the index beside the file,
    # which a plan made before it does not list and a new one does.
    assert not (trace.parent / ".dftindex").exists()
    assert _ks(plan.filter(col("args.n") > 10)) == KEPT
    assert _ks(plan.filter(col("args.n") > 10)) == KEPT
    plan.collect()
    assert (trace.parent / ".dftindex").exists()
    assert _ks(open_plan(trace).filter(col("args.n") > 10)) == KEPT
    assert _ks(plan.filter(col("args.n").is_null())) == [i for i in range(ROWS) if i % 3]
    assert _ks(plan.filter(col("ts") > 10).filter(col("args.n") > 10)) == KEPT
    doubled = plan.with_column("m", col("args.n") * 2).filter(col("m") > 20).collect()
    assert sorted(doubled["args.k"].to_list()) == KEPT


@pytest.mark.parametrize("route", ROUTES)
def test_a_name_no_row_holds_gives_no_rows_with_no_index(trace: Path, route: str) -> None:
    # As the indexed viewer: a name no row holds is null in every row. An
    # indexed scan_file lists every column, so it raises KeyError instead;
    # with no index the scan cannot know a name is absent before it reads.
    plan = ROUTES[route](trace)
    assert plan.filter(col("args.zz") > 10).collect().height == 0
    viewer = dftu.trace.TraceViewer(str(trace))
    assert viewer.filter(col("args.zz") > 10).collect().height == 0


def test_the_indexed_scan_gives_the_same_rows(trace: Path, tmp_path: Path) -> None:
    index = tmp_path / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    indexed = dftu.scan_file(str(trace), index_dir=str(index))
    assert "args.n" in indexed.schema
    assert _ks(indexed.filter(col("args.n") > 10)) == KEPT
    with pytest.raises(KeyError):
        indexed.filter(col("args.zz") > 10)


def test_a_dropped_column_stays_a_key_error(trace: Path) -> None:
    plan = dftu.scan_file(str(trace)).select("name", "args.k")
    with pytest.raises(KeyError):
        plan.filter(col("args.n") > 10)


def _rows(plan: LazyFrame) -> list[str]:
    frame = plan.collect()
    names = sorted(frame.columns)
    values = [frame[n].to_list() for n in names]
    return sorted(repr(list(zip(names, row, strict=True))) for row in zip(*values, strict=True))


# Each chain reads `args.n` after an op that does not name it.
LATE_READS: dict[str, Callable[[LazyFrame], LazyFrame]] = {
    "with_column, filter": lambda p: p.with_column("m", col("ts") + 1).filter(col("args.n") > 10),
    "sort, filter": lambda p: p.sort("ts", descending=True).filter(col("args.n") > 10),
    "with_column, with_column": lambda p: (
        p.with_column("m", col("ts") + 1).with_column("q", col("args.n") * 2).filter(col("q") > 20)
    ),
    "sort, select": lambda p: p.sort("ts").select("args.k", "args.n"),
    "with_column, select": lambda p: p.with_column("m", col("ts") + 1).select("m", "args.n"),
    "with_column, sort": lambda p: p.with_column("m", col("ts") + 1).sort("args.n"),
    "sort, group_by": lambda p: p.sort("ts").group_by("args.n").agg(col("args.k").sum()),
    "with_column, group_by": lambda p: (
        p.with_column("m", col("ts") + 1).group_by("name").agg(col("args.n").sum())
    ),
    "sort": lambda p: p.sort("args.n"),
    "group_by": lambda p: p.group_by("args.n").agg(col("args.k").sum()),
}


@pytest.mark.parametrize("chain", LATE_READS)
@pytest.mark.parametrize("route", ROUTES)
def test_a_late_arg_read_after_any_op_gives_the_indexed_rows(
    trace: Path, tmp_path: Path, route: str, chain: str
) -> None:
    make = LATE_READS[chain]
    cold = _rows(make(ROUTES[route](trace)))
    index = tmp_path / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    assert cold == _rows(make(dftu.scan_file(str(trace), index_dir=str(index))))


@pytest.mark.parametrize(
    "make",
    [
        lambda p: p.select("name", "args.k").filter(col("args.n") > 10),
        lambda p: p.group_by("name").agg(col("args.k").sum()).filter(col("args.n") > 1),
    ],
)
def test_an_arg_an_op_dropped_stays_a_key_error_as_indexed(
    trace: Path, tmp_path: Path, make: Callable[[LazyFrame], LazyFrame]
) -> None:
    with pytest.raises(KeyError):
        make(dftu.scan_file(str(trace)))
    index = tmp_path / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    with pytest.raises(KeyError):
        make(dftu.scan_file(str(trace), index_dir=str(index)))


# Each chain keeps the scan's columns and reads `args.n`, which the cold scan
# names before it has read a row.
ORDERS: dict[str, Callable[[LazyFrame], LazyFrame]] = {
    "filter": lambda p: p.filter(col("args.n") > 10),
    "filter, head": lambda p: p.filter(col("args.n") > 10).head(5),
    "filter, limit": lambda p: p.filter(col("args.n") > 10).limit(5),
    "filter, with_column": lambda p: p.filter(col("args.n") > 10).with_column("m", col("ts") + 1),
    "sort, filter": lambda p: p.sort("ts").filter(col("args.n") > 10),
    "with_column": lambda p: p.with_column("m", col("args.n") * 2),
}


@pytest.mark.parametrize("chain", ORDERS)
@pytest.mark.parametrize("route", ROUTES)
def test_an_arg_named_at_the_scan_keeps_the_indexed_column_order(
    trace: Path, tmp_path: Path, route: str, chain: str
) -> None:
    make = ORDERS[chain]
    cold = make(ROUTES[route](trace)).collect().columns
    index = tmp_path / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    assert cold == make(dftu.scan_file(str(trace), index_dir=str(index))).collect().columns


# Python-semantics ops over two arg columns, which the cold scan names before
# it has read a row and types only from the rows.
ARITH: dict[str, Callable[[], dftu.Expr]] = {
    "//": lambda: col("args.k") // col("args.n"),
    "%": lambda: col("args.k") % col("args.n"),
    "**": lambda: col("args.n") ** (col("args.k") % 3),
}
ARITH_FORMS: dict[str, Callable[[LazyFrame, dftu.Expr], LazyFrame]] = {
    "filter": lambda p, e: p.filter(e >= 0),
    "with_column": lambda p, e: p.with_column("m", e),
    "sort": lambda p, e: p.with_column("m", e).sort("m"),
}


@pytest.mark.parametrize("form", ARITH_FORMS)
@pytest.mark.parametrize("op", ARITH)
@pytest.mark.parametrize("route", ROUTES)
def test_a_python_op_on_two_args_with_no_index_gives_the_indexed_rows(
    trace: Path, tmp_path: Path, route: str, op: str, form: str
) -> None:
    def make(p: LazyFrame) -> LazyFrame:
        return ARITH_FORMS[form](p, ARITH[op]())

    cold = _rows(make(ROUTES[route](trace)))
    index = tmp_path / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(trace)], index_dir=str(index)) as indexer:
        indexer.build()
    assert cold == _rows(make(dftu.scan_file(str(trace), index_dir=str(index))))


def _write_pair(tmp_path: Path) -> list[Path]:
    paths = [tmp_path / "a.pfw.gz", tmp_path / "b.pfw.gz"]
    _write(paths[0], "[\n")
    _write(paths[1], "")
    return paths


# Each chain reads `args.n` over more than one source, or after an op whose
# output keeps the scan's columns.
SOURCES: dict[str, Callable[[list[LazyFrame]], LazyFrame]] = {
    "concat, group_by": lambda p: dftu.concat(p).group_by("name").agg(col("args.n").sum()),
    "concat, group_by on it": lambda p: dftu.concat(p).group_by("args.n").agg(col("args.k").sum()),
    "concat, filter": lambda p: dftu.concat(p).filter(col("args.n") > 10),
    "concat, sort": lambda p: dftu.concat(p).sort("args.n"),
    "concat, select": lambda p: dftu.concat(p).select("args.k", "args.n"),
    "concat, unique": lambda p: dftu.concat(p).unique("args.n"),
    "concat, top_k": lambda p: dftu.concat(p).top_k(3, by="args.n"),
    "concat, head_by": lambda p: dftu.concat(p).head_by("args.n", 1),
    "concat, with_column": lambda p: dftu.concat(p).with_column("m", col("args.n") * 2),
    "filter, concat, group_by": lambda p: (
        dftu.concat([p[0].filter(col("ts") > 5), p[1]]).group_by("name").agg(col("args.n").max())
    ),
    "concat, sort, group_by": lambda p: (
        dftu.concat(p).sort("ts").group_by("name").agg(col("args.n").sum())
    ),
    "join on it": lambda p: p[0].join(p[1].select("args.n", "ts"), on="args.n"),
    "join, group_by": lambda p: (
        p[0].join(p[1].select("ts", "dur"), on="ts").group_by("name").agg(col("args.n").sum())
    ),
    "join, filter": lambda p: (
        p[0].join(p[1].select("ts", "dur"), on="ts").filter(col("args.n") > 10)
    ),
    "with_row_index, group_by": lambda p: (
        p[0].with_row_index("r").group_by("name").agg(col("args.n").sum())
    ),
    "unique, group_by": lambda p: p[0].unique().group_by("name").agg(col("args.n").sum()),
}


@pytest.mark.parametrize("chain", SOURCES)
@pytest.mark.parametrize("route", ROUTES)
def test_an_arg_read_over_many_sources_with_no_index_gives_the_indexed_rows(
    tmp_path: Path, route: str, chain: str
) -> None:
    paths = _write_pair(tmp_path)
    make = SOURCES[chain]
    assert not (tmp_path / ".dftindex").exists()
    cold = _rows(make([ROUTES[route](p) for p in paths]))
    index = tmp_path / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(p) for p in paths], index_dir=str(index)) as indexer:
        indexer.build()
    warm = _rows(make([dftu.scan_file(str(p), index_dir=str(index)) for p in paths]))
    assert cold == warm
    assert cold


def _write_args(path: Path, args: Callable[[int], dict[str, int]]) -> None:
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i in range(ROWS):
            row = {"id": i, "name": "r", "cat": "c", "pid": 1, "tid": 1, "ts": i}
            f.write(json.dumps({**row, "dur": 1, "ph": "X", "args": args(i)}) + "\n")


# Each join's right side names an arg column; the left file holds `args.k`
# and `args.n`, not `args.m`.
JOINS: dict[str, Callable[[LazyFrame, LazyFrame], LazyFrame]] = {
    "inner": lambda a, b: a.join(b.select("ts", "args.k"), on="ts"),
    "left": lambda a, b: a.join(b.select("ts", "args.k"), on="ts", how="left"),
    "on an arg": lambda a, b: a.join(b.select("args.k", "args.m"), on="args.k"),
    "an arg the left lacks": lambda a, b: a.join(b.select("ts", "args.m"), on="ts"),
    "both": lambda a, b: a.join(b.select("ts", "args.k", "args.m"), on="ts", how="left"),
}


@pytest.mark.parametrize("chain", JOINS)
def test_a_join_with_no_index_names_and_suffixes_as_indexed(tmp_path: Path, chain: str) -> None:
    paths = [tmp_path / "a.pfw.gz", tmp_path / "b.pfw.gz"]
    _write_args(paths[0], lambda i: {"k": i, "n": i})
    _write_args(paths[1], lambda i: {"k": i % 7, "m": 100 + i})
    make = JOINS[chain]
    cold = make(*[dftu.scan_file(str(p)) for p in paths]).collect()
    index = tmp_path / "idx"
    index.mkdir()
    with dftu.index.Indexer([str(p) for p in paths], index_dir=str(index)) as indexer:
        indexer.build()
    warm = make(*[dftu.scan_file(str(p), index_dir=str(index)) for p in paths]).collect()
    assert cold.columns == warm.columns
    assert _rows(cold.lazy()) == _rows(warm.lazy())
    assert cold.height
