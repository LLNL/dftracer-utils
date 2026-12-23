# SPDX-License-Identifier: MIT
"""An ``agg`` or a ``group_by`` with no key over a trace scan that has no index
yet reads the fields the scan finds while it reads (``args.n``), with an index
set on the plan or not: the index leaves out its own columns and nothing else.

========================  =========================================================
what                      test
========================  =========================================================
a form that names a       test_an_agg_that_names_a_field_the_scan_finds_gives_what_the_eager_frame_gives
field the scan finds
a form over every         test_an_agg_over_every_column_of_an_indexed_scan_is_the_agg_of_the_scan_without_its_index
column
a group_by with no key    test_a_group_by_with_no_key_of_an_indexed_scan_is_the_one_of_the_scan_without_its_index
a scan read before        test_an_agg_of_a_scan_that_has_read_once_gives_what_the_eager_frame_gives
========================  =========================================================

Each is read on a file scan and on a directory scan, with no index, one index
level and two, at batch 0, 1 and 4096, with collect_async, collect_all and
stream. A scan that has read once knows its fields, so each way a plan runs
reads a plan of its own, on a folder that holds no index.

A form over every column reads its columns from the schema the plan has when
it is built, which lists the declared fields only; it leaves out the fields the
scan finds, with an index or without (the Nov 28 build too). The second test
holds an index to that: the form gives what it gives with no index, less the
index columns. A ``group_by`` with no key keeps the index columns, as the eager
one does; the third test holds it to the plan with no index. A scan that has read
once lists the fields it found, so every form gives what the eager frame gives
(the fourth test).
"""

import gzip
import itertools
import json
from pathlib import Path

import pytest

import dftracer.utils as dftu
from dftracer.utils import col, collect_all, scan_file

from .test_owned_arguments import _snap_frame, _stream_snap
from .test_waiting_grouping import _agree

ROWS = 4
INDEXES = {"no_index": None, "one_level": "ts", "two_levels": ["ts", "pid"]}


def _write(path: Path, base: int) -> None:
    with gzip.open(path, "wt") as out:
        for i in range(ROWS):
            row = {"name": "read" if i % 2 else "write", "cat": "io", "pid": 1 + i % 2, "tid": 1}
            row.update(ts=base + i, dur=3 + i, ph="X", args={"n": i, "s": "a" * i})
            out.write(json.dumps(row) + "\n")


class _Scans:
    """A scan on a folder of its own, with no index, each time it is asked for."""

    def __init__(self, root: Path, kind: str) -> None:
        self._root, self._kind, self._count = root, kind, itertools.count()

    def _open(self, folder: Path):
        if self._kind == "file":
            return scan_file(str(folder / "one.jsonl.gz"))
        return dftu.trace.TraceViewer(str(folder)).lazy()

    def __call__(self):
        folder = self._root / f"scan{next(self._count)}"
        folder.mkdir()
        if self._kind == "file":
            _write(folder / "one.jsonl.gz", 0)
        else:
            _write(folder / "a.jsonl.gz", 0)
            _write(folder / "b.jsonl.gz", 10)
        return self._open(folder)


class _Warm(_Scans):
    """The folder of the first scan each time, read once before: its index lists
    every field the files hold."""

    _read = None

    def __call__(self):
        if self._read is None:
            super().__call__().collect(0)
            self._read = self._root / "scan0"
        return self._open(self._read)


def _indexed(scans, index):
    plan = scans()
    return plan if index is None else plan.set_index(index)


def _runs(make):
    """Each way a plan runs, on a plan that ``make`` builds anew."""
    out = [(f"collect({b})", _snap_frame(lambda b=b: make().collect(b))) for b in (0, 1, 4096)]
    out.append(("async", _snap_frame(lambda: make().collect_async().get())))
    out.append(("collect_all", _snap_frame(lambda: collect_all([make()])[0])))
    out.extend((f"stream({b})", _stream_snap(make(), b)) for b in (1, 4096))
    return out


NAMED = {
    "named": lambda p: p.agg(total=("args.n", "sum")),
    "named_two": lambda p: p.agg(total=("args.n", "sum"), top=("dur", "max")),
    "dict": lambda p: p.agg({"args.n": "sum"}),
    "dict_list": lambda p: p.agg({"args.n": ["sum", "max"]}),
    "expr": lambda p: p.agg(col("args.n").sum().alias("t")),
    "group_by": lambda p: p.group_by(None, "sum:args.n:t"),
    "group_by_two": lambda p: p.group_by(None, "sum:args.n:t", "max:dur:d"),
}


@pytest.mark.parametrize("form", sorted(NAMED))
@pytest.mark.parametrize("index", sorted(INDEXES))
@pytest.mark.parametrize("kind", ["file", "dir"])
def test_an_agg_that_names_a_field_the_scan_finds_gives_what_the_eager_frame_gives(
    tmp_path, kind, index, form
):
    scans = _Scans(tmp_path, kind)
    want = _snap_frame(lambda: NAMED[form](_indexed(scans, INDEXES[index]).collect(0)))
    assert want[0] == "ok", want
    for how, got in _runs(lambda: NAMED[form](_indexed(scans, INDEXES[index]))):
        assert _agree(got, want), (how, got, want)


EVERY = {
    "agg_count": lambda p: p.agg("count"),
    "agg_sum": lambda p: p.agg("sum"),
    "agg_mean": lambda p: p.agg("mean"),
    "agg_list": lambda p: p.agg(["sum", "max"]),
    "sum": lambda p: p.sum(),
    "mean": lambda p: p.mean(),
    "count": lambda p: p.count(),
    "reduce": lambda p: p.reduce("sum"),
}
GROUP_BY = {
    "group_by_count": lambda p: p.group_by(None, "count"),
    "group_by_sum": lambda p: p.group_by(None, "sum"),
}


def _without(frame, names):
    """``frame`` less the columns of ``names``, those an agg of a list names
    ``<column>_<op>`` too, and their rows."""
    drop = {c for c in frame[1] if any(c == n or c.startswith(f"{n}_") for n in names)}
    rows = [{k: v for k, v in row.items() if k not in drop} for row in frame[2]]
    keep = [(c, d) for c, d in zip(frame[1], frame[4]) if c not in drop]
    return ("ok", [c for c, _ in keep], rows, [], [d for _, d in keep])


@pytest.mark.parametrize("form", sorted(EVERY))
@pytest.mark.parametrize("index", ["one_level", "two_levels"])
@pytest.mark.parametrize("kind", ["file", "dir"])
def test_an_agg_over_every_column_of_an_indexed_scan_is_the_agg_of_the_scan_without_its_index(
    tmp_path, kind, index, form
):
    scans = _Scans(tmp_path, kind)
    names = INDEXES[index] if isinstance(INDEXES[index], list) else [INDEXES[index]]
    plain = _snap_frame(lambda: EVERY[form](scans()).collect(1))
    assert plain[0] == "ok", plain
    want = _without(plain, names)
    for how, got in _runs(lambda: EVERY[form](_indexed(scans, INDEXES[index]))):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("form", sorted(GROUP_BY))
@pytest.mark.parametrize("index", ["one_level", "two_levels"])
@pytest.mark.parametrize("kind", ["file", "dir"])
def test_a_group_by_with_no_key_of_an_indexed_scan_is_the_one_of_the_scan_without_its_index(
    tmp_path, kind, index, form
):
    scans = _Scans(tmp_path, kind)
    want = _snap_frame(lambda: GROUP_BY[form](scans()).collect(1))
    assert want[0] == "ok", want
    for how, got in _runs(lambda: GROUP_BY[form](_indexed(scans, INDEXES[index]))):
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("form", sorted({**EVERY, **GROUP_BY, **NAMED}))
@pytest.mark.parametrize("index", sorted(INDEXES))
@pytest.mark.parametrize("kind", ["file", "dir"])
def test_an_agg_of_a_scan_that_has_read_once_gives_what_the_eager_frame_gives(
    tmp_path, kind, index, form
):
    every = {**EVERY, **GROUP_BY, **NAMED}
    scans = _Warm(tmp_path, kind)
    want = _snap_frame(lambda: every[form](_indexed(scans, INDEXES[index]).collect(0)))
    assert want[0] == "ok", want
    for how, got in _runs(lambda: every[form](_indexed(scans, INDEXES[index]))):
        assert _agree(got, want), (how, got, want)
