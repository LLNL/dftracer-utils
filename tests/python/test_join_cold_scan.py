# SPDX-License-Identifier: MIT
"""A ``join`` of plans over a trace with no index reads no file when it is
built, and a column of the right side that the join suffixes reads the same
on a trace with no index as on an indexed one."""

import gzip
import json
import os
import shutil
from pathlib import Path

import pytest

import dftracer.utils as dftu

ROWS = 20000


def _write(path: Path, label: str) -> None:
    with gzip.open(path, "wt") as o:
        o.write("[\n")
        for i in range(ROWS):
            row = {"id": i, "name": "read", "cat": "POSIX", "pid": 1, "tid": 1, "ph": "X"}
            row.update(ts=i + 1, dur=1, args={"k": "%s%d" % (label, i % 50)})
            o.write(json.dumps(row) + "\n")


def _fresh(root: Path, name: str, label: str) -> Path:
    d = root / name
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir()
    _write(d / "t.pfw.gz", label)
    return d


def _plan(d: Path) -> "dftu.LazyFrame":
    return dftu.trace.TraceViewer(str(d / "t.pfw.gz")).lazy()


LOOKUP = {"name": ["read"], "label": ["io"], "args.k": ["right"]}


def _lookup() -> "dftu.LazyFrame":
    return dftu.DataFrame(LOOKUP).lazy()


@pytest.mark.parametrize(
    "how,project,on",
    [
        ("inner", True, "name"),
        ("semi", False, "name"),
        ("anti", False, "name"),
        ("semi", True, "name"),
        ("nest", False, "name"),
    ],
)
def test_a_join_reads_no_file_when_it_is_built(
    tmp_path: Path, how: str, project: bool, on: str
) -> None:
    d = _fresh(tmp_path, "a", "a")
    left = _plan(d)
    if project:
        left = left.select("name", "dur")
    left.join(_lookup(), on=on, how=how)
    assert sorted(os.listdir(d)) == ["t.pfw.gz"]


def test_a_join_with_a_plain_right_column_reads_no_file(tmp_path: Path) -> None:
    d = _fresh(tmp_path, "b", "a")
    right = dftu.DataFrame({"name": ["read"], "label": ["io"]}).lazy()
    _plan(d).join(right, on="name")
    assert sorted(os.listdir(d)) == ["t.pfw.gz"]


def _collect_twice(left_dir: Path, right_dir: Path, build) -> tuple[list, list]:
    def run() -> list:
        left = _plan(left_dir)
        right = _plan(right_dir)
        return build(left, right).collect().to_dicts()

    cold = run()
    indexed = run()
    return cold, indexed


def test_a_suffixed_column_of_a_cold_right_trace_is_selected(tmp_path: Path) -> None:
    left_dir = _fresh(tmp_path, "l", "l")
    right_dir = _fresh(tmp_path, "r", "r")
    cold, indexed = _collect_twice(
        left_dir,
        right_dir,
        lambda left, right: left.join(right, on="ts").select("args.k_right"),
    )
    assert len(cold) == ROWS
    assert cold[0] == {"args.k_right": "r0"}
    assert cold == indexed


def test_both_sides_of_a_cold_join_select_their_own_column(tmp_path: Path) -> None:
    left_dir = _fresh(tmp_path, "l", "l")
    right_dir = _fresh(tmp_path, "r", "r")
    cold, indexed = _collect_twice(
        left_dir,
        right_dir,
        lambda left, right: left.join(right, on="ts").select("ts", "args.k", "args.k_right"),
    )
    assert cold[1] == {"ts": 2, "args.k": "l1", "args.k_right": "r1"}
    assert cold == indexed


class _CountingExt:
    """The native module, with a count of the ``LazyFrame.schema`` calls."""

    def __init__(self, real) -> None:
        self._real = real
        self.schema_calls = 0
        outer = self

        class _LazyFrame:
            def __getattr__(self, name):
                value = getattr(real.LazyFrame, name)
                if name != "schema":
                    return value

                def counted(*args, **kwargs):
                    outer.schema_calls += 1
                    return value(*args, **kwargs)

                return counted

        self.LazyFrame = _LazyFrame()

    def __getattr__(self, name):
        return getattr(self._real, name)


@pytest.mark.parametrize(
    "how,calls",
    [("semi", 0), ("anti", 0), ("nest", 0), ("inner", 2), ("left", 2)],
)
def test_a_join_asks_for_a_schema_only_when_it_returns_right_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str, calls: int
) -> None:
    from dftracer.utils import _lazyframe

    # Naming the join key at each side asks the native scan gate, not a
    # schema; a join that returns right columns asks the left and the right
    # one schema.
    d = _fresh(tmp_path, "s", "a")
    counting = _CountingExt(_lazyframe._ext)
    monkeypatch.setattr(_lazyframe, "_ext", counting)
    right = dftu.DataFrame({"name": ["read"], "label": ["io"]}).lazy()
    _plan(d).join(right, on="name", how=how)
    assert counting.schema_calls == calls
