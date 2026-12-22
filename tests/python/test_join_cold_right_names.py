# SPDX-License-Identifier: MIT
"""A right column of a join takes the suffix only when the left also has that
name. A trace with no index reads this the same as an indexed one, also for a
right column whose own name ends in ``_right``."""

import gzip
import json
import shutil
from pathlib import Path

import pytest

import dftracer.utils as dftu

ROWS = 6


def _write(path: Path, base: int, extra: dict, first: int = 0) -> None:
    with gzip.open(path, "wt") as o:
        o.write("[\n")
        for i in range(first, first + ROWS):
            args = {"k": base + i} if base >= 0 else {}
            args.update(extra)
            row = {"id": i, "name": "read", "cat": "POSIX", "pid": 1, "tid": 1, "ph": "X"}
            row.update(ts=i + 1, dur=1, args=args)
            o.write(json.dumps(row) + "\n")


def _fresh(root: Path, name: str, base: int, extra: dict, files: int) -> Path:
    d = root / name
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir()
    for n in range(files):
        _write(d / ("f%d.pfw.gz" % n), base, extra, first=n * ROWS)
    return d


def _plan(d: Path) -> "dftu.LazyFrame":
    return dftu.trace.TraceViewer(sorted(str(p) for p in d.glob("*.pfw.gz"))).lazy()


def _run(left: Path, right: Path, how: str, pick) -> object:
    plan = _plan(left).join(_plan(right), on="ts", how=how)
    try:
        out = (plan if pick is None else plan.select(*pick)).collect().to_dicts()
    except Exception as e:  # the message names the missing column
        return "error: " + str(e)
    return sorted(out, key=lambda r: json.dumps(r, sort_keys=True))


def _both(root: Path, extra_right: dict, how: str, pick, files: int = 1) -> tuple:
    left = _fresh(root, "l", 0, {}, files)
    right = _fresh(root, "r", 100, extra_right, files)
    cold = _run(left, right, how, pick)
    indexed = _run(left, right, how, pick)
    return cold, indexed


HOWS = ["inner", "left"]
FILES = [1, 3]


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_right_column_the_left_lacks_keeps_its_name(tmp_path: Path, how: str, files: int) -> None:
    cold, indexed = _both(tmp_path, {"z": 1}, how, ["args.z"], files)
    assert cold == indexed
    assert cold[0] == {"args.z": 1}


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_name_with_no_such_right_column_is_refused(tmp_path: Path, how: str, files: int) -> None:
    cold, indexed = _both(tmp_path, {"z": 1}, how, ["args.z_right"], files)
    assert cold == indexed
    assert isinstance(cold, str) and "args.z_right" in cold


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_right_column_the_left_has_takes_the_suffix(tmp_path: Path, how: str, files: int) -> None:
    cold, indexed = _both(tmp_path, {"z": 1}, how, ["args.k", "args.k_right", "args.z"], files)
    assert cold == indexed
    assert cold[0] == {"args.k": 0, "args.k_right": 100, "args.z": 1}


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_the_whole_join_agrees(tmp_path: Path, how: str, files: int) -> None:
    cold, indexed = _both(tmp_path, {"z": 1}, how, None, files)
    assert cold == indexed
    assert cold[0]["args.k_right"] == 100


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_right_column_named_with_the_suffix_is_its_own_column(
    tmp_path: Path, how: str, files: int
) -> None:
    left = _fresh(tmp_path, "l", 0, {}, files)
    right = _fresh(tmp_path, "r", -1, {"k_right": 7}, files)
    for pick in (["args.k_right"], ["args.k", "args.k_right"], None):
        cold = _run(left, right, how, pick)
        indexed = _run(left, right, how, pick)
        assert cold == indexed
    both = _run(left, right, how, ["args.k", "args.k_right"])
    assert both[0] == {"args.k": 0, "args.k_right": 7}


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_right_column_named_with_the_suffix_when_only_it_is_selected(
    tmp_path: Path, how: str, files: int
) -> None:
    left = _fresh(tmp_path, "l", -1, {"w": 3}, files)
    right = _fresh(tmp_path, "r", -1, {"k_right": 7}, files)
    cold = _run(left, right, how, ["args.k_right"])
    indexed = _run(left, right, how, ["args.k_right"])
    assert cold == indexed
    assert cold[0] == {"args.k_right": 7}


def _collect(plan, pick) -> object:
    try:
        out = (plan if pick is None else plan.select(*pick)).collect().to_dicts()
    except Exception as e:  # the message names the missing column
        return "error: " + str(e)
    return sorted(out, key=lambda r: json.dumps(r, sort_keys=True))


def _twice(make, pick) -> tuple:
    """The plan from ``make`` read with no index, then with the index the
    first read built."""
    return _collect(make(), pick), _collect(make(), pick)


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_right_column_the_concat_on_the_left_lacks_keeps_its_name(
    tmp_path: Path, how: str, files: int
) -> None:
    a = _fresh(tmp_path, "a", 0, {"a": 5}, files)
    b = _fresh(tmp_path, "b", 0, {"a": 6}, files)
    right = _fresh(tmp_path, "r", 100, {"z": 1}, files)

    def make():
        return _plan(a).concat(_plan(b)).join(_plan(right), on="ts", how=how)

    cold, indexed = _twice(make, ["args.k", "args.k_right", "args.z"])
    assert cold == indexed
    assert cold[0]["args.z"] == 1 and cold[0]["args.k_right"] == 100
    cold, indexed = _twice(make, ["args.z_right"])
    assert cold == indexed
    assert isinstance(cold, str) and "args.z_right" in cold


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_right_column_the_join_on_the_left_lacks_keeps_its_name(
    tmp_path: Path, how: str, files: int
) -> None:
    left = _fresh(tmp_path, "l", 0, {"a": 5}, files)
    mid = _fresh(tmp_path, "m", 50, {"w": 2}, files)
    right = _fresh(tmp_path, "r", 100, {"z": 1}, files)

    def make():
        return _plan(left).join(_plan(mid), on="ts").join(_plan(right), on="ts", how=how)

    cold, indexed = _twice(make, ["args.k", "args.k_right", "args.w", "args.z"])
    assert cold == indexed
    assert cold[0]["args.z"] == 1 and cold[0]["args.w"] == 2
    cold, indexed = _twice(make, ["args.k_right_right", "args.z_right"])
    assert cold == indexed


@pytest.mark.parametrize("files", FILES)
def test_a_right_column_named_like_the_suffixed_left_one_keeps_its_name(
    tmp_path: Path, files: int
) -> None:
    # The right side holds "k", which takes the suffix, and "k_right", which
    # keeps its own name: no name is made from another right column.
    left = _fresh(tmp_path, "l", 0, {}, files)
    right = _fresh(tmp_path, "r", 100, {"k_right": 7}, files)
    cold = _run(left, right, "inner", None)
    indexed = _run(left, right, "inner", None)
    assert cold == indexed
    assert not any(isinstance(cold, list) and "args.k_right_right" in r for r in cold)


@pytest.mark.parametrize("files", FILES)
def test_a_concat_of_two_joins_names_a_column_and_its_suffixed_twin(
    tmp_path: Path, files: int
) -> None:
    left = _fresh(tmp_path, "l", -1, {"z": 1}, files)
    right = _fresh(tmp_path, "r", -1, {"z": 2}, files)

    def make():
        j = _plan(left).join(_plan(right), on="ts")
        return j.concat(_plan(left).join(_plan(right), on="ts"))

    for pick in (["args.z", "args.z_right"], ["args.z"], ["args.z_right"]):
        cold, indexed = _twice(make, pick)
        assert cold == indexed
        assert not isinstance(cold, str), cold
    both = _collect(make(), ["args.z", "args.z_right"])
    assert both[0] == {"args.z": 1, "args.z_right": 2}


@pytest.mark.parametrize("files", FILES)
@pytest.mark.parametrize("how", HOWS)
def test_a_concat_of_joins_names_a_right_only_column(tmp_path: Path, how: str, files: int) -> None:
    left = _fresh(tmp_path, "l", 0, {}, files)
    right = _fresh(tmp_path, "r", 100, {"z": 3}, files)

    def make():
        j = _plan(left).join(_plan(right), on="ts", how=how)
        return j.concat(j)

    for pick in (["args.z"], ["args.k"], ["args.k", "args.z"], ["args.k_right", "args.z"]):
        cold, indexed = _twice(make, pick)
        assert cold == indexed, pick
        assert not isinstance(cold, str), (pick, cold)
    cold, _ = _twice(make, ["args.z"])
    assert len(cold) == 2 * files * ROWS and {r["args.z"] for r in cold} == {3}
