# SPDX-License-Identifier: MIT
"""A key written twice in one record, with other members between the two
copies: the first copy wins in the time window, in the phase gate and in the
sink, as it does when the copies sit side by side."""

import gzip
import json
from pathlib import Path

import pytest

pytest.importorskip("pyarrow")

from dftracer.utils.trace import TraceViewer  # noqa: E402

_ESC_VALUE = "rea\\u0064"


def _one_record(path: Path, members: str, name: str) -> str:
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        f.write(
            '{"id":7,"name":"%s","cat":"POSIX","pid":1,"tid":1,%s,"args":{"k":1}}\n'
            % (name, members)
        )
    return str(path)


_NAMES = ["read", _ESC_VALUE]
_NAME_IDS = ["plain-line", "escape-elsewhere"]


@pytest.mark.parametrize("name", _NAMES, ids=_NAME_IDS)
@pytest.mark.parametrize(
    "members,kept",
    [
        ('"ts":101,"ph":"X","ts":990,"dur":1', True),
        ('"ts":990,"ph":"X","ts":101,"dur":1', False),
        ('"ts":101,"dur":1,"ph":"X","ts":990', True),
        ('"ts":990,"dur":1,"ph":"X","ts":101', False),
        ('"ph":"X","ts":101,"dur":1,"ts":990', True),
        ('"ph":"X","ts":990,"dur":1,"ts":101', False),
    ],
)
def test_the_first_time_member_wins_with_a_key_between(
    tmp_path: Path, name: str, members: str, kept: bool
) -> None:
    path = _one_record(tmp_path / "t.pfw.gz", members, name)
    rows = TraceViewer(path).time_range(100, 102).collect().to_dicts()
    assert len(rows) == (1 if kept else 0)
    out = str(tmp_path / "out.pfw.gz")
    assert TraceViewer(path).time_range(100, 102).sink_trace(out).rows == (1 if kept else 0)


@pytest.mark.parametrize("name", _NAMES, ids=_NAME_IDS)
@pytest.mark.parametrize(
    "members,kept",
    [
        ('"ph":"X","ts":100,"ph":"M","dur":1', True),
        ('"ph":"M","ts":100,"ph":"X","dur":1', False),
        ('"ph":"X","ts":100,"dur":1,"ph":"M"', True),
        ('"ph":"M","ts":100,"dur":1,"ph":"X"', False),
        ('"ts":100,"ph":"X","dur":1,"ph":"M"', True),
        ('"ts":100,"ph":"M","dur":1,"ph":"X"', False),
    ],
)
def test_the_first_phase_member_wins_with_a_key_between(
    tmp_path: Path, name: str, members: str, kept: bool
) -> None:
    path = _one_record(tmp_path / "t.pfw.gz", members, name)
    assert len(TraceViewer(path).collect().to_dicts()) == (1 if kept else 0)
    assert len(TraceViewer(path).time_range(0, 1000).collect().to_dicts()) == (1 if kept else 0)
    out = str(tmp_path / "out.pfw.gz")
    assert TraceViewer(path).sink_trace(out).rows == (1 if kept else 0)
    with gzip.open(out, "rt") as f:
        ids = [json.loads(line)["id"] for line in f.read().splitlines() if line.startswith("{")]
    assert ids == ([7] if kept else [])


@pytest.mark.parametrize("name", _NAMES, ids=_NAME_IDS)
@pytest.mark.parametrize(
    "members,kept",
    [
        ('"ts":50,"dur":5,"ph":"X","dur":100', False),
        ('"ts":50,"dur":100,"ph":"X","dur":5', True),
        ('"ts":50,"ph":"X","dur":5,"ts":60,"dur":100', False),
        ('"ts":50,"ph":"X","dur":100,"ts":60,"dur":5', True),
        ('"dur":5,"ts":50,"ph":"X","dur":100', False),
        ('"dur":100,"ts":50,"ph":"X","dur":5', True),
    ],
)
def test_the_first_duration_member_wins_with_a_key_between(
    tmp_path: Path, name: str, members: str, kept: bool
) -> None:
    path = _one_record(tmp_path / "t.pfw.gz", members, name)
    frame = (
        TraceViewer(path)
        .time_range(100, 102)
        .group_by("cat")
        .agg("busy:dur")
        .resolution("1us")
        .collect()
    )
    assert (frame.height == 1) == kept
