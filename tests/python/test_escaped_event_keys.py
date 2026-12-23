# SPDX-License-Identifier: MIT
"""A record whose ``ph``, ``ts`` and ``dur`` keys are written with a ``\\u``
escape is the same record as one that spells them plainly, in a time window
and in a sink that drops metadata."""

import gzip
import json
from pathlib import Path

import pytest

pytest.importorskip("pyarrow")

from dftracer.utils.trace import TraceViewer  # noqa: E402

_ROWS = [
    '{"id":0,"name":"process_name","cat":"__metadata","pid":1,"tid":1,"%(ph)s":"M","args":{"name":"x"}}',
    '{"id":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"%(ph)s":"X","%(ts)s":100,"%(dur)s":5,"args":{"k":1}}',
    '{"id":2,"name":"read","cat":"POSIX","pid":1,"tid":1,"%(ph)s":"X","%(ts)s":101,"%(dur)s":1,"args":{"k":2}}',
    '{"id":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"%(ph)s":"X","%(ts)s":200,"%(dur)s":1,"args":{"k":3}}',
]
_PLAIN = {"ph": "ph", "ts": "ts", "dur": "dur"}
_ESCAPED = {"ph": "p\\u0068", "ts": "t\\u0073", "dur": "d\\u0075r"}


def _write(path: Path, spelling: dict[str, str]) -> str:
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for row in _ROWS:
            f.write((row % spelling) + "\n")
    return str(path)


def test_a_time_window_reads_escaped_keys(tmp_path: Path) -> None:
    plain = _write(tmp_path / "plain.pfw.gz", _PLAIN)
    escaped = _write(tmp_path / "escaped.pfw.gz", _ESCAPED)
    want = TraceViewer(plain).time_range(101, 102).collect().to_dicts()
    assert [r["ts"] for r in want] == [101]
    got = TraceViewer(escaped).time_range(101, 102).collect().to_dicts()
    assert [r["ts"] for r in got] == [101]


def test_a_sink_drops_a_metadata_row_whose_phase_key_is_escaped(tmp_path: Path) -> None:
    escaped = _write(tmp_path / "escaped.pfw.gz", _ESCAPED)
    out = str(tmp_path / "out.pfw.gz")
    summary = TraceViewer(escaped).sink_trace(out)
    with gzip.open(out, "rt") as f:
        ids = [json.loads(line)["id"] for line in f.read().splitlines() if line.startswith("{")]
    assert summary.rows == 3
    assert ids == [1, 2, 3]


# A key written twice in one record: the first member wins, whatever its
# spelling, in the window, in the phase gate and in the collected value.
_ESC_PH = "p\\u0068"
_ESC_TS = "t\\u0073"
_ESC_VALUE = "rea\\u0064"


def _one_record(path: Path, members: str, name: str) -> str:
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        f.write(
            '{"id":7,"name":"%s","cat":"POSIX","pid":1,"tid":1,%s,"args":{"k":1}}\n'
            % (name, members)
        )
    return str(path)


@pytest.mark.parametrize("name", ["read", _ESC_VALUE], ids=["plain-line", "escape-elsewhere"])
@pytest.mark.parametrize(
    "ph_members,kept",
    [
        ('"ph":"X","ph":"M"', True),
        ('"ph":"M","ph":"X"', False),
        ('"ph":"X","%s":"M"' % _ESC_PH, True),
        ('"%s":"M","ph":"X"' % _ESC_PH, False),
        ('"%s":"X","ph":"M"' % _ESC_PH, True),
        ('"ph":"M","%s":"X"' % _ESC_PH, False),
    ],
)
def test_the_first_phase_member_wins(
    tmp_path: Path, name: str, ph_members: str, kept: bool
) -> None:
    path = _one_record(tmp_path / "t.pfw.gz", ph_members + ',"ts":100,"dur":1', name)
    out = str(tmp_path / "out.pfw.gz")
    summary = TraceViewer(path).sink_trace(out)
    assert summary.rows == (1 if kept else 0)
    assert len(TraceViewer(path).collect().to_dicts()) == (1 if kept else 0)


@pytest.mark.parametrize("name", ["read", _ESC_VALUE], ids=["plain-line", "escape-elsewhere"])
@pytest.mark.parametrize(
    "ts_members,kept",
    [
        ('"ts":101,"ts":990', True),
        ('"ts":990,"ts":101', False),
        ('"ts":101,"%s":990' % _ESC_TS, True),
        ('"%s":990,"ts":101' % _ESC_TS, False),
        ('"%s":101,"ts":990' % _ESC_TS, True),
        ('"ts":990,"%s":101' % _ESC_TS, False),
    ],
)
def test_the_first_time_member_wins(tmp_path: Path, name: str, ts_members: str, kept: bool) -> None:
    path = _one_record(tmp_path / "t.pfw.gz", '"ph":"X",' + ts_members + ',"dur":1', name)
    rows = TraceViewer(path).time_range(100, 102).collect().to_dicts()
    assert len(rows) == (1 if kept else 0)
