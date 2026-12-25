# SPDX-License-Identifier: MIT
"""A build of fewer tier extensions keeps no state for the ones it leaves out."""

import gzip
import json
from pathlib import Path
from typing import List, Tuple

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")

import dftracer.utils as dft  # noqa: E402
from dftracer.utils.dftracer_utils_ext import _tier_work  # noqa: E402

MEMBERS = 8
PER_MEMBER = 64
QUERIES = ("seq >= 5000", "size < 40", 'path == "/d/3/4"')


def write_trace(directory: Path) -> str:
    """One gzip member per chunk: `seq` rises from chunk to chunk and `path`
    holds the chunk number, so each chunk has its own bounds."""
    out = bytearray()
    for m in range(MEMBERS):
        lines = []
        for i in range(PER_MEMBER):
            event = {
                "id": m * PER_MEMBER + i,
                "name": f"op{i % 5}",
                "cat": "POSIX",
                "pid": 1 + i % 3,
                "tid": i % 4,
                "ph": "X",
                "ts": 100 + m * PER_MEMBER + i,
                "dur": 2,
                "args": {"size": i, "seq": m * 1000 + i, "path": f"/d/{m}/{i % 11}"},
            }
            lines.append(json.dumps(event, separators=(",", ":")))
        out += gzip.compress(("\n".join(lines) + "\n").encode())
    path = directory / "tier.pfw.gz"
    path.write_bytes(bytes(out))
    return str(path)


def zonemaps(indexer: "dft.index.Indexer", trace: str) -> List[Tuple[str, int, int]]:
    data = indexer.summaries(trace).to_dict()
    rows = zip(data["path"], data["chunk"], data["summary"], data["bytes"])
    out: List[Tuple[str, int, int]] = []
    for p, c, s, b in rows:
        if s != "zonemap":
            continue
        assert isinstance(p, str) and isinstance(c, int) and isinstance(b, int)
        out.append((p, c, b))
    return sorted(out)


def reads(indexer: "dft.index.Indexer", duql: str) -> List[int]:
    (entry,) = indexer.explain(duql)
    return list(entry["read"])


def test_a_zonemap_build_builds_no_bloom_state(tmp_path: Path) -> None:
    trace = write_trace(tmp_path)
    start = _tier_work()
    full = dft.index.Indexer(trace, index_dir=str(tmp_path / "full"))
    assert full.ensure().ready == [trace]
    built = _tier_work()
    assert built["bloom_levels"] > start["bloom_levels"]
    assert built["counts_maps"] > start["counts_maps"]

    # As DPUcrumbs builds it: zones only, and no bloom tier needed to be fresh.
    zone = dft.index.Indexer(
        trace, index_dir=str(tmp_path / "zone"), require_bloom=False, extensions=["zonemap"]
    )
    assert zone.ensure().ready == [trace]
    after = _tier_work()
    assert after["bloom_levels"] == built["bloom_levels"]
    assert after["counts_maps"] == built["counts_maps"]

    assert zonemaps(zone, trace) == zonemaps(full, trace)
    assert zonemaps(zone, trace)
    for duql in QUERIES:
        assert reads(zone, duql) == reads(full, duql)


def test_a_zonemap_build_keeps_the_zones_its_blooms_would_crowd_out(tmp_path: Path) -> None:
    # Blooms of these settings would fill the auto-key share of a small file.
    trace = write_trace(tmp_path)
    costly = dft.index.BloomConfig(
        fields=["size"], expected_entries=1 << 20, false_positive_rate=0.001
    )
    zone = dft.index.Indexer(
        trace, index_dir=str(tmp_path / "zone"), require_bloom=costly, extensions=["zonemap"]
    )
    assert zone.ensure().ready == [trace]
    for duql in ("seq >= 5000", 'path == "/d/3/4"'):
        (entry,) = zone.explain(duql)
        assert entry["chunks"] == MEMBERS
        assert len(entry["read"]) < MEMBERS

    # The build with the blooms keeps fewer zones; the paths both keep hold
    # the same zone records.
    full = dft.index.Indexer(trace, index_dir=str(tmp_path / "full"), require_bloom=costly)
    assert full.ensure().ready == [trace]
    zone_rows = zonemaps(zone, trace)
    full_rows = zonemaps(full, trace)
    zone_paths = {p for p, _, _ in zone_rows}
    full_paths = {p for p, _, _ in full_rows}
    assert {"seq", "path"} <= zone_paths
    # The string key is the one the blooms crowd out: its bloom alone passes
    # the share, so the full build drops it and the zonemap build keeps it.
    assert "path" in zone_paths - full_paths
    both = zone_paths & full_paths
    assert both
    assert [r for r in zone_rows if r[0] in both] == [r for r in full_rows if r[0] in both]
