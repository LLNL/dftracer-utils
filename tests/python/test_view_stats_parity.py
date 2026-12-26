#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Parity checks for the View aggregation: the aggregation tier against the
raw scan, and name, percentile, skew and group-key resolution."""

import dataclasses
import gzip
import itertools
import json
import subprocess
import sys

import pytest

import dftracer.utils as dftu_utils

try:
    import dask  # noqa: F401

    DASK_AVAILABLE = True
except ImportError:
    DASK_AVAILABLE = False


def _make_trace(path):
    with gzip.open(path, "wt") as f:
        for i in range(300):
            name, dur, ret = [("read", 10 + i, 100), ("write", 20 + i, 200), ("open", 5, 0)][i % 3]
            extra = "" if name == "open" else ', "ret": %d' % ret
            f.write(
                '{"ph":1,"name":"%s","cat":"POSIX","pid":1,"tid":1,'
                '"ts":%d,"dur":%d,"args":{"fhash":"f%d"%s}}\n' % (name, 1000 + i, dur, i % 2, extra)
            )


def _indexed_tier(tmp_path, config):
    files = [str(tmp_path / f"t{k}.pfw.gz") for k in range(2)]
    for p in files:
        _make_trace(p)
    agg = str(tmp_path / "agg")
    with dftu_utils.index.Indexer(files=files, index_dir=agg, aggregation_config=config) as ix:
        ix.ensure()
    return files, agg


def _viewer(tv, scan):
    # The tier cannot evaluate a filter on ts, so this one makes the view scan
    # every record.
    return tv.filter("ts >= 0") if scan else tv


def test_view_agg_tier_matches_raw_scan(tmp_path):
    """A TraceViewer over an aggregation-tier index is served from the tier and
    equals the raw scan of the same files, for tier-answerable groupings
    (cat excluded: the tier lowercases it). sumsq is event-exact via the stored
    m2, so it matches too."""

    import pandas as pd

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    files, agg = _indexed_tier(tmp_path, AggregationConfig(time_interval_ms=100000))

    keys = ["name", "io_cat", "pid", "tid"]
    metrics = [
        "count",
        "sum:dur",
        "sumsq:dur",
        "min:dur",
        "max:dur",
        "sum:size",
        "min:size",
        "max:size",
        "min:ts",
        "max:te",
    ]

    def collect(idx, scan=False):
        tv = _viewer(TraceViewer(files, index_dir=idx), scan).group_by(*keys).agg(*metrics)
        return tv.collect().to_pandas().sort_values(keys).reset_index(drop=True)

    tier, raw = collect(agg), collect(agg, scan=True)
    assert tier.shape == raw.shape and len(tier) > 0
    pd.testing.assert_frame_equal(tier, raw, rtol=0, atol=1e-6)


def test_view_agg_tier_serves_offset_like_raw_scan(tmp_path):
    """min/max/sum of the offset arg come from the tier, not as null: offset is
    an arg, so the engine names its column args.offset, which the tier must map
    back to its stored offset stats. A group with no offset stays null."""

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    path = str(tmp_path / "t.pfw.gz")
    with gzip.open(path, "wt") as f:
        for i in range(30):
            name = ("read", "write", "open")[i % 3]
            offset = "" if name == "open" else ', "offset": %d' % (100 + i)
            f.write(
                '{"ph":1,"name":"%s","cat":"POSIX","pid":1,"tid":1,'
                '"ts":%d,"dur":10,"args":{"fhash":"f0"%s}}\n' % (name, 1000 + i, offset)
            )
    agg = str(tmp_path / "agg")
    with dftu_utils.index.Indexer(
        files=[path],
        index_dir=agg,
        aggregation_config=AggregationConfig(time_interval_ms=100000),
    ) as ix:
        ix.ensure()

    def collect(idx, scan=False):
        tv = (
            _viewer(TraceViewer([path], index_dir=idx), scan)
            .group_by("name")
            .agg("min:offset", "max:offset", "sum:offset")
        )
        return tv.collect().to_pandas().sort_values("name").reset_index(drop=True)

    tier, raw = collect(agg), collect(agg, scan=True)
    assert raw.set_index("name").loc["read", "min_offset"] == 100
    assert tier.set_index("name").loc["read", "min_offset"] == 100
    assert tier.set_index("name").loc["write", "max_offset"] == 128
    assert tier.set_index("name")["min_offset"].isna().loc["open"]
    assert (
        tier.fillna(-1).drop(columns="name").astype(float).values
        == raw.fillna(-1).drop(columns="name").astype(float).values
    ).all()


def test_view_agg_tier_skew_kurt_pct_match_raw_scan(tmp_path):
    """skew/kurt (from persisted m3/m4) and percentiles (from the persisted
    DDSketch) come back from the aggregation CF tier and match the raw scan."""

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    files, agg = _indexed_tier(
        tmp_path, AggregationConfig(time_interval_ms=100000, compute_percentiles=True)
    )

    metrics = ["skew:dur", "kurt:dur", "p50:dur", "p90:dur"]

    def collect(idx, scan=False):
        tv = _viewer(TraceViewer(files, index_dir=idx), scan).group_by("name").agg(*metrics)
        return tv.collect().to_pandas().sort_values("name").reset_index(drop=True)

    tier, raw = collect(agg), collect(agg, scan=True)
    assert tier.shape == raw.shape and len(tier) > 0
    for c in ["skew_dur", "kurt_dur"]:
        assert (tier[c].astype(float) - raw[c].astype(float)).abs().max() < 1e-6, c
    # DDSketch is approximate; both paths use it, so allow its relative error.
    for c in ["p50_dur", "p90_dur"]:
        rel = (tier[c].astype(float) - raw[c].astype(float)).abs() / raw[c].astype(float).clip(
            lower=1
        )
        assert rel.max() < 0.02, c


def test_view_histogram_tier_matches_raw_scan(tmp_path):
    """hist:dur comes back as an arrow list<struct<lo,hi,count>> column; the
    tier (from the persisted DDSketch) and the raw scan produce identical
    buckets, and the bucket counts sum to the event count."""

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    files, agg = _indexed_tier(
        tmp_path, AggregationConfig(time_interval_ms=100000, compute_percentiles=True)
    )

    def collect(idx, scan=False):
        tv = (
            _viewer(TraceViewer(files, index_dir=idx), scan)
            .group_by("name")
            .agg("count", "hist:dur")
        )
        return tv.collect().to_pandas().sort_values("name").reset_index(drop=True)

    tier, raw = collect(agg), collect(agg, scan=True)
    assert tier["hist_dur"].dtype == object and len(tier) > 0
    for i in range(len(tier)):
        th, rh = list(tier["hist_dur"][i]), list(raw["hist_dur"][i])
        assert sum(b["count"] for b in th) == int(tier["count"][i])
        assert len(th) == len(rh)
        for tb, rb in zip(th, rh):
            assert tb["count"] == rb["count"]
            assert abs(tb["lo"] - rb["lo"]) < 1e-9
            assert abs(tb["hi"] - rb["hi"]) < 1e-9


def test_collect_index_records_one_pass_returns_all_record_families(tmp_path):
    """collect_index_records reads regular events, aggregated records (arbitrary extra
    keys), and counters (incl. system) from one tier pass."""
    import gzip

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    p = str(tmp_path / "t.pfw.gz")
    with gzip.open(p, "wt") as f:
        for i in range(20):
            f.write(
                '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,'
                '"ts":%d,"dur":%d}\n' % (1000 + i, 10 + i)
            )
        for e in range(3):
            f.write(
                '{"ph":2,"name":"train","cat":"app","pid":1,"tid":1,'
                '"ts":%d,"dur":5,"args":{"epoch":%d,"step":0}}\n' % (2000 + e, e)
            )
        for i in range(4):
            f.write(
                '{"ph":2,"name":"cpu","cat":"sys","pid":0,"tid":0,'
                '"ts":%d,"args":{"user_pct":%d}}\n' % (3000 + i, 40 + i)
            )
    idx = str(tmp_path / "idx")
    with dftu_utils.index.Indexer(
        files=[p],
        index_dir=idx,
        aggregation_config=AggregationConfig(time_interval_ms=100000),
    ) as ix:
        ix.ensure()

    res = TraceViewer([p], index_dir=idx).group_by("name", "pid", "tid").collect_index_records()
    assert isinstance(res, dftu_utils.trace.IndexRecords)
    regular = res.regular.to_dict()
    aggregated = res.aggregated.to_dict()
    counters = res.counters.to_dict()

    assert regular["name"] == ["read"] and regular["count"] == [20.0]
    assert aggregated["name"] == ["train"] and aggregated["count"] == [3.0]
    # system counter: user_pct mean over 40..43.
    assert counters["name"] == ["cpu"]
    assert abs(counters["user_pct"][0] - 41.5) < 1e-9

    assert all(
        isinstance(frame, dftu_utils.DataFrame)
        for frame in (res.regular, res.aggregated, res.counters)
    )
    assert not res.has_producer_aggregates
    with pytest.raises(dataclasses.FrozenInstanceError):
        res.regular = res.counters  # type: ignore[misc]


def test_index_rollup_combines_complete_and_aggregated_calls(tmp_path):
    from dftracer.utils.index import AggregationConfig, Indexer
    from dftracer.utils.trace import TraceViewer

    trace = str(tmp_path / "mixed.pfw.gz")
    with gzip.open(trace, "wt") as output:
        output.write(
            '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,"args":{"ret":3}}\n'
            '{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
            '"args":{"dft_cnt":2,"dur_sum":30,"dur_min":10,"dur_max":20,'
            '"ret_sum":14,"ret_min":6,"ret_max":8}}\n'
            '{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
            '"args":{"dft_cnt":1,"dur":7,"ret":4,"count":99}}\n'
            '{"ph":2,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
            '"args":{"dftu_cnt":40,"dur_sum":300,"ret_sum":140}}\n'
        )
    index = str(tmp_path / "idx")
    with Indexer(
        files=[trace], index_dir=index, aggregation_config=AggregationConfig(time_interval_ms=1)
    ) as ix:
        ix.ensure()

    viewer = TraceViewer(trace, index_dir=index)
    records = (
        viewer.group_by("name")
        .time_bucket(1000)
        .agg("count", "sum:dur", "sum:size", "min:size", "max:size")
        .collect_index_records()
    )
    assert records.regular["count"].to_list() == [4]
    assert records.has_producer_aggregates
    assert records.regular["sum_dur"].to_list() == [42]
    assert records.regular["sum_size"].to_list() == [21]
    assert records.regular["min_size"].to_list() == [3]
    assert records.regular["max_size"].to_list() == [8]
    assert records.aggregated["count"].to_list() == [40]
    assert records.aggregated["sum_size"].to_list() == [140]

    raw = viewer.phase("aggregated").collect_index_records()
    assert raw.has_producer_aggregates
    assert raw.aggregated.num_rows == 2


_MIXED_READS = (
    # One complete call, an aggregate of two calls and an aggregate of one call.
    '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,"args":{"ret":3}}\n'
    '{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
    '"args":{"dft_cnt":2,"dur_sum":30,"dur_min":10,"dur_max":20,'
    '"ret_sum":14,"ret_min":6,"ret_max":8}}\n'
    '{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
    '"args":{"dft_cnt":1,"dur":7,"ret":4}}\n'
)


def _mixed_trace(tmp_path, text, *, indexed):
    from dftracer.utils.index import AggregationConfig, Indexer

    trace = str(tmp_path / "mixed.pfw.gz")
    with gzip.open(trace, "wt") as output:
        output.write(text)
    index = str(tmp_path / "idx")
    if indexed:
        config = AggregationConfig(time_interval_ms=1)
        with Indexer(files=[trace], index_dir=index, aggregation_config=config) as ix:
            ix.ensure()
    return [trace], index


def _mixed_viewer(tmp_path, text=_MIXED_READS, *, indexed=True):
    return dftu_utils.trace.TraceViewer(*_mixed_trace(tmp_path, text, indexed=indexed))


@pytest.fixture
def producer_index(tmp_path):
    text = (
        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,"dur":150}\n'
        '{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,'
        '"args":{"dft_cnt":4,"dur_sum":40,"dur_min":5,"dur_max":20}}\n'
        '{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,'
        '"args":{"dft_cnt":2,"dur_sum":23,"dur_min":3,"dur_max":20}}\n'
        '{"ph":3,"name":"writev","cat":"POSIX","pid":1,"tid":1,"ts":1000000,'
        '"args":{"dur_sum":17}}\n'
        '{"ph":2,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000000,'
        '"args":{"dftu_cnt":9,"dur_sum":90}}\n'
        '{"ph":2,"name":"cpu","cat":"sys","pid":0,"tid":0,"ts":1000000,'
        '"args":{"user_pct":41}}\n'
    )
    return _mixed_trace(tmp_path, text, indexed=True)


def test_split_index_records(producer_index):
    viewer = dftu_utils.trace.TraceViewer(*producer_index)
    query = viewer.group_by("name").agg("count", "sum:dur")
    merged = query.collect_index_records()
    assert sorted(merged.regular.to_dicts(), key=lambda r: r["name"]) == [
        {"name": "read", "count": 7, "sum_dur": 213},
        {"name": "writev", "count": 1, "sum_dur": 17},
    ]
    assert merged.producer_aggregates is None
    split = query.index_records(split_producer_aggregates=True).collect()
    _check_split_records([split])
    assert split.aggregated.to_dicts() == [{"name": "read", "count": 9, "sum_dur": 90}]
    assert split.counters["user_pct"].to_list() == [41]

    raw = viewer.filter("ts >= 0").collect_index_records(split_producer_aggregates=True)
    assert raw.regular["ph"].to_list() == [1]
    assert raw.has_producer_aggregates
    assert raw.producer_aggregates["ph"].to_list() == [3, 3, 3]
    assert raw.aggregated.num_rows == 0
    assert raw.counters["ph"].to_list() == [2, 2]


def _check_split_records(parts):
    import pyarrow as pa

    for part in parts:
        assert part.producer_aggregates is not None
        assert part.has_producer_aggregates == (part.producer_aggregates.num_rows > 0)
    assert [r for p in parts for r in pa.table(p.regular).to_pylist()] == [
        {"name": "read", "count": 1, "sum_dur": 150}
    ]
    totals = [r for p in parts for r in pa.table(p.producer_aggregates).to_pylist()]
    assert sorted(totals, key=lambda r: r["name"]) == [
        {"name": "read", "count": 6, "sum_dur": 63},
        {"name": "writev", "count": 1, "sum_dur": 17},
    ]


def test_split_index_record_shards(producer_index):
    query = dftu_utils.trace.TraceViewer(*producer_index).group_by("name").agg("count", "sum:dur")
    parts = [
        query.collect_index_records(i, i + 1024, split_producer_aggregates=True)
        for i in range(0, 4096, 1024)
    ]
    _check_split_records(parts)
    assert sum(p.has_producer_aggregates for p in parts) == 2
    reads = next(p for p in parts if p.regular.num_rows)
    assert reads.producer_aggregates["name"].to_list() == ["read"]
    assert sum(p.counters.num_rows for p in parts) == 1
    assert sum(p.aggregated.num_rows for p in parts) == 1

    raw = dftu_utils.trace.TraceViewer(*producer_index).filter("ts >= 0")
    scans = [
        raw.collect_index_records(i, i + 2048, split_producer_aggregates=True) for i in (0, 2048)
    ]
    assert sum(p.producer_aggregates.num_rows for p in scans) == 3
    assert sum(p.regular.num_rows for p in scans) == 1
    assert sum(p.counters.num_rows for p in scans) == 2


@pytest.mark.skipif(not DASK_AVAILABLE, reason="Dask not available")
def test_dask_split_index_records(producer_index):
    pytest.importorskip("distributed")
    from dask.distributed import Client, LocalCluster

    from dftracer.utils.dask import DaskTraceViewer

    with (
        LocalCluster(
            processes=False, n_workers=2, threads_per_worker=1, dashboard_address=":0"
        ) as cluster,
        Client(cluster) as client,
    ):
        query = (
            DaskTraceViewer(*producer_index, client=client).group_by("name").agg("count", "sum:dur")
        )
        for native in (False, True):
            parts = client.gather(
                query.index_record_futures(native=native, split_producer_aggregates=True)
            )
            assert len(parts) == 2
            _check_split_records(parts)
        gathered = query.collect_index_records(split_producer_aggregates=True)
        _check_split_records([gathered])
        # One worker has no row of the group, which must not change the types.
        whole = (
            dftu_utils.trace.TraceViewer(*producer_index).group_by("name").agg("count", "sum:dur")
        ).collect_index_records(split_producer_aggregates=True)
        for family in ("regular", "producer_aggregates"):
            want = getattr(whole, family).to_arrow().schema
            got = getattr(gathered, family).schema
            for column in ("count", "sum_dur"):
                assert got.field(column).type == want.field(column).type
        assert gathered.aggregated["count"].to_pylist() == [9]
        assert gathered.counters["user_pct"].to_pylist() == [41]
        merged = query.collect_index_records()
        assert merged.producer_aggregates is None
        assert sorted(merged.regular["count"].to_pylist()) == [1, 7]

        raw = DaskTraceViewer(*producer_index, client=client).filter("ts >= 0")
        scan = raw.collect_index_records(split_producer_aggregates=True)
        assert scan.producer_aggregates["ph"].to_pylist() == [3, 3, 3]
        assert scan.aggregated.num_rows == 0


@pytest.mark.parametrize(
    "totals",
    [[{"offset_sum": 2**62}] * 2, [{"offset_sum": 1, "offset_min": -1, "offset_max": 2}]],
    ids=["past int64", "negative"],
)
def test_split_keeps_the_sums_of_the_merged_form(tmp_path, totals):
    row = '{"ph":%d,"name":"%s","cat":"POSIX","pid":1,"tid":1,"ts":1000000,"args":%s}\n'
    text = "".join(row % (3, "writev", json.dumps(args)) for args in totals)
    text += row % (1, "lseek", '{"offset":%d}' % (2**64 - 1))
    query = _mixed_viewer(tmp_path, text).group_by("name").agg("sum:offset")
    merged = query.collect_index_records().regular
    split = query.collect_index_records(split_producer_aggregates=True)
    assert merged["sum_offset"].null_count == 0
    for name, frame in (("writev", split.producer_aggregates), ("lseek", split.regular)):
        assert frame["sum_offset"].dtype == merged["sum_offset"].dtype
        assert frame.to_dicts() == [r for r in merged.to_dicts() if r["name"] == name]


def test_split_types_a_column_with_no_value(tmp_path):
    text = '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":1}\n'
    query = _mixed_viewer(tmp_path, text).group_by("name").agg("sum:offset")
    merged = query.collect_index_records().regular
    split = query.collect_index_records(split_producer_aggregates=True)
    assert split.regular["sum_offset"].dtype == merged["sum_offset"].dtype
    assert split.producer_aggregates["sum_offset"].dtype == merged["sum_offset"].dtype


@pytest.mark.parametrize("phase", [1, 3])
def test_split_index_records_with_one_kind(tmp_path, phase):
    text = "".join(row for row in _MIXED_READS.splitlines(True) if f'"ph":{phase}' in row)
    query = _mixed_viewer(tmp_path, text).group_by("name").agg("count")
    split = query.collect_index_records(split_producer_aggregates=True)
    assert split.has_producer_aggregates == (phase == 3)
    assert split.regular.to_dicts() == ([{"name": "read", "count": 1}] if phase == 1 else [])
    assert split.producer_aggregates.to_dicts() == (
        [{"name": "read", "count": 3}] if phase == 3 else []
    )


def test_split_index_records_keep_complete_call_spread(tmp_path):
    text = _MIXED_READS + '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":9}\n'
    query = _mixed_viewer(tmp_path, text).group_by("name").agg("std:dur", "p50:dur")
    split = query.collect_index_records(split_producer_aggregates=True)
    assert split.regular["std_dur"].to_list() == pytest.approx([8**0.5])
    assert split.regular["p50_dur"].to_list() == pytest.approx([5], rel=0.02)
    assert split.producer_aggregates["std_dur"].to_list() == [None]
    assert split.producer_aggregates["p50_dur"].to_list() == [None]


_NARROWED = {
    "all": lambda v: v,
    "ts_filter": lambda v: v.filter("ts >= 0"),
    "ts_and_cat_filter": lambda v: v.filter('ts >= 0 and cat == "POSIX"'),
    "arg_filter": lambda v: v.filter("ts >= 0 or args.nope == 1"),
    "time_range": lambda v: v.time_range(0, 5000),
    "time_bucket": lambda v: v.time_bucket(1000),
    "time_bucket_filter": lambda v: v.filter("ts >= 0").time_bucket(1000),
}


@pytest.mark.parametrize("indexed", [True, False], ids=["index", "first_touch"])
@pytest.mark.parametrize("narrow", _NARROWED.values(), ids=_NARROWED.keys())
def test_producer_aggregates_count_the_same_on_every_path(tmp_path, narrow, indexed):
    """The index, a filtered scan, a window and a bucket give one answer."""
    viewer = narrow(_mixed_viewer(tmp_path, indexed=indexed).group_by("name"))
    frame = viewer.agg("count", "sum:dur", "sum:size", "min:dur", "max:dur", "mean:size").collect()
    assert frame["count"].to_list() == [4]
    assert frame["sum_dur"].to_list() == [42]
    assert frame["sum_size"].to_list() == [21]
    assert frame["min_dur"].to_list() == [5]
    assert frame["max_dur"].to_list() == [20]
    assert frame["mean_size"].to_list() == [21 / 4]


@pytest.mark.parametrize("indexed", [True, False], ids=["index", "first_touch"])
@pytest.mark.parametrize("narrow", _NARROWED.values(), ids=_NARROWED.keys())
def test_events_phase_leaves_producer_aggregates_out(tmp_path, narrow, indexed):
    viewer = _mixed_viewer(tmp_path, indexed=indexed).phase("events").group_by("name")
    frame = narrow(viewer).agg("count", "sum:dur", "std:dur", "p50:dur").collect()
    assert frame["count"].to_list() == [1]
    assert frame["sum_dur"].to_list() == [5]
    assert frame["p50_dur"].to_list() == pytest.approx([5], rel=0.02)


def test_filtered_scan_drops_the_producer_aggregates_it_should(tmp_path):
    late = _MIXED_READS.replace('"ts":1000', '"ts":9000')
    viewer = _mixed_viewer(tmp_path, _MIXED_READS + late).group_by("name").agg("count", "sum:dur")
    assert viewer.filter("ts < 5000").collect()["count"].to_list() == [4]
    assert viewer.time_range(5000, 10000).collect()["sum_dur"].to_list() == [42]
    buckets = viewer.time_bucket(1000).sort("time_bucket").collect()
    assert buckets["time_bucket"].to_list() == ["1000", "9000"]
    assert buckets["count"].to_list() == [4, 4]


def test_plain_metric_of_a_producer_aggregate_is_one_value(tmp_path):
    """DFTracer writes `ret`, not `ret_sum`, when one call of the record had it."""
    viewer = _mixed_viewer(
        tmp_path,
        '{"ph":3,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
        '"args":{"dft_cnt":4,"dur_sum":9,"ret":8,"offset":9007199254740993}}\n',
    )
    frame = viewer.group_by("name").agg("count", "mean:size", "max:offset").collect()
    assert frame["count"].to_list() == [4]
    assert frame["mean_size"].to_list() == [8]
    # 2**53 + 1, which a double rounds.
    assert frame["max_offset"].to_list() == [9007199254740993]


@pytest.mark.parametrize("indexed", [True, False], ids=["index", "first_touch"])
@pytest.mark.parametrize("narrow", _NARROWED.values(), ids=_NARROWED.keys())
def test_spread_of_producer_aggregates_is_null(tmp_path, narrow, indexed):
    """Totals hold no single values, so a group with one has no spread. A group
    of complete calls keeps its own."""
    calls = "".join(
        '{"ph":1,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":%d,"args":{"ret":3}}\n'
        % dur
        for dur in (5, 10, 20, 7)
    )
    metrics = ("std:dur", "var:dur", "sumsq:dur", "skew:dur", "kurt:dur", "p50:dur", "hist:dur")
    viewer = _mixed_viewer(tmp_path, _MIXED_READS + calls, indexed=indexed)
    frame = narrow(viewer.group_by("name")).agg("mean:dur", *metrics).collect()
    rows = {row["name"]: row for row in frame.to_arrow().to_pylist()}
    spread = [k for k in rows["read"] if k not in ("name", "mean_dur", "time_bucket")]
    assert len(spread) == len(metrics)
    assert rows["read"]["mean_dur"] == 42 / 4
    assert [rows["read"][k] for k in spread] == [None] * len(spread)
    assert rows["write"]["std_dur"] == pytest.approx(6.658328, abs=1e-6)
    assert all(rows["write"][k] is not None for k in spread)


def test_partials_of_calls_and_of_producer_aggregates_merge(tmp_path):
    """A shard of complete calls folds frames and one with totals folds by the
    index rules, so the merge meets both forms of the group keys."""
    calls, totals = tmp_path / "calls", tmp_path / "totals"
    calls.mkdir()
    totals.mkdir()
    complete = '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5}\n'

    def query(viewer):
        viewer = viewer.filter("ts >= 0").group_by("name", "pid").time_bucket(1000)
        return viewer.agg("count", "sum:dur", "std:dur")

    shards = [query(_mixed_viewer(calls, complete)), query(_mixed_viewer(totals))]
    blobs = [shard.aggregate_partial().collect() for shard in shards]
    for order in (blobs, blobs[::-1]):
        merged = shards[0].merge_partials(order)
        assert merged["time_bucket"].to_list() == ["1000"]
        assert merged["pid"].to_list() == ["1"]
        assert merged["count"].to_list() == [5]
        assert merged["sum_dur"].to_list() == [47]
        assert merged["std_dur"].to_list() == [None]


def _shards(tmp_path, texts):
    viewers = []
    for i, text in enumerate(texts):
        (tmp_path / str(i)).mkdir()
        viewers.append(_mixed_viewer(tmp_path / str(i), text))
    return viewers


def test_three_partials_of_calls_and_totals_merge_in_any_order(tmp_path):
    """The key stays plain text after the first merge."""
    call = '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5}\n'
    totals = _MIXED_READS.splitlines(keepends=True)[1]
    shards = [
        v.filter("ts >= 0").group_by("name", "pid").time_bucket(1000).agg("count", "sum:dur")
        for v in _shards(tmp_path, [totals, call, call])
    ]
    blobs = [shard.aggregate_partial().collect() for shard in shards]
    for order in itertools.permutations(range(3)):
        merged = shards[0].merge_partials([blobs[i] for i in order])
        assert merged["time_bucket"].to_list() == ["1000"], order
        assert merged["pid"].to_list() == ["1"], order
        assert merged["count"].to_list() == [4], order
        assert merged["sum_dur"].to_list() == [40], order


def test_lost_spread_survives_a_group_with_no_value(tmp_path):
    """An open has no size, which turns the size column into floats."""
    totals = _MIXED_READS.splitlines(keepends=True)[1]
    calls = (
        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,"args":{"ret":8}}\n'
        '{"ph":1,"name":"open","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5}\n'
    )
    shards = [
        v.group_by("name").agg("mean:size", "std:size", "skew:size", "p50:size", "hist:size")
        for v in _shards(tmp_path, [totals, calls])
    ]
    blobs = [shard.aggregate_partial().collect() for shard in shards]
    for order in (blobs, blobs[::-1]):
        merged = shards[0].merge_partials(order).to_arrow().to_pylist()
        read = next(row for row in merged if row["name"] == "read")
        assert read["mean_size"] == pytest.approx(22 / 3)
        spread = [k for k in read if k not in ("name", "mean_size")]
        assert len(spread) == 4
        assert [read[k] for k in spread] == [None] * 4


def test_lost_spread_survives_a_counter_in_the_group(tmp_path):
    counter = (
        '{"ph":"C","name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
        '"args":{"count":2,"dur_sum":10,"dur_min":4,"dur_max":6}}\n'
    )
    viewer = _mixed_viewer(tmp_path, _MIXED_READS + counter).group_by("name")
    frame = viewer.agg("mean:dur", "std:dur", "p50:dur", "hist:dur").collect()
    row = frame.to_arrow().to_pylist()[0]
    assert row["mean_dur"] == pytest.approx(52 / 6)
    assert [v for k, v in row.items() if k not in ("name", "mean_dur")] == [None] * 3


@pytest.mark.parametrize("narrow", ["ts_filter", "time_range"])
def test_calls_with_no_index_keep_their_frame_values(tmp_path, narrow):
    """A failed call has no size and a negative offset keeps its sign."""
    calls = "".join(
        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,'
        '"args":{"ret":%d,"offset":%d}}\n' % values
        for values in ((-1, -4), (8, 16))
    )
    viewer = _mixed_viewer(tmp_path, calls, indexed=False).group_by("name")
    query = _NARROWED[narrow](viewer).agg("count", "mean:size", "min:offset")
    with viewer.session() as session:
        in_session = session.collect(query)
    for frame in (query.collect(), in_session.result()):
        assert frame["count"].to_list() == [2]
        assert frame["mean_size"].to_list() == [8]
        assert frame["min_offset"].to_list() == [-4]


def test_session_queries_decide_on_the_records_they_keep(tmp_path):
    """A producer aggregate that one query of a session drops does not change
    its answer."""
    text = (
        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,"args":{"ret":-1}}\n'
        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,"args":{"ret":8}}\n'
        '{"ph":3,"name":"write","cat":"POSIX","pid":1,"tid":1,"ts":1000,'
        '"args":{"dft_cnt":2,"dur_sum":30,"ret_sum":14}}\n'
    )
    viewer = _mixed_viewer(tmp_path, text, indexed=False).time_range(0, 5000)
    queries = {
        name: viewer.filter(f'name == "{name}"').group_by("name").agg("count", "mean:size")
        for name in ("read", "write")
    }
    queries["both"] = viewer.group_by("cat").agg("count", "mean:size")
    with viewer.session() as session:
        together = {name: session.collect(query) for name, query in queries.items()}
    for name, want in (("read", (2, 8)), ("write", (2, 7)), ("both", (4, 22 / 3))):
        for frame in (together[name].result(), queries[name].collect()):
            assert (frame["count"].to_list(), frame["mean_size"].to_list()) == (
                [want[0]],
                [want[1]],
            )


@pytest.mark.parametrize("narrow", ["ts_filter", "time_range", "time_bucket_filter"])
def test_totals_with_no_index_count_in_a_session_and_a_rollup(tmp_path, narrow):
    viewer = _NARROWED[narrow](_mixed_viewer(tmp_path, indexed=False).group_by("name"))
    query = viewer.agg("count", "sum:dur")
    with viewer.session() as session:
        in_session = session.collect(query)
    query.materialize()
    for frame in (in_session.result(), query.collect()):
        assert frame["count"].to_list() == [4]
        assert frame["sum_dur"].to_list() == [42]


@pytest.mark.parametrize("narrow", ["all", "ts_filter", "time_range"])
def test_kept_number_key_keeps_its_value(tmp_path, narrow):
    from dftracer.utils.index import AggregationConfig, Indexer

    text = "".join(
        '{"ph":%d,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,'
        '"args":{"epoch":%s,"dft_cnt":%d,"dur_sum":%d}}\n' % row
        for row in ((3, "1", 2, 30), (3, "2", 3, 50), (3, "2.5", 1, 7), (3, '"x"', 4, 9))
    )
    viewer = _mixed_viewer(tmp_path, text, indexed=False)
    config = AggregationConfig(time_interval_ms=1, group_keys=["epoch"])
    with Indexer(
        files=[str(tmp_path / "mixed.pfw.gz")],
        index_dir=str(tmp_path / "idx"),
        aggregation_config=config,
    ) as ix:
        ix.ensure()
    frame = _NARROWED[narrow](viewer).group_by("arg:epoch").agg("count", "sum:dur").collect()
    rows = {row[0]: row[1:] for row in zip(*(frame[c].to_list() for c in frame.columns))}
    assert rows == {"1": (2, 30), "2": (3, 50), "2.5": (1, 7), "x": (4, 9)}


@pytest.mark.parametrize(
    "metric", ["count:dur", "mean:ts", "p50:offset", "sum:args.dur_sum", "argmax:name:dur"]
)
def test_a_metric_of_frames_puts_the_whole_query_on_frames(tmp_path, metric):
    """docs/source/guides/analysis/aggregation-rules.rst lists these."""
    totals = _MIXED_READS.splitlines(keepends=True)[1]
    viewer = _mixed_viewer(tmp_path, totals).group_by("name")
    alone = viewer.agg("count", "sum:dur").collect()
    assert (alone["count"].to_list(), alone["sum_dur"].to_list()) == ([2], [30])
    beside = viewer.agg("sum:dur", metric).collect()
    assert beside["sum_dur"].to_list() == [0]


def test_rollup_of_producer_aggregates_serves_a_coarser_bucket(tmp_path):
    later = _MIXED_READS.replace('"ts":1000', '"ts":1500')
    viewer = _mixed_viewer(tmp_path, _MIXED_READS + later).group_by("name").agg("count", "sum:dur")
    viewer.time_bucket(500).materialize()
    coarse = viewer.time_bucket(1000).collect()
    assert coarse["time_bucket"].to_list() == ["1000"]
    assert coarse["count"].to_list() == [8]
    assert coarse["sum_dur"].to_list() == [84]


def test_index_records_of_failed_reads_have_no_size_bounds(tmp_path):
    """A reader of the records casts the size columns to int64."""
    calls = "".join(
        '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,'
        '"args":{"ret":%d,"offset":-4}}\n' % ret
        for ret in (0, -1)
    )
    viewer = _mixed_viewer(tmp_path, calls).group_by("name")
    metrics = ("count", "sum:size", "min:size", "max:size", "sumsq:size", "min:offset")
    frame = viewer.agg(*metrics).collect_index_records().regular
    assert frame["count"].astype("int64").to_list() == [2]
    assert frame["sum_size"].astype("int64").to_list() == [0]
    assert frame["min_size"].astype("int64").to_list() == [None]
    assert frame["max_size"].astype("int64").to_list() == [None]
    assert frame["sumsq_size"].astype("float64").to_list() == [0]
    assert frame["min_offset"].astype("int64").to_list() == [-4]


def test_collect_index_records_cat_filter_matches_collect(tmp_path):
    """A cat filter must not be silently dropped by collect_index_records. The tier
    stores cat lowercased, so an equality/membership literal is folded to match
    (case-insensitively), and collect_index_records agrees with collect()."""
    import gzip

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    p = str(tmp_path / "t.pfw.gz")
    with gzip.open(p, "wt") as f:
        for i in range(30):
            cat = "POSIX" if i % 3 else "STDIO"
            f.write(
                '{"ph":1,"name":"read","cat":"%s","pid":1,"tid":1,'
                '"ts":%d,"dur":%d}\n' % (cat, 1000 + i, 10 + i)
            )
    idx = str(tmp_path / "idx")
    with dftu_utils.index.Indexer(
        files=[p],
        index_dir=idx,
        aggregation_config=AggregationConfig(time_interval_ms=100000),
    ) as ix:
        ix.ensure()

    def count(q):
        tv = TraceViewer([p], index_dir=idx).filter(q).group_by("name").agg("count")
        c = tv.collect()
        reg = tv.collect_index_records().regular
        cn = 0 if c is None else int(sum(c["count"].to_list()))
        rn = 0 if reg is None else int(sum(reg["count"].to_list()))
        return cn, rn

    # Both cases and the set form match, and collect_index_records never silently empties.
    for q in ('cat == "posix"', 'cat == "POSIX"', 'cat in ["POSIX", "STDIO"]'):
        cn, rn = count(q)
        assert cn == rn > 0, (q, cn, rn)


def _make_trace_with_fh(path, pid):
    with gzip.open(path, "wt") as f:
        fh = f"f{pid}"
        f.write(
            '{"name":"FH","ph":4,"pid":%d,"tid":1,'
            '"args":{"name":"/data/dir/file%d.dat","value":"%s"}}\n' % (pid, pid, fh)
        )
        for i in range(50):
            f.write(
                '{"ph":1,"name":"read","cat":"POSIX","pid":%d,"tid":1,'
                '"ts":%d,"dur":%d,"args":{"ret":100,"fhash":"%s"}}\n' % (pid, 1000 + i, 10 + i, fh)
            )


def test_resolved_name_group_keys(tmp_path):
    """FilePath/FileName/HostName resolve the hash to a name after aggregation
    (a bijective re-key), so metrics are unchanged and file_name is the basename
    of file_path."""

    from dftracer.utils.trace import TraceViewer

    files = [str(tmp_path / f"t{p}.pfw.gz") for p in (1, 2)]
    for p, pid in zip(files, (1, 2)):
        _make_trace_with_fh(p, pid)
    idx = str(tmp_path / "idx")
    with dftu_utils.index.Indexer(files=files, index_dir=idx) as ix:
        ix.ensure()

    def g(key):
        tv = TraceViewer(files, index_dir=idx).group_by(key).agg("count", "sum:dur")
        return tv.collect().to_pandas().set_index(key).sort_index()

    fp, fn, fh = g("file_path"), g("file_name"), g("fhash")
    assert list(fp.index) == ["/data/dir/file1.dat", "/data/dir/file2.dat"]
    assert list(fn.index) == ["file1.dat", "file2.dat"]
    # Same metrics regardless of the label (re-key is a bijection here).
    for frame in (fp, fn, fh):
        assert list(frame["count"]) == [50, 50]
        assert list(frame["sum_dur"]) == [1725.0, 1725.0]


def test_collect_index_records_resolves_name_group_keys(tmp_path):
    """collect_index_records resolves FileName/HostName group keys to names (not the
    stored hash), matching the generic collect() re-key path."""

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    files = [str(tmp_path / f"t{p}.pfw.gz") for p in (1, 2)]
    for p, pid in zip(files, (1, 2)):
        _make_trace_with_fh(p, pid)
    idx = str(tmp_path / "idx")
    with dftu_utils.index.Indexer(
        files=files,
        index_dir=idx,
        aggregation_config=AggregationConfig(time_interval_ms=100000),
    ) as ix:
        ix.ensure()

    records = TraceViewer(files, index_dir=idx).group_by("file_name").collect_index_records()
    reg = records.regular.to_pandas()
    assert sorted(reg["file_name"].unique()) == ["file1.dat", "file2.dat"]


def test_percentiles_from_view(tmp_path):
    """p50/p90/p99 come back as numeric columns, within DDSketch's ~1% error."""
    import gzip

    from dftracer.utils.trace import TraceViewer

    p = str(tmp_path / "t.pfw.gz")
    with gzip.open(p, "wt") as f:
        for i in range(1000):  # dur = 1..1000
            f.write(
                '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,'
                '"ts":%d,"dur":%d}\n' % (1000 + i, i + 1)
            )
    idx = str(tmp_path / "idx")
    with dftu_utils.index.Indexer(files=[p], index_dir=idx) as ix:
        ix.ensure()
    df = (
        TraceViewer([p], index_dir=idx)
        .group_by("name")
        .agg("count", "p50:dur", "p90:dur", "p99:dur")
        .collect()
        .to_pandas()
    )
    assert list(df.columns) == ["name", "count", "p50_dur", "p90_dur", "p99_dur"]
    for col, exp in [("p50_dur", 500), ("p90_dur", 900), ("p99_dur", 990)]:
        assert abs(df[col][0] - exp) / exp < 0.02, col


def test_skew_kurtosis_from_view(tmp_path):
    """skew/kurtosis (from persisted m3/m4 power sums) match numpy population
    moments, and survive spill."""
    import gzip

    import numpy as np

    from dftracer.utils.trace import TraceViewer

    p = str(tmp_path / "t.pfw.gz")
    vals = [i * i for i in range(1, 501)]  # right-skewed
    with gzip.open(p, "wt") as f:
        for i, v in enumerate(vals):
            f.write(
                '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,'
                '"ts":%d,"dur":%d}\n' % (1000 + i, v)
            )
    idx = str(tmp_path / "idx")
    with dftu_utils.index.Indexer(files=[p], index_dir=idx) as ix:
        ix.ensure()
    df = (
        TraceViewer([p], index_dir=idx).group_by("name").agg("skew:dur", "kurt:dur").collect()
    ).to_pandas()
    a = np.array(vals, dtype=float)
    mu = a.mean()
    cm2 = ((a - mu) ** 2).mean()
    exp_skew = ((a - mu) ** 3).mean() / cm2**1.5
    exp_kurt = ((a - mu) ** 4).mean() / cm2**2 - 3
    assert abs(df["skew_dur"][0] - exp_skew) < 1e-4
    assert abs(df["kurt_dur"][0] - exp_kurt) < 1e-4


def _make_trace_with_paths(path, pid, paths):
    """One trace whose events cycle through `paths`, each with its own fhash."""
    with gzip.open(path, "wt") as f:
        for i, p in enumerate(paths):
            f.write(
                '{"name":"FH","ph":4,"pid":%d,"tid":1,'
                '"args":{"name":"%s","value":"f%d_%d"}}\n' % (pid, p, pid, i)
            )
        for i, p in enumerate(paths):
            for j in range(10):
                f.write(
                    '{"ph":1,"name":"read","cat":"POSIX","pid":%d,"tid":1,'
                    '"ts":%d,"dur":%d,"args":{"ret":100,"fhash":"f%d_%d"}}\n'
                    % (pid, 1000 + j, 10 + j, pid, i)
                )


def test_fileless_index_serves_non_file_queries(tmp_path):
    """An index built with group_by_file=False keeps no file dimension. The
    tier must still answer queries that do not group by file; only file-grouped
    ones fall back, since the fold cannot be reversed."""

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    paths = [f"/data/shard{i}.npz" for i in range(6)]
    p = str(tmp_path / "t.pfw.gz")
    _make_trace_with_paths(p, 1, paths)

    keyed, fileless = str(tmp_path / "keyed"), str(tmp_path / "fileless")
    for idx, by_file in ((keyed, True), (fileless, False)):
        with dftu_utils.index.Indexer(
            files=[p],
            index_dir=idx,
            aggregation_config=AggregationConfig(time_interval_ms=100000, group_by_file=by_file),
        ) as ix:
            ix.ensure()

    def totals(idx):
        tv = TraceViewer([p], index_dir=idx).group_by("name").agg("count", "sum:dur")
        return tv.collect_index_records().regular.to_pandas()

    keyed_rows, fileless_rows = totals(keyed), totals(fileless)

    assert len(fileless_rows) > 0, "fileless index must still serve a non-file query"
    assert fileless_rows["count"].sum() == keyed_rows["count"].sum()
    assert fileless_rows["sum_dur"].sum() == keyed_rows["sum_dur"].sum()


def test_group_key_transforms_coarsen_without_losing_totals(tmp_path):
    """A group key may carry a value transform. Each one folds the values
    differently, but every fold is a pure regrouping, so the totals hold."""

    from dftracer.utils.trace import TraceViewer

    paths = [f"/data/train/f{i}.npz" for i in range(6)] + [f"/ckpt/s{i}.bin" for i in range(4)]
    p = str(tmp_path / "t.pfw.gz")
    _make_trace_with_paths(p, 1, paths)
    idx = str(tmp_path / "idx")
    with dftu_utils.index.Indexer(files=[p], index_dir=idx) as ix:
        ix.ensure()

    def group(expr):
        tv = TraceViewer([p], index_dir=idx).group_by(expr).agg("count")
        df = tv.collect().to_pandas()
        return sorted(df[df.columns[0]].tolist()), int(df["count"].sum())

    plain, total = group("file_path")
    assert len(plain) == len(paths)

    for expr, expected in (
        ("dirname(file_path)", ["/ckpt", "/data/train"]),
        ("bucket(file_path, '/data', '/ckpt')", ["/ckpt", "/data"]),
    ):
        values, folded_total = group(expr)
        assert values == expected, expr
        assert folded_total == total, f"{expr} changed the total"

    # basename keeps one group per file here, so it must not fold anything.
    base, base_total = group("basename(file_path)")
    assert len(base) == len(paths) and base_total == total

    lowered, lowered_total = group("lower(cat)")
    assert lowered == ["posix"] and lowered_total == total


def test_group_key_transform_applies_on_both_read_paths(tmp_path):
    """The transform must fold identically whether the tier or a raw scan
    serves the query, or the same query answers differently depending on
    whether an aggregation index happens to exist."""

    from dftracer.utils.index import AggregationConfig
    from dftracer.utils.trace import TraceViewer

    paths = [f"/data/train/f{i}.npz" for i in range(6)]
    p = str(tmp_path / "t.pfw.gz")
    _make_trace_with_paths(p, 1, paths)

    scan_idx, tier_idx = str(tmp_path / "scan"), str(tmp_path / "tier")
    with dftu_utils.index.Indexer(files=[p], index_dir=scan_idx) as ix:
        ix.ensure()
    with dftu_utils.index.Indexer(
        files=[p],
        index_dir=tier_idx,
        aggregation_config=AggregationConfig(time_interval_ms=100000),
    ) as ix:
        ix.ensure()

    def group(idx):
        tv = TraceViewer([p], index_dir=idx).group_by("dirname(file_path)").agg("count")
        df = tv.collect().to_pandas()
        return sorted(df[df.columns[0]].tolist()), int(df["count"].sum())

    assert group(scan_idx) == group(tier_idx)


# Eight traces whose dur ties often; the first row of the top dur in input
# order is the answer, read cold and from an index, three times each.
_TRANSFORM_ARGMAX = """
import gzip, os, shutil, sys
from dftracer.utils.trace import TraceViewer

root = sys.argv[1]
os.makedirs(root)
DIRS = ["/data/a", "/data/b", "/data/c"]
best = {}
paths = []
for fi in range(8):
    p = os.path.join(root, "t%d.pfw.gz" % fi)
    with gzip.open(p, "wt") as f:
        f.write("[\\n")
        for i, d in enumerate(DIRS):
            f.write('{"name":"FH","ph":"M","pid":%d,"tid":1,"args":{"name":"%s/f%d.npz",'
                    '"value":"h%d_%d"}}\\n' % (fi, d, fi, fi, i))
        for j in range(20000):
            i = (j * 7 + fi) % 3
            dur = 13 if j % 997 == 5 else 1 + j % 12
            k = fi * 100000 + j
            f.write('{"id":%d,"name":"read","cat":"POSIX","pid":%d,"tid":1,"ts":%d,"dur":%d,'
                    '"ph":"X","args":{"fhash":"h%d_%d","k":%d}}\\n' % (j, fi, j, dur, fi, i, k))
            if DIRS[i] not in best or dur > best[DIRS[i]][0]:
                best[DIRS[i]] = (dur, k)
    paths.append(p)
want = {d: str(v[1]) for d, v in best.items()}
for idx in (None, os.path.join(root, "idx")):
    for _ in range(3):
        tv = TraceViewer(paths, index_dir=idx) if idx else TraceViewer(paths)
        rows = tv.group_by("dirname(file_path)").agg("argmax:args.k:dur").collect().to_dicts()
        got = {r["file_path"]: str(r["argmax_args.k"]) for r in rows}
        assert got == want, (idx, got, want)
        if idx is None:
            shutil.rmtree(os.path.join(root, ".dftindex"), ignore_errors=True)
"""


def test_a_row_pick_on_a_transformed_key_takes_the_first_tied_row_in_input_order(tmp_path):
    # In a child process, so a crash fails the test and not the run.
    script = tmp_path / "probe.py"
    script.write_text(_TRANSFORM_ARGMAX)
    run = subprocess.run(
        [sys.executable, str(script), str(tmp_path / "t")],
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert run.returncode == 0, run.stderr[-3000:]
