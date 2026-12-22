# SPDX-License-Identifier: MIT
"""Agent dimensions and token metrics through the current index APIs.

These are the regressions from the typed-extras branch, using index records,
numeric argument columns and shard builds in place of the old typed/SST API.
"""

import gzip
import json

import pytest

from dftracer.utils.errors import DFTUtilsError
from dftracer.utils.index import AggregationConfig, Indexer
from dftracer.utils.trace import TraceViewer


def write_trace(path, steps, phase=1, name="call"):
    with gzip.open(path, "wt") as out:
        for step in steps:
            for tokens in (120, None):
                args = {"step": step, "workflow_id": "toy"}
                if tokens is not None:
                    args["completion_tokens"] = tokens
                out.write(
                    json.dumps(
                        dict(
                            name=name,
                            cat="llm",
                            pid=1,
                            tid=1,
                            ts=100,
                            dur=10,
                            ph=phase,
                            args=args,
                        )
                    )
                    + "\n"
                )


def build(path, index_dir, keys=("step", "workflow_id")):
    with Indexer(
        files=[str(path)],
        index_dir=str(index_dir),
        aggregation_config=AggregationConfig(group_keys=list(keys)),
    ) as ix:
        ix.ensure()


def rows(frame):
    return frame.to_arrow().to_pylist()


@pytest.mark.parametrize(
    "steps", [list(range(7)), list(map(str, range(7))), [-1, 0, 1.5, 2**53 + 1]]
)
@pytest.mark.parametrize("key", ["args.step", "arg:step", "step"])
@pytest.mark.parametrize("phase,family", [(1, "regular"), ("A", "aggregated")])
def test_index_records_preserve_scalar_dimensions(tmp_path, steps, key, phase, family):
    path, index_dir = tmp_path / "agent.pfw.gz", tmp_path / "index" / ".dftindex"
    write_trace(path, steps, phase)
    build(path, index_dir)
    result = (
        TraceViewer(str(path), index_dir=str(index_dir))
        .group_by(key, "arg:workflow_id")
        .time_bucket(5_000_000)
        .agg("count", "sum:dur")
        .collect_index_records()
    )
    got = rows(getattr(result, family))
    column = "args.step" if key == "args.step" else "step"
    assert sorted(r[column] for r in got) == sorted(map(str, steps))
    assert all(r["workflow_id"] == "toy" and r["count"] == 2 for r in got)
    assert all(r["sum_dur"] == 20 for r in got)


@pytest.mark.parametrize("field", ["completion_tokens", "args.completion_tokens"])
def test_numeric_token_metrics_need_no_custom_config(tmp_path, field):
    path, index_dir = tmp_path / "agent.pfw.gz", tmp_path / "index" / ".dftindex"
    write_trace(path, range(7))
    build(path, index_dir)
    got = rows(
        TraceViewer(str(path), index_dir=str(index_dir))
        .group_by("arg:step")
        .agg("count", *(f"{op}:{field}" for op in ("sum", "min", "max", "mean")))
        .collect()
    )
    assert sorted(r["step"] for r in got) == list(map(str, range(7)))
    assert all(r["count"] == 2 for r in got)
    assert all(r[f"{op}_{field}"] == 120 for r in got for op in ("sum", "min", "max", "mean"))


def test_unretained_dimension_declines_index_records(tmp_path):
    path, index_dir = tmp_path / "agent.pfw.gz", tmp_path / "index" / ".dftindex"
    write_trace(path, range(2))
    build(path, index_dir, keys=())
    viewer = TraceViewer(str(path), index_dir=str(index_dir)).group_by("arg:step").agg("count")
    with pytest.raises(DFTUtilsError, match="cannot answer this grouped query"):
        viewer.collect_index_records()
    assert sorted((r["step"], r["count"]) for r in rows(viewer.collect())) == [("0", 2), ("1", 2)]


def test_numeric_metrics_without_retained_dimensions(tmp_path):
    path, index_dir = tmp_path / "agent.pfw.gz", tmp_path / "index" / ".dftindex"
    write_trace(path, range(7))
    build(path, index_dir, keys=())
    got = rows(
        TraceViewer(str(path), index_dir=str(index_dir))
        .group_by("name")
        .agg(
            "count",
            "sum:completion_tokens",
            "mean:completion_tokens",
            "sum:absent_tokens",
            "mean:absent_tokens",
        )
        .collect()
    )
    assert got == [
        {
            "name": "call",
            "count": 14,
            "sum_completion_tokens": 840,
            "mean_completion_tokens": 120,
            "sum_absent_tokens": 0,
            "mean_absent_tokens": None,
        }
    ]


def test_preaggregated_profile_keeps_zero_step_and_stats(tmp_path):
    path, index_dir = tmp_path / "profile.pfw.gz", tmp_path / "index" / ".dftindex"
    with gzip.open(path, "wt") as out:
        out.write(
            json.dumps(
                dict(
                    ph="C",
                    cat="llm",
                    name="call",
                    pid=1,
                    tid=1,
                    ts=100,
                    args={
                        "step": 0,
                        "workflow_id": "toy",
                        "count": 3,
                        "dur_sum": 90,
                        "dur_min": 20,
                        "dur_max": 40,
                    },
                )
            )
            + "\n"
        )
    build(path, index_dir)
    records = (
        TraceViewer(str(path), index_dir=str(index_dir))
        .group_by("arg:step")
        .agg("count", "sum:dur", "min:dur", "max:dur")
        .collect_index_records()
    )
    assert rows(records.regular) == []
    assert rows(records.aggregated) == [
        {"step": "0", "count": 3, "sum_dur": 90, "min_dur": 20, "max_dur": 40}
    ]


@pytest.mark.parametrize("serial_first", [False, True])
def test_distributed_reconfiguration_and_force_replace_rows(tmp_path, serial_first):
    pytest.importorskip("dask")
    from dftracer.utils.dask import distributed_index

    path, index_dir = tmp_path / "agent.pfw.gz", tmp_path / "index" / ".dftindex"
    write_trace(path, range(4))
    if serial_first:
        build(path, index_dir, keys=())
    for config in (
        AggregationConfig(),
        AggregationConfig(group_keys=["step", "workflow_id"]),
        AggregationConfig(time_interval_ms=10, group_keys=["step"]),
        AggregationConfig(),
    ):
        kwargs = dict(files=[str(path)], index_dir=str(index_dir), aggregation_config=config)
        for attempt, force in enumerate((False, False, True)):
            result = distributed_index(**kwargs, force=force)
            if attempt == 1:
                assert result["per_worker"] == []
            with Indexer(
                files=[str(path)], index_dir=str(index_dir), aggregation_config=config
            ) as ix:
                assert not ix.status().needs_work
            got = rows(
                TraceViewer(str(path), index_dir=str(index_dir))
                .group_by("name")
                .agg("count")
                .collect()
            )
            assert got == [{"name": "call", "count": 8}]


def test_distributed_changed_and_appended_files(tmp_path):
    pytest.importorskip("dask")
    from dftracer.utils.dask import distributed_index

    paths = [tmp_path / f"agent{i}.pfw.gz" for i in range(2)]
    for path in paths:
        write_trace(path, range(2))
    files, index_dir = list(map(str, paths)), str(tmp_path / "index" / ".dftindex")
    kwargs = dict(
        files=files, index_dir=index_dir, aggregation_config=AggregationConfig(group_keys=["step"])
    )
    distributed_index(**kwargs)
    write_trace(paths[0], range(3), name="other")
    distributed_index(**kwargs)
    added = tmp_path / "added.pfw.gz"
    write_trace(added, range(1))
    files.append(str(added))
    result = distributed_index(**kwargs)
    assert sum(result["per_worker"]) == 1
    got = rows(
        TraceViewer(files, index_dir=index_dir)
        .group_by("name", "arg:step")
        .agg("count")
        .collect_index_records()
        .regular
    )
    assert sorted((r["name"], r["step"], r["count"]) for r in got) == [
        ("call", "0", 4),
        ("call", "1", 2),
        ("other", "0", 2),
        ("other", "1", 2),
        ("other", "2", 2),
    ]


def test_real_workers_preserve_agent_fields(tmp_path):
    distributed = pytest.importorskip("distributed")
    from dftracer.utils.dask import DaskTraceViewer, distributed_index

    paths = [tmp_path / f"agent{i}.pfw.gz" for i in range(2)]
    for path in paths:
        write_trace(path, range(2))
    files, index_dir = list(map(str, paths)), str(tmp_path / "index" / ".dftindex")
    with distributed.LocalCluster(
        n_workers=2, threads_per_worker=1, processes=True, dashboard_address=None
    ) as cluster, distributed.Client(cluster) as client:
        for config in (AggregationConfig(), AggregationConfig(group_keys=["step", "workflow_id"])):
            distributed_index(files, index_dir=index_dir, client=client, aggregation_config=config)
        dimensions = (
            DaskTraceViewer(files, index_dir, client=client)
            .group_by("arg:step", "arg:workflow_id")
            .agg("count")
            .collect_index_records()
        )
        assert sorted(
            (r["step"], r["workflow_id"], r["count"]) for r in dimensions.regular.to_pylist()
        ) == [("0", "toy", 4), ("1", "toy", 4)]
        records = (
            DaskTraceViewer(files, index_dir, client=client)
            .group_by("arg:step", "arg:workflow_id")
            .agg("count", "sum:completion_tokens")
            .collect()
        )
        assert sorted(
            (r["step"], r["workflow_id"], r["count"], r["sum_completion_tokens"])
            for r in rows(records)
        ) == [("0", "toy", 4, 240), ("1", "toy", 4, 240)]
