# SPDX-License-Identifier: MIT
"""A distributed, arrow-native trace viewer over a Dask cluster."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import os
import sys
import time
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from importlib.util import find_spec
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Generator,
    Iterator,
    List,
    Literal,
    NamedTuple,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    TypeVar,
    Union,
    cast,
    overload,
)

if TYPE_CHECKING:
    import pyarrow as pa
    from dask.distributed import Client


from .._dataframe import DataFrame, PhaseArg, TimeUnitArg
from .._discover import _without_tables
from .._enums import coerce_bytes, coerce_duration
from .._sink import TraceWriteOptions
from ..dftracer_utils_ext import NUM_SHARDS
from ..trace._index_records import IndexRecords
from ..trace._viewer import TraceViewer
from ._workers import _require_workers

_T = TypeVar("_T")
_T_co = TypeVar("_T_co", covariant=True)


class _Future(Protocol[_T_co]):
    """A Dask future of a ``_T_co``. distributed 2024.8, the last release for
    Python 3.9, has no generic ``Future``, so the futures are typed by shape."""

    def result(self, timeout: Optional[float] = None) -> _T_co: ...


_Futures = List[_Future[_T]]

_PART_NAME = "part.pfw.gz"  # the part of one shard in a saved view


class QueryPage(NamedTuple):
    """One page of ``DaskTraceViewer.page``: the events and where to resume."""

    table: Optional[pa.Table]
    next_cursor: Optional[int]


@dataclass(frozen=True)
class _Plan:
    """Typed, immutable DaskTraceViewer plan. Builder ops evolve it with
    dataclasses.replace, so field names are checked, not string dict keys."""

    filters: Tuple[str, ...] = ()
    phase: Optional[PhaseArg] = None
    time_range: Optional[Tuple[float, float]] = None
    time_unit: Optional[TimeUnitArg] = None
    time_scale: Optional[float] = None
    time_bucket: Optional[int] = None
    time_bucket_normalize: Union[int, Literal["min"], None] = None
    resolution: Optional[int] = None
    group_by: Tuple[str, ...] = ()
    agg: Tuple[str, ...] = ()
    select: Tuple[str, ...] = ()
    auto_numeric: bool = False
    memory_budget: Optional[int] = None
    auto_spill: bool = False
    limit: Optional[int] = None
    offset: Optional[int] = None
    rollup_root: Optional[str] = None
    views_root: Optional[str] = None


def _apply_plan(tv: TraceViewer, plan: _Plan) -> TraceViewer:
    """Apply a DaskTraceViewer plan to a per-shard TraceViewer. Trace builders
    may only follow filters, so they and group_by/agg go before select, offset
    and limit whatever order the caller built the plan in."""
    for dsl in plan.filters:
        tv = tv.filter(dsl)
    if plan.phase:
        tv = tv.phase(plan.phase)
    if plan.time_range:
        tv = tv.time_range(float(plan.time_range[0]), float(plan.time_range[1]))
    if plan.time_unit:
        tv = tv.time_unit(plan.time_unit)
    if plan.time_scale is not None:
        tv = tv.time_scale(plan.time_scale)
    if plan.time_bucket is not None:
        tv = tv.time_bucket(plan.time_bucket, plan.time_bucket_normalize)
    if plan.resolution is not None:
        tv = tv.resolution(plan.resolution)
    if plan.rollup_root:
        tv = tv.rollup_root(plan.rollup_root)
    if plan.views_root:
        tv = tv.views_root(plan.views_root)
    if plan.group_by:
        tv = tv.group_by(*plan.group_by)
    if plan.agg:
        tv = tv.agg(*plan.agg)
    if plan.auto_numeric:
        tv = tv.agg_numeric_args()
    if plan.select:
        tv = tv.select(*plan.select)
    if plan.memory_budget is not None:
        tv = tv.memory_budget(plan.memory_budget)
    elif plan.auto_spill:
        tv = tv.auto_spill()
    if plan.offset is not None:
        tv = tv.offset(plan.offset)
    if plan.limit is not None:
        tv = tv.head(plan.limit)
    return tv


def _make_viewer(files: list[str], index_dir: str, plan: _Plan) -> TraceViewer:
    return _apply_plan(TraceViewer(files, index_dir=index_dir or None), plan)


def _dv_partial_task(files: list[str], index_dir: str, plan: _Plan) -> bytes:
    """Worker: combinable aggregation partial for this shard (bytes)."""
    return _make_viewer(files, index_dir, plan).aggregate_partial().collect()


def _dv_flamegraph_partial_task(
    files: list[str],
    index_dir: str,
    plan: _Plan,
    partition: Sequence[str],
    ts: str,
    dur: str,
    name: str,
    group: Sequence[str],
) -> bytes:
    """Worker: serialized flamegraph arena partial for this shard (bytes)."""
    return (
        _make_viewer(files, index_dir, plan)
        .flamegraph_partial(list(partition), ts, dur, name, list(group))
        .collect()
    )


def _dv_events_task(
    files: list[str],
    index_dir: str,
    plan: _Plan,
    cursor: int | None,
    page_size: int,
) -> DataFrame | None:
    """Worker: this shard's matching events at ts >= cursor, up to page_size, as
    a native frame (it pickles its columns out of band, with no copy)."""
    if cursor is not None:
        # The page cursor is a lower bound on ts; chunk ts-stats still prune.
        plan = replace(plan, filters=plan.filters + (f"ts >= {int(cursor)}",))
    # Order by ts before the limit so each shard yields its smallest-ts page;
    # the ts cursor would otherwise skip the events a shard dropped.
    df = _make_viewer(files, index_dir, plan).sort_by("ts").head(page_size).collect()
    return df if df.height else None


def _dv_write_task(
    files: list[str],
    index_dir: str,
    plan: _Plan,
    output_path: str,
    build_index: bool,
) -> dict[str, str]:
    """Worker: export this shard to one re-indexable .pfw.gz."""
    _make_viewer(files, index_dir, plan).sink_trace(
        output_path, options=TraceWriteOptions(build_index=build_index), mode="overwrite"
    )
    return {"path": output_path}


_CHANGED = "the view was not saved: a trace came or went while it was read"


def _dv_materialize_shard_task(
    files: list[str],
    index_dir: str,
    plan: _Plan,
    subdir: str,
    checkpoint_size: int,
    traces: list[str] | None,
) -> None:
    """Worker: materialize this shard's filtered events into a rank subdir of
    the view's parts dir as one part, indexed in the view root that holds them
    all. ``traces`` are those that a folder or a glob of the shard gave when the
    save began."""
    viewer = _make_viewer(files, index_dir, plan).saved_records()
    if traces is not None and viewer._trace_files() != traces:
        raise RuntimeError(_CHANGED)
    os.makedirs(subdir, exist_ok=True)
    viewer.sink_trace(
        os.path.join(subdir, _PART_NAME),
        options=TraceWriteOptions(build_index=True, member_size=checkpoint_size),
        mode="overwrite",
    )


def _dv_collect_index_records_task(
    files: list[str],
    index_dir: str,
    plan: _Plan,
    shard_begin: int,
    shard_end: int,
    map_fn: Optional[Callable[[Any], object]],
    progress: Optional[str],
    native: bool,
    split_producer_aggregates: bool,
) -> object:
    """Worker: one CF shard range of the index records read. The tier is
    index-wide, so every worker sees all files but a distinct shard range of the
    aggregation CF - gives an ``IndexRecords`` of pyarrow Tables, or what
    ``map_fn`` makes of it. With ``native`` the records are the native frames,
    which pickle their columns out of band, and ``map_fn`` reads those."""
    from ._progress import worker_progress_forwarder

    forward = (
        None
        if progress is None
        else worker_progress_forwarder(progress, f"{shard_begin}_{shard_end}")
    )
    records = _make_viewer(files, index_dir, plan).collect_index_records(
        shard_begin, shard_end, forward, split_producer_aggregates=split_producer_aggregates
    )
    if native:
        return records if map_fn is None else map_fn(records)
    tables = IndexRecords(
        records.regular.to_arrow(),
        records.aggregated.to_arrow(),
        records.counters.to_arrow(),
        records.has_producer_aggregates,
        records.producer_aggregates.to_arrow() if records.producer_aggregates is not None else None,
    )
    return tables if map_fn is None else map_fn(tables)


def _slice_rows(df: DataFrame, plan: _Plan) -> DataFrame:
    if plan.offset is not None:
        df = df.slice(plan.offset, max(0, df.height - plan.offset))
    if plan.limit is not None:
        df = df.head(plan.limit)
    return df


def _parts(folder: str, levels: int) -> Generator[os.DirEntry[str], None, None]:
    """The trace files in the folder and in the folders ``levels`` - 1 below it."""
    with suppress(OSError), os.scandir(folder) as entries:
        for entry in entries:
            with suppress(OSError):
                if entry.is_file():
                    if entry.name.endswith((".pfw", ".pfw.gz")):
                        yield entry
                elif levels > 1 and entry.is_dir():
                    yield from _parts(entry.path, levels - 1)


def _shard_folder(parts: str, n: int, files: list[str]) -> str:
    """Named by its traces too, so no save writes other rows over a part."""
    traces = hashlib.sha256("\0".join(files).encode()).hexdigest()
    return os.path.join(parts, f"shard-{n}-{traces[:16]}")


def _is_saved(reader: TraceViewer) -> bool:
    """Whether a save of the view finished, and a read of ``reader`` takes it."""
    return reader._saved_view() == "match"


@contextmanager
def _view_lock(mv_dir: str) -> Generator[bool, None, None]:
    """Hold the lock a native save of the view takes; False when another process
    has it, or when the folder was removed to make room for other views."""
    path = os.path.join(mv_dir, ".lock")
    try:
        try:
            f = open(path, "a")
        except PermissionError:
            if not os.path.exists(path) and os.path.exists(mv_dir):
                raise  # the folder of another user, which no wait changes
            f = open(path)  # the file of another user, which a lock only reads
    except FileNotFoundError:
        yield False
        return
    with f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            is_there = os.path.samestat(os.fstat(f.fileno()), os.stat(path))
        except (BlockingIOError, FileNotFoundError):
            is_there = False
        except OSError as error:
            if error.errno == errno.EBADF:  # NFS, for a file that is open to read
                raise PermissionError(
                    errno.EACCES, "the lock of the saved view needs write access", path
                ) from error
            if error.errno not in (errno.ENOSYS, errno.ENOTSUP, errno.EOPNOTSUPP):
                raise
            is_there = True  # a file system with no locks
        yield is_there


@contextmanager
def _saving_view(
    coord: TraceViewer, reader: TraceViewer
) -> Generator[tuple[str, bool], None, None]:
    """Hold the lock of the folder that a save of ``coord`` fills, after the
    save of another process ended, and say whether that save is complete. The
    folder is that of the traces as they are now."""
    while True:
        mv_dir = coord.materialize_dir()
        if not mv_dir:
            raise RuntimeError("no materialized-view anchor; set views_root(...)")
        with _view_lock(mv_dir) as held:
            is_saved = held and _is_saved(reader)
            if held and coord.materialize_dir() == mv_dir:
                yield mv_dir, is_saved
                return
        time.sleep(0.05)


class DaskTraceViewer:
    """Distributed, arrow-native TraceViewer over a Dask cluster.

    Mirrors TraceViewer's lazy builder API (filter/phase/time_range/group_by/
    agg/select/agg_numeric_args), but each terminal fans file shards across
    Dask workers - each worker runs a TraceViewer over its shard on that
    worker's C++ runtime (already parallel intra-shard). Results are pyarrow;
    Dask ships them (buffer-shared for threaded workers, Arrow-serialized across
    processes). Single-node callers should use TraceViewer directly - Dask only
    distributes across workers/nodes.
    """

    def __init__(
        self,
        files: list[str],
        index_dir: str = "",
        *,
        client: Client | None = None,
        files_per_task: int = 1,
        _plan: _Plan | None = None,
    ) -> None:
        if find_spec("dask") is None:
            raise ImportError("dask is required for DaskTraceViewer")
        self._files = list(files)
        self._index_dir = index_dir
        self._client = client
        self._files_per_task = files_per_task
        self._plan: _Plan = _plan if _plan is not None else _Plan()

    def _clone(self, plan: _Plan) -> DaskTraceViewer:
        # type(self) keeps a DaskAggregatedTraceViewer aggregated across a chain.
        return type(self)(
            self._files,
            self._index_dir,
            client=self._client,
            files_per_task=self._files_per_task,
            _plan=plan,
        )

    def _agg_clone(self, plan: _Plan) -> DaskAggregatedTraceViewer:
        # group_by/agg promote a plain viewer to the aggregation type that alone
        # exposes the cache terminals (persist/reconstruct/collect(cache=...)).
        return DaskAggregatedTraceViewer(
            self._files,
            self._index_dir,
            client=self._client,
            files_per_task=self._files_per_task,
            _plan=plan,
        )

    def filter(self, dsl: str) -> DaskTraceViewer:
        return self._clone(replace(self._plan, filters=self._plan.filters + (dsl,)))

    def duql(self, dsl: str) -> DaskTraceViewer:
        return self.filter(dsl)

    def phase(self, phase: PhaseArg) -> DaskTraceViewer:
        return self._clone(replace(self._plan, phase=phase))

    def time_range(self, begin: float, end: float) -> DaskTraceViewer:
        return self._clone(replace(self._plan, time_range=(begin, end)))

    def time_unit(self, unit: TimeUnitArg) -> DaskTraceViewer:
        return self._clone(replace(self._plan, time_unit=unit))

    def time_scale(self, ns_ratio: float) -> DaskTraceViewer:
        return self._clone(replace(self._plan, time_scale=float(ns_ratio)))

    def time_bucket(
        self,
        interval_us: int | float | str,
        normalize_to: int | Literal["min"] | None = None,
    ) -> DaskTraceViewer:
        bucket = int(round(coerce_duration(interval_us, 1e6, "interval_us")))
        return self._clone(
            replace(self._plan, time_bucket=bucket, time_bucket_normalize=normalize_to)
        )

    def resolution(self, cell: int | float | str) -> DaskTraceViewer:
        """The occupancy grid, as TraceViewer.resolution; a bare number is
        microseconds."""
        us = int(round(coerce_duration(cell, 1e6, "resolution")))
        return self._clone(replace(self._plan, resolution=us))

    def group_by(self, *keys: str) -> DaskAggregatedTraceViewer:
        return self._agg_clone(replace(self._plan, group_by=tuple(keys)))

    def agg(self, *specs: str) -> DaskAggregatedTraceViewer:
        return self._agg_clone(replace(self._plan, agg=tuple(specs)))

    def select(self, *cols: str) -> DaskTraceViewer:
        return self._clone(replace(self._plan, select=tuple(cols)))

    def memory_budget(self, nbytes: int | str) -> DaskTraceViewer:
        return self._clone(replace(self._plan, memory_budget=coerce_bytes(nbytes, "nbytes")))

    def auto_spill(self) -> DaskTraceViewer:
        return self._clone(replace(self._plan, auto_spill=True))

    def head(self, n: int) -> DaskTraceViewer:
        return self._clone(replace(self._plan, limit=int(n)))

    def offset(self, n: int) -> DaskTraceViewer:
        return self._clone(replace(self._plan, offset=int(n)))

    def rollup_root(self, path: str) -> DaskTraceViewer:
        """Override the aggregation-cache root (default: derive from index)."""
        return self._clone(replace(self._plan, rollup_root=path))

    def views_root(self, path: str) -> DaskTraceViewer:
        """Override the materialized-view root (default: derive from index)."""
        return self._clone(replace(self._plan, views_root=path))

    def agg_numeric_args(self) -> DaskAggregatedTraceViewer:
        return self._agg_clone(replace(self._plan, auto_numeric=True))

    def _shards(self) -> list[list[str]]:
        # Before the split: a shard of tables only would read them as a table.
        files = _without_tables(self._files)
        step = max(1, self._files_per_task)
        return [files[i : i + step] for i in range(0, len(files), step)]

    def _resolve_client(self) -> Client:
        if self._client is not None:
            client = self._client
        else:
            from dask.distributed import get_client

            client = get_client()
        _require_workers(client)
        return client

    def collect(self) -> DataFrame:
        """Distributed group_by+agg -> one native DataFrame.

        Each file shard returns a combinable partial (aggregate_partial),
        merged on the client via merge_partials so mean/std/percentiles are
        correct. offset/limit apply to the merged rows.
        """
        client = self._resolve_client()
        partials = self._gather_partials(client)
        return _slice_rows(self._coordinator().merge_partials(partials), self._plan)

    def flamegraph(
        self,
        partition: Sequence[str] = ("pid", "tid"),
        ts: str = "ts",
        dur: str = "dur",
        name: str = "name",
        group: Sequence[str] = (),
    ) -> DataFrame:
        """Distributed flamegraph -> folded node DataFrame.

        Each file shard folds a serialized arena partial (flamegraph_partial);
        the client tree-reduces them via TraceViewer.merge_flamegraph_partials,
        so a name folds across shards. Partition by pid so a lane lives on one
        shard. ``group`` roots the tree by an arbitrary key over the raw events,
        as in TraceViewer.flamegraph. Composes with the branch's filter/phase/
        time like collect."""
        client = self._resolve_client()
        futures = [
            client.submit(
                _dv_flamegraph_partial_task,
                s,
                self._index_dir,
                self._plan,
                tuple(partition),
                ts,
                dur,
                name,
                tuple(group),
                pure=False,
            )
            for s in self._shards()
        ]
        partials = [p for p in client.gather(futures) if p]
        return TraceViewer.merge_flamegraph_partials(partials)

    @overload
    def index_record_futures(
        self,
        map_fn: None = ...,
        progress: Optional[str] = ...,
        *,
        native: Literal[False] = ...,
        split_producer_aggregates: bool = ...,
    ) -> _Futures[IndexRecords[pa.Table]]: ...
    @overload
    def index_record_futures(
        self,
        map_fn: Callable[[IndexRecords[pa.Table]], _T],
        progress: Optional[str] = ...,
        *,
        native: Literal[False] = ...,
        split_producer_aggregates: bool = ...,
    ) -> _Futures[_T]: ...
    @overload
    def index_record_futures(
        self,
        map_fn: None = ...,
        progress: Optional[str] = ...,
        *,
        native: Literal[True],
        split_producer_aggregates: bool = ...,
    ) -> _Futures[IndexRecords[DataFrame]]: ...
    @overload
    def index_record_futures(
        self,
        map_fn: Callable[[IndexRecords[DataFrame]], _T],
        progress: Optional[str] = ...,
        *,
        native: Literal[True],
        split_producer_aggregates: bool = ...,
    ) -> _Futures[_T]: ...

    def index_record_futures(
        self,
        map_fn: Optional[Callable[[Any], object]] = None,
        progress: Optional[str] = None,
        *,
        native: bool = False,
        split_producer_aggregates: bool = False,
    ) -> _Futures[Any]:
        """The index records read as one ungathered future per worker.

        The aggregation tier is index-wide, so each worker reads a disjoint range
        of its hash shards over all files and gives an
        :class:`~dftracer.utils.trace.IndexRecords` of pyarrow Tables. ``map_fn``, when
        given, runs on the worker on those records and its result is what the
        future holds; it must be a
        top-level function a process cluster can pickle. ``progress`` names a
        phase: each worker then publishes its ``(done, total)`` under it for a
        :class:`~dftracer.utils.dask.ProgressAggregator`. The worker count is
        ``client.nthreads()``, so an in-process client with one worker gives one
        future. With ``native`` the records are native
        :class:`~dftracer.utils.DataFrame` frames, which skip the pyarrow
        conversion and pickle their columns out of band; ``map_fn`` then reads
        those. Set ``split_producer_aggregates=True`` to put producer totals in
        ``producer_aggregates`` on each worker.
        """
        client = self._resolve_client()
        workers = list((client.nthreads() or {}).keys())
        n = max(1, len(workers))
        span = (NUM_SHARDS + n - 1) // n
        futures: _Futures[Any] = []
        for i in range(n):
            sb, se = min(NUM_SHARDS, i * span), min(NUM_SHARDS, (i + 1) * span)
            if sb >= se:
                continue
            futures.append(
                client.submit(
                    _dv_collect_index_records_task,
                    self._files,
                    self._index_dir,
                    self._plan,
                    sb,
                    se,
                    map_fn,
                    progress,
                    native,
                    split_producer_aggregates,
                    workers=[workers[i]] if workers else None,
                    pure=False,
                )
            )
        return futures

    def collect_index_records(
        self, *, split_producer_aggregates: bool = False
    ) -> IndexRecords[pa.Table]:
        """Distributed one-pass index records read: :meth:`index_record_futures`
        gathered, each family concatenated into one pyarrow Table."""
        parts: List[IndexRecords[DataFrame]] = self._resolve_client().gather(
            self.index_record_futures(
                native=True, split_producer_aggregates=split_producer_aggregates
            )
        )

        def cat(frames: List[DataFrame]) -> pa.Table:
            # Diagonal concat unifies system's dynamic per-metric columns across
            # shards; the pyarrow Table this returns shares the native columns.
            # A frame with no rows has no real types, so it takes no part.
            filled = [f for f in frames if f.num_rows] or frames[:1]
            return filled[0].concat(*filled[1:], how="diagonal").to_arrow()

        producers = None
        if split_producer_aggregates:
            producers = cat(
                [p.producer_aggregates for p in parts if p.producer_aggregates is not None]
            )
        return IndexRecords(
            cat([p.regular for p in parts]),
            cat([p.aggregated for p in parts]),
            cat([p.counters for p in parts]),
            any(p.has_producer_aggregates for p in parts),
            producers,
        )

    def _coordinator(self) -> TraceViewer:
        # Single-node viewer over the same files and aggregation, without
        # offset/limit; derives the same rollup dir. merge/reconstruct/
        # materialize_partials never re-scan.
        plan = replace(self._plan, offset=None, limit=None)
        return _make_viewer(self._files, self._index_dir, plan)

    def _gather_partials(self, client: Client) -> list[bytes]:
        """Fan the aggregation across shards, gather combinable partials."""
        plan = replace(self._plan, offset=None, limit=None)
        futures = [
            client.submit(_dv_partial_task, s, self._index_dir, plan, pure=False)
            for s in self._shards()
        ]
        return [p for p in client.gather(futures) if p]

    def page(self, page_size: int = 100_000, cursor: int | None = None) -> QueryPage:
        """One page of matching events as a pyarrow Table, cursored by ts.

        `cursor` is a ts; the page holds the next `page_size` events at ts >=
        cursor across all shards, and `next_cursor` is where to resume (None at
        the end). Assumes page_size exceeds the events sharing any single ts.
        """
        client = self._resolve_client()
        futures = [
            client.submit(
                _dv_events_task, s, self._index_dir, self._plan, cursor, page_size, pure=False
            )
            for s in self._shards()
        ]
        frames: List[DataFrame] = [f for f in client.gather(futures) if f is not None and f.height]
        if not frames:
            return QueryPage(None, None)
        combined = frames[0].concat(*frames[1:]).sort_by("ts")
        page = combined.head(page_size)
        # A full page means some shard hit its per-shard limit and may hold
        # more, so advance the cursor; a short page has drained every shard.
        # (Do not compare combined vs page: one shard returning exactly
        # page_size makes them equal yet more rows remain.)
        next_cursor = None
        if page.height >= page_size:
            next_cursor = int(cast("int", page["ts"].item(page.height - 1))) + 1
        return QueryPage(page.to_arrow(), next_cursor)

    def pages(self, page_size: int = 100_000) -> Iterator[pa.Table]:
        """Iterate all matching events page by page (cursored by ts)."""
        cursor = None
        while True:
            pg = self.page(page_size=page_size, cursor=cursor)
            if pg.table is None or pg.table.num_rows == 0:
                break
            yield pg.table
            if pg.next_cursor is None:
                break
            cursor = pg.next_cursor

    def sink(self, output_dir: str, *, build_index: bool = False) -> dict[str, list[str]]:
        """Write per-shard ``<output_dir>/part-<n>.pfw.gz`` files, one per shard."""
        client = self._resolve_client()
        os.makedirs(output_dir, exist_ok=True)
        futures = [
            client.submit(
                _dv_write_task,
                s,
                self._index_dir,
                self._plan,
                os.path.join(output_dir, f"part-{n}.pfw.gz"),
                build_index,
                pure=False,
            )
            for n, s in enumerate(self._shards())
        ]
        results = client.gather(futures)
        return {"files": [r["path"] for r in results if r["path"]]}

    def materialize(
        self,
        *,
        checkpoint_size: int | str = 0,
        part_size: int | str = 0,
    ) -> DaskTraceViewer:
        """Distributed row-MV materialize: each shard writes its filtered events
        into its own subdir of the shared MV directory (a self-contained part +
        index), then the coordinator writes one manifest over the full base set.
        A later matching read reuses it. Needs a views anchor - a shared index
        location or views_root(). A view that is saved already stays as it is,
        with its checkpoint size. A save of the same view in another process is
        waited for; on a file system with no file locks, save a view from one
        process at a time. checkpoint_size accepts a unit string (e.g. "4MB");
        part_size must stay 0."""
        checkpoint_size = coerce_bytes(checkpoint_size, "checkpoint_size")
        if not 0 <= checkpoint_size <= sys.maxsize:
            raise ValueError(f"checkpoint_size must be from 0 to {sys.maxsize}")
        if coerce_bytes(part_size, "part_size"):
            raise ValueError("part_size is not supported: each shard writes one part")
        from dask.distributed import wait

        client = self._resolve_client()
        # The view holds whole records.
        plan = replace(self._plan, select=())
        reader = _make_viewer(self._files, self._index_dir, plan)
        coord = reader.saved_records()
        # Before the lock file is opened, which another user can own.
        saved = coord.materialize_dir()
        # The second name shows that the traces are still those of the view.
        if saved and _is_saved(reader) and coord.materialize_dir() == saved:
            return self
        with _saving_view(coord, reader) as (mv_dir, is_saved):
            if is_saved:
                return self
            manifest = os.path.join(mv_dir, "manifest")
            if reader._saved_view() == "none":
                # Now, so it never speaks for the parts of a save that dies.
                with suppress(FileNotFoundError):
                    os.remove(manifest)
            parts = os.path.join(mv_dir, "parts")
            shards = {_shard_folder(parts, n, s): s for n, s in enumerate(self._shards())}
            own = {os.path.join(folder, _PART_NAME) for folder in shards}
            # The files behind a link are not of this view, so the link goes.
            for path in (parts, *shards, *own):
                if os.path.islink(path):
                    os.remove(path)

            def traces_of(files: list[str]) -> list[str]:
                return _make_viewer(files, self._index_dir, plan)._trace_files()

            # The folders and globs are read here and by the workers, and all
            # must find what the manifest names.
            given = reader._trace_files()
            known = set(given)
            open_shards = {f: s for f, s in shards.items() if not known.issuperset(s)}
            if list(open_shards.values()) == [self._files]:
                traces = dict.fromkeys(open_shards, given)
            else:
                traces = {folder: traces_of(s) for folder, s in open_shards.items()}
                if traces and traces_of(self._files) != given:
                    raise RuntimeError(_CHANGED)
            futures = [
                client.submit(
                    _dv_materialize_shard_task,
                    s,
                    self._index_dir,
                    plan,
                    folder,
                    checkpoint_size,
                    traces.get(folder),
                    pure=False,
                )
                for folder, s in shards.items()
            ]
            with client.as_current():
                wait(futures)  # after a failed shard too, none may write unlocked
            client.gather(futures)
            with suppress(FileNotFoundError):
                os.remove(manifest)
            # A part that stays would add its rows to this save. The rest of its
            # folder stays, since plugins keep their stores there.
            for part in list(_parts(parts, 2)):
                if part.path in own:
                    continue
                folder = os.path.dirname(part.path)
                with suppress(FileNotFoundError):
                    os.remove(folder if os.path.islink(folder) else part.path)

            # A file system with no locks lets another save add or remove parts.
            def is_mixed() -> bool:
                return {part.path for part in _parts(parts, 2)} != own

            mixed = is_mixed()
            if not mixed:
                coord.register_materialized(mv_dir)
                # With no manifest the view went to make room in the cache.
                mixed = os.path.exists(manifest) and is_mixed()
            if mixed:
                with suppress(FileNotFoundError):
                    os.remove(manifest)
                raise RuntimeError(f"another save changed the view at {mv_dir}")
        return self


class DaskAggregatedTraceViewer(DaskTraceViewer):
    """A DaskTraceViewer with a group_by/agg set. Only this type exposes the
    rollup materialized view (materialize()/reconstruct_if_cached() and
    collect(cache=True)); a raw-event viewer cannot, mirroring the C++
    AggregatedView gate. The rollup dir is derived from the plan (files + index
    location + aggregation-grain signature), so callers never pass a path -
    rollup_root() overrides the root.
    """

    def materialize(
        self,
        *,
        checkpoint_size: int | str = 0,
        part_size: int | str = 0,
    ) -> DaskAggregatedTraceViewer:
        """Distributed materialize of the rollup: ingest the MV from per-shard
        partials, no re-scan. A later collect() reads it back."""
        # checkpoint_size/part_size are row-MV knobs; accepted only to match the
        # base signature.
        del checkpoint_size, part_size
        client = self._resolve_client()
        self._coordinator().materialize_partials(self._gather_partials(client))
        return self

    def reconstruct_if_cached(self) -> DataFrame | None:
        """The materialized aggregation as a native DataFrame, or None on a miss."""
        out = self._coordinator().reconstruct_if_cached()
        return None if out is None else _slice_rows(out, self._plan)


def distributed_write_trace(
    files: list[str],
    output_dir: str,
    *,
    index_dir: str = "",
    view: str | None = None,
    files_per_task: int = 1,
    build_index: bool = False,
    client: Client | None = None,
) -> dict[str, list[str]]:
    """Thin wrapper over ``DaskTraceViewer(...).filter(view).sink(...)``."""
    dv = DaskTraceViewer(files, index_dir, client=client, files_per_task=files_per_task)
    if view:
        dv = dv.filter(view)
    return dv.sink(output_dir, build_index=build_index)
