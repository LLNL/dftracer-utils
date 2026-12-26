# SPDX-License-Identifier: MIT
"""Distributed index builds on a Dask cluster."""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
import uuid
import zlib
from collections import defaultdict
from functools import partial
from importlib.util import find_spec
from typing import TYPE_CHECKING, Callable, List, Literal, Sequence, TypedDict

if TYPE_CHECKING:
    from dask.distributed import Client, Future

from .._enums import coerce_bytes
from ..dftracer_utils_ext import (
    INPUT_FILE_PATTERNS,
    _hold_shard_run,
    _serving_aggregation_config,
    _start_shard_run,
    build_index_batch,
    close_index_root,
    consolidate_shard_set,
    discard_shard_run,
    discard_shard_set,
    index_root,
)
from ..dftracer_utils_ext import plan_lpt_partition as _plan_lpt_partition
from ..dftracer_utils_ext import scan_files as _scan_files
from ..dftracer_utils_ext import tables_among_traces as _tables_among_traces
from ..index import AggregationConfig, Indexer
from ._progress import ProgressAggregator, worker_progress_forwarder
from ._workers import _require_workers, _wait_for_workers


class DistributedIndexResult(TypedDict):
    """Return shape of :func:`distributed_index`."""

    total_files: int
    per_worker: List[int]
    index_dir: str


def assign_files_by_pid(
    file_pids: dict[str, set[int]],
    n_workers: int,
) -> dict[int, list[str]]:
    """Assign files to workers based on majority PID affinity.

    Files with overlapping PIDs are assigned to the same worker to minimize
    cross-worker aggregation during the merge phase. A file with no recorded
    PID goes to the worker its path hashes to, so separate processes agree on
    the assignment.

    Args:
        file_pids: Dict mapping trace path to set of PIDs in that file.
        n_workers: Number of workers to distribute to.

    Returns:
        Dict mapping worker_id to list of trace paths.
    """
    if n_workers <= 0:
        n_workers = 1

    worker_assignments: dict[int, list[str]] = defaultdict(list)

    for path, pids in file_pids.items():
        if not pids:
            # crc32, not hash(): a str hash is salted per process.
            worker_id = zlib.crc32(path.encode()) % n_workers
        else:
            # Files with same PIDs go to same worker.
            majority_pid = min(pids)  # min for determinism
            worker_id = hash(majority_pid) % n_workers
        worker_assignments[worker_id].append(path)

    return dict(worker_assignments)


def _build_index_task(
    files: list[str],
    batch_id: str,
    shard_root: str,
    checkpoint_size: int,
    bloom_dimensions: list[str] | None,
    force: bool,
    parallelism: int,
    build_bloom: bool = True,
    aggregation_config: AggregationConfig | bytes | None = None,
    run_dir: str | None = None,
) -> str:
    """Dask worker task: index `files` as a shard and return its folder.

    The shard is a complete index root of its own, with its aggregation config.
    In a run its folder is `shard_root` and a suffix of this attempt: a worker
    that was lost leaves a half built shard, or still writes into it.
    The coordinator merges the shards into the index root once every task
    finished. The task holds the lock of `run_dir`, the folder of its call, so
    no other call removes the folder when the coordinator dies first.
    """
    _log = logging.getLogger("dftracer.utils.dask._build_index_task")
    _host = socket.gethostname()

    _progress_cb = worker_progress_forwarder("Indexing", batch_id)

    t0 = time.monotonic()
    run_lock = None
    if run_dir is not None:
        shard_root = f"{shard_root}-{uuid.uuid4().hex[:8]}"
        run_lock = _hold_shard_run(run_dir)
    try:
        if run_lock is not None:
            # One folder and no parent, so a late task cannot make the run again.
            os.mkdir(shard_root)
        try:
            build_index_batch(
                files,
                shard_root,
                checkpoint_size,
                force,
                build_bloom,
                bloom_dimensions,
                parallelism,
                None,
                aggregation_config,
                progress=_progress_cb,
                in_shard_run=run_dir is not None,
            )
        except BaseException:
            try:
                close_index_root(shard_root)
            except Exception:
                _log.warning("close of %s failed after a failed build", shard_root, exc_info=True)
            raise
        # The coordinator moves only the files of a closed store.
        close_index_root(shard_root)
    finally:
        if run_lock is not None:
            os.close(run_lock)
    _log.info(
        "build host=%s batch=%s n_files=%d total=%.2fs",
        _host,
        batch_id,
        len(files),
        time.monotonic() - t0,
    )
    return shard_root


def _results_of(
    client: Client, futures: Sequence[Future[str]]
) -> tuple[list[str], Exception | None]:
    """The results once every task ended, and the first error of a task. Raise
    ``TimeoutError`` when the client has no worker left and none joins within the
    timeout of :func:`_wait_for_workers`, also when the result was lost with it."""
    results: list[str] = []
    failed: Exception | None = None
    for future in futures:
        while True:
            # A task may raise a TimeoutError of its own.
            has_failed = future.status in ("error", "cancelled")
            try:
                results.append(future.result(timeout=1.0))
            except Exception as error:
                if not has_failed and isinstance(error, (TimeoutError, asyncio.TimeoutError)):
                    _wait_for_workers(client)
                    continue
                failed = failed or error
            break
    return results, failed


def _discard_run(root: str, run_dir: str, writers_ended: bool = True) -> None:
    """Remove the folder of this call, unless its merge is still open."""
    try:
        discard_shard_run(root, run_dir, writers_ended)
    except Exception:
        # The error of the call says more.
        logging.getLogger("dftracer.utils.dask.distributed_index").warning(
            "distributed_index: cannot remove %s", run_dir, exc_info=True
        )


def distributed_index(
    files: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
    index_dir: str = "",
    client: Client | None = None,
    checkpoint_size: int | str = 32 * 1024 * 1024,
    bloom_dimensions: list[str] | None = None,
    force: bool = False,
    build_bloom: bool = True,
    partition: Literal["lpt", "round_robin"] = "lpt",
    parallelism_per_worker: int = 0,
    aggregation_config: AggregationConfig | None = None,
    progress: Callable[[int, int, str], None] | None = None,
) -> DistributedIndexResult:
    """Index a set of trace files using Dask workers that write in parallel.

    Steps (all O(1) on the coordinator except the fan-out):
      1. Enumerate files + sizes via parallel scan.
      2. LPT bin-pack whole files into one bucket per Dask worker. A file is
         never split across workers: every part of its index is built from the
         whole file, by one worker with its own threads.
      3. Submit one Dask task per non-empty worker. Each task builds its files
         as the shard `<index_dir>/shards/run-<id>/<worker>-<attempt>`, a
         complete index root of its own with its aggregation config, on
         node-local scratch when the destination warrants it. The folder
         `run-<id>` belongs to this call alone, so calls on one `index_dir` can
         run at once. When a worker is lost, another one builds its shard again.
      4. The coordinator catalogs the shards in `<index_dir>/shards.json` and
         merges them into `<index_dir>/store` by moving their data files, in one
         locked step, which leaves the manifest and the folder of the call gone.
         A shard replaces what the index root held for the same file.

    When a task fails, the call waits for the other tasks, removes its folder
    and raises, so nothing of a failed build is merged later. An interrupt does
    not wait and leaves the folder, and so does a call that is killed. The next
    call on `index_dir` removes it once no task of the old one runs, on a file
    system whose locks every node sees. On any other one the folder of a call with
    a `client` always stays, since a lost worker may still write there. When no
    worker is left and none joins, the call raises ``TimeoutError`` and leaves the
    folder. When the merge fails, the
    manifest and the shards stay. The next call finishes that merge
    before it reads its input files, and with `force` removes those shards
    before it builds.

    Args:
        files: A trace file, a directory scanned for trace files, or a list of
            file paths, as for :class:`~dftracer.utils.index.Indexer`.
        index_dir: Target .dftindex path (coordinator-writable).
        client: Dask distributed Client. None -> run tasks inline.
        partition: "lpt" (greedy longest-processing-time bin-pack) or
            "round_robin".
        parallelism_per_worker: 0 -> let the plugin/default Runtime choose
            (one coroutine thread per core).

    Returns:
        dict with total_files, per_worker sizes and index_dir.
    """
    if find_spec("dask") is None:
        raise ImportError("dask is required for distributed_index")
    checkpoint_size = coerce_bytes(checkpoint_size, "checkpoint_size")
    if not index_dir:
        raise ValueError("index_dir is required")
    if partition not in ("lpt", "round_robin"):
        raise ValueError(f"unknown partition={partition}")

    agg_config = aggregation_config if aggregation_config is not None else AggregationConfig()
    _log = logging.getLogger("dftracer.utils.dask.distributed_index")
    if not _log.handlers:
        _log.setLevel(logging.INFO)

    index_dir = index_dir.rstrip("/") or "/"
    root = index_root(index_dir)
    if not force and consolidate_shard_set(root, []):
        _log.info("distributed_index: finished the merge of an earlier call")

    # 1. Enumerate files + sizes.
    _t0 = time.monotonic()
    if isinstance(files, (str, os.PathLike)) and os.path.isdir(os.fspath(files)):
        directory = os.fspath(files)
        _log.info("distributed_index: scan_files(%s)", directory)
        entries = _scan_files(directory, list(INPUT_FILE_PATTERNS), True, None)
    else:
        listed = (
            [os.fspath(files)]
            if isinstance(files, (str, os.PathLike))
            else [os.fspath(f) for f in files]
        )
        if not listed:
            raise ValueError("files must name at least one path")
        _log.info("distributed_index: sizing %d pre-listed files", len(listed))
        entries = [(p, os.path.getsize(p)) for p in listed]
    skip = _tables_among_traces([p for (p, _) in entries])
    entries = [e for e, table in zip(entries, skip) if not table]
    _log.info("distributed_index: scanned %d files in %.1fs", len(entries), time.monotonic() - _t0)

    if not entries:
        return {
            "total_files": 0,
            "per_worker": [],
            "index_dir": index_dir,
        }

    all_paths = [p for (p, _) in entries]
    n_total_files = len(all_paths)

    if not force:
        with Indexer(
            files=all_paths,
            index_dir=root,
            require_checkpoint=True,
            require_bloom=True,
            aggregation_config=agg_config,
        ) as _resolver:
            _status = _resolver.status()
        _needs = set(_status.needs_work)
        _log.info(
            "distributed_index: resolver reports %d/%d files need work",
            len(_needs),
            len(all_paths),
        )
        if not _needs:
            return {
                "total_files": n_total_files,
                "per_worker": [],
                "index_dir": index_dir,
            }
        if len(_needs) < len(entries):
            entries = [(p, s) for (p, s) in entries if p in _needs]
            all_paths = [p for (p, _) in entries]

    n_workers = 1
    if client is not None:
        _require_workers(client)
        n_workers = len(client.nthreads())
    _log.info("distributed_index: %d workers visible", n_workers)

    # A file is never split across workers, since each part of its index is
    # built from the whole file.
    _t3 = time.monotonic()
    if partition == "lpt":
        path_index = {p: i for i, p in enumerate(all_paths)}
        per_worker_files = [
            [path_index[p] for (p, _sz) in bucket]
            for bucket in _plan_lpt_partition(list(entries), n_workers)
        ]
    else:
        per_worker_files = [[] for _ in range(n_workers)]
        for i in range(len(all_paths)):
            per_worker_files[i % n_workers].append(i)
    _log.info(
        "distributed_index: planned in %.2fs (per-worker files=%s)",
        time.monotonic() - _t3,
        [len(u) for u in per_worker_files],
    )

    worker_file_lists: list[list[str]] = [
        [all_paths[i] for i in files_w] for files_w in per_worker_files
    ]
    if force:
        discard_shard_set(root)
    # Every worker builds with the config that the root already has when it
    # serves this one, so the merge leaves no older file with a stale tier.
    build_config = _serving_aggregation_config(root, agg_config)
    run_dir, run_lock = _start_shard_run(root)
    builds = [
        (paths_w, f"worker_{w}", os.path.join(run_dir, str(w)))
        for w, paths_w in enumerate(worker_file_lists)
        if paths_w
    ]
    build_shard = partial(
        _build_index_task,
        checkpoint_size=checkpoint_size,
        bloom_dimensions=bloom_dimensions,
        force=force,
        parallelism=parallelism_per_worker,
        build_bloom=build_bloom,
        aggregation_config=build_config,
        run_dir=run_dir,
    )

    _t_build = time.monotonic()
    futures: list[Future[str]] = []
    shards: list[str] = []
    failed: Exception | None = None
    tasks_ended = False
    try:
        if client is None:
            for build in builds:
                shards.append(build_shard(*build))
        else:
            worker_addrs = list(client.nthreads())
            with ProgressAggregator(client, progress):
                try:
                    for i, build in enumerate(builds):
                        target = [worker_addrs[i % len(worker_addrs)]] if worker_addrs else None
                        futures.append(
                            client.submit(
                                build_shard,
                                *build,
                                workers=target,
                                allow_other_workers=target is not None,
                                pure=False,
                            )
                        )
                finally:
                    # A task that still runs writes into the folder of this call.
                    try:
                        shards, failed = _results_of(client, futures)
                        tasks_ended = True
                    except TimeoutError:
                        client.cancel(futures)
                        raise
            if failed is not None:
                raise failed
        _log.info(
            "distributed_index: build dispatch+gather done in %.1fs (%d workers)",
            time.monotonic() - _t_build,
            len(builds),
        )
        _t_merge = time.monotonic()
        consolidate_shard_set(root, shards)
        _log.info(
            "distributed_index: merged %d shards into %s in %.1fs",
            len(builds),
            index_dir,
            time.monotonic() - _t_merge,
        )
    finally:
        # Before the folder goes, since NFS keeps the name of an open file.
        os.close(run_lock)
        if client is None:
            _discard_run(root, run_dir)
        elif tasks_ended:
            # A worker that was lost may still run its task.
            _discard_run(root, run_dir, writers_ended=False)
        else:
            _log.warning("distributed_index: %s stays, since a task may still write there", run_dir)

    per_worker_file_counts = [len(set(paths)) for paths in worker_file_lists]
    return {
        "total_files": n_total_files,
        "per_worker": per_worker_file_counts,
        "index_dir": index_dir,
    }
