:description: Reference for the Python Indexer and CheckpointIndexer: resolve and build the .dftindex store and query checkpoints, bloom filters, and aggregation.

Indexer Module
==============

The indexer module provides functionality for indexing DFTracer trace files
(``.pfw.gz``) backed by a ``.dftindex`` store. The
top-level :class:`~dftracer.utils.index.Indexer` follows a ``resolve`` / ``build``
pattern over a directory or file list and exposes the higher index tiers
(checkpoints, bloom filters, aggregation).
:class:`~dftracer.utils.index.CheckpointIndexer` is the lower-level single-file
interface used for checkpoint-level operations.

Indexer Class
-------------

Type relationships
------------------

How the indexer types relate:

.. mermaid:: /_generated/py_indexer.mmd

.. autoclass:: dftracer.utils.index.Indexer
   :members: status, ensure, build, explain, explain_text, summaries, get_checkpoint_indexer, rowset, query_file_pids, query_all_file_pids, query_file_info
   :undoc-members:
   :show-inheritance:

.. code-block:: python

   from dftracer.utils.index import Indexer

   # An indexer over a directory of traces (or pass a file or a list)
   indexer = Indexer("/path/to/traces")

   # See what is already indexed vs. what needs work (builds nothing)
   status = indexer.status()
   print(f"Total files: {status.total_files}")
   print(f"Ready: {len(status.ready)}, Needs work: {len(status.needs_work)}")

   # Build what is missing or stale; a no-op when fresh
   status = indexer.ensure()

   # Get a checkpoint indexer for a single file
   ci = indexer.get_checkpoint_indexer("/path/to/traces/trace.pfw.gz")
   print(f"Max bytes: {ci.get_max_bytes()}")
   print(f"Num lines: {ci.get_num_lines()}")

Every index build makes the aggregation tier, with one standard config: 1 s windows, the percentile sketches on and the file hash in the key.
The aggregation knobs (``time_interval_ms``, ``group_keys``, ``compute_percentiles``, ``group_by_file``) are fields of :class:`~dftracer.utils.index.AggregationConfig`, not direct ``Indexer`` arguments.
``aggregation_config=AggregationConfig(...)`` customizes the tier.
There is no switch that turns it off.

A tier built with the percentile sketches also serves a config that differs only by ``compute_percentiles=False``.
The root keeps its sketches, and a changed file is rebuilt with them.
Any other change to the config rebuilds the tier.

These arguments steer what the build keeps:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Argument
     - What it takes
   * - ``extensions``
     - The pruning extensions from ``"zonemap"``, ``"bloom"``, ``"counts"`` and ``"postings"`` (all four by default).
   * - ``schema``
     - The record schema of every trace, as a registered id or a ``RecordSchema`` class.
       ``None`` detects it per file.
   * - ``memory_budget``
     - Bytes or a size such as ``"4GB"``.
       It bounds what the build holds at once.
   * - ``require_bloom``
     - ``True`` or a :class:`~dftracer.utils.index.BloomConfig`.
   * - ``checkpoint_size``
     - Bytes or a size string.

AggregationConfig
-----------------

Configuration for the aggregation tier, passed via
``aggregation_config=AggregationConfig(...)``. Its defaults are the standard
config. Exported from ``dftracer.utils``.

.. autoclass:: dftracer.utils.index.AggregationConfig
   :members:
   :no-index:
   :undoc-members:

BloomConfig
-----------

Configuration for the bloom tier, passed via ``require_bloom=BloomConfig(...)``.
Exported from ``dftracer.utils``.

.. autoclass:: dftracer.utils.index.BloomConfig
   :members:
   :no-index:
   :undoc-members:

IndexStatus
-----------

Result of :meth:`~dftracer.utils.index.Indexer.status`,
:meth:`~dftracer.utils.index.Indexer.ensure` and
:meth:`~dftracer.utils.index.Indexer.build`. Exported from
``dftracer.utils``.

.. autoclass:: dftracer.utils.index.IndexStatus
   :members:
   :no-index:
   :undoc-members:

Index and hash_value
--------------------

:class:`~dftracer.utils.index.Index` reads what an index root stores about a trace.
:func:`~dftracer.utils.index.hash_value` is the canonical typed hash the index
builds its filters with. Both are exported from ``dftracer.utils``; the guide
:doc:`/guides/core/indexing` shows them in use.

.. autoclass:: dftracer.utils.index.Index
   :members:
   :no-index:
   :undoc-members:

.. autofunction:: dftracer.utils.index.hash_value
   :no-index:

Input Files
-----------

.. autofunction:: dftracer.utils.trace.discover_trace_files


CheckpointIndexer Class
-----------------------

.. autoclass:: dftracer.utils.index.CheckpointIndexer(gz_path: str, index_dir: str | None = None, checkpoint_size: int = 1048576, force: bool = False, build_bloom: bool = False, runtime: Runtime | None = None)
   :members:
   :undoc-members:
   :show-inheritance:
   :special-members: __enter__, __exit__

Distributed Index
-----------------

The distributed-index path lets a coordinator fan one indexing task per Dask
worker, and each worker writes its files straight into the unified
``.dftindex`` store. The public entry point is
:func:`~dftracer.utils.dask.distributed_index`; it assigns the file-to-worker
split on the coordinator and lets every worker number and write its own files.
The scan and LPT-partition primitives it drives are internal to the
native extension and have no public Python path.

.. autofunction:: dftracer.utils.dask.distributed_index

Dask is an optional dependency. This module is only importable when
``dask.distributed`` is installed.

Shard sets
----------

Indexes built apart (one per node or per job) are catalogued under one root
and merged into it. See :doc:`../guides/scale/distributed-index`.

.. autofunction:: dftracer.utils.index.close_index_root

.. autofunction:: dftracer.utils.index.write_shard_set

.. autofunction:: dftracer.utils.index.consolidate_shard_set

.. autofunction:: dftracer.utils.index.discard_shard_set
