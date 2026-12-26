:description: Aggregate a sharded trace set without a coordinator rescan: each rank emits a combinable partial and the coordinator merges them.

Combine aggregations across ranks
==================================

.. admonition:: Goal
   :class: goal

   Aggregate a trace set split across N ranks (MPI, dask, or any transport
   you own) without a coordinator rescanning the data. Each rank aggregates its
   own file shard into a small, opaque, combinable partial; the coordinator
   merges the partials into the final result.

This is the fan-out/fan-in pattern behind ``dftracer_view``'s distributed
``--group-by``/``--agg``/``--counters`` modes (see
``src/dftracer/utils/cli/dftracer_view.cpp``). ``View`` carries no MPI or
transport dependency itself. Moving the partial bytes between ranks is the
caller's job.

The pattern
-----------

1. Each rank builds a ``View`` over its own file slice, with the same
   ``group_by``/``agg`` plan as every other rank.
2. Each rank calls ``aggregate_partial()``, which scans its slice once and
   returns an opaque serialized partial (running count/sum/central-moment/sketch
   accumulators rather than finalized values). Merging is exact for mean,
   stddev, and percentiles, unlike re-combining finalized per-rank numbers. The
   moments are central (about a running mean), so a stddev stays accurate when the
   mean is large next to the spread.
3. The partials travel to a coordinator (MPI, dask, a shared file, ...).
4. The coordinator combines them with **one** of:

   - ``merge_partials(partials)`` returns a materialized-collect result as a
     ``DataFrame``.
   - ``merge_counter_partials(partials, sink)`` writes the streamed ``ph=2``
     counter form to an ``ExportSink`` (C++-only; no Python binding).

No rank rescans the trace files to produce the combined result.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>

         using namespace dftracer::utils::trace::views;

         // Each rank builds the same group_by/agg plan over its own shard of
         // files (partition files across ranks however your job scheduler does).
         View shard_view = View::from_files(my_rank_files)
                                .group_by({GroupKey::name()})
                                .agg({{AggOp::Count, "", "count"},
                                      {AggOp::Sum, "dur", "sum_dur"}});

         dftracer::utils::dataframe::LazyResult<std::string> partial_plan =
             shard_view.aggregate_partial();
         std::string partial = partial_plan.collect().get();
         // send `partial` to the coordinator over your transport (MPI, etc.)

         // On the coordinator, once every rank's partial has arrived:
         std::vector<std::string_view> partials = /* gathered from every rank */;
         View merger = View::from_files(my_rank_files)   // same plan shape
                           .group_by({GroupKey::name()})
                           .agg({{AggOp::Count, "", "count"},
                                 {AggOp::Sum, "dur", "sum_dur"}});
         dftracer::utils::dataframe::DataFrame table =
             merger.merge_partials(partials);

      For the streamed counter-trace form, merge into an ``ExportSink`` instead.
      ``ExportSink`` is abstract with a single ``write(std::string_view)``
      method.
      Implement a small sink, or write to a file or gzip sink as shown in
      :doc:`../analysis/views`:

      .. code-block:: cpp

         struct StringSink : ExportSink {
             std::string data;
             void write(std::string_view chunk) override { data.append(chunk); }
         };
         StringSink sink;
         ExportStats stats = merger.merge_counter_partials(partials, sink);

   .. tab-item:: Python

      ``merge_counter_partials`` has no Python binding; use
      ``merge_partials`` for the materialized form. ``aggregate_partial()`` is
      lazy (a ``LazyResult``); ``collect()`` runs the scan and returns the
      bytes.

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         # Each rank: aggregate its own file slice, get back combinable bytes.
         shard = TraceViewer(my_rank_files).group_by("name").agg("count", "sum:dur")
         partial = shard.aggregate_partial().collect()   # bytes
         # send `partial` to the coordinator over your transport

         # Coordinator, once every rank's partial has arrived:
         merger = TraceViewer(my_rank_files).group_by("name").agg("count", "sum:dur")
         table = merger.merge_partials(all_partials)   # DataFrame

The merging view's ``group_by``/``agg`` plan must match the shape the partials
were produced with; a mismatched plan produces a meaningless or empty result.
The files passed to the merging view are not scanned, because they are only
needed to resolve schema and index context. Any view built with the same plan
over the same base file set works as the merge target.

Distributed materialized-rollup terminals
------------------------------------------

When the aggregation should also be **persisted** so a later matching
``collect()`` reads it back instead of rescanning, use the rollup pair
instead of a plain in-memory merge:

- ``materialize_partials(partials)`` (C++: public on ``View``; Python:
  ``TraceViewer.materialize_partials``): Reduces the gathered partials and
  writes the rollup without any rank rescanning.
- ``reconstruct_if_cached()``: Reads a subsuming rollup back as a native
  ``DataFrame``, or returns ``std::nullopt``/``None`` on a cache miss, so a
  caller can choose "read the cached rollup" vs. "recompute" without running a
  scan to find out.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         View v = View::from_files(files)
                      .group_by({GroupKey::name()})
                      .agg({{AggOp::Count, "", "count"}});

         if (auto cached = v.reconstruct_if_cached()) {
             use(*cached);          // served from the rollup, no scan
         } else {
             v.materialize_partials(partials).get();   // coordinator only
         }

   .. tab-item:: Python

      .. code-block:: python

         v = TraceViewer(files).group_by("name").agg("count")

         cached = v.reconstruct_if_cached()
         if cached is not None:
             use(cached)             # DataFrame, no scan
         else:
             v.materialize_partials(all_partials)   # coordinator only

Reading a distributed aggregation index in shard ranges
---------------------------------------------------------

``collect_index_records`` reads a range of shards from an aggregation index.
Give each worker a disjoint range and concatenate the results for each family.
By default ``regular`` combines complete calls with producer totals.
To separate them, request the split on every worker.
Complete calls and producer totals for the same group go to the same shard.
The index assigns system counters to shards by their own keys.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         auto part = v.collect_index_records(0, 2048, {}, ProducerAggregates::Split).get();
         if (part) {
             const auto& calls = part->regular;
             const auto& totals = *part->producer_aggregates;
         }

   .. tab-item:: Python

      .. code-block:: python

         part = v.collect_index_records(0, 2048, split_producer_aggregates=True)
         calls = part.regular
         totals = part.producer_aggregates

The range includes ``shard_begin`` and excludes ``shard_end``.
The default end covers all 4096 shards.
The ``progress`` callback takes ``(done, total)`` in shard units.
When a split row query requires a raw scan, only the range that starts at zero returns rows.

On a Dask cluster, ``DaskTraceViewer.index_record_futures()`` assigns the ranges.
It gives one future per worker (``client.nthreads()``), each over a disjoint shard range, and does not gather them.

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Option
     - What it does
   * - ``map_fn``
     - Runs on the worker on that range's ``IndexRecords`` of pyarrow tables.
       So a worker can turn them into what the caller needs before anything moves.
       It must be a top-level function a process cluster can pickle.
   * - ``progress``
     - Names a phase that the workers publish their progress under, for a ``ProgressAggregator``.
   * - ``split_producer_aggregates=True``
     - Returns producer totals in ``producer_aggregates`` and complete calls in ``regular``.
       Profile counters stay in ``aggregated`` and system counters in ``counters``.
   * - ``native=True``
     - The records are native ``DataFrame`` frames, with no pyarrow conversion on the worker.
       ``map_fn`` reads those.

.. code-block:: python

   from dftracer.utils.trace import discover_trace_files
   from dftracer.utils.dask import DaskTraceViewer, ProgressAggregator

   def row_counts(records):  # runs on the worker
       return {
           "regular": records.regular.num_rows,
           "producer_aggregates": records.producer_aggregates.num_rows,
           "aggregated": records.aggregated.num_rows,
           "counters": records.counters.num_rows,
       }

   files = discover_trace_files("/path/to/traces", recursive=True)
   viewer = DaskTraceViewer(files, index_dir, client=client)
   with ProgressAggregator(client, lambda done, total, phase: print(phase, done, total)):
       futures = viewer.index_record_futures(
           map_fn=row_counts, progress="Reading traces", split_producer_aggregates=True
       )
       counts = client.gather(futures)

``viewer.collect_index_records(split_producer_aggregates=True)`` gathers the same futures without a ``map_fn`` and concatenates each family into one Arrow table.

``discover_trace_files(path, recursive=False)`` lists the files the indexer
reads.
A directory is scanned with the indexer's input patterns and skips its index
and output folders.
A glob or a file is kept only when its name matches those patterns.
A glob takes every folder it matches.
When the files hold both traces and dftu.table files, the tables are left out.
Checkpoints written next to the traces are an example.

Run across ranks with MPI
-------------------------

The CLI tools can spread a flamegraph, a counter extraction, or an aggregation across MPI ranks without user transport code.
Under ``mpirun``, each rank folds a partial over its slice of the input, partials are gathered, and rank 0 merges them into the final output.
This path is CLI-only and requires an MPI build.

``dftracer_view`` distributes these modes:

- ``--flamegraph``
- ``--counters``
- the aggregate modes (``--group-by`` and ``--agg``)

Every other mode, such as ``--call-tree``, runs on rank 0 only.
See :doc:`distributed-index` for cross-node indexing via dask.

Build with MPI enabled
~~~~~~~~~~~~~~~~~~~~~~

MPI support is off by default. Configure with ``DFTRACER_UTILS_ENABLE_MPI=ON``:

.. code-block:: bash

   cmake -S . -B build -DDFTRACER_UTILS_ENABLE_MPI=ON
   cmake --build build

That option builds ``libdftracer_utils_comm_mpi``, which the tools load at run time so the tools do not link MPI directly.
``dftracer_view``, ``dftracer_genesis_gen_dist`` and ``dftracer_replay`` run under any MPI or PMIx launcher, or as one rank when started without a launcher.

- Set ``DFTRACER_UTILS_COMM_PATH`` to the directory holding ``libdftracer_utils_comm_mpi`` if it is not next to the tools or on the loader path.
- ``--comm local|mpi|auto`` or ``DFTRACER_UTILS_COMM`` selects the backend.
- The default ``auto`` uses MPI under a launcher and local otherwise.

MVAPICH2 sets up a per-node communicator with blocking calls inside the 16th collective on a communicator, including nonblocking ones.
Two groups whose calls start in a different order on different ranks can deadlock there.
When the backend starts MPI, it sets ``MV2_USE_SHMEM_COLL=0`` first unless that variable is already set.
A program that starts MPI itself must set ``MV2_USE_SHMEM_COLL=0`` before calling ``MPI_Init``; the backend logs a warning if it finds MVAPICH2 without it.
Other MPI libraries ignore the variable.

Invoke across ranks
~~~~~~~~~~~~~~~~~~~

Launch ``dftracer_view`` under ``mpirun`` or your scheduler's launcher with the rank count:

.. code-block:: bash

   mpirun -n 32 dftracer_view --flamegraph ./traces/*.pfw.gz -o flamegraph.ndjson

Each rank indexes and folds its slice into a partial, and rank 0 gathers and merges the partials into the final NDJSON flamegraph.
``--counters`` emits merged counter events and ``--group-by``/``--agg`` prints the merged table in the same way.
The output path must sit on a filesystem visible to rank 0.
Pass ``--no-auto-index`` to skip the per-rank index build.

See also
--------

- :doc:`../analysis/views` for the ``View`` builder and terminal reference this
  guide's fan-in pattern sits on top of.
- :doc:`distributed-index` to build and query an index across ranks or workers.
  A shard-set query is the in-process form of this same partial fan-in,
  run over immutable index shards.
- :doc:`../../cli` for ``dftracer_view --call-tree``, ``--flamegraph``, and the
  full option list.
- :doc:`../runtime/memory-budget` for ``suggested_nodes`` from the budget advice
  that sizes how wide to run.
