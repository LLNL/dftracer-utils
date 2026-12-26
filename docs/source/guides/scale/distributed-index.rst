:description: Index a large trace set in parallel across a dask cluster: each worker writes its share of the files straight into the index store.

Build an index across a dask cluster
====================================

.. admonition:: Goal
   :class: goal

   Index a large trace set in parallel across a `dask
   <https://www.dask.org/>`_ cluster, with each worker writing its share of
   the files straight into one index store.

This is a Python-only API. It lives in ``dftracer.utils.dask`` and has no C++ or
C equivalent; the C++ indexer is single-process (parallel within the node).

The distributed_index function
------------------------------

Import it directly from the ``dask`` submodule (it is not re-exported from the
package root):

.. code-block:: python

   from dftracer.utils.dask import distributed_index

The minimal call runs inline on the coordinator, and no cluster is needed. Two
arguments are required: a source (``directory`` or ``files``) and an
``index_dir``:

.. code-block:: python

   result = distributed_index(
       "./traces",
       index_dir="/path/to/index.dftindex",
   )
   # {"total_files": 128, "per_worker": [...], "index_dir": "..."}

With ``client=None`` (the default) every task runs inline on the coordinator. To
fan the work across workers, pass a ``dask.distributed.Client`` and give every
worker write access to ``index_dir``:

.. code-block:: python

   from dask.distributed import Client
   from dftracer.utils.dask import distributed_index, register_auto_thread_plugin

   client = Client("tcp://scheduler:8786")
   register_auto_thread_plugin()   # size each worker's C++ runtime threads

   result = distributed_index(
       "/shared/traces",
       index_dir="/shared/index.dftindex",
       client=client,
       partition="lpt",                    # longest-processing-time balancing
   )

Useful parameters
~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 32 20 48

   * - Parameter
     - Default
     - Meaning
   * - ``files``
     - (required)
     - Trace source: a file, a directory or a list of paths, as for ``Indexer``.
   * - ``index_dir``
     - (required)
     - Output index store path, written by every worker.
   * - ``client``
     - ``None``
     - A dask ``Client``; ``None`` runs inline on the coordinator.
   * - ``checkpoint_size``
     - ``33554432`` (32 MB)
     - Gzip checkpoint/member size for the built index.
   * - ``partition``
     - ``"lpt"``
     - File-to-worker assignment: ``"lpt"`` or ``"round_robin"``.
   * - ``build_bloom``
     - ``True``
     - Build bloom filters over ``bloom_dimensions``.
   * - ``force``
     - ``False``
     - Rebuild even when an index already exists.
   * - ``progress``
     - ``None``
     - Callback ``(done, total, message)`` for progress reporting.

``distributed_index`` returns a dict with ``total_files``, ``per_worker`` (files
per worker) and ``index_dir``. It raises ``ValueError``
when ``index_dir`` is empty or ``files`` names no path, and ``ImportError`` when dask is not installed.

The build runs in three steps.

1. Each worker builds its files as a complete index root at
   ``<index_dir>/shards/run-<id>/<worker>-<attempt>``.
   The folder ``run-<id>`` belongs to one call, which holds a lock on it and
   removes it whole at the end, so keep no file of yours there.
   ``<index_dir>/shards`` must be on the file system of ``<index_dir>``, also
   when it is a link, and the call raises before the build when it is not.
   It stages the build on node-local disk when ``<index_dir>`` is a network
   filesystem.
   It falls back to building in place when there is no node-local scratch.
   It closes the shard at the end, because only closed files can move.
2. The coordinator writes ``<index_dir>/shards.json`` once every task
   finished.
3. Under the same lock, it merges the shards into ``<index_dir>/store`` by
   moving their store data files there, then removes the manifest and the
   folder of the call.
   A shard replaces what the index held for the same trace file, such as the
   index of an earlier query or an aggregation at another interval.
   When the trace file grew and the index already covers more of it than the
   shard, the longer index stays.
   It brings its aggregation config with it.
   When the index already has a config that also answers the one you ask for,
   such as one with percentiles, the workers build with that config.

Several calls can build into one ``index_dir`` at once, each for its own files.
When two calls build the same file, the index keeps the last merge, or the
longer index when the file grew between them.
Calls on different nodes need a file system whose locks every node sees, as the
index store itself does.

When a worker dies, another worker builds its files again.
When no worker is left, the call waits 60 seconds for a new one, then raises
``TimeoutError`` and leaves its folder.
``DFTRACER_UTILS_DASK_WORKER_TIMEOUT`` sets that wait in seconds.

A failed task fails the whole build.
The call waits for the other tasks, removes its folder and raises, so the next
call builds those files again.
An interrupt, such as Ctrl-C, does not wait for the tasks and leaves the folder.
A call that is killed leaves it too.
The next call on the same ``index_dir`` removes the folder once no task of the
old call runs.
It knows that from the lock, so it removes the folder only on a file system
that shows a lock to every node:

- A local disk.
- Lustre with the mount option ``flock``, not ``localflock``.
- NFS without ``nolock``, where ``local_lock`` is ``none`` or not set.
  The system must list the mount options, as Linux does.

On any other mount the folder of a call with a Dask client always stays, also
after a build that worked, because a lost worker may still write there.
A call with no client and an MPI run of ``dftracer_view`` know that each writer
ended, so they remove their folder on every mount.
The log names each folder that stays.
Delete it by hand once no worker of its call runs and
``<index_dir>/shards.json`` does not name it:

.. code-block:: console

   $ rm -r /shared/index.dftindex/shards/run-AbC123

When the merge itself failed, the manifest and the shards stay.
The next call finishes that merge before it reads its input files, and it needs
no worker for that.
With ``force=True`` the next call removes those shards before it builds.

Related helpers
---------------

The same module exposes ``register_auto_thread_plugin()`` (sizes each worker's
native runtime thread count), ``assign_files_by_pid(file_pids, n_workers)``
(worker assignment by majority-PID affinity), and the ``DaskTraceViewer`` /
``DaskAggregatedTraceViewer`` classes for querying across the cluster once the
index exists.

``assign_files_by_pid`` takes a dict that maps each trace path to its set of
PIDs, and returns a dict that maps each worker id to a list of trace paths.
It sends the files of one majority PID to the same worker.
A file with no recorded PID goes to the worker its path hashes to with
``zlib.crc32``, so two runs of the same input give the same assignment.

``DaskTraceViewer.flamegraph(partition=("pid", "tid"), ts, dur, name, group)`` builds a flamegraph across the cluster:

- Each file shard folds a serialized arena partial (``TraceViewer.flamegraph_partial``).
- The client tree-reduces them with ``TraceViewer.merge_flamegraph_partials`` into the final node DataFrame, so a name folds across shards.
- Partition by ``pid`` so a lane lives on one shard.
- ``group`` roots the tree by an arbitrary key (e.g. ``("cat",)``) over the raw events, as in ``TraceViewer.flamegraph``.
- It composes with the branch's filter, phase and time like ``collect``.

Run your own function on each worker
------------------------------------

Register the worker plugin to give each dask worker its own runtime, then map
a function of yours over the trace files:

.. code-block:: python

   from dask.distributed import Client
   from dftracer.utils.dask import DFTracerUtilsDaskWorkerPlugin

   client = Client("scheduler:8786")
   client.register_plugin(DFTracerUtilsDaskWorkerPlugin(threads=48))

   def count_events(path):
       from dftracer.utils.trace import TraceViewer
       return TraceViewer([path]).agg("count").collect().to_pandas()["count"].sum()

   futures = client.map(count_events, file_paths)
   results = client.gather(futures)

To fan one query across the cluster, use
:class:`~dftracer.utils.dask.DaskTraceViewer`.

Query a shard set
-----------------

``distributed_index`` merges its shards into the index root, so a reader needs
no shard support. A producer that keeps its per-worker indexes unmerged can
leave them as a set of immutable index shards in ``<root>/shards/<n>`` next to
the ``<root>/shards.json`` manifest. ``dftracer_view`` queries that set as one
logical index, without opening or rebuilding a merged store: it aggregates
each shard independently and reduces the partials. This is the in-process form of the
:doc:`distributed-aggregation` fan-in pattern.

A shard set is read-only: a query never builds, rebuilds, or persists a
rollup, so it takes no write lock and is safe against shards on a read-only
mount or NFS. It only answers aggregate/counter queries (the query must set a
group-by and aggregations). There is no raw-event read across a shard set.

Build and query a shard set by hand
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A shard is a directory that holds its own traces and its own ``.dftindex``,
as if one worker had indexed its slice alone. Make a different trace for each:

.. code-block:: python

   import gzip
   import os

   os.makedirs("shard-a", exist_ok=True)
   os.makedirs("shard-b", exist_ok=True)

   with gzip.open("shard-a/trace.pfw.gz", "wt") as f:
       for i in range(200):
           f.write(
               f'{{"name":"read","cat":"POSIX","pid":1,"tid":1,'
               f'"ts":{1000 + i},"dur":{10 + i},"ph":1,"args":{{}}}}\n'
           )

   with gzip.open("shard-b/trace.pfw.gz", "wt") as f:
       for i in range(300):
           f.write(
               f'{{"name":"read","cat":"POSIX","pid":2,"tid":1,'
               f'"ts":{2000 + i},"dur":{5 + i},"ph":1,"args":{{}}}}\n'
           )

Index each shard with no coordination between them:

.. code-block:: console

   $ dftracer_index shard-a
   $ dftracer_index shard-b

Then catalog the shards into the manifest of an index root with
``write_shard_set(root, shard_dirs)``, and pass absolute shard paths:

.. code-block:: python

   import os
   from dftracer.utils.index import write_shard_set

   os.makedirs("set/.dftindex", exist_ok=True)
   write_shard_set(
       "set/.dftindex",
       [os.path.abspath("shard-a"), os.path.abspath("shard-b")],
   )

Query the set through its folder. With 200 events in ``shard-a`` and 300 in
``shard-b``, the partials reduce into one row:

.. code-block:: console

   $ dftracer_view set --group-by cat --agg count,sum:dur
   {"cat":"posix","count":500,"sum_dur":68250}

To end with one ordinary index, put the shards under
``set/.dftindex/shards/<n>`` and call ``consolidate_shard_set("set/.dftindex")``
as described below.

The shard-set format
~~~~~~~~~~~~~~~~~~~~~

A shard set is a directory holding a ``shards.json`` manifest.
``IndexShardManifest`` writes that manifest and is internal to the index module.

The manifest holds:

- A ``format_version``.
- A list of ``IndexShardEntry`` records.
  Each record names one shard's ``path``, which is relative to the manifest's directory.
  It also gives the shard's ``num_files`` and ``num_events`` counts.

Each shard is a self-contained read-only index, so a reader opens each shard independently.
The ``index`` line of ``VERSION`` sets ``format_version``, and a reader rejects a manifest that holds another version.

These functions manage the set:

- ``write_shard_set(root, shard_dirs)``: catalog an existing set of shard
  directories into a manifest at ``root``. Atomic (write-temp-then-rename), so
  a concurrent reader never sees a torn manifest.
  It raises when the manifest names the shards of a build whose merge did not
  end, so finish that merge or discard it first.
- ``consolidate_shard_set(root)``: merge every shard into ``root``'s own
  store by moving each shard's store data files there, then remove the
  manifest and the ``store`` of each shard. A failed merge leaves the manifest
  and the remaining shards in place and throws, so a later call retries the
  merge without a rebuild.
- ``consolidate_shard_set(root, shard_dirs)``: finish the merge of a manifest
  that is there, then catalog and merge ``shard_dirs``, all under one lock.
  A shard named twice counts once.
  With an empty list it only finishes a merge, and returns 0 when there is none.
  It also removes the folders that dead calls left, where the lock proves it.
- ``discard_shard_set(root)``: remove the manifest and the shards it names
  without a merge, to give up a set that cannot merge.
  It leaves in the folder of a shard what a merge leaves there.
- ``close_index_root(shard)``: close the shard in the process that built it.
  The merge moves only closed files, so call it before another process merges.

A shard is the newer build, so it replaces what ``root`` held for the same trace
file, unless ``root`` holds the longer index of a file that grew.

The folder of a shard that you made yourself goes only when nothing but empty
folders and lock files of the index are left in it.
Everything else stays, and you can delete it by hand:

- Your traces and any other file of yours.
- The folders ``views``, ``rollups``, ``lookups`` and ``phase_seeds`` with files
  in them.

The ``store`` folder belongs to the library, so keep no file of yours there.
A file that is not of a store fails the merge, so move it away first.

The shards of a root live in ``<root>/shards/<n>``, or in
``<root>/shards/run-<id>/<n>`` for the shards of one ``distributed_index`` call
or of one ``dftracer_view`` run under MPI.
The manifest is ``<root>/shards.json`` (``shard_root`` and
``shard_manifest_path``).
So the shard set is inside the index root that holds it.
The directory scanner never picks it up as trace input.

CLI: dftracer_view autodetects a shard set
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``dftracer_view`` resolves a shard-set root from its folder input or
``--index-dir``.
It adds ``.dftindex`` to the path when the path is not an index root yet, then
reads ``shards.json``.
When it finds a shard set, it routes the query through the shard set instead of
scanning trace files directly.
The set of a run that ended before its merge is no such set: an aggregate or
counter query finishes that merge first.
With ``--no-auto-index`` the query leaves that set alone and needs a current
index entry for each trace file.
A shard set only supports aggregate/counter queries:

.. code-block:: bash

   dftracer_view /shared/traces --group-by name --agg count,sum:dur \
       > result.ndjson

If the trace PATH or ``--index-dir`` does not resolve to a shard set (no ``shards.json``
in the index root), ``dftracer_view`` falls back to its normal single-index
path.

See also
--------

- :doc:`../analysis/views`: query the index this builds.
- :doc:`distributed-aggregation`: the partial-aggregate fan-in pattern
  a shard-set query runs in-process, and the pattern to use when reducing
  partials yourself (e.g. across MPI ranks).
- :doc:`distributed-aggregation`: the MPI modes of ``dftracer_view``, the other cross-node path.
- :doc:`../io/compression`: ``checkpoint_size`` is the gzip member size.
