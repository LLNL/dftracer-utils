:description: Build a lazy, composable View over trace events and run it in one pass: filter, aggregate, export, or fold with map_batches and session.

Query traces with the View engine
====================================

.. admonition:: Goal
   :class: goal

   Build a lazy, composable query over trace events and run it in a single
   pass over the data. You can filter, aggregate, export, or fold with your
   own logic.

   - ``View`` (C++, ``dftracer/utils/trace/views/view.h``) is the engine.
   - ``TraceViewer`` (Python) is its wrapper.

   Trace inputs are gzip-compressed ``.pfw.gz`` files, or gzipped JSON lines of any other format (read by path, see :doc:`../core/indexing`).
   A ``View`` does not read a plain-text ``.pfw``.
   Gzip it first (``dftracer_pgzip``).

For the group-by and aggregate vocabulary, see :doc:`aggregation`. This page
covers building a view, its terminals and the escape hatches beyond
``group_by``/``agg``.

Build a view
------------

Builder methods (``filter``, ``duql``, ``phase``, ``time_range``, ...) are lazy.
They return a new view and do no I/O until a terminal runs.

Creating a view is the exception.
``from_file``, ``from_files`` and ``from_directory`` check each file's index (mtime, size and checkpoint size) and rebuild a stale one.
So the view never reads an outdated index.
If the rebuild fails, the call throws an error that names the file.

``.record_schema(id)`` reads the files as another registered record schema instead of the one detected from them.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/field.h>
         #include <dftracer/utils/trace/views/view.h>
         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;
         using namespace dftracer::utils::dataframe::field;

         // One file, with an explicit index path (empty = sidecar convention).
         View v = View::from_file(dstd::Path("trace.pfw.gz"));

         // Or scan a directory recursively for .gz files (a coroutine).
         View v = View::from_directory(dstd::Path("traces/")).get().value();

         // The unified F: filter() takes the expression directly (pushdown).
         View filtered = v.filter((F("cat") == "POSIX") && (F("dur") >= 1000));
         // or a Query built from a duql string:
         View also = v.filter(Query::from_string(R"(cat == "POSIX")").value());
         // or the duql string form:
         View str_form = v.duql(R"(cat == "POSIX" and dur >= 1000)");

   .. tab-item:: Python

      ``TraceViewer`` is the Python wrapper over the same engine; see
      :doc:`../../api/trace_viewer` for its full builder/terminal reference.

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         view = TraceViewer("traces/")                 # directory, file, or list of files
         filtered = view.filter('cat == "POSIX" and dur >= 1000')

``filter`` and ``fold`` accept the unified ``F`` expression
(``<dftracer/utils/dataframe/field.h>``) or a ``Query`` built from a duql
string. A predicate that mixes in value ops is not pushable, so ``filter``
throws. Plugins use the predicate-only ``duql::F``. See :doc:`../core/duql` for
the builder surface.

These builders shape the rows.
Each one returns a new ``View``, or a new ``TraceViewer`` in Python.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Builder
     - What it does
   * - ``.phase(p)``
     - Keeps one ``Phase`` value, from the table below.
   * - ``.time_range(begin, end)``
     - Keeps the events that start in ``[begin, end)``.
   * - ``.time_bucket(interval_us, origin)``
     - Keys each event by the bucket of its start.
       ``origin`` anchors the windows.
   * - ``.select({...})``
     - Keeps only the named columns.
   * - ``.head(n)``
     - Takes the first ``n`` rows.
   * - ``.slice(offset, len)``
     - Takes ``len`` rows from ``offset``, to page through the rest.
   * - ``.sort_by(column, descending)``
     - Sorts the result by ``column``.
   * - ``.topk(column, k)``
     - Keeps the ``k`` rows with the largest ``column``.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - ``Phase``
     - Records it reads
   * - ``Phase::Events``
     - Events, ``ph=1``.
   * - ``Phase::Counters``
     - Counters, ``ph=2``.
   * - ``Phase::Aggregated``
     - Rollup records.
   * - ``Phase::Metadata``
     - Metadata, ``ph=4``.
   * - ``Phase::Any``
     - Every record, metadata included.

A View without a phase reads the ``data`` of the record schema.
That leaves the dftracer metadata records out.

In Python, ``normalize_to="min"`` anchors the buckets on the timestamp of the first event instead of ``0``.
The occupancy aggregates clip events to the window and buckets instead.
See :doc:`aggregation-rules`.

``.time_scale(ns_ratio)`` normalizes ``ts``/``dur``/``te`` by
``source_ns_per_unit / target_ns_per_unit`` (``1.0`` = no change), applied
before ``time_bucket``. Python adds ``.time_unit("ns"|"us"|"ms"|"sec")``, which
reads the trace's native unit from its first file and derives the ratio:

.. code-block:: python

   view = TraceViewer("traces/").time_unit("us")   # normalize to microseconds

Aggregate
---------

``.group_by({...})`` and ``.agg({...})`` return a ``View`` whose scan
aggregates (in Python, a ``TraceViewer``); see
:doc:`aggregation` for the full ``GroupKey`` / ``AggOp`` vocabulary. The
terminal that runs everything built so far is ``.collect()``:

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                       .filter(Query::from_string(R"(cat == "POSIX")").value())
                       .group_by({GroupKey::name()})
                       .agg({{AggOp::Count, "", "count"},
                             {AggOp::Sum, "dur", "sum_dur"}})
                       .collect()      // coro::CoroTask<DataFrame>
                       .get();         // block until done (non-coroutine caller)

   .. tab-item:: Python

      .. code-block:: python

         df = (
             TraceViewer("traces/")
             .filter('cat == "POSIX"')
             .group_by("name")
             .agg("count", "sum:dur")
             .collect()               # -> DataFrame
         )

In C++, ``collect()`` returns a native ``dataframe::DataFrame``. In Python,
``TraceViewer`` is a lazy ``LazyFrame``; nothing scans until ``collect()``. See
:doc:`../data/dataframe` and :doc:`../data/series` for what to do with
the frame next.

Inspecting the schema
---------------------

``columns()`` returns the distinct columns discoverable from the view's index
and ``column_info()`` returns each with its type. Both read index metadata
only (no trace scan) and read the per-index metadata in parallel:

.. code-block:: cpp

   using namespace dftracer::utils;
   using namespace dftracer::utils::trace::views;

   View v = View::from_file(dstd::Path("trace.pfw.gz"));
   dstd::Vector<dstd::String> cols = v.columns().value();
   for (const ColumnInfo& c : v.column_info().value())
       std::printf("%s: %s\n", c.name.c_str(), c.type.c_str());

The set is schemaless.
It holds:

- The base axis fields (``pid`` / ``tid`` / ``ts`` / ``dur``).
- Every path in the index's path catalog, as dotted paths (e.g. ``pos.x``).

Types fold every record of every file, and the schema costs no extra scan.

In Python, ``TraceViewer.column_info()`` returns the same set as a ``{name: type}`` dict.
The ``columns`` and ``schema`` properties describe the plan's output instead, as on any ``LazyFrame``.

Nested args
~~~~~~~~~~~

A row query flattens nested object and array args into one column per scalar leaf.
The column is named ``args.`` plus the dotted path:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Arg
     - Columns
   * - ``{"dur": {"p99": 7000}}``
     - ``args.dur.p99``
   * - ``{"hosts": ["a", "b"]}``
     - ``args.hosts.0`` and ``args.hosts.1``

An event without a leaf reads null in that column.
Once the trace is indexed, ``columns`` and ``schema`` list the same columns.

In ``select`` and ``filter``, a name without the ``args.`` prefix resolves to the args path.
So ``dur.p99`` and ``args.dur.p99`` read the same column.
A bare envelope field such as ``dur`` keeps the value of the event:

.. code-block:: python

   from dftracer.utils import col
   from dftracer.utils.trace import TraceViewer

   slow = (
       TraceViewer("dist.pfw.gz")
       .filter(col("dur.p99") > 1000)
       .select("name", "dur", "dur.p99")   # -> name, dur, args.dur.p99
       .collect()
   )

A long array arg yields one column per element.

Export
------

The export terminals are:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Terminal
     - What it does
   * - ``sink_json``
     - Streams matching events verbatim as newline-delimited JSON to an ``ExportSink``.
       The result is a re-indexable dftracer trace if the sink is a file/gzip writer.
   * - ``sink_trace``
     - Writes the matching event lines as they are (projected when the view selects fields) as a new multi-member trace.
       It is the engine behind ``dftracer_view --merge``.
       With ``build_index`` the index is built while the files are written, without the aggregation tier.
       With ``part_size`` the path is a folder of ``part-NNNNN.pfw.gz`` files.
   * - ``sink_counters``
     - Runs the view's ``group_by`` + ``agg`` and emits each result row as a ``ph=2`` counter event.
       With a ``time_bucket`` set it produces the aggregator's counter-trace format.

Example of ``sink_counters``:

.. code-block:: cpp

   class StringSink : public ExportSink {
    public:
     void write(std::string_view data) override { buf += data; }
     std::string buf;
   };

   StringSink sink;
   View::from_file(dstd::Path("trace.pfw.gz"))
       .phase(Phase::Counters)
       .group_by({GroupKey::name()})
       .agg_numeric_args()
       .sink_counters(sink)
       .get();

In Python, two terminals write files, and both return a ``SinkSummary``:

- ``TraceViewer.sink_trace(path)`` writes the selected events as an indexed trace file, each line as the trace holds it.
- ``TraceViewer.sink_table(path)`` writes any plan, such as an aggregation, as typed records.

See :doc:`../../api/trace_viewer`.

Custom folds: map_batches
--------------------------

When ``group_by`` and ``agg`` do not fit, ``map_batches`` runs your own fold
over the view's index-pruned parallel scan. It is C++ only. The page
:doc:`aggregation-custom-fold` gives the steps and a full example. When one big
shared accumulator suits you better than partials, use the lower-level
``for_each_batch`` terminal.

These folds read raw events, so the view may carry only event filters and trace builders before them.

- A trailing ``head(n)`` (or the ``limit`` argument) caps the scan between batches, so the last batch may carry more than ``n`` events.
  The same cap applies to ``branch()`` and ``flamegraph_partial()``.
- ``call_tree()``, ``flamegraph()`` and ``containment()`` reject a ``head``.
- Any other op before these terminals (a sort, a ``with_column``, an aggregation) throws ``INVALID_ARGUMENT`` naming it.

Sharing one scan: sessions
-------------------------------

Each terminal above runs its own scan.
To share one pass over the same base view, open a session.

In C++, ``View::session()`` returns a ``TraceSession``:

1. Register each plan with ``collect()``, which returns a ``Deferred<T>`` handle.
2. Call ``execute()``.

Reading a ``Deferred`` before ``execute()`` throws.
A fold with its own per-event accumulator, or a join of two branches, goes through ``View::branch()``.

From Python the same fused scan is ``TraceViewer.session()``.
These calls register plans, and each returns a ``Handle`` resolved on ``execute()``:

- ``s.collect(plan)`` registers any lazy plan over the view.
- ``s.sink_trace(viewer, path)``, ``s.materialize(viewer)`` and ``s.attach(plugins)`` register the other branches.

:func:`~dftracer.utils.collect_all` shares the scan without a session.
See :doc:`sessions` for the full steps and :doc:`../../api/trace_viewer`.

Materialized views
-------------------

``.materialize(checkpoint_size, part_size)`` saves the result of a query.
A row query saves a filtered trace, and an aggregation saves a rollup.
A later query that matches reads the saved result and does not scan the trace again.
A saved row view holds whole records, also after a ``.select``, so it serves each later query on the same or fewer rows.
Unless ``.phase`` names one phase, it holds the metadata records too and serves reads with and without them.
A view of a part of the rows, after ``.head`` or a skip, is refused with an error.
A Dask save waits for another save of the same view, but on a file system with no file locks it cannot, so save a view from one process at a time there.
``.materialize`` returns a ``coro::CoroTask<ExportStats>``.
``co_await`` it, or call ``.get()`` outside a coroutine.

A row view is its own index root under ``<dir>/.dftindex/views/``.
Its parts are in ``parts/`` and the index of those parts is in ``store/``.
See :doc:`aggregation` and :doc:`../../api/trace_viewer` for the Python equivalent.

Distributed row-materialize coordinator protocol
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A row-query materialized view (a filtered trace, not an aggregation rollup)
can also be built by several ranks writing into a shared directory, with one
coordinator publishing the result:

1. The coordinator (a ``View`` over the **full** file set, with the query's
   filters/plan applied) calls ``materialize_dir()`` to create and return the
   shared view root (empty if the view has no views anchor; see
   ``.views_root()``). A ``select`` is refused with an error, because a view
   holds whole records.
2. Each rank exports its own slice of files' filtered events into a rank
   subdir of that view's parts dir, e.g. via ``sink_trace`` with
   ``build_index`` set, at
   ``<dir>/parts/shard-<rank>/part.pfw.gz``. Every rank indexes into the
   one view root, so the view holds a single index of all its parts.
3. Once every rank has finished, the coordinator calls
   ``register_materialized(dir)`` to write the manifest describing the full
   base file set. A later matching read gathers the parts across all subdirs.
   When a trace changed since step 1 this is an error, and the view serves no
   read.

The ranks and the coordinator need the same filters and phase.
With ``.saved_records()`` on each of them the view holds what ``materialize()`` saves, so it also serves reads that ask for metadata records; without it such a read scans the trace.
Either way it is the folder that ``materialize()`` fills, and ``materialize()`` keeps a view that is saved there.

.. code-block:: cpp

   // Coordinator: full file set, same query plan every rank will export.
   View coordinator =
       View::from_files(all_files).filter(q).saved_records();
   std::string mv_dir = coordinator.materialize_dir();   // shared directory

   // Each rank (files_for_rank is that rank's slice of all_files):
   View::from_files(files_for_rank)
       .filter(q)
       .saved_records()
       .sink_trace(TraceWriteOptions{
           .output_path = mv_dir + "/parts/shard-" + std::to_string(rank) +
                          "/part.pfw.gz",
           .build_index = true,
       })
       .get();

   // Coordinator, after every rank has finished exporting:
   coordinator.register_materialized(mv_dir);

In Python the same steps are ``TraceViewer.materialize_dir()``,
``TraceViewer.sink_trace(path)`` and
``TraceViewer.register_materialized(dir)``. Either way it is a building block
for a caller-driven distributed materialize (the caller owns rank coordination
and the barrier between steps 2 and 3, same as the distributed patterns in
:doc:`../scale/distributed-aggregation`).

See also
--------

- :doc:`aggregation` for ``GroupKey`` / ``AggOp`` in full.
- :doc:`../data/dataframe` and :doc:`../data/series` for what to do
  with a collected ``DataFrame``.
- :doc:`../../api/trace_viewer` for the complete Python ``TraceViewer`` /
  ``Session`` reference.
- :doc:`../../concepts/fused-scan` for why one pass serves every terminal
  above.
