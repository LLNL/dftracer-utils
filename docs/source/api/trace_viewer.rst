:description: Reference for TraceViewer, the lazy LazyFrame over DFTracer traces to filter, group, aggregate, and collect in a single indexed pass.

TraceViewer (Querying Traces)
=============================

``TraceViewer`` is the primary API for querying DFTracer traces.
It is a :class:`~dftracer.utils.LazyFrame` whose source is a trace scan.

Builder methods (``filter``, ``group_by``, ``agg``, ...) each return a new plan and do no work.
``collect()`` runs the plan in a single pass and returns a :class:`~dftracer.utils.DataFrame`.

Some terminals are not one frame:

- ``containment``
- the partials
- ``statistics(lazy=True)``

They return a :class:`~dftracer.utils.LazyResult`, which also runs on ``collect()``.

When an index exists next to the traces, the same query is served from the index instead of a full decompress.
It serves chunk pruning, aggregation partials and summaries.

.. code-block:: python

   from dftracer.utils.trace import TraceViewer

   # A directory is scanned recursively for .pfw.gz traces, in parallel.
   view = TraceViewer("traces/")           # index_dir optional; sidecar used when present

   # Top I/O calls by total time.
   df = (
       view.filter('cat == "POSIX"')
           .group_by("name")
           .agg("count", "sum:dur", "max:dur")
           .collect()                       # -> DataFrame (runs the plan)
   )
   pdf = df.to_pandas()

Constructing a view
-------------------

.. code-block:: python

   TraceViewer(files, index_dir=None, runtime=None)

``files`` is one path or a list of paths.
Each path is one of these, and a list may mix them:

- A file.
- A directory, scanned recursively for ``.pfw.gz`` traces.
- A glob.

A glob uses these parts:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Part
     - Matches
   * - ``*``
     - Any run of characters.
   * - ``?``
     - One character.
   * - ``[abc]`` and ``[a-z]``
     - A class.
       ``[!...]`` or ``[^...]`` negates it.
   * - ``**``
     - As a whole path part, any number of directories, including none.

Examples are ``runs/**/*.pfw.gz`` and ``runs/rank[0-3]/*.pfw.gz``.

Glob rules:

- Names that start with ``.`` match like any other.
- There is no escape character.
- A path that exists is taken as it is even if its name has a wildcard.
- ``**`` does not enter ``.dftindex``, ``split``, ``schemas`` or a symlink to a directory.
- A glob names any file it matches.
- A directory it matches is scanned like a directory path.
- A glob that matches nothing is a view of no rows.
- A missing path with no wildcard raises at ``collect()``.

File order and skips:

- The files are those of the paths in order, each once by device and inode (a symlink or a hard link names its file once).
- One directory or glob lists its files sorted by path.
- Staging names (``.<name>.tmp-<id>``, ``.<name>.old-<id>``) and ``.dftindex`` folders are skipped.

Pass ``index_dir`` to point at an index directory explicitly.
Omit it to use the sidecar convention.
An optional :class:`~dftracer.utils.runtime.Runtime` controls the thread pool.

Table files
-----------

A file is a typed table (see :doc:`/guides/data/save-tables`) when its first line has all of:

- ``ph`` 4
- ``name`` ``"dftu.table"``
- ``args.format`` ``"dftu.table"``

``TraceViewer`` reads one table, a folder of parts, or a list of them as a table.
A set that mixes tables and traces reads only the traces.
So a folder can hold traces and the tables written next to them.
A first line that claims the format but is malformed, or has an unknown ``format_version``, raises and is never read as a trace.

A table takes these ops:

- ``filter`` (with an expression, not a duql string)
- ``select``, ``with_columns``, ``drop`` and ``rename``
- ``sort_by``, ``head`` and ``slice``
- ``group_by`` (which returns the ``LazyFrame`` group-by) and ``agg``
- ``collect``, ``lazy``, ``schema`` and ``columns``

The trace ops raise ``DFTUtilsValueError``.
They are ``phase``, ``time_range``, ``time_bucket``, ``flamegraph``, ``call_tree``, ``containment``, ``index_records``, ``statistics`` and the rest.

Parts must agree on field names, dtypes, ``ordered``, ``elem``,
``arrow_type`` and index names, or the viewer raises before any row is read.
Ordered categories must also have the same labels in the same order.
Unordered categories are unified in first-seen order. The parts of a folder are
read in part-number order (``part-2`` before ``part-10``), and the folders of a
list keep the order of their first file.

A projected read converts only the selected columns; a malformed value in
another column is reported only when that column is read. Every line is still
checked as JSON in every mode.
A read of the whole file counts its rows against the header.
So a cut or damaged file is an error and never a short result. A read that skips chunks by an index does not see the chunks it skips.

The read decodes only the columns the plan uses.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Case
     - Read
   * - No filter and no index
     - One parallel decode of each file.
   * - A filter
     - Bounded batches, with the whole predicate applied to each.

When the index of a file is fresh, a filter can skip chunks.
A fresh index has the same mtime, size and schema.
It also records that the Indexer read every row of the file clean.
Clean means valid JSON, every declared field and as many rows as the header says.

.. list-table::
   :header-rows: 1
   :widths: 45 55

   * - Case
     - Chunks read
   * - A filter that compares a column with a number or a string, on such an index
     - Only the chunks the index cannot rule out.
   * - Any other filter
     - Every chunk.
   * - A stale, missing or foreign index
     - Every chunk.

The operators for the pruned filter are ``==``, ``<``, ``<=``, ``>``, ``>=`` and ``is_in``, joined by ``&`` or ``|``.

A read never builds or changes an index.
``Indexer(files).build()`` indexes table files like traces.
Pruning never changes a result.
A float column holding NaN or infinity stores them as the strings ``"NaN"`` and ``"Infinity"``.
So its chunks have no bounds and a filter on it does not prune.

``collect()`` holds the whole result in memory. A result whose columns are the table's own (a filter, a projection, a sort,
``head``) carries a header made for it.
So ``to_pandas()`` restores the exact dtypes.
A result with a computed column or an aggregate has no header.

The fluent builder
------------------

Builder methods are lazy and chainable.
Every one below returns a ``TraceViewer``.
``group_by`` / ``agg`` shape the trace scan itself.
The ``LazyFrame`` ops it overrides (``filter``, ``select``, ``with_column``,
``rename``, ``sort_by``, ``topk``, ``head`` / ``limit`` / ``offset`` /
``slice``) are absorbed into the plan. Any other ``LazyFrame`` op (``join``,
``pivot``, ...) returns a plain :class:`~dftracer.utils.LazyFrame`.

The trace builders may only follow filters:

- ``phase``, ``time_range``, ``time_bucket``, ``resolution``, ``time_unit`` and ``time_scale``
- ``all``, ``rollup_root`` and ``views_root``
- ``group_by``, ``agg`` and ``agg_numeric_args``
- a duql ``filter``
- a ``select`` of names

After ``sort_by``, ``head``, ``limit``, ``offset``, ``topk``, ``with_column`` and the like, they raise ``DFTUtilsValueError`` naming that op.
So put trace settings and ``group_by`` / ``agg`` first.
``memory_budget`` and ``auto_spill`` may go anywhere.
A ``select`` of names after ``group_by`` / ``agg`` projects the aggregated output.

.. list-table::
   :header-rows: 1
   :widths: 32 68

   * - Method
     - Effect
   * - ``filter(pred)`` / ``duql(pred)`` / ``query(pred)``
     - Keep events matching the :doc:`duql <duql>` (e.g. ``'dur >= 1000 and cat == "POSIX"'``) or a columnar expression (``col("dur") > 1000``). A plain field predicate with only filters before it is pushed to the index; otherwise it filters the plan's rows.
   * - ``phase(name)``
     - Restrict to a record family: ``"events"`` (``ph=1``), ``"counters"`` (``ph=2``), ``"aggregated"`` (rollup records), ``"metadata"`` (``ph=4``), or ``"any"``, which reads every record, metadata included, as rows the filters and aggregations see. Without a phase a viewer reads the record schema's ``data`` row set, which for dftracer traces leaves the metadata records out.
   * - ``time_range(begin, end)``
     - Keep the events that start in ``[begin, end)``. The occupancy aggregates (``busy``, ``concurrency``, ``utilization``, ``active``) instead take every event that overlaps the window, clipped to it. Metadata records are not windowed.
   * - ``time_bucket(interval_us, normalize_to=None)``
     - Bucket ``ts`` into fixed ``interval_us`` windows (a group key for time series). A number is microseconds; a string such as ``"1ms"`` is converted. ``normalize_to`` sets the window anchor: an int origin, or ``"min"`` for the trace's first timestamp instead of ``0``. An event counts in the bucket of its start; the occupancy aggregates split it across every bucket it runs through.
   * - ``resolution(cell)``
     - Grid the occupancy aggregates (``busy``, ``concurrency``, ``utilization``, ``active``) snap interval edges to; microseconds or a string such as ``"1ms"``. ``0`` is the exact union. Also set by ``F.dur.busy(resolution="1ms")`` inside ``agg``. See :doc:`../guides/analysis/aggregation-busy-time`.
   * - ``time_unit(unit)`` / ``time_scale(ns_ratio)``
     - Interpret/scale the trace's native time unit (see :doc:`../tutorials/first-analysis`).
   * - ``select(*cols)``
     - Names on raw events are the fields the scan reads (a bare name such as ``"b"`` reads the top-level ``b``, else ``args.b``); after ``group_by`` / ``agg`` it projects the output.
   * - ``head(n)`` / ``offset(n)`` / ``slice(offset, length)``
     - Paginate the result rows.
   * - ``group_by(*keys)``
     - Group by zero or more keys; no keys folds every event into one row.
   * - ``agg(*specs)``
     - Aggregate with ``op:field`` spec strings or bare-field ``Agg`` expressions (``F.dur.sum()``, ``F.dur.busy(resolution="1ms")``, ``F.any.mean()``).
   * - ``agg_numeric_args(*reductions)``
     - Aggregate every discovered numeric arg: one mean column per arg, or one ``<op>_<arg>`` column per named reduction.
   * - ``memory_budget(nbytes)`` / ``auto_spill()``
     - Bound in-memory aggregation state, spilling to disk past the budget. ``nbytes`` takes bytes or a unit string.

Group keys accept the raw event dimensions:

- ``name``, ``cat``, ``pid`` and ``tid``
- ``io_cat``, ``acc_pat``, ``fhash`` and ``hhash``
- ``file_path``, ``file_name`` and ``host_name``
- ``rank``, which is the pid resolved to MPI rank via ``PR`` metadata
- ``arg:<key>`` and any other field

A key can be wrapped in a transform:

- ``dirname(...)``
- ``basename(...)``
- ``lower(...)``
- ``bucket(file_path, 'sub1', 'sub2', ...)``, which folds a path to the first listed substring it contains

Values matching none fold to an empty string.

Aggregation specs are ``op:field`` (or bare ``count``):

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Spec
     - Result column
   * - ``count``
     - row count
   * - ``count:field``
     - rows where the field is present (non-null)
   * - ``sum:dur`` / ``sum:size``
     - summed metric (``sum_dur``, ...)
   * - ``min:ts`` / ``max:te`` / ``min:dur`` / ``max:dur``
     - extrema (``min_ts``, ``max_te``, ...)
   * - ``sumsq:dur``
     - sum of squares (``std:dur`` and ``var:dur`` are accurate at any offset; they do not need it)
   * - ``p50:dur`` / ``p90:dur``
     - percentiles (from the persisted DDSketch when indexed)
   * - ``hist:dur``
     - histogram buckets as an Arrow ``list<struct<lo, hi, count>>``
   * - ``skew:dur`` / ``kurt:dur``
     - skewness / kurtosis
   * - ``set_union:field``
     - distinct values per group (``set_field``), joined by ``\x1e``; a float keeps every digit, an empty string is a value, and a string that holds ``\x1e`` fails

Reading the result
-------------------

``collect()`` runs the plan and returns a native
:class:`~dftracer.utils.DataFrame` (a set of typed
:class:`~dftracer.utils.Series`). Convert with ``to_arrow()`` /
``to_pandas()`` / ``to_polars()`` only at the edge, or keep computing on it in
the columnar engine (see :doc:`../concepts/columnar-engine`):

.. code-block:: python

   # Per-(name, time bucket) I/O volume as a time series.
   df = (
       TraceViewer(files)
       .filter('cat == "POSIX"')
       .time_bucket(1_000_000)          # 1 s windows (microseconds)
       .group_by("name", "time_bucket")
       .agg("count", "sum:size")
       .collect()                        # -> DataFrame
   )

``collect_index_records()`` returns an :class:`~dftracer.utils.trace.IndexRecords` in one pass.
By default, an index read combines complete calls and producer totals in ``regular``.
To get the two groups separately, set ``split_producer_aggregates=True`` on the read.
The same index serves both reads without an extra group key.

.. code-block:: python

   query = TraceViewer(files, index_dir=index_dir).group_by("name").agg("count", "sum:dur")
   merged = query.collect_index_records()
   split = query.collect_index_records(split_producer_aggregates=True)
   calls = split.regular
   totals = split.producer_aggregates

For one complete read of 150 us and two producer records for six reads totaling 63 us, ``merged.regular`` gives seven calls and 213 us.
The split gives one call and 150 us in ``calls`` and six calls and 63 us in ``totals``.

.. list-table::
   :header-rows: 1

   * - Field with the split on
     - Aggregation index
     - Raw scan
   * - ``regular``
     - Complete calls grouped by the query
     - One row per complete call
   * - ``producer_aggregates``
     - Producer totals grouped by the same keys
     - One row per ``ph=3`` record
   * - ``aggregated``
     - Non-system profile counters
     - Empty
   * - ``counters``
     - System counters
     - All ``ph=2`` records

A family with no matching records has an empty frame.
With the split off, ``producer_aggregates`` is ``None`` and a raw scan puts producer records in ``aggregated``.
In both modes, ``has_producer_aggregates`` reports whether the result contains any producer records.
A raw scan returns individual records when the index cannot answer a row query.
A grouped query requires a suitable index.

``index_records()`` takes the same options and returns a :class:`~dftracer.utils.LazyResult`.
See the :doc:`aggregation rules <../guides/analysis/aggregation-rules>` for missing counts and spread, and the :doc:`distributed guide <../guides/scale/distributed-aggregation>` for shard ranges and Dask.

Other terminals:

- ``stream(batch_size=65536)`` yields :class:`~dftracer.utils.DataFrame` chunks
  of about ``batch_size`` rows for out-of-core reads.
- ``statistics()`` returns a summary dict.
- ``sink_trace(path)`` writes the selected events as an indexed trace file, each
  line as the trace holds it.
- ``sink_table(path)`` writes any plan, an aggregation for one, as typed records.
- ``column_info()`` lists the columns and their types from the index (no scan,
  see below).

Both sinks return a :class:`~dftracer.utils.SinkSummary`.
``statistics``, ``sink_trace``, ``sink_table``, ``sink`` and ``materialize``
take ``lazy=True`` to return a :class:`~dftracer.utils.LazyResult` instead of
running now.

Lazy indexing mirrors :class:`~dftracer.utils.LazyFrame`: ``view["dur"]`` is a
column expression bound to the plan whose reductions return a
:class:`~dftracer.utils.LazyScalar`, ``view[["name", "dur"]]`` selects,
``view[expr]`` filters, and ``view[2:10]`` slices:

.. code-block:: python

   mean_dur = view["dur"].mean().collect()      # a Python float
   rows = view[view["dur"] > 1000][["name", "dur"]][:10].collect()

Several roots run together with :func:`~dftracer.utils.collect_all`, which
returns one value per root in order; plans over the same trace share one scan:

.. code-block:: python

   from dftracer.utils import collect_all

   by_name, flame, stats = collect_all([
       view.group_by("name").agg("count", "sum:dur"),
       view.flamegraph(),
       view.sink_trace("posix.pfw.gz", lazy=True),
   ])

Inspecting the schema
---------------------

``column_info()`` maps every column discoverable from the index to its type (``"int64"`` / ``"float64"`` / ``"string"`` / ``"json"``).
It reads the path catalog of the index when the catalog is current for the file, and else scans the file.
It writes what the scan found to the index when the index takes it, and else the viewer keeps it while the file does not change.
It does not need the whole trace materialized the way ``collect().columns`` does, which also only sees the columns present in the collected rows.

``schema_tree()`` returns the same paths as a nested dict with each node's observed ``type``, ``count`` and declared field.

An ``Indexer`` build writes the path catalog, also a build with no bloom tier.
A build that appends new gzip members adds their paths to the catalog of the
old members.
When the index holds no catalog of the old members, the append writes none,
and the first schema call scans the whole file.
Every schema call (``columns``, ``schema``, ``collect_schema()``,
``column_info()`` and the schema of a lazy or filtered plan) reads it, so they
all list the same columns.
A file whose index holds no path catalog (such as an index built by an older
version) is scanned once for the catalog, and the later calls read it.
When the index cannot take the catalog (a read-only or locked index), the
viewer keeps what the scan found while the file does not change, so its later
schema calls do not scan that file again.
After a change to the file, such as an append, the viewer reads the index
again, and scans the file again only if the index still holds no catalog.
A trace file with no index yet lists its ``args`` columns only after its first
indexed read or a ``columns`` call.
The first full scan of a trace also writes the catalog.
A full scan is a ``collect`` or ``stream`` with no filter, time window or row limit.
So ``columns``, ``schema_tree()`` and duql wildcard paths such as
``args.counters.*.p50`` see every field without a ``dftracer_index`` build.

As on any :class:`~dftracer.utils.LazyFrame`, the ``columns`` and ``schema``
properties describe the plan's output instead: its column names, and a
``{name: DType}`` mapping, without running.

.. code-block:: python

   v = TraceViewer(files)
   v.column_info()   # {'dur': 'int64', 'hostname': 'string', 'pos.x': 'int64', ...}
   v.group_by("name").agg("count").columns   # ['name', 'count']

The set is schemaless.
It holds:

- The base axis fields (``pid`` / ``tid`` / ``ts`` / ``dur``).
- Every path in the index's path catalog (top-level fields plus flat and nested args).

A nested-object arg surfaces as its dotted leaf columns (``pos.x``, ``pos.y``).
An array surfaces as one column per element (``tags.0``, ``tags.1``).

The type folds every record of every file:

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Values
     - Type
   * - Booleans and integers
     - ``int64``
   * - Any other number
     - ``float64``
   * - A mix of text with numbers or booleans
     - ``json``

A ``json`` column, and a declared ``json`` field, holds each value's canonical
JSON text, so the number ``3`` and the text ``"3"`` stay two values in rows and
group keys. JSON output writes the value as is (``2.5``, ``"3"``);
``Series.is_json`` tells such a column, ``Series.to_list()`` gives the parsed
values, and Arrow carries it as the ``arrow.json`` extension of ``utf8``.

Materialized views
-------------------

``materialize()`` persists a query so a later matching read reuses it instead of
re-scanning. A row query writes a filtered, re-split trace; an aggregation
persists a rollup. It is idempotent and returns the scan stats dict, and
``mv_source()`` reports which
materialized file(s) would serve the current query (empty if a read would scan
the base). A row query saves whole records, also after ``select``.

.. code-block:: python

   v = TraceViewer(files).filter('cat == "POSIX"')
   v.materialize()                 # build once
   v.collect()                     # served from the materialized view

Call trees and flamegraphs (Containment)
----------------------------------------

Three terminals fold events by their ``[ts, ts + dur)`` containment within each
lane (rows sharing ``partition``, ``("pid", "tid")`` by default; ``ts`` /
``dur`` / ``name`` name the interval and label columns):

- ``call_tree(partition, ts, dur, name)`` returns a
  :class:`~dftracer.utils.LazyFrame` of the events plus ``level`` and
  ``parent_id`` (the containing event per lane).
- ``flamegraph(partition, ts, dur, name)`` returns a
  :class:`~dftracer.utils.LazyFrame` that folds events by root-to-node
  ``name`` path, one row per node: ``node_id``, ``parent``, ``name``,
  ``level``, ``total`` (inclusive), ``self`` (exclusive), ``count``.
- ``containment(partition, ts, dur, name)`` returns a
  :class:`~dftracer.utils.LazyResult` that buffers one fold; its ``collect()``
  gives a :class:`~dftracer.utils.trace.Containment` whose ``call_tree`` and
  ``flamegraph`` fields hold both frames from the shared scan, cheaper than
  collecting both terminals separately.

These terminals take the trace scan and filters only; one after an op they
cannot take (such as ``sort_by``) raises naming that op. Sort or cut the
result after the terminal instead.

.. code-block:: python

   c = TraceViewer("traces/").containment().collect()
   tree = c.call_tree            # events + level, parent_id
   flame = c.flamegraph          # node_id, parent, name, level, total, self, count

``flamegraph`` / ``containment`` / ``flamegraph_partial`` also take a ``group`` key, any field(s).
It roots the tree by that value over the raw events, so each group gets its own top-level subtree named by its value.
This is *not* the aggregation ``group_by``, which would collapse the events the tree is built from.
It is a per-event rooting.

- ``group=("pid",)`` gives a per-process flamegraph.
- ``group=("cat",)`` gives a per-category one.
- ``group=("host", "pid")`` gives a nested one.

Example:

.. code-block:: python

   flame = TraceViewer("traces/").flamegraph(group=("cat",)).collect()
   # top-level nodes are "POSIX", "STDIO", ... each holding that layer's tree

For a distributed flamegraph, ``flamegraph_partial(partition, ts, dur, name)``
returns a :class:`~dftracer.utils.LazyResult` whose ``collect()`` scans one
rank's files into a serialized partial (``bytes``); partition by ``pid``
so each lane lives on one rank. Gather the partials (MPI all-gather or Dask) and
reduce them with the static
``TraceViewer.merge_flamegraph_partials(partials)``, which needs no scan or
viewer and returns the final node DataFrame:

.. code-block:: python

   part = TraceViewer(my_files).flamegraph_partial(partition=("pid",)).collect()
   # ... gather every rank's `part` bytes ...
   nodes = TraceViewer.merge_flamegraph_partials(all_partials)   # on rank 0

Sessions
--------

``view.session()`` returns a :class:`~dftracer.utils.trace.Session`. Plans and lazy
results registered on it run together, as :func:`~dftracer.utils.collect_all`
runs them, at the end of the ``with`` block or on the first
:meth:`Handle.result <dftracer.utils.trace.Handle.result>`:

.. code-block:: python

   with view.session() as s:
       by_cat = s.collect(view.group_by("cat").agg("count", "mean:dur"))
       tree = s.collect(view.containment())
       written = s.sink_trace(view.filter('cat == "POSIX"'), "posix.pfw.gz")
   by_cat.result()                  # DataFrame
   tree.result().flamegraph         # Containment field

``s.materialize(viewer)`` and ``s.attach(plugins)`` register a materialization
and a plugin set the same way. See :doc:`../guides/analysis/sessions`.

Live traces
-----------

``LiveTraceViewer`` follows gzip traces that are still being written.
It holds no query ops and is not a ``TraceViewer``.
``snapshot()`` indexes the members written since the last call, once each, and returns a normal ``TraceViewer`` of every whole member.
In C++ the same calls are ``trace::views::LiveView::snapshot()`` and ``status()``.

.. code-block:: python

   from dftracer.utils.trace import LiveTraceViewer

   live = LiveTraceViewer("traces/")      # a file, a directory or a list
   view = live.snapshot()
   view.group_by("name").agg("count").collect()

   later = live.snapshot()                # sees members written since
   for f in live.status():                # LiveFileStatus per file
       print(f.path, f.state, f.verified_bytes)

   for new in live.follow(interval=5):    # a viewer of only the new rows
       print(new.group_by("name").agg("count").collect())

Nothing is copied.
The index lives where ``TraceViewer`` puts it, or at ``index_dir`` when you give one.
A snapshot stays fixed, so an old snapshot keeps its rows after the file grows.

- ``new_rows()`` returns a viewer of the rows no earlier call returned, or ``None``.
- ``follow()`` yields those viewers, sleeps when there is nothing new and has no end, so stop iterating to stop.
- ``status()`` reports ``state`` as ``"whole"``, ``"tail"`` or ``"hole"``, with ``verified_bytes``, ``skipped_bytes`` and ``hole_bytes``.

File cases:

- A file that a new file replaced starts over.
- A file whose last whole member ends inside a line is held back until a later member ends that line.
- A file stops at its first short or bad member.
- A file that is named and missing raises at ``snapshot()``.
- Plain ``.pfw`` files have no member boundaries and are not read.

Distributed use
---------------

For Dask, :class:`~dftracer.utils.dask.DaskTraceViewer` fans the same builder
API across workers.

Reference
---------

Type relationships
------------------

How the viewer types relate and what they return:

.. mermaid:: /_generated/py_trace_viewer.mmd

.. autoclass:: dftracer.utils.trace.TraceViewer
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.trace.LiveTraceViewer
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.trace.LiveFileStatus
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.trace.Containment
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.trace.IndexRecords
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.trace.Session
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.trace.Handle
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.LazyResult
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.LazyScalar
   :members:
   :undoc-members:

.. autoclass:: dftracer.utils.BoundColumn
   :members:
   :undoc-members:

.. autofunction:: dftracer.utils.collect_all
