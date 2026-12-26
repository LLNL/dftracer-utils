:description: The rules behind trace aggregation: field name lookup, rank lookup, distinct values, wildcard reductions, producer aggregates, pre-aggregated records, occupancy clipping and many groups.

Aggregation rules and edge cases
================================

Look up the exact rule when an aggregation from :doc:`aggregation` gives a result that you do not expect.
Each section below holds the rules for one part of a group-by.

What one query scans
--------------------

A trace query pushes its filter down to the index.
Then it scans the candidate events in parallel and folds each group.
The partial results of each file and rank merge into one table.
For the merge across ranks, see :doc:`../scale/distributed-aggregation`.

``group_by`` and ``agg`` return a ``View``.
A ``View`` is a ``LazyFrame`` over the trace scan, so nothing runs before a terminal such as ``collect()``.
Each terminal runs its own scan.
A :doc:`session <sessions>` shares one scan across many terminals.

How a field name resolves
-------------------------

Grouping has no fixed schema.
The key table in :doc:`aggregation` lists short names only.
A group key resolves a field the same way that ``filter`` and ``select`` do.

The top-level fields are:

- ``name``, ``cat``, ``pid`` and ``tid``
- ``ts``, ``dur``, ``ph``, ``id`` and ``type``

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Name
     - Resolves to
   * - A bare name that is a top-level field
     - That field.
       A top-level field always wins over an ``args`` entry with the same name.
   * - Any other bare name
     - The top-level value with that name, else the ``args`` key.
       A top-level ``null``, ``{}`` or ``[]`` counts as a value and gives the null group.
   * - ``args.<name>`` and ``arg:<name>``
     - Always the ``args`` key.
   * - A dotted or bracketed path
     - Into nested values.
       Both ``"args.tags[0]"`` and ``"args.tags.0"`` index an array.
   * - An ``args`` key with dots in its own name, such as ``cqe.raw_ns``
     - One flat member.
       It resolves by that flat name, with or without the ``args.`` prefix.

How rank, host and file names resolve
-------------------------------------

``rank`` groups on ``pid``.
After the aggregation, each group gets the MPI rank of its pid.
The rank comes from the ``ranks`` row set of the dftracer source.
That row set holds the ``PR`` record that the trace writes for each process.

.. code-block:: json

   {"name": "PR", "pid": 12, "args": {"name": "rank", "value": 3}}

A pid with no ``PR`` record gets the empty string.
``host_name`` reads a host hash from ``hosts`` in the same way.
``file_path`` reads a file hash from ``files``.

The index does not store the rank.
A query that groups on ``rank`` always scans the trace.
It never reads from a stored rollup.

Distinct values as text or as a list
------------------------------------

``set_union`` over a trace gives one text cell per group.
The cell holds the distinct values, sorted as text and joined with the byte ``\x1e``.
The trace aggregate has only this text form.

A ``DataFrame`` group-by can return a list column instead.
In Python, use ``col("x").set_union(typed=True)``.
In C++, use ``agg_set_union(value, out, true)``.
The list holds the distinct non-null values in their own type, in ascending order.
So ``10`` comes after ``9``.
The types are:

- ``string``
- ``bool``
- ``int64`` and ``uint64``
- ``float64``

A group of nulls gives an empty list.
A string can hold any byte.

Short names in Python specs
---------------------------

``uniq:<field>`` is a short name for ``set_union:<field>``.
``p<digits>:<field>`` is a short name for a percentile.
The digits after ``p`` are the fraction, so ``p99`` is 0.99 and ``p999`` is 0.999.

Wildcard reductions over all args
---------------------------------

``F.any`` applies one reduction to each numeric ``args`` field at scan time.

* ``F.any.mean()`` alone gives one mean column per arg, named by the arg only.
  It is the same as ``agg_numeric_args()`` with no arguments.
* ``F.any.<op>()`` for ``sum``, ``min``, ``max``, ``var``, ``std``, ``skew`` and ``kurt`` gives one ``<op>_<arg>`` column per arg.
  It is the same as ``agg_numeric_args("<op>")``.
* ``F.any.count()`` is the group count.

Percentiles per arg come from ``agg_numeric_args("p90")`` or ``pct:<field>:<q>``.
They also collect one sketch per arg.
``argmax`` and ``hist`` need a named field.

Producer aggregates
-------------------

DFTracer can write one ``ph: 3`` record for several calls.
The call count comes from ``dft_cnt``, or from ``dftu_cnt`` if ``dft_cnt`` is absent.
If both are absent or the count is zero, the record counts as one call.
Its phase still marks it as a producer aggregate.
A trace aggregation counts the record as that many calls and takes the duration, size and offset statistics from its args.

* ``dur_sum``, ``dur_min`` and ``dur_max`` are the totals of all the calls. The same holds for ``ret`` and ``offset``.
* A plain ``dur``, ``ret`` or ``offset`` is the value of the one call that had it. So a record with ``dft_cnt`` 4 and ``ret`` 8 has one size, and its mean size is 8.

The totals do not hold the value of each call.
So ``std``, ``var``, ``sumsq``, ``skew``, ``kurt``, percentiles and ``hist`` are null for a group with a record of totals.
``count``, ``sum``, ``mean``, ``min`` and ``max`` stay exact.

The answer is the same from the index, from a scan with a filter or a time range, and with a time bucket.
These aggregations run on frames, where a producer aggregate is one row and only its plain args have a value:

* A time bucket with an origin or a time scale.
* A time scale with no bucket, when a metric reads ``ts``, ``dur`` or ``te``.
* ``count:<field>``, such as ``count:dur``.
* Any metric of ``ts`` except ``min`` and ``max``, such as ``mean:ts``, and any metric of ``te`` except ``max``.
* A percentile, ``hist``, ``skew`` or ``kurt`` of a field other than ``dur`` and ``size``, such as ``p50:offset``.
* A metric of another arg, such as ``sum:args.<name>``.
* ``argmax``, set unions, occupancy metrics, computed columns and aggregations over all numeric args.
* A group key that the index build did not keep.

One such metric puts the whole query on frames, so the other metrics of the query change too.
For one record with ``dft_cnt`` 2 and ``dur_sum`` 30, ``sum:dur`` alone is 30.
Next to ``count:dur`` it is 0, because the row has no plain ``dur``.
Run such a metric in a query of its own.

A call whose ``ret`` is 0 or negative, such as a failed one, has no size, and a negative ``offset`` keeps its sign, with and without an index.

``phase("events")`` selects only the complete calls and ``phase("aggregated")`` only the producer aggregates, one row each.

For both groups in one index read, use ``collect_index_records(split_producer_aggregates=True)``.
The complete calls in ``regular`` keep their own percentiles and standard deviation.
For a metric stored as totals in ``producer_aggregates``, its percentiles and standard deviation are null.
Profile counters stay in ``aggregated`` and system counters stay in ``counters``.
See :doc:`../../api/trace_viewer` for the default and raw scan results.

Pre-aggregated counter records
------------------------------

A pre-aggregated counter record stands for the events that it counts.
A trace aggregation counts it as ``args.count`` events.
It takes the duration, size and offset statistics from its args.

A frame holds rows, so the same record is one row of a frame.
A frame's ``count()`` is its number of rows.
These trace aggregations still run on frames, so a pre-aggregated record is one row there too.

* Percentiles and histograms.
* A plan that decodes its records by path.
* A time bucket with an origin or a time scale.
* A group key on an arg that the index build did not keep.

Each other aggregation with no filter gives the same answer in each of these cases.
It does not matter if it reads from the index or the trace.
It does not matter if it runs alone or with other aggregations in one session.

Occupancy over overlapping events
---------------------------------

``sum(dur)`` adds the duration of each event.
Overlapping work counts many times.
Examples are async I/O in flight at the same time, threads in parallel and a span that holds its children.
So ``sum(dur)`` tells you how much event time the trace recorded.
It does not tell you how much wall-clock time was busy.

The occupancy metrics measure wall-clock time.
Each one uses the event interval ``[ts, ts + dur)``, so it takes no field.
The scan collects the interval end points of each group.
They merge across files and ranks the same way that the other aggregates do.
``busy`` is the exact union of the intervals.

``concurrency`` is ``sum(dur) / busy``.
This is Little's law, because ``sum(dur)`` is the integral of the count of active events over time.
It is ``1.0`` when events never overlap.

``utilization`` is ``busy`` divided by the elapsed time.
The elapsed time is the makespan of the group, ``max_end - min_ts``.
With ``time_range`` or ``time_bucket``, it is the length of the window or the bucket.

Occupancy in windows and buckets
--------------------------------

With ``time_range(begin, end)``, occupancy takes each event that overlaps the window.
It clips the event to ``[max(ts, begin), min(ts + dur, end))``.
An event that started before the window counts only for its part inside the window.
So ``busy`` is never more than ``end - begin``.

The other aggregates in the same query take only the events that start in the window.
So a group whose events all started earlier shows ``count`` 0 and a clipped occupancy.

With ``time_bucket``, occupancy clips each event to each bucket that it overlaps.
Take an event from 0 to 3500 us in buckets of 1000 us.
It adds 1000 to ``busy`` in buckets 0, 1000 and 2000, and 500 in bucket 3000.
Its ``count`` and ``sum(dur)`` stay in bucket 0.
So the values of adjacent windows and buckets add up to the whole.

The occupancy cell does not depend on the ``time_bucket`` size.
The cell is the busy quantum.
An event shorter than one cell rounds up to one cell.
A smaller cell measures the overlap of short events more closely.

Group-by with many groups
-------------------------

A ``DataFrame`` group-by with many groups hashes the key of each row to a partition.
This works for an integer key and for a string key of any length.
Each partition folds its own rows into its own state.
So the memory above the input is one copy of the groups, not one copy per thread.
The groups come back in the order that they first appear in the frame.

When ``DFTRACER_UTILS_MEM_HARD_LIMIT`` leaves no room for the groups in memory, a group-by with keys goes through files on disk.
This also applies when an aggregate reads an expression, such as ``(col("x") * 2).sum()``.
The groups then come back in no set order, so sort them when the order matters.
``reduce`` with no keys, ``group_by_dynamic`` and ``pivot`` stay in memory and raise ``MemoryError``.

``benchmarks/groupby_analyzer_bench.py`` measures time and peak memory in a new process for each case.
With ``--gate``, it exits 1 when a case misses its memory or time bound.

Which aggregate to use
----------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Use
     - When
   * - ``sum:dur``
     - You want the total recorded event time, overlaps included.
   * - ``busy`` and ``concurrency``
     - You want wall-clock time and how much of it ran in parallel.
   * - ``rank``
     - You need MPI ranks. It always scans the trace and never reads a stored rollup.
   * - A session
     - You run two or more aggregations over the same files.

What's next
-----------

- :doc:`aggregation` to write a group-by.
- :doc:`aggregation-busy-time` to measure busy time.
- :ref:`aggregate-per-time-bucket` to aggregate per time bucket.
- :doc:`sessions` to share one scan.
- :doc:`../scale/distributed-aggregation` to aggregate across ranks.
