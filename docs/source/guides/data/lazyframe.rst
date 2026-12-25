:description: Build a deferred plan over any source, read it back before it runs, stream it under a memory budget, push work into the source, and put a plugin's own node in the middle of it.

Plans: the LazyFrame
====================

A ``LazyFrame`` is a plan: a source plus a list of steps, nothing run. The
same ops a ``DataFrame`` has eagerly (:doc:`dataframe`) record a step
instead, and the plan runs when you ``collect`` it, or ``stream`` it a
morsel at a time. This page is about what a plan gives you that an eager
frame cannot.
A plan gives you a source that is not in memory, work pushed into that source,
a bounded memory footprint and a place for a plugin's own operator.

Where a plan comes from
-----------------------

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils import DataFrame, col
         from dftracer.utils.trace import TraceViewer

         plan = TraceViewer("traces/").filter('cat == "POSIX"')  # a plan over the scan
         plan = df.lazy()                                        # a plan over a frame

         out = (plan.filter(col("dur") > 100)
                    .group_by("name").agg("count", "sum:dur")
                    .sort_by("sum_dur", descending=True)
                    .head(10)
                    .collect())

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/lazyframe.h>
         using namespace dftracer::utils::dataframe;

         LazyFrame plan = LazyFrame::scan(source);        // any Source (below)
         LazyFrame plan = df.lazy();                      // an InMemorySource
         // collect() gives dstd::Result<DataFrame>: the frame or the error.
         dstd::Result<DataFrame> out =
             co_await plan.filter(col(1) > std::int64_t{100})
                          .group_by({"name"}, {{Agg::Count, "", "count"}})
                          .collect();

   .. tab-item:: C

      .. code-block:: c

         dftu_lazyframe* plan = dftu_dataframe_lazy(df);
         dftu_lazyframe* plan = dftu_lazyframe_from_provider("me.src");  /* a registered source */
         dftu_dataframe* out  = dftu_lazyframe_collect(plan, -1);

      Every builder step is a ``dftu_lazyframe_*`` call and a registered
      ``dftu.lazy.*`` op, so a plugin reaches them through
      ``dftu_svc_ops::run_lazy`` (``OwnedLazyFrame`` in the SDK) without
      linking the engine.

A Python ``TraceViewer`` and a C++ ``View`` are each a plan over the fused
scan (``lazy()`` returns it as a ``LazyFrame``).
The steps you add run inside the same pull chain as the scan.
``collect()`` on the plan is what reads the files.

Drop and rename by name
-----------------------

``drop(names)`` and ``rename_columns(from, to)`` (``rename({old: new})`` in
Python) act on columns by name, so they reach every column a stream carries,
including the columns a trace scan adds per batch that the plan's schema does
not list. ``select`` keeps only the columns it names and so removes those. A
name that no column carries is ignored in C++ and C. In Python a plan with a
complete schema raises ``KeyError`` for it, and a ``TraceViewer`` ignores it.
A rename that leaves two columns with one name fails: at planning when both
are in the schema, and on the first batch that carries the other.

Read the plan before it runs
----------------------------

``explain()`` prints the optimized plan, the source then one step per line.

``columns`` and ``schema`` read the plan without running it.
The plan walks its steps from the source's schema.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Gives
   * - ``columns`` property
     - The output column names.
   * - ``schema``
     - The typed fields (``schema()`` and ``output_schema()`` in C++).

A column whose type a step cannot know statically is ``Unknown``, never a guess.
A step whose columns are data-dependent (``pivot``, ``to_dummies``, ``describe``) leaves both empty until collect.

.. code-block:: python

   print(plan.explain())
   # scan ViewSource[trace.pfw.gz]
   # filter col(5) > 100
   # group_by [name] count, sum(dur)
   # sort_by sum_dur desc
   # head 10
   plan.columns       # ['name', 'count', 'sum_dur']

A plugin source, file format or node with an explain hook adds a line to the
plan (``provider 'a.src': filters_accepted=1``).
``explain(analyze=True)`` (C++ ``explain_analyze()``) runs the plan to its end and drops the rows.
It adds the following.

- Per stage, the rows in and out and the time.
- The votes of the source for each filter (``exact``, ``inexact``, ``no``).
- The counters plugins added.

See :doc:`../plugins/plugin-file-formats` for the hooks.

.. code-block:: python

   print(plan.explain(analyze=True))
   # ...
   # analyze:
   #   pushed filter 0: inexact
   #   scan: rows out 150000, time (incl. inputs) 31.2 ms
   #   filter: rows in 150000, rows out 92311, time (incl. inputs) 33.0 ms

The time of a stage includes the stages below it, since each one pulls from
the one before: the time of ``filter`` here holds the scan's 31.2 ms.

The optimizer does three things.

- It inserts a projection of the columns the plan reads (a ``select``, or a group-by's keys and aggregate columns).
  It pushes the projection with the filters after it into the source.
- It drops a filter the source applied exactly.
- It never moves a step across a join, a group-by or a plugin node.

Collect, or stream under a budget
---------------------------------

``collect(batch_size)`` drains the plan into one frame. A resident source
runs whole-column, the same as eager, every op included (one with no
eager form runs its own cursor over the frame as a single morsel); a
streaming source runs morsel by morsel. ``stream()`` yields the morsels instead, each a standalone
frame, so a consumer can stop early: dropping the generator is the scan's
early-out.

``memory_budget(bytes)`` bounds every breaker.
The breakers are sort, unique, group-by, join, pivot, the spools behind reverse / take, the group-wise window and
``compare_agg``.
Past the budget their state spills to temporary runs and is
merged back at the end.
So peak memory stays near the budget, and does not grow with the input.
It is a small multiple of the budget for a plan that chains several breakers.

A sort that writes more runs than it can read at once merges groups of
runs into longer ones first.
The right plan of a join runs under the budget of
the plan that joins it unless it sets its own.
``0`` is auto (about a third of available memory), and ``auto_spill()`` says that at the call site.
The same budget reaches a plugin node in the plan and a plugin's fold slice, see
:doc:`../runtime/memory-budget`.

A resident in-memory source with no budget and no ``batch_size`` runs each op over whole columns, as the eager API does.
This holds when the frame takes at most half of the automatic budget.

A plan with an op that can make more than it reads streams under the automatic budget instead.
These ops are:

- ``join``
- ``explode``
- ``unpivot``
- ``pivot``
- ``to_dummies``
- ``unnest``
- ``concat``
- ``take``
- a ``group_by_dynamic`` whose period is longer than its step
- a registry frame op
- a plugin node

Group transforms, windows and column ops keep their input rows and stay whole-column.
A ``topk`` is cut from the spilling sort when its ``k`` rows, at the width of the first morsel, do not fit half of the budget.

``group_by_dynamic`` needs an ascending time column, as the eager op does.
A window is final once a time past its end has been seen.
So the window leaves then, and the op holds only the open windows (about ``period / every`` of them).
Open windows that pass half of the memory budget go to disk and come back in time order.
A time below the one before is an ``InvalidArgument`` error (``ValueError`` in Python) in both the lazy and the eager op.
Before, such a row went into a wrong window or was dropped.

Other ops hold a bounded state:

- ``to_dummies`` holds one entry and one output column per distinct value.
- ``tail(n)``, ``topk(k)``, ``sample(n)`` and ``describe`` hold at most ``n`` or ``k`` rows or one figure per column.

The spill directory is ``DFTRACER_UTILS_SPILL_DIR`` or a node-local disk, see :doc:`../runtime/memory-budget`.

The window, join and op rules for a plan under a budget are in :doc:`../runtime/memory-budget`.

Bring your own source
---------------------

A ``Source`` is two calls: ``schema()`` without a scan, and
``scan(ScanRequest)`` returning a ``Cursor`` whose ``next(max_rows)`` yields
a morsel or the end. The request carries what the plan wants pushed down:

- ``projection``: the columns, in order. Not advisory: a source that
  accepts it must return exactly those.
- ``filters``: candidate predicates, positional against the projection.
  Per filter the source reports ``Pushed::No`` (the engine applies it),
  ``Inexact`` (the source pruned I/O, the engine re-applies) or ``Exact``
  (the engine drops it). Claiming ``Exact`` wrongly drops rows; claiming
  ``No`` is always sound.
- ``limit``: a slice hint. ``memory_budget``: the plan's, for a source that
  buffers.

.. code-block:: cpp

   class MySource : public Source {
       Schema schema() const override;
       dstd::Result<ScanResult> scan(const ScanRequest& req) const override;   // a fresh Cursor
   };
   LazyFrame plan = LazyFrame::scan(std::make_shared<MySource>());

The cursor may also take part in two things the plan does while it runs:

``narrow(predicate)``
   An offer that arrives after the scan is open.
   A join's build side sends the keys it will keep, so the source can skip what cannot match.
   The trace scan turns it into an index prune of the chunks not yet read.
   The offer is advisory.
   The engine still checks every row the cursor yields, so a
   source may ignore it.
   The offer passes up through filter, select,
   with_column, rename, sort, drop_nulls and with_row_index, each with its
   own column map.
   See :doc:`joins`.

``resident_bytes()`` / ``reclaim(want)``
   How much the cursor holds beyond one morsel, and a request to free some
   of it. After every morsel the driver sums the resident bytes of the
   plan's stages against the budget and asks the largest holders first.
   Built-in stages bound themselves and report 0; this is for a source that
   holds a table or a cache. A plugin cursor reserves its bytes through the
   host its ``scan`` or ``open`` receives instead (:doc:`../runtime/memory-budget`).

In C, the same contract is ``dftu_source_vt`` / ``dftu_cursor_vt``
(``plugins/abi/providers.h``), registered by name from a plugin
(``DFTU_SVC_PROVIDERS``) and opened with ``dftu_lazyframe_from_provider``. A source
declares its column types through ``schema_types`` with the ``dftu_schema``
builders, nested types included; one that declares nothing reports
``Unknown``.

Planning hooks
~~~~~~~~~~~~~~

A source can also take whole ops at plan time, before ``scan``.
The optimizer offers the ops directly above the source, bottom up, through these hooks:

- ``apply_filter``
- ``apply_projection``
- ``apply_aggregation``
- ``apply_sort``
- ``apply_topn``
- ``apply_limit``
- ``apply_tail``
- ``apply_join``

Each returns ``std::nullopt`` (the default: unsupported or no change) or a new immutable source that carries the op, marked:

- ``Exact``: the new source returns what the op returns; the op leaves the
  plan.
- ``Inexact``: the new source only narrowed its rows; the op stays above it.
  After an inexact answer only filters are offered, since they commute.

Rules for the new source:

- The first refused op ends the walk.
- A projection, aggregation or join changes the schema, so it may only be ``Exact``.
- The new source's ``schema()`` is its output.
- Offering the same op to the new source again must return ``std::nullopt``.

What each op arrives as:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Op
     - Arrives as
   * - Aggregation
     - Keys and inputs arrive as positional expressions (``AggregateSpec``).
       Each key and input is written as its expression over the source's columns.
       So ``with_column("big", col("dur") > 250).group_by("big")`` reaches the source whole.
       ``with_column`` steps directly before a ``group_by`` are offered with it as one aggregation.
   * - Join
     - Arrives with the other side already absorbed into its own source (``JoinSpec``).
       It is only offered when nothing is left to run above that side.

``explain()`` shows the plan after these hooks ran.

In C the hooks are one optional ``apply`` callback on ``dftu_source_vt``.
Its argument is a ``dftu_apply_request`` whose ``kind`` selects one ``dftu_apply_*_args``
member of its union.
The callback answers with a ``dftu_apply_result``
(``DFTU_APPLY_NO_CHANGE`` / ``EXACT`` / ``INEXACT`` plus a new
``self``/``vt`` the host owns and destroys once).
A ``NULL`` callback keeps
the ``scan`` path alone.

Collecting several plans
~~~~~~~~~~~~~~~~~~~~~~~~

``collect_all(plans)`` returns one frame per plan, in order.
Every plan is optimized at every level.
That includes a join's or concat's other side and a frame op's frame operands.
The sources at all those leaves that report
the same ``batch_key()`` run through one ``collect_batch()`` call, so their
data is read once.
Each leaf then runs its remaining ops over its result.
``collect()`` does the same within one plan, so ``a.join(b)`` over one trace
reads it once.
A trace source keys on its files and scan settings, so several
aggregations and row queries over one trace share a single scan.

Some groups stream the shared read.
This happens when the plans of a group are the top-level plans of ``collect_all`` (not a
join's or concat's other side) and a source supports ``open_batch()``.
Each plan gets its own bounded cursor and runs its
remaining ops as rows arrive.
``collect_all`` drains all the plans together, so memory stays bounded by the budget rather than by the matching
rows.
A plan that stops early (``head``) releases its share of the read.

Other groups (a child plan, or a plan starting with a projection) read through
``collect_batch()`` into memory.
``stream()`` does not batch, and each leaf
streams on its own.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         auto frames = co_await collect_all({by_cat, posix_rows, by_name});

   .. tab-item:: Python

      .. code-block:: python

         by_cat, posix_rows, by_name = dft.collect_all([by_cat, posix_rows, by_name])

Results that are not one frame
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A ``LazyResult<T>`` is a lazy value of any type.
It holds the plans it reads and a
step that turns their frames into a ``T``.
Its ``collect()`` returns the
``T``, or the error of a plan that failed, as ``dstd::Result<T>``.
A source uses it for a terminal that is not a frame.
For example, a
trace's ``containment()`` gives both containment frames, a partial gives
mergeable bytes, and a sink gives its write stats.

The C++ variadic
``collect_all(roots...)`` takes ``LazyFrame`` and ``LazyResult`` roots
together. It returns a tuple with one value per root, in order, and batches
the plans of all roots as above. Python's ``collect_all([...])`` takes both
kinds of root in one list and returns a list. A reduction of a bound column
(``tv["dur"].mean()``) is a ``LazyScalar``, a ``LazyResult`` of one value.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         auto [fg, both, stats] = co_await collect_all(
             tv.flamegraph(), tv.containment(), tv.sink_json(sink, LAZY));

   .. tab-item:: Python

      .. code-block:: python

         fg, both, stats, mean_dur = dft.collect_all([
             tv.flamegraph(), tv.containment(),
             tv.sink_trace("out.pfw.gz", lazy=True), tv["dur"].mean(),
         ])
         both.call_tree, both.flamegraph   # the Containment fields

A plugin's own step
-------------------

``LazyFrame::op(name, args)`` (``dftu_lazyframe_op`` in C) appends a plan
node a plugin registered through ``DFTU_SVC_NODES``.
The node is a cursor that takes the input cursor and returns its own.
So a streaming operator (one morsel
in, one out, state kept between them) or a breaker (drain, then emit one
frame) sits in the plan like a built-in step.
The node declares its output
schema from its input's.
The optimizer types the plan around it and never
pushes a step through it.
``explain`` prints it as ``op <name>``.
:doc:`../plugins/plugin-sources-nodes` has the registration side.

Joining and stacking plans
--------------------------

``join(other, on, how)`` collects the right plan as the build side and
streams the left through it; ``concat(other)`` runs one plan after the
other. Both take another ``LazyFrame``, with its own source and steps.
:doc:`joins` has the join kinds and the narrowing a join sends its scan.

See also
--------

- :doc:`dataframe` for the ops themselves, eager or as steps.
- :doc:`../analysis/views` for the trace query a plan usually starts from.
- :doc:`../runtime/memory-budget` for the budget end to end.
- :doc:`../../concepts/fused-scan` for how a plan over a trace shares the
  scan with other work.
