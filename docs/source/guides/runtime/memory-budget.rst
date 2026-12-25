:description: Keep a scan or aggregation inside a memory ceiling: cap and spill a view's group map, and check whether a footprint fits across nodes.

Bound memory usage
==================

.. admonition:: Goal
   :class: goal

   Keep a scan or aggregation inside a memory ceiling instead of letting the
   group map grow until the process is killed.
   Two tools do this.
   One is a builder setting on the view that caps and spills intermediate memory.
   The other is a free advisory that tells you whether a required footprint fits and how many nodes to spread it across.

Cap and spill a view
--------------------

``View::memory_budget(bytes)`` (in ``dftracer/utils/trace/views/view.h``,
namespace ``dftracer::utils::trace::views``) sets one ceiling that bounds two
things during a run, both intermediate memory, never the returned result:

- **Scan decode.** The bytes decompressed concurrently across worker slices are
  always held under the ceiling, so a large trace cannot OOM the box.
  This bound is always on.
  With no explicit budget it defaults to a RAM fraction.
  That is about one third of detected memory.
  Detected memory is the cgroup limit, ``/proc/meminfo``, or the free and inactive pages on macOS.
  It is 1 GB where none can be read.
  A single unit larger than the whole ceiling still runs once the scan is otherwise idle rather than deadlocking.
  A scan that cannot make progress fails loudly instead of hanging.
- **Group-map spill.** Set an explicit non-zero ``bytes`` and each worker's
  aggregation group map spills to sorted temporary runs past that size.
  The default ``0`` keeps the group map purely in memory without spilling,
  while the scan-decode bound above still applies.

``auto_spill()`` is the convenience form: it caps at roughly one third of
available memory, enabling group-map spill at that size. Both are chainable and
available on the Python viewer too. Pick an explicit ``memory_budget`` when an
aggregation's distinct-group count is large enough to want spilling; leave it
unset to rely on the always-on scan-decode default.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>
         using namespace dftracer::utils::trace::views;

         auto df = view
             .memory_budget(2ull * 1024 * 1024 * 1024)   // 2 GiB per worker
             .group_by({GroupKey::cat()})
             .agg({{AggOp::Sum, "dur", "sum_dur"}})
             .collect()
             .get();

         auto spilled = view.auto_spill()
                            .group_by({GroupKey::cat()})
                            .agg({{AggOp::Count, "", "count"}})
                            .collect()
                            .get();

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         tv = TraceViewer("./traces")

         result = (
             tv.memory_budget(2 * 1024**3)   # 2 GiB per worker
               .group_by("cat")
               .agg("sum:dur")
               .collect()                    # -> DataFrame
         )

         spilled = tv.auto_spill().group_by("cat").agg("count").collect()

Collect past the budget
-----------------------

``LazyFrame::collect`` of a streamed plan holds its result parts in memory
until they pass the memory budget. Every later part is written to one spill
file and read back through read-only mappings, so the resident set stays near
the budget plus one part. The returned frame has the same values, nulls and
types as a collect with no budget. A nested column (list, struct, map) stays in
memory. ``NO_SPILL_BUDGET`` never spills.

The spill file is unlinked as soon as it is created, so nothing stays in the
spill directory while the frame lives or after it is freed. The mappings keep
the data readable for as long as any column of the frame is alive.

``DFTRACER_UTILS_SPILL_DIR`` names the directory for every spill file: this
collect file and the run files of a spilling sort, group-by or join. When it is
unset or empty, the writable node-local disk with the most free space is used,
else the system temp directory or ``~/.cache/dftracer-utils/spill``, whichever
is writable and not RAM-backed. A RAM-backed directory is never chosen, since
the spilled data would stay in memory; with nothing else usable the first spill
fails with an error naming the variable. A set directory that cannot be created
or written fails the run with an error that names the directory and the
variable, with no fallback to another directory.

A query also fails when the disk gets full while it spills. The error gives the
reason (such as ``No space left on device``), the directory and what to do: free
space there, or set the variable to a directory with more space. It is the
``NoSpace`` condition in C++, ``DFTU_E_NO_SPACE`` in the C ABI and
``DFTUtilsIOError`` in Python. The query removes its files, so it can run again
in the same process. A spill file that something else cut while a query used it
is an error too, never a result with rows missing.

Set the variable on a fast local disk. On an HPC node ``/tmp`` is often a
tmpfs held in RAM, so spilling there only moves the data from one part of
memory to another and gives no relief.

Which ops stream under a budget
-------------------------------

These rules cover a ``LazyFrame`` plan that runs under ``memory_budget``.

Window functions stream under a budget.
A chunk of the sorted input may end inside a partition, so a partition larger than the budget is fine for these:

- Running sum, product, min, max and forward fill.
- ``row_number``, ``rank``, ``dense_rank``, ``lag``, ``lead``, ``delta`` and ``rate``.
- Row frames and range frames of min, max, count, integer sum, quantile, distinct count and arg min and max.
- Float sums and means of row frames.
- ``sessionize``.

``ntile``, ``percent_rank``, ``cume_dist`` and frames over a whole partition (count, min, max, integer sum) are answered from per-partition figures.
The sort collects these figures while it reads its input.

That covers these functions of a group-by, with or without partition columns:

- ``cumsum``, ``cummax``, ``cummin``, ``cumcount`` and ``cumprod``.
- ``shift``, ``diff``, ``ffill`` and ``bfill``.
- ``rolling_*`` and ``rank``.
- ``head``, ``tail`` and ``nth``.

The simple cumulative functions are one native step.
They are ``cumsum``, ``cummax``, ``cummin``, ``cumprod``, ``cumcount``, ``shift``, ``diff`` and ``ffill`` over numeric columns.
The step is a hash pass in input order when their groups fit the budget.
Otherwise it is a spilled sort by group and back by row.

These frames stream too, from state carried across the cut:

- Frames from the partition start: count, integer sum, min and max over a row or range frame, and float sums, means, variance and standard deviation over a row frame.
- Variance and standard deviation frames.
- Float sums and means over a range frame.
- Collect frames.
- ``first_value``, ``nth_value`` and ``last_value``.

``last_value`` and the shift a variance centers on depend on the sorted order of the whole partition.
A window with more partitions than the figures table holds (an eighth of the budget) has no table.
For these, the sorted stream is written once to a spool (a quarter of the budget in memory, the rest on disk).
The figures of each partition are collected in sorted order.
The window then reads the spool and the figures back in step.
``nth_value`` holds back the ``n - 1`` rows before the row it reads, so a large ``n`` needs that many rows.

A frame that ends at the partition end starts each partition from its figures.
The figures hold every row entered in the window's order.
The frame drops the rows behind it one by one, and keeps at most the rows it reaches back.
This covers count, sum and mean over a row frame or a range frame.
It also covers min, max, variance and standard deviation over a row frame.
The sum, mean, variance and standard deviation over a whole partition come from the figures too.
A variance reads the spool a second time, because the Welford steps start from the shift the first pass ends with.

A min or max to the end needs the best of the rows still ahead.
A variance needs to know whether the rows left are all equal.
So the sorted spool is also read backwards once.
A column per function is written in the morsels of the rows and read back with them.
The chunk keeps those values for the rows the frame reaches back.

A range frame to the end gives the rows whose order value is missing (null or NaN, which sort last) one frame of their own.
The float sum or mean of that frame depends on the order the kernel adds and subtracts in.
So the second pass over the spool replays it once per partition.
A min or max of a text column from the partition start to the row or a few rows after it carries its best value across the cut.
Range and row frames, and running functions, may share a window as long as each stays within the limits below.

Four limits remain.
A window with any other function holds one whole partition in memory.
So a single partition larger than the budget needs that much memory, and with no partition columns that is the whole input.
These cases hold a whole partition:

- A quantile, distinct count, arg min, arg max or collect frame from the partition start or to the partition end.
  Their state or result grows with the partition.
- A min, max, variance, standard deviation or order statistic over a range frame that ends at the partition end.
- A float sum, mean or variance over a range frame from the partition start.
  Rows with a null order value would drop the whole prefix, in float order.
- Running functions that are mixed with ranks, ``lag``, ``lead``, ``delta``, ``rate`` or a frame the kernel answers from the rows around the cut.
  The same holds for running functions that read one column twice (a running sum and a running min of the same column).
  They are continued from one seed row that holds a single value per column.

``nth_value`` holds back ``n - 1`` rows.
A range frame needs one numeric order column.
In a range frame that does not end at the partition end, the rows whose order value is missing sort last.
They are held until their partition ends.
``compare_agg`` over plans whose column types are only known after they run reads the types off the first morsel.
So an empty side gets no ``delta_`` or ``pct_`` columns.

An op that makes more rows than it reads hands them on in morsels that fit a quarter of the budget.
These ops are:

- ``join``: a left morsel that matches many right rows, and the unmatched right rows of a right or outer join.
- ``explode``, ``unpivot`` and ``to_dummies``.
- The results of ``take``, ``group_by_dynamic`` and a ``group_by`` with aggregates that name their own columns.

One input row whose list or matches alone are larger than that share still comes out whole.
``unpivot`` lists each slice of its input by value column, so the order of its rows follows the morsels.
With a budget the slices are smaller.
So the rows of one value column come out in input order but interleaved with the other columns differently.
A cross join keeps a right side that fits a quarter of the budget in memory and spools a larger one.
It joins the spooled side chunk by chunk against each slice of the left.
So the rows of one left slice come out by right chunk, not by left row.

A join whose right side passes the budget is split on the key into partitions on disk.
A partition that one key fills cannot be split.
So its right side is read in blocks that fit the budget, and the whole left partition is probed against each block:

- A left or outer join emits a left row that no block matched once, at the end.
- A semi join emits a matched left row once.
- An anti join emits the rows that no block matched.

A lookup join reads such a partition in blocks too.
It keeps, per key, only its first right row and whether the rows of the key differ.
Then it probes the left partition once.
It gives the error the in-memory join gives.
That per-key state (a row and the key text for each distinct key of the partition) is held in memory.

A nest join packs the keys of such a partition into groups that fit a block.
It joins one group per pass over the right side.
A left row leaves with its list in the pass of its key.
A left row with no match leaves at the end with an empty list.
The list of a row holds its key's right rows in right order, as in memory.
So one key whose rows pass the budget still makes one list that passes it.
Each probe takes as many left rows as the output share allows from what the last probes made.

``asof`` and ``interval`` stream under a budget.
Both plans are sorted by (``by`` keys, time) with the spilling sort and merged.
So the join holds only what the merge is on:

- For ``asof``, the right rows around the current left time (the first and last row of the latest run of equal times).
- For ``interval``, the ranges that are open at the current point.
  They are copied out of their morsels, so a long range does not keep a whole morsel.

The rows come out ordered by (``by``, time) with ties in input order, the order of the eager ops.
They come out in morsels of a quarter of the budget.
The pairs of one point that lies in more ranges than fit that share are cut into several morsels.
A plan with no budget runs under the automatic one.
When a plan's columns are only known after it runs (a ``pivot``, a ``to_dummies``), both plans are collected and the eager op runs.
A range that is open at a point is held in memory whatever the budget.
So ``interval`` over ranges that all contain one point needs that many rows.

Some ops do not follow the budget.
The registry frame ops (``gap_fill``, and a window with no budget) take their input as one frame.
So the whole input and the whole result are in memory at once.

A frame op that has a native lazy op of the same name runs as that op, so it follows the budget.
Such ops are ``unique``, ``sort_by``, ``group_by``, ``join``, ``topk`` and the like.
So do ``filter`` by a mask column (``filter_mask``), ``sort_by_multi_per_col`` (``sort_by_multi``) and ``group_by_dynamic``.

A ``column_op`` runs one morsel at a time when its op gives each row from the same row of its operands.
These are arithmetic, comparison, ``cast``, and the string and date ops.
Under a budget, these also run one morsel at a time:

- ``cumsum``, ``cum_prod``, ``cummax`` and ``cummin`` of an integer column.
- ``ffill``, ``diff`` and ``shift`` (by 0 to 1024 rows) of a numeric column.

The running value or the last rows of the morsel before are carried over.
So the result is the op over the whole column, nulls and wrap-around included.
The same ops over a float column need the whole column, because a float sum depends on its order.
So do ``rolling_*`` and any other sorting, ranking or reducing column op.
A ``with_column`` of a column takes the matching rows of the column one morsel at a time.

Any other registry frame op (``union``, ``concat``, ``gap_fill``) holds its input in memory up to a quarter of the budget.
It maps the rest from a spill file.
The mapped part costs memory only while the op reads it.
An op that needs one contiguous column (a sort, a rank, a running op) copies that column back into memory.
The op also makes its whole result in memory, so such an op holds one column and its whole result.

A ``group_by`` splits a spill part that is too large up to three times.
A part that is still too large with an exact ``quantile`` or ``median`` has the values of these sorted on disk.
So one group may keep more values than the budget.
The sort buffer takes at least 1 MiB, so a budget alone never sends a part to the sort that takes less than that in memory.
Under a hard limit, a part that has no room in memory goes to the sort at any size.
It gives an out-of-memory error when the sort has no room either.
A budget of a few MiB still gives an out-of-memory error for a group of hundreds of MiB, because the sort has no room to merge that many runs.
With other aggregates only, such a part stays in memory, and a group is never split.
``list_sorted`` and ``set_union`` keep every value of a group.
Their result for the group is as large as the group, so the budget cannot bound them.
``distinct`` and ``pct`` keep a sketch of fixed size.
A ``group_by`` with dyn aggregates finalizes each spill part under the dyn column names of all of them.
A plugin node gets the plan's budget, but the host can only ask it for bytes to give back.
It cannot make the node stay under the budget.

Hold a plugin to the budget
---------------------------

The same ceiling reaches a plugin's own state. A registered state
(``dftu_svc_agg``) is spilled by the host through its ``serialize`` pair.
A plugin's fold slice reserves its bytes through the memory service
(``DFTU_SVC_MEMORY``, ``Host::memory()``) instead:

- ``reserve`` opens a reservation in the pool of the plugin, which is named
  after it, so the reserved bytes show in the pool gauges. The slice calls
  ``try_grow`` as its state grows and ``shrink`` or ``release`` as it
  shrinks.
- ``try_grow`` that would pass the scan's budget, or the budget of the
  process, returns ``DFTU_E_NO_MEMORY`` with a message and leaves the
  reservation as it was; the step or merge that returns it fails the scan.
- A reclaimer set with ``set_reclaimer`` is called first, once, with the
  number of bytes missing. It frees what it can (writes a part out, compacts,
  drops a cache) and returns the bytes freed, and the grow then goes through
  when that made room. The reclaimer runs on the thread that called
  ``try_grow``, so it needs no lock of its own against the slice. It is also
  called after a step or a merge when another holder of the process budget
  asked for bytes and the plugin's pool was asked to give some back.
- The scan's budget is one budget for all the reservations of a plugin
  together.

A slice that reserves and sets no reclaimer is refused at the budget.

A provider's cursor and a plan node's cursor reserve the same way.
The host that a provider's ``scan`` or a node's ``open`` receives serves the memory service.
It charges the reservations to the pool of the plugin.
It runs a cursor's reclaimers between two of its ``next()`` calls when another holder of the process budget asked the pool for bytes. A reservation a cursor leaves when
it is destroyed is released and logged.

Check a footprint before you run
--------------------------------

``memory_budget_advice`` judges a required byte footprint against available
memory (auto-detected and cgroup-aware when you pass ``0`` or omit it). It
returns whether the footprint fits, the peak it expects, and how many nodes
would spread that peak under the available limit.

.. code-block:: python

   from dftracer.utils.runtime import memory_budget_advice

   advice = memory_budget_advice(required_bytes=40 * 1024**3)
   if not advice.fits:
       print(advice.warning)
       print("spread across", advice.suggested_nodes, "nodes")

The Python function returns a frozen ``MemoryBudgetAdvice``.
Its fields are:

- ``fits``: the peak is within the available memory.
- ``required_bytes``: what you passed.
- ``peak_bytes``: required times a peak factor.
- ``available_bytes``: what it judged against.
- ``suggested_nodes``: how many nodes would spread the peak.
- ``warning``: a ready message, empty when it fits.

Count your own allocations
--------------------------

``memory::Pool`` (in ``dftracer/utils/memory/pool.h``) is one node of the pool
tree that the budget counts. Open a child of ``memory::root_pool()`` with
``child(name, kind, limits)``. ``limits.bytes`` caps the **reservations** of the
pool and of the pools below it. It does not cap single allocations: blocks
that a ``PoolAllocator`` hands out are counted in ``live()`` and ``peak()``
but never refused.

So reserve first. ``try_reserve(bytes)`` returns a ``memory::Reservation``. It
is empty when this pool or a pool above it has no room, and then you skip the
work or wait. The reservation gives its bytes back when it is destroyed or when
you call ``release()``. It must not outlive its pool. Close each child handle
before its parent. When the pool table is full the handle is empty and
``status()`` says why.

.. code-block:: cpp

   #include <dftracer/utils/dstd/vector.h>
   #include <dftracer/utils/memory/allocator.h>
   #include <dftracer/utils/memory/pool.h>

   #include <cstdio>

   using namespace dftracer::utils;

   memory::PoolHandle handle = memory::root_pool().child(
       "my scan", memory::PoolKind::Scratch, {64ull * 1024 * 1024});
   if (!handle) return;  // handle.status() is the reason

   constexpr std::size_t N = 1'000'000;
   memory::Reservation room = handle->try_reserve(N * sizeof(int));
   if (!room) return;  // no room: skip the work or wait

   {
       dstd::PoolVector<int> values{memory::PoolAllocator<int>(*handle)};
       values.resize(N);
       std::printf("live=%zu\n", handle->live());  // at least 4 MB; peak() records it
   }
   room.release();
   // handle->live() is 0 again. handle->peak() is the largest live() a read saw.

What the budget counts
----------------------

The budget bounds the memory dftracer-utils tracks, not the resident memory of the whole process.
It counts the blocks of its own allocator, including the state of zlib-ng, zstd and libdeflate, and the bytes each scan, file and spill reserves.
It does not count the program and its libraries, the thread stacks, the partly used pages each thread's heap keeps, or the up to 64 MiB of freed pages the allocator keeps for reuse.
In our measurements an index build used up to about 60 MB more than a 256 MB budget, and up to about 160 MB more than a 128 MB budget.
DuckDB, Velox and Trino treat their memory limits the same way.

To hold the whole process under a hard limit, run it in a job or a cgroup with that limit, and set the budget well below it, for example at three quarters of the limit.

See also
--------

- :doc:`../../api/trace_viewer` for the viewer whose builder ``memory_budget`` tunes.
- :doc:`../scale/distributed-aggregation` to spread a job across ``suggested_nodes`` with the MPI
  binaries.
