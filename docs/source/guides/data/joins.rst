:description: Hash-join two frames on one or more key columns: inner, left, right, outer, semi, anti, cross, lookup and nest joins, eager or lazy, from C++, C and Python.

Join frames
===========

Combine two frames row-wise on a shared key: line up a per-file summary against a
baseline, attach resolved names to an aggregate, or intersect two result sets.
The join is a hash join keyed by name: ``on`` names the key column(s) both
frames carry, or ``left_on`` / ``right_on`` name each side's keys when they
differ. Keys compare exactly, each pair must share a type, and a null key never
matches (SQL semantics). ``string`` and ``large_string`` count as one type here,
and so do ``binary`` and ``large_binary``.

The output is the left frame's columns, then the right frame's, except a right
key that shares its left key's name (emitted once, in the type of the left key).
Any other right column whose
name collides with a left column gets a suffix (``_right`` by default). Matched
rows keep the left frame's order; ``right`` / ``outer`` append the unmatched
right rows at the end. ``semi`` / ``anti`` return the left frame's columns only,
one row per left row with / without a match. ``cross`` pairs every left row with
every right row and takes no keys.

``lookup`` and ``nest`` keep every left row exactly once, in order, which suits
attaching a small reference table to a large stream:

- ``lookup`` adds the right frame's columns, except its keys, from the matching
  right row, null when none. Right rows that share a key must hold equal
  values, else the join fails naming the key and the column. A right column
  named like a left column fills it, and a left row that already holds a value
  there fails the join.
- ``nest`` adds one list column, named by ``suffix``, holding every matching
  right row as a struct of all its columns, empty when none.

Both compare keys by value rather than exactly.
Integers equal floats of the same value (``1 == 1.0``).
Strings compare by their bytes and never equal a number (``"1" != 1``).
The key pair need not share a type.

Join two DataFrames
-------------------

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/dataframe.h>
         using dftracer::utils::dataframe::DataFrame;
         using dftracer::utils::dataframe::JoinHow;

         // Each join gives dstd::Result<DataFrame>.
         auto joined = left.join(right, {"fid"});                          // inner
         auto lj = left.join(right, {"pid", "tid"}, JoinHow::Left);
         auto keyed = left.join(right, {"k"}, {"rk"}, JoinHow::Outer, "_r");

      ``JoinHow`` is ``Inner``, ``Left``, ``Right``, ``Outer``, ``Semi``, ``Anti``,
      ``Cross``, ``Lookup`` or ``Nest``. An absent key is a ``NotFound`` error; an empty or
      uneven key list, or a key type mismatch, is an ``InvalidArgument`` error.

   .. tab-item:: Python

      .. code-block:: python

         joined = df.join(other, on="fid")                       # inner
         joined = df.join(other, on=["pid", "tid"], how="left")
         joined = df.join(other, left_on="k", right_on="rk", how="outer", suffix="_r")
         joined = df.merge(other, how="left", on="fid")          # pandas order

      ``on`` is the shared key column name(s), or an int count of this frame's
      leading columns. ``how`` is ``inner`` / ``left`` / ``right`` / ``outer``
      (``full`` is an alias) / ``semi`` / ``anti`` / ``cross`` / ``lookup`` /
      ``nest``. ``merge`` is the
      pandas spelling of the same call (``right`` first, then ``how``); only the
      right side's colliding columns are suffixed. A missing key column raises
      ``KeyError``. ``nulls_equal=True`` matches null keys (see "Null keys").

   .. tab-item:: C

      .. code-block:: c

         const char* on[] = {"fid"};
         dftu_dataframe* joined =
             dftu_dataframe_join(left, right, on, on, 1, DFTU_JOIN_INNER, NULL, 0);

      ``dftu_dataframe_join`` returns NULL on an absent key, a key type mismatch,
      an empty key list for a keyed join, an unknown ``dftu_join_how``, or a
      nonzero last argument (``nulls_equal``) with a cross, lookup or nest
      join. The same op is registered as ``dftu.frame.join`` (two frame
      operands, then the two key lists, the join kind, the suffix and
      ``nulls_equal``).

Null keys
---------

A null key never matches another null key.
That is the SQL rule, and it is the
default for every kind and for the lazy join.
Pandas matches them, so a pandas
``merge`` over keys with nulls gives more rows than this join does.

Pass ``nulls_equal`` to match them.
A null key cell then matches another null key
cell in the same key column, so ``(x, null)`` matches ``(x, null)`` and never
``(x, 1)``.
A null key cell never matches a value.
It applies to the inner, left, right, outer, semi and anti kinds, eager and lazy.
It also applies to a join that spills to disk.
It is refused for cross, lookup and nest.
Every null row on one side matches
every null row on the other, so a frame with many null keys on both sides
returns their product.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         DataFrame like_pandas =
             left.join(right, {"k"}, JoinHow::Inner, "_right", /*nulls_equal=*/true);

   .. tab-item:: Python

      .. code-block:: python

         like_pandas = left.merge(right, on="k", nulls_equal=True)
         lazy = left.lazy().join(right.lazy(), on="k", nulls_equal=True).collect()

   .. tab-item:: C

      .. code-block:: c

         dftu_dataframe* like_pandas =
             dftu_dataframe_join(left, right, on, on, 1, DFTU_JOIN_INNER, NULL, 1);

A join that matches nulls is run by the host.
It is not offered to a source's join pushdown.
The build keys do not narrow the left scan, because they leave out
their nulls, which a left null key must still reach.

Join on row labels (pandas)
---------------------------

A ``DataFrame.join`` with no ``on``, ``left_on`` or ``right_on`` is the pandas join on the row index.
It matches the row labels of both frames, all levels of a MultiIndex.
A frame with no index uses its row positions.
A keyless ``how="cross"`` is still the cross join.

``how`` is ``"left"`` by default.
It can also be:

- ``"right"``
- ``"inner"``
- ``"outer"``
- ``"full"`` (the same as ``"outer"``)

The result keeps the joined index.
Its names are the left frame's, and the right frame's for ``how="right"``.
When one frame has several levels and the level names differ, the levels are matched by name, not by position.
Names that no level shares raise ``ValueError``.
The result levels are the left frame's levels, then the right frame's levels that are not shared.
For ``how="right"`` the right frame's levels come first.

A frame with one level against a frame with several walks the several-level frame in its own order.
It drops the unmatched rows of the one-level frame, as pandas does.
Equal labels expand many-to-many, so a label that repeats on both sides gives every pair of rows.
Equal labels of different number types match by value, and the index takes the common type.
``how="outer"`` sorts the rows by label, even when the labels are equal.
The left frame's columns come first, then the right frame's.

A column name on both sides needs ``suffixes``.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Case
     - Rule
   * - ``suffixes=(left, right)``
     - Added to the names that both frames have.
   * - Default ``("", "")``
     - A repeated name raises ``ValueError``, as in pandas.
   * - A side that is ``None`` or empty
     - Keeps its names.
   * - A repeated name
     - At least one side must have a suffix.
   * - A name that only one frame has
     - Never gets a suffix.
   * - The wrong keyword
     - ``suffixes`` is only for a join on row labels, and ``suffix`` is only for a keyed join.
       Passing the wrong one raises ``TypeError``.
   * - A keyed join
     - Keeps its defaults, ``how="inner"`` and ``suffix="_right"``.

``merge`` takes ``left_index`` and ``right_index`` for the same job.
With both set, it is the join on row labels, with the ``merge`` suffixes (``("_x", "_y")`` by default).
With one set, the row labels of that frame are matched against the key columns of the other frame.
Use ``left_index=True, right_on=...`` or ``left_on=..., right_index=True``.

The result takes the index of the frame that gives the key columns.
A row with no match in that frame has a null label.
When the frame whose index is the key has several levels, such a row gets the last label of the frame that gives the key columns instead, as pandas does.
A key column holds the key of the side that has the row.
A combination that pandas refuses raises ``ValueError``, such as ``left_index`` with ``left_on``.
Passing ``nulls_equal`` with ``left_index`` or ``right_index`` raises ``TypeError``, because row labels always match.

.. code-block:: python

   joined = left.join(right, how="inner", suffixes=("_l", "_r"))
   same = left.merge(right, how="inner", left_index=True, right_index=True)
   mixed = left.merge(right, left_index=True, right_on="fid")

``LazyFrame.join`` stays keyed, as in Polars.
It has no row labels to join on.

Join lazily
-----------

``LazyFrame::join`` takes another ``LazyFrame`` as the right side.
When the plan runs, the right plan is collected in full.
This is the hash build side, bounded by the right row count.
The left plan streams through it morsel by morsel.
Inner, left, semi, anti, cross, lookup and nest hold no left state.
Right and outer add one match bit per right row.
When both plans read the same trace files, one
pass over the files feeds both sides.
The join is an optimizer barrier, so no filter or projection
moves across it.

Once the build side is in hand, an inner, right or semi join narrows the
left scan to the keys it will keep.
The set of build keys (or their range, for a large numeric key) goes up the left chain as a ``Cursor::narrow``
offer.
It passes through the streaming ops between (filter, select, with_column,
rename, sort, drop_nulls, with_row_index, a plugin node that forwards it)
to the source.
A trace scan turns it into an index prune of the chunks not
yet read.
Any source may ignore it.
The offer is advisory.
The join still probes every row the source yields, so honouring it only changes how much
is read, never the result.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         LazyFrame plan = left.lazy().join(right.lazy(), {"fid"}, JoinHow::Left);
         dstd::Result<DataFrame> out = co_await plan.collect();

   .. tab-item:: Python

      .. code-block:: python

         out = left.lazy().join(right.lazy(), on="fid", how="left").collect()

   .. tab-item:: C

      .. code-block:: c

         dftu_lazyframe* plan =
             dftu_lazyframe_join(left_lf, right_lf, on, on, 1, DFTU_JOIN_LEFT, NULL, 0);

      Registered as ``dftu.lazy.join``, so a plugin reaches it through
      ``OwnedLazyFrame::join`` as well.

Join two aggregated trace queries
---------------------------------

When both sides are trace queries with the same ``group_by``/``agg``, join their
aggregated results directly. Each side runs its own pruned scan, then the two
result frames equi-join on the shared group key.

.. tab-set::

   .. tab-item:: C++

      ``View`` has no aggregated-join terminal of its own; call ``.lazy()`` on
      each aggregated view and join the resulting ``LazyFrame``\ s directly, as
      above, naming the shared group key.

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         View base = View::from_file(dstd::Path("baseline.pfw.gz"))
                         .group_by({GroupKey::cat()})
                         .agg({{AggOp::Count, "", "n"}});
         View vary = View::from_file(dstd::Path("variant.pfw.gz"))
                         .group_by({GroupKey::cat()})
                         .agg({{AggOp::Count, "", "n"}});

         LazyFrame plan = base.lazy().join(vary.lazy(), {"cat"}, JoinHow::Outer);
         DataFrame joined = plan.collect().get();

   .. tab-item:: Python

      ``TraceViewer`` is a ``LazyFrame``, so ``join`` is the lazy join above:
      name the key with ``on``; a clashing right-side column gets the
      ``_right`` suffix. When both sides read the same trace, the join shares
      one scan.

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         base = TraceViewer("baseline.pfw.gz").group_by("cat").agg("count")
         vary = TraceViewer("variant.pfw.gz").group_by("cat").agg("count")

         joined = base.join(vary, on="cat", how="inner").collect()
         # columns: cat, count, count_right

For a ready-made baseline-vs-variant delta on top of this join, see
:doc:`../analysis/comparison`.

Temporal and interval joins (Python)
-------------------------------------

An equi-join cannot express some time-based matches.
Examples are "attach the latest known state as of this event" and "which interval does this point fall in".
For these, ``DataFrame`` carries two more native joins, ``asof`` and ``interval``.
Both take another ``DataFrame`` and return a ``DataFrame`` (no pyarrow), referencing
columns by name:

.. code-block:: python

   # Nearest-by-time match, within an optional equi-key partition.
   matched = left.asof(right, on="ts", by="pid",
                       direction="backward", tolerance=1_000_000)

   # Point-in-range match: left's `point` against right's closed [lo, hi].
   spans = events.interval(phases, point="ts", lo="start", hi="end", by="pid")

``asof`` matches each left row to the nearest right row by the time column
``on``.
``direction`` is ``backward``, ``forward`` or ``nearest``.
``tolerance``, an int or float in the units of ``on``, bounds the allowed distance.
Unmatched left rows get null right values.

``interval`` matches each left row's ``point`` to every right row whose closed
span ``[lo, hi]`` contains it, one output row per match.
``outer=True`` also emits an unmatched left row once with null right values.
Neither is the same op as the equi-join above.

See also
--------

- :doc:`dataframe` for the other frame ops (project, filter, sort, reshape) and
  the generated ``asof`` / ``interval`` / ``window`` reference.
- :doc:`time-windows` for window functions and time-grid gap filling.
- :doc:`../analysis/aggregation` for building the aggregated views you join.
- :doc:`../../cpp_api/dataframe` for the full member and C ABI reference.
