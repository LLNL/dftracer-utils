:description: Get and operate on a DataFrame: build or import one, then project, filter, sort, join, and reshape it inside the native SIMD engine.

Work with DataFrames
=====================

A ``DataFrame`` is a named, ordered set of typed ``Series`` from a
:doc:`TraceViewer <../../api/trace_viewer>` query or imported data.
Every operator on this page returns a new frame or column without mutating in
place and stays inside the native SIMD engine.
Arrow, pandas, NumPy, and polars are conversions at the edge, not the working
representation.
For column-level ops and expressions see :doc:`series`, and for engine internals
see :doc:`../../concepts/columnar-engine`.

Trace inputs are gzip-compressed ``.pfw.gz`` files; plain ``.pfw`` is not
supported.

Get a DataFrame
----------------

From a query, via :doc:`TraceViewer <../../api/trace_viewer>`:

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         df = TraceViewer("traces/").group_by("cat").agg("count", "sum:dur").collect()

   .. tab-item:: C++

      The C++ trace-query entry point is ``View``
      (``dftracer/utils/trace/views/view.h``); group keys are ``GroupKey`` and
      aggregates are ``AggSpec``. ``collect()`` is a coroutine, and ``.get()``
      drives it to completion for a non-coroutine caller.

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>
         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                       .group_by({GroupKey::cat()})
                       .agg({{AggOp::Count, "", "count"},
                             {AggOp::Sum, "dur", "sum_dur"}})
                       .collect()   // -> coro::CoroTask<DataFrame>
                       .get();

      See :doc:`../analysis/aggregation` for the full group-key and aggregate
      vocabulary.

From data you already have, in Python:

.. code-block:: python

   from dftracer.utils import DataFrame

   df = DataFrame.from_pandas(pandas_df)
   df = DataFrame.from_arrow(pyarrow_table)
   df = DataFrame.from_polars(polars_df)
   df = DataFrame.from_parquet("data.parquet", columns=["dur", "cat"])  # a file or a Dask directory
   df = DataFrame.from_dict({"cat": ["POSIX", "STDIO"], "dur": [12, 34]})
   df = DataFrame.from_numpy(arr, columns=["a", "b"])  # 2-D array or {name: 1-D array}

In C++, build a frame from ``Series`` you already hold:

.. code-block:: cpp

   #include <dftracer/utils/dataframe/dataframe.h>

   using namespace dftracer::utils::dataframe;

   DataFrame df{{"cat", "dur"}, {std::move(cat_series), std::move(dur_series)}};

There is also a flat C ABI (``dftu_dataframe_*`` in
``dftracer/utils/dataframe/c_api.h``) for building and operating on frames from a
foreign language or a plugin; see :doc:`../../cpp_api/dataframe`.

Project columns
----------------

Pick, rename, or add columns without touching rows.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         narrow = df.select("cat", "count")
         renamed = df.rename({"count": "n"})
         extended = df.with_column("avg_dur", (df["sum_dur"] / df["count"]))
         with_lit = df.with_columns(z=1)           # or z=lit(1); empty column on empty frame
         casted = df.astype({"count": "float64"})  # one dtype casts all columns
         ordered = df.sort_index(axis=1)           # sort columns by name

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/field.h>
         using namespace dftracer::utils::dataframe::field;

         DataFrame narrow = df.select({"cat", "count"});
         DataFrame renamed = df.rename({"cat", "n"});  // positional: one new name per column

         // A derived column, name-based, via the unified F (resolves names ->
         // columns and runs on the SIMD engine):
         Series avg_dur = (F("sum_dur") / F("count")).apply(df);
         DataFrame extended = df.with_column("avg_dur", avg_dur).value();
         // Or eager per-column arithmetic when you already hold the Series:
         Series avg2 = df.column("sum_dur") / df.column("count");

``rename`` in C++ takes the full positional list of new names (one per existing
column, in order); the Python wrapper takes a ``{old: new}`` mapping.

For evaluating several derived columns in one compiled pass, the index-based
``col(i)`` API with ``eval_many`` (``<dftracer/utils/dataframe/expr.h>``)
computes shared subexpressions once.
The name-based ``F`` covers the common single-column case.

``df.with_columns(z=1)`` and ``z=lit(1)`` add a column matching the frame's row
count.
``df.astype(dtype)`` casts every column when given one dtype, or only named
columns when given a mapping, raising ``TypeError`` with the column name and
both types on failure.
``DataFrame.sort_index(axis=1)`` orders the columns by name.

Column and string expressions
-----------------------------

Evaluate expression column ops via ``df.apply(expr)`` eagerly or as a
``dftu.frame.column_op`` step in a lazy plan.
Supported column ops include ``col("x").cum_sum()``, ``.shift(1)``,
``.rolling_mean(3)``, ``.rank()``, ``.forward_fill()``, ``.sort()``,
``.str.pad_start(5, "0")``, ``.dt.hour()``, and ``.dt.strftime("%F %T")``.
Each accepts ``.over("k")`` for the group-wise form.

``Series.str`` methods also have expression forms on ``col("s")`` for
``with_columns``, ``filter``, and lazy plans.

.. list-table:: Expression string methods on ``col("s")``
   :header-rows: 1

   * - Group
     - Methods
   * - Case
     - ``capitalize()``, ``title()``, ``swapcase()``, ``casefold()``
   * - Predicates
     - ``isalnum()``, ``isalpha()``, ``isdecimal()``, ``isdigit()``, ``islower()``, ``isnumeric()``, ``isspace()``, ``istitle()``, ``isupper()``
   * - Pad and trim
     - ``zfill(w)``, ``pad(w, side, fill)``, ``pad_start(w, fill)``, ``pad_end(w, fill)``, ``ljust(w, fill)``, ``rjust(w, fill)``, ``center(w, fill)``, ``removeprefix(p)``, ``removesuffix(p)``, ``repeat(n)``, ``slice_replace(start, stop, repl)``
   * - Split and search
     - ``split(sep)``, ``rsplit(sep)``, ``partition(sep)``, ``rpartition(sep)``, ``rfind(sub)``, ``index(sub)``, ``rindex(sub)``, ``get(i)``, ``cat(other, sep)``
   * - Regex
     - ``findall(re)`` (returns ``list<string>`` for ``.get(i)`` and ``.join(sep)``), ``extract(re, group)``, ``regex_replace(re, to)`` (supports ``$n``, ``${n}``, ``${name}``, ``$$``), ``match(re)``

Values, nulls, and types match the eager ``Series.str`` methods.
Case forms leave non-ASCII bytes unchanged, and character-class predicates fail
on non-ASCII bytes.
``get_dummies`` raises ``NotImplementedError``; use ``Series.str.get_dummies``.
``cat()`` with no ``other`` raises because whole-column join is an aggregate;
use ``Series.str.cat``.
``count(pat)`` keeps the aggregate ``count()`` name; use ``Series.str.count``.

Behaviour of the string ops:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Rule
   * - ``index``, ``rindex``
     - Raise ``ValueError`` when a row lacks the substring.
   * - ``get`` with a negative index
     - Requires a list column.
   * - ``rsplit``
     - Scans from the left like ``split``.
       An overlapping separator such as ``--`` in ``a---b`` splits from the left rather than from the right.
   * - ``startswith``, ``endswith``, ``len``, ``to_lowercase``, ``to_uppercase``, ``strip_chars``
     - The existing expression names stay unchanged.
   * - A bool
     - Spells ``true`` or ``false`` in ``col("b").cast("string")``.
       ``.capitalize()`` gives ``True`` and ``False`` as ``astype`` does.

Select rows
------------

Filter, take the top/bottom rows, sort, sample, or slice.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         posix = df.filter(df["cat"].str_eq("POSIX"))
         worst = df.sort_by("sum_dur", descending=True).head(10)
         top10 = df.topk("sum_dur", 10)             # equivalent to sort_by + head, one pass
         first_page = df.slice(0, 100)
         some = df.sample(50, seed=0)

   .. tab-item:: C++

      .. code-block:: cpp

         DataFrame posix = df.filter(df.column("cat").str_eq("POSIX"));
         DataFrame worst = df.sort_by("sum_dur", /*descending=*/true).head(10);
         DataFrame top10 = df.topk("sum_dur", 10);
         DataFrame first_page = df.slice(0, 100);
         DataFrame some = df.sample(50, /*seed=*/0);

``filter`` takes a boolean mask ``Series`` the same length as the frame, usually
the output of a comparison or string predicate on one of its columns.
``filter_mask(series)``, ``tail(n)``, ``reverse()``, ``take(indices)``, and
``with_row_index("i")`` are also available.
Multi-key sort is ``sort_by_multi(names, descending=false)``.

Reshape
--------

Drop or fill nulls, deduplicate, or change the frame's shape.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         clean = df.drop_nulls()                     # also drop_nans()
         filled = df.fill_null(0)                    # also fill_nan(0)
         distinct = df.unique()                      # drop_duplicates() skips the index columns
         dup_mask = df.is_duplicated()                # also is_unique(); a Series
         long = df.unpivot(id_vars=["cat"], value_vars=["p50", "p99"])  # melt() is an alias
         rows = df.explode("args")                    # a List column, one row per element
         flat = df.unnest("args", keep_empty=True)    # list<struct> -> one column per field
         onehot = df.to_dummies("cat")
         wide = df.pivot(index="ts", columns="cat", values="dur", agg="sum")

   .. tab-item:: C++

      .. code-block:: cpp

         DataFrame clean = df.drop_nulls();
         DataFrame filled = df.fill_null(0);  // natural values, no dftu_scalar
         DataFrame distinct = df.unique();
         Series dup_mask = df.is_duplicated();  // also is_unique()
         DataFrame long_df = df.unpivot({"cat"}, {"p50", "p99"});  // melt() is an alias
         DataFrame rows = df.explode("args");
         DataFrame flat = df.unnest("args", /*keep_empty=*/true);
         DataFrame onehot = df.to_dummies("cat");
         DataFrame wide = df.pivot("ts", "cat", "dur", Agg::Sum);

In C (``#include <dftracer/utils/dataframe/c_api.h>``), the reshape calls are:

.. code-block:: c

   dftu_dataframe* wide = dftu_dataframe_pivot(df, "ts", "cat", "dur", "sum");
   const char* ids[] = {"cat"};
   const char* vals[] = {"p50", "p99"};
   dftu_dataframe* long_df = dftu_dataframe_unpivot(df, ids, 1, vals, 2);
   dftu_dataframe* rows = dftu_dataframe_explode(df, "args");
   dftu_dataframe* flat = dftu_dataframe_unnest(df, "args", /*keep_empty=*/1);
   dftu_dataframe* onehot = dftu_dataframe_to_dummies(df, "cat");

``pivot`` turns distinct ``index`` values into sorted rows and distinct pivot
values into sorted columns, aggregating ``values`` per cell.
Its ``agg`` collision reducer is one of ``first``, ``last``, ``sum``, ``min``,
``max``, or ``mean`` (which yields ``Float64``) and defaults to ``"first"``.
In C++ it takes either the string or an ``Agg`` enumerator.

Reshape ops:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Call
     - Rule
   * - ``unpivot``
     - Stacks ``value_vars`` into ``variable`` and ``value`` columns (``num_rows * len(value_vars)`` rows).
       Mixed numeric ``value_vars`` are cast to ``Float64`` if any is float, else ``Int64``.
   * - ``explode``
     - Expands a ``List`` column into rows.
       An empty or null list becomes one null row.
   * - ``unnest``
     - Flattens ``list<struct<...>>`` fields into columns.
       Keeps empty or null lists when ``keep_empty`` is set.
   * - ``to_dummies``
     - Replaces a column with sorted ``Int8`` indicator columns named ``<column>_<value>``.
   * - ``is_duplicated``, ``is_unique``
     - Hash the whole row and return a boolean mask the length of the frame.

Summarize
----------

Aggregate by group, over time windows, or describe every column at once.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         by_cat = df.group_by("cat", "count", "sum:dur")
         windows = df.group_by_dynamic("ts", every=1_000_000, period=0,
                                        aggs=["count", "mean:dur"])
         stats = df.describe()
         nulls = df.null_count()

   .. tab-item:: C++

      .. code-block:: cpp

         DataFrame by_cat = df.group_by("cat", {{Agg::Sum, "dur", "sum_dur"},
                                                {Agg::Count, "", "count"}});
         DataFrame windows = df.group_by_dynamic("ts", /*every=*/1'000'000,
                                                  /*period=*/0, aggs);
         DataFrame stats = df.describe();
         DataFrame nulls = df.null_count();

``group_by_dynamic`` windows are tumbling/sliding over an ascending Int64 time
column: they start at the first timestamp floored to a multiple of ``every``,
stride by ``every``, and each covers ``[start, start + period)``; ``period <=
0`` means "same as ``every``" (tumbling).
See :doc:`time-windows` for ``window``, ``gap_fill``, and ``interval``.

``GroupAgg`` in C++ is ``{op, column, out}`` where ``op`` is an ``Agg`` enumerator covering every ``DFTU_AGG_*`` op.
This includes:

- ``Agg::Count``, ``Agg::Sum``, ``Agg::Min``, ``Agg::Max``, ``Agg::Mean`` and ``Agg::Prod``
- exact ``Agg::Quantile`` for ``median`` and ``quantile``
- higher moments, regression, bitwise and occupancy
- ``Agg::Udaf`` (see :doc:`../../cpp_api/dataframe`)

``Agg::Count`` ignores the column.

Group-wise transforms are covered in :doc:`pandas-index`.
These are ``cumsum``, ``cumprod``, ``shift``, ``rank``, ``ffill``, ``bfill``, ``rolling``, ``ewm``, ``take``, ``sample`` and ``resample``.

Relational
-----------

Hash-join two frames on one or more key columns by name.
See :doc:`joins` for join kinds, ``join_asof`` / ``asof``, ``concat`` /
``vstack``, ``hstack``, output column naming, and joining aggregated queries.

.. tab-set::

   .. tab-item:: C++

      .. code-block:: cpp

         using dftracer::utils::dataframe::JoinHow;

         DataFrame joined = df.join(other, {"fid"}, JoinHow::Inner);

   .. tab-item:: Python

      .. code-block:: python

         # how is inner/left/right/outer/semi/anti/cross.
         joined = df.join(other, on="fid", how="inner")

To hash-partition a frame's rows into ``n_parts`` buckets by one or more key
columns for a distributed ``group_by`` or join:

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         parts = df.hash_partition(["pid"], n_parts=4)  # list[DataFrame]

   .. tab-item:: C++

      ``hash_partition`` lives in ``src/dftracer/utils/dataframe/batch_ops.h``,
      an in-tree header (not installed under ``include/``); it is reachable from
      code built inside this repository, not from an external consumer linking
      only against the installed public headers.

      .. code-block:: cpp

         #include <dftracer/utils/dataframe/batch_ops.h>

         std::vector<DataFrame> parts = hash_partition(df, {"pid"}, 4);

``keys`` may be one or more column names.
The same key always lands in the same part across calls, so parts from two
frames partitioned on the same keys and part count can be joined or grouped
locally.

Convert out (only at the edge)
--------------------------------

.. code-block:: python

   df.to_arrow()             # pyarrow.Table (zero-copy; text from_arrow read as string is copied back)
   df.to_pandas()            # pandas DataFrame (NumPy dtypes, nullable dtypes for nulls: a copy)
   df.to_pandas(arrow=True)  # pandas DataFrame over Arrow buffers (no copy)
   df.to_polars()            # polars DataFrame (numbers shared, strings copied)

Every conversion is at the edge: everything above this line stays inside the
SIMD engine, and the round trip through Arrow only happens when you ask for it.

See also
---------

- :doc:`lazyframe` for deferred plans, pushdown, and streaming under a memory
  budget.
- :doc:`pandas-index` for the index, ``loc`` / ``iloc``, levels, and group-by
  functions.
- :doc:`pandas-polars` for ``reindex``, ``align``, time on the index,
  ``replace``, and ``eval``.
- :doc:`../../reference/pandas-polars-names` for the pandas and polars
  spellings.
- :doc:`../../concepts/columnar-engine` for encodings, SIMD kernels, and the
  Arrow bridge.
