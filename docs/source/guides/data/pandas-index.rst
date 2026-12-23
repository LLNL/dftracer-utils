:description: Use the row index, loc, iloc, levels and time on the index of a DataFrame and Series, with pandas muscle memory on the SIMD engine.

Use the index, loc and iloc
===========================

The index of a frame is a list of named columns, not a separate object. This page covers set_index, loc and iloc, levels and label lookup. Reindex and time on the index are in :doc:`pandas-polars`, and the name table is in :ref:`pandas-polars-names`.

The index is a named column
-----------------------------

A frame holds its row index as a list of column names, ``index_names()``, next to its columns.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Call
     - Rule
   * - ``set_index("ts")``
     - Records the column name.
       The column stays a column.
   * - ``reset_index``
     - Forgets the name.
   * - ``loc``
     - Filters by the value of that column.
   * - ``iloc``
     - Filters by position.
   * - ``set_index`` over several columns
     - Records them all (``loc[(a, b)]`` filters on both).
   * - A frame with no index
     - Is the positional ``RangeIndex``: nothing is stored.

Slicing follows pandas.
``iloc[1:3]`` is two rows, and ``loc[1:3]`` is inclusive.

The names travel with the frame.
Every frame op has one rule, in ``frame_op_index_rules.def``.

- A row filter, sort, slice, ``take``, ``head``, ``unique``, ``select``, ``with_columns`` and ``explode`` keep the names whose columns are still there.
- ``rename`` follows the renamed columns.
- ``group_by``, ``group_by_dynamic`` and ``pivot`` index the result by their key, time columns when the input was indexed.
- ``join`` keeps the left key names when both sides are indexed on exactly their join keys.
- ``concat`` and ``union`` keep the shared names when every input has the same ones.
- ``describe``, ``reduce``, ``with_row_index``, ``unpivot`` and the like give no index.
  The pandas ``melt`` gives a ``RangeIndex``.

A lazy plan applies the same rules, so ``collect()`` has the index the eager op gives.
An unindexed frame stays unindexed under every rule.

``DataFrame.join`` with no key is the pandas join on the row labels, and ``merge`` takes ``left_index`` and ``right_index``.
See :doc:`joins` for the suffixes and the result index.
``LazyFrame.join`` stays keyed, as in Polars.

``select`` keeps the index names whose columns it keeps: ``select("k", "v")`` on
a frame indexed by ``k`` and ``j`` keeps ``k`` as the index and drops ``j`` from
the names. The index follows the rule of each op, never "all or nothing".

The pandas names show a frame with an index as pandas does.
They leave out the index columns:

- ``columns``, ``dtypes``, ``shape``, ``keys()``, ``items()`` and ``to_numpy()``
- ``df[list]``
- the reducers (``sum``, ``mean``, ...)

``loc`` and ``iloc`` count positions without the index columns.
``df[["k"]]`` on an index column is a ``KeyError``.

The Polars names see every column, because the column is still there.
``schema``, ``width``, ``select``, ``filter``, ``with_columns``, ``group_by``, ``col("k")`` and ``df["k"]`` still name an index column.
``"k" in df`` still sees an index column too, because the Polars names need it.

A frame with no index lists every column, as before.
A ``LazyFrame`` lists every column of its plan in ``columns``.
Its ``collect()`` result follows these rules.

A plan over a trace scan can return columns that its schema does not declare.
``drop_duplicates()`` compares every column except the index columns, those columns included.
``set_index``, ``reset_index`` and ``reset_index(drop=True)`` keep them, and ``reset_index`` puts the index columns first, as the eager frame does.
These steps still stream.

A plan that waits for its data to name its columns (after ``pivot``, ``to_dummies`` or ``describe``) takes the arguments of its steps (``loc``, ``iloc``, ``filter``, ``set_index``, ``group_by``, ``asof`` and the others) of plain types only: ``str``, ``int``, ``float``, ``bool``, ``None``, ``bytes``, a slice, a list or tuple of them, a dict with ``str`` keys, a ``set`` or ``frozenset``, a date or time, a NumPy array, a Series, a frame (its columns may repeat a name), a ``Row``, an expression or a pandas ``NamedAgg``, and a plan for ``asof``, ``interval`` and ``compare_agg``.
The step keeps a copy of each in memory of its own at the call, so a later change by the caller is not read, and it never calls a method of the argument.
A set that had items deleted can iterate in another order when it is copied; the step refuses it rather than read the rows in another order.
Any other argument raises a ``TypeError`` at the call; pass a plain value, collect the plan first or use the eager frame.

On such a plan ``group_by``, its methods, ``rolling``, ``resample`` and ``agg`` run the eager frame on the frame the plan collects to, so a Series key, a Timestamp or timedelta ``resample`` and a computed aggregate give what the eager frame gives.
Three forms of aggregate give the plan their columns at once, when the plan lists its own columns and has no index: ``group_by(keys, "sum:v:x")`` (or ``"count"`` next to a key), ``group_by(keys).agg(...)`` and ``agg(...)`` of the plan, with aggregates that name every input and every output (``"sum:v:x"``, ``x=("v", "sum")``, a ``NamedAgg``, a dict of column to function with no wildcard).
Any other aggregate (``agg("sum")``, a list of functions, an expression, a wildcard, ``axis=1``, ``group_by(None, "count")``, a ``resample`` of the plan), and a transform, gives its columns when the plan runs.
A step with an expression after either kind (``filter``, ``with_column``, ``with_columns``, ``select``, ``sort``) reads the columns that the aggregate gives.
An error that the eager frame raises at the call, such as ``rolling(0)``, is raised at collect.
The ``keys`` of a group-by of such a plan are the ones the eager group-by gives (a Series key is ``key``); ``rolling`` and a plain ``resample`` have no ``keys``, and a name that is not an attribute of the eager object raises ``AttributeError``.
The ``keys`` of ``group_by(...).resample(...)`` raise ``AttributeError`` for a rule the eager frame refuses and for a time column that is a key; a plan that lists its columns also refuses one it does not list, and a plan that lists none gives the keys and the collect raises the eager error.
``plan["a"]`` names a column of the collected frame; a name that is not there raises ``KeyError`` when the plan runs.

After an aggregate that names its columns, and after ``select(names)`` of a ``pivot``, ``to_dummies`` or ``describe`` plan, the plan lists its columns and not their types (``DType.UNKNOWN``; ``plan.holds_untyped_columns()`` is true).
A step that picks columns by type waits for the data there, as after a ``pivot``: ``sum``, ``mean``, ``min``, ``max``, ``std``, ``var``, ``skew``, ``kurt``, ``reduce``, ``agg``, ``resample`` and ``group_by`` with its methods.
It leaves a String column out of a sum and of a window, as the eager frame does, where a plan that took the String column for a number failed when it ran.
A plan with no ``pivot``, ``to_dummies`` or ``describe`` in it never waits for this.

The pandas names that read data columns skip the index columns and keep them in step with the rows.
These names are ``describe``, ``drop_duplicates``, ``dropna``, ``fillna``, ``to_dict``, ``to_csv`` and ``drop(columns=[...])``.

- ``to_csv`` writes the index when there is one.
- ``drop(columns=[...])`` raises ``KeyError`` for an index column.
- The Polars names ``unique``, ``drop_nulls``, ``fill_null`` and ``drop("k")`` see all columns.

The pandas ``groupby(...)`` has ``as_index`` (default ``True``).
An aggregate result is indexed by the keys, as in pandas, even when the frame had no index.
``groupby(..., as_index=False)`` and the Polars ``group_by`` keep the keys as columns.

One dtype difference of the pandas ``groupby`` stays for now.
``shift(fill_value=...)`` raises
``TypeError`` for a fill the column cannot hold (text takes text, a bool column
a bool, a number column a number), where pandas gives an object column.

The index crosses the formats:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Format
     - Rule
   * - ``to_pandas()``
     - Moves the index columns into the pandas index.
       Gives a ``MultiIndex`` for several columns.
       A level that ``from_pandas`` named ``__index_level_<i>__`` is unnamed again.
   * - ``from_pandas``
     - Records a non-``RangeIndex`` as ``index_names``.
   * - Arrow IPC, the C Data Interface and the C Stream Interface
     - Carry the names in the schema metadata key ``dftracer.utils.index`` (a JSON array).
   * - An Arrow schema with pandas metadata
     - Maps its ``index_columns`` to the names.
       A ``RangeIndex`` maps to no names.
   * - The C ABI
     - Reads the names with ``dftu_frame_index_count`` and ``dftu_frame_index_name``.
       Sets them with ``dftu_frame_with_index``.

A list or struct column cannot be an index.

.. code-block:: python

   df = DataFrame({"ts": [0, 1, 2], "v": [1.0, 2.0, 3.0]}).set_index("ts")
   df.loc[1]              # the row(s) whose ts == 1 (a hash lookup, built once)
   df.iloc[0:2]           # the first two rows
   df.at[2, "v"]          # one cell by label
   df.loc[df["v"] > 1, "v"] = 0.0   # copy-on-write: rebinds df, never mutates

Assignment through ``loc`` / ``iloc`` / ``at`` / ``iat`` is copy-on-write:
the name is rebound to a new frame, the old one is untouched, so a frame
another variable holds never changes under it.

Not there yet: label alignment in frame arithmetic (``df + other`` is
positional) and a ``MultiIndex`` type (several index columns stand for one).

Label lookup
~~~~~~~~~~~~

``loc``, ``at``, ``xs``, ``get`` and ``s[label]`` find rows by label through a
hash the frame or Series builds natively on its first lookup and keeps.
The hash is built once even when several threads look up at once.
It is shared by every copy of the same data and freed with it.
A lookup after the first costs the keys only.
Without the hash, ``loc`` compared the whole index column for every
label.

Labels compare by value.

- ``1.0`` finds the label ``1``.
  A label above ``2**53`` is compared to an integer key exactly, not through a float.
- A NaN key finds the NaN labels of a float level.
- A ``None`` key finds the null labels of a text level only.
  On a number level it is a ``KeyError``, as pandas.
- A string finds no number.
- A repeated label gives all its rows in row order.
- A bool is its own kind of label.
  ``True`` is not ``1`` (``KeyError`` either way).

One float key on a ``float32`` level is cast to ``float32`` first, as pandas, so
``s.loc[0.1]`` finds it.
A list of keys is not cast.
A date or timestamp key is converted to the type of the labels.
A timezone-naive key does not find a timezone-aware label nor the reverse (``KeyError``, as pandas).

.. code-block:: python

   s = DataFrame({"k": [30, 10, 20, 10], "v": [1.0, 2.0, 3.0, 4.0]}).set_index("k")["v"]
   s.loc[30]            # 1.0: one row, so the value
   s.loc[10]            # a Series of the two rows labelled 10
   s.loc[[20, 30, 20]]  # in the order asked for, a label repeated gives its rows again
   s.loc[[True, False, False, True]]   # a Bool mask
   s.loc[20]            # KeyError: 20 (a missing label is a KeyError naming it)

A label slice is inclusive on both ends.
On a sorted index a bound need not be a label, and the run is found by binary search.
The index can be increasing or decreasing.
For a MultiIndex it is sorted by its levels.
On an unsorted index both bounds must be labels that no other row has.
The run is the rows from the first to the second, and it is empty when the second comes first.
A missing or repeated bound is a ``KeyError``.
A bound of a type that does not compare with the labels
(``"a":"b"`` on integers) is a ``TypeError``, and a slice takes no step.

On a MultiIndex a tuple names the leading levels.
The whole tuple is one row.
A shorter tuple is every row below it and drops the levels it names, as pandas.
``xs(key, level=...)`` selects on any level and drops it unless
``drop_level=False``.
A list of tuples finds each in order.

The result shapes follow pandas, with the frame rules above.
A Series gives the value for a whole label of one row.
It gives a Series for a repeated label or a part of a MultiIndex label.
A frame gives a one-row frame for a whole label.
Pandas gives a Series there, which a frame of mixed types cannot be.
On a frame, ``at`` gives the value, or the column Series for a repeated label.

A Series with no labels has the positions as labels.
So ``s.loc[1]`` is the second element and a result is labelled by the positions it keeps.
``loc`` on a frame with no index gives the result a default index, where pandas keeps the original positions.
``loc`` with a Series of labels takes them in the Series' order.

``s[label]`` follows pandas 3.
An integer is a label on a Series with labels.
Pandas 2 fell back to the position when the labels are not integers.
On a Series without labels ``s[i]`` stays positional.
A slice with integer bounds is positional (``s[1:3]``) as pandas does, and any other bounds are labels.
``get`` gives its default for a missing label.
Assignment by label (``df.loc[label, "c"] = v``) writes every row with that label.
A label that is not there is a ``KeyError`` (no enlargement).
A LazyFrame has no frame to hash, so its ``loc`` still builds a mask over the index columns.

A Series carries labels too
~~~~~~~~~~~~~~~~~~~~~~~~~~~

A ``Series`` holds optional label columns, one per level, as long as it is: the
pandas index, as columns. A Series with none is positional (nothing is
stored).
``df["a"]`` of a frame with an index is a Series under the frame's
index.
``Series.from_pandas`` reads a non-default pandas index and
``to_pandas()`` writes it back (a ``MultiIndex`` for several levels).

- ``s.index`` gives the labels.
  It is a Series for one level, a frame for several and the positions when there are none.
- ``s.index_names()`` gives the level names.
- ``s.set_axis(labels)`` and ``s.rename_axis(name)`` change them.
- ``s.reset_index()`` moves them into a frame.
- ``s.to_frame()`` makes them the frame's index.

The ops that keep rows in place keep the labels.
These are casts, ``fillna``, ``cumsum``, ``shift``, ``diff``, ``rank``, scalar arithmetic, string ops and date ops.

The ops that select or reorder rows move the labels with the rows:

- ``sort``, ``filter``, ``take``, ``head``, ``tail`` and ``slice``
- ``drop_nulls``, ``top_k``, ``bottom_k``, ``sample`` and ``reverse``

Reducers and ``unique`` give none.

The pandas spellings label a positional Series by the positions they keep, as pandas shows the original row of each.
These are ``sort_values``, ``nlargest``, ``nsmallest``, ``tail``, ``take``, ``dropna``, ``drop_duplicates``, ``repeat`` and ``truncate``.
The Polars names give a positional Series no labels.

The pandas spellings of a frame do the same.
These give a frame with no index an Int64 index of the positions it kept:

- ``dropna``, ``drop_duplicates``, ``sort_values``, ``nlargest`` and ``nsmallest``
- ``tail``, ``take``, ``sample`` and ``query``
- ``df[mask]``
- the rows picked by ``loc`` and ``iloc``

An op that keeps every row in order makes none.

The Polars names stay positional.
These are ``drop_nulls``, ``unique``, ``sort``, ``top_k``, ``gather``, ``filter`` and every ``LazyFrame`` op.

``df.loc[label]`` of a label one row holds is a Series over the
columns named by the label when that is text.
A row of text and numbers is a ``Row``, as this engine has no object column.
``df.loc[label, column]`` is the value, and a repeated label gives a frame.

These forms add a row for a label the index does not have (pandas' setting with enlargement):

- ``df.loc[new] = values``
- ``df.loc[new, column] = value``
- ``s[new] = value``
- ``s.loc[new] = value``

The other columns are null.

Errors:

- A label that does not fit the index type is a ``TypeError``.
- Setting a label a Series already has is a ``TypeError``, as a Series is immutable.
- ``s[new] = value`` also raises ``BufferError`` while a numpy array or memoryview over the Series is alive.
- ``s[new] = value`` raises ``TypeError`` for a value of another type than the Series holds, where pandas upcasts.

``DataFrame.query(expr)`` uses the ``eval`` syntax in :doc:`pandas-polars`
and keeps ``df[df.eval(expr)]``, dropping rows where ``expr`` is null.
``@name`` reads ``local_dict``, then ``global_dict``,
or the caller's variables, as pandas.
A predicate in the duql expression language
goes in ``query(duql=...)``.

Arithmetic between two Series aligns on the labels, as pandas does.
Labels that are equal, level for level and in order, leave the rows in place.
Otherwise the result is the outer join of the labels, sorted, with a null where a side has no row.

- An integer column that gains a null widens to Float64, and a Bool one takes false.
- A duplicated label matches every row that has it.
- A null label equals another null label and sorts last.
- The result takes the left side's level names.

A positional Series counts as the labels ``0 .. n-1`` when the other has labels.
The labels must have the same number of levels on both sides.
Numeric labels of different types meet in their common type.
``Int32`` with ``Int64`` gives ``Int64``, and an integer with a float gives ``Float64``.

- A string label against a number raises ``ValueError``.
  Pandas would produce an all-NaN union.
- A missing side makes ``**`` null, where pandas gives ``1.0`` for ``1 ** NaN``.

Ops on two Series with labels:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Call
     - Rule
   * - ``where``, ``mask`` and ``str.cat``
     - Need the same labels and raise ``ValueError`` otherwise.
   * - Comparing two Series whose labels differ
     - Raises ``ValueError``, as pandas.
   * - ``sort_index``
     - Orders the rows by their labels, level by level.
   * - ``loc``, ``at``, ``get``, ``xs`` and ``s[label]``
     - Look rows up by label (see Label lookup).
   * - ``s[mask]``
     - Keeps the rows where a Bool Series is true, a null counting as false.

``Series.value_counts`` and ``DataFrame.value_counts`` are the pandas Series of counts.
The Series is named ``count`` (``proportion`` with ``normalize=True``).
It is labelled by the values (one level per column for a frame).

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Option
     - Rule
   * - ``normalize``, ``sort``, ``ascending``, ``dropna``
     - Taken by both.
   * - ``bins``
     - Taken on a Series.
       Gives the counts per interval of ``pandas.cut`` with every interval listed.
       Each count is labelled by its text such as ``"(0.999, 2.0]"``.
       The bins of an interval label are text, not an interval object.
   * - Ties
     - Keep the order of first appearance.
   * - ``sort=False``
     - Lists the values by first appearance.
   * - ``dropna=False``
     - Counts a null and a NaN as one missing value.

Against a pandas nullable dtype (``Int64``, ``Float64``) the null sits at
its first appearance among tied counts, where pandas puts it last.
Pandas 2 orders the tied rows of a frame and the rows with a null key in its own way.
A pandas 3 ``str`` column gives a pyarrow-backed count.
``Expr.value_counts`` keeps its Polars struct and the lazy group-by keeps its frame.
The labels a group-by gives its results are in "Levels" below.

Levels
~~~~~~

The levels of a row index are edited as in pandas 2 and 3, on a Series and a DataFrame.
A level is a name, a position, a negative position or a list of them.
The edit changes the list of level names and the label columns.
No row moves except in ``sort_index``.

- ``droplevel(level)`` removes levels.
  A frame's label columns are gone, not data.

  - It raises ``ValueError`` when none would be left.
  - It raises ``KeyError`` for an unknown name.
  - It raises ``IndexError`` for a position out of range.

- ``swaplevel(i, j)`` (the last two by default) and ``reorder_levels(order)`` need a MultiIndex.
  Pandas raises ``AssertionError`` or a bare ``Exception`` there for some inputs.
  This raises ``TypeError`` or ``ValueError``.
  ``axis=1`` is the column labels, which have one level.
- ``rename_axis(["a", "b"])`` names every level.
  ``rename_axis(index={"a": "x"})`` and ``rename_axis(index=func)`` map the names.

  - A dict or a function as the first argument is a ``ValueError`` as in pandas.
  - A frame with no index gains its positions as the index under the name.
  - A frame cannot hold two columns of one name.
    So a level name that is already a column, or a repeated level name, is a ``ValueError`` (pandas allows both).
  - The name of the column axis (``columns=``) is not kept.
    It raises ``NotImplementedError`` unless it is ``None``.

- ``df.index`` and ``s.index`` (a Series for one level, a frame for several)
  have the pandas Index names ``names``, ``nlevels``, ``get_level_values(level)``
  and ``set_names(names, level=)``.
  They read the levels of the object that ``index`` returned.
  For that reason they exist on every Series and DataFrame.
- ``add_prefix`` and ``add_suffix`` of a Series give every row label as text with
  the prefix.
  This covers each level of a MultiIndex, and a positional Series gets the positions.
  Numbers, Bool and text go through the native string kernels.
  A DataFrame names the columns (``axis=1``, the default) or, with
  ``axis=0``, does the same to the row labels.
  A null label prints as pandas 3 prints it (``nan``, ``NaT``).
- ``set_index(keys, append=True)`` adds the columns as levels after the current
  ones.
  A frame with no index keeps its positions as an unnamed first level.
  A key that is already a level is a ``KeyError``.
  Without ``append`` the old index columns are dropped, as pandas does.
  So ``df.set_index("a").set_index("b")`` keeps neither as a column.
- ``reset_index(level=...)`` moves some levels back into columns, in front of the others and in level
  order.
  They are named as pandas names them (``index`` or ``level_<i>`` for an unnamed
  one).
  With ``drop=True`` they are removed.
- ``sort_index(level=..., sort_remaining=True)`` orders by those levels first and then by the rest.
  ``ascending`` is one flag or one for each level in ``level``.
  A list sorts the listed levels only, as pandas.
  ``na_position``, ``ignore_index`` and ``key`` (a function of each level) work as in pandas.
  The sort is stable.
  A single level ignores ``level``, as pandas.

In the pandas ``agg`` forms (a name, a list, a dict or ``out=("column", name)``),
``median`` is the exact median.
That is the middle value, or the mean of the two middle values, as pandas.
``nunique`` is the exact count of distinct present values, as pandas.
A NaN value is a value in these and in the
other group aggregates (``mean``, ``sum`` and the rest), where pandas skips it.
So fill or drop NaN first to get the pandas result.

A lazy group-by refuses ``nunique``, because a
streaming group-by has no exact distinct count.
Collect first, or use ``col("x").distinct()``, a sketch that is exact below 1024 values.
``group_by("host", "time_range")`` groups by both columns, as Polars reads it.
``groupby`` (the pandas name) leaves a
row with a null or NaN key out, as pandas.
``group_by`` (the Polars name) keeps a
NaN key as its own group.

``groupby(keys)["column"]`` is the pandas ``SeriesGroupBy``.
These give a Series named by the column, under the group keys or the row labels.

- Its reductions are ``sum``, ``mean``, ``min``, ``max``, ``count``, ``first``, ``last``, ``median``, ``nunique`` and the rest.
- ``agg`` with one name does the same.
- Its transforms are ``cumsum``, ``shift``, ``rank``, ``head`` and the rest.


``groupby(keys)[["column"]]``, a list of aggregate names and ``as_index=False`` give a frame.
``groupby(...).rolling(n)``, ``expanding()`` and ``ewm(alpha)`` give the rows in
group order under the ``(key, row)`` index, as pandas.
The Polars ``group_by`` keeps the input order and no index.

The pandas ``groupby`` labels some results with the group keys in front, as pandas does with ``group_keys=True``.
These results are:

- ``apply`` that returns a frame or a Series
- ``take``
- ``SeriesGroupBy.nlargest`` and ``nsmallest``
- ``value_counts``

``nlargest`` and ``nsmallest`` give a Series named like the column.
They used to give the Polars-shaped frame with an ``index`` column.

``value_counts`` gives a Series named ``count``.
Each row is labelled by its group key, then by the label it had.
That label is its index, or its position when the frame has none.
The groups come in key order (or first appearance with ``sort=False``).

As pandas 3, the group function gets the frame without the key columns.
Pandas 2 passes them with a warning.
A result column that is named like a key is a ``ValueError``.

Series results that all have the same labels become one row for each group (columns are the labels, as pandas).
A scalar or a list per group is a Series with no name under the keys, as pandas 3.
The traced reduction of several columns, ``g[["a", "b"]].sum()``, is a frame with those columns under the keys.
With ``as_index=False`` the keys are left out and the rows keep their labels.
The Polars ``group_by`` keeps the old shapes.
It keeps the key columns present and the rows in input order for ``take``.

``take`` raises ``IndexError`` when a group is too small, as pandas.
``value_counts`` with ``sort=False`` orders the combinations by count, ties in
order of first appearance, as pandas.
The lazy group-by is unchanged.

.. code-block:: python

   df = DataFrame({"g": ["a", "a", "b"], "n": [1, 2, 1], "v": [1.0, 2.0, 3.0]}).set_index(["g", "n"])
   df.swaplevel()                      # levels n, g
   df.droplevel("g")                   # the index n alone
   df.reset_index(level="g")           # g back as a column, n stays the index
   df.sort_index(level="n", ascending=False)
   df.reset_index().groupby("g")["v"].nlargest(1)   # Series under (g, position)

What's next
-----------

- :doc:`pandas-polars` for reindex, time, and ``eval``.
- :doc:`../../reference/pandas-polars-names` for alias spellings.
- :doc:`dataframe` for engine-first ops.
