:description: Look up which pandas and polars names the frames accept, their canonical spelling and which names are left out.

pandas and polars names
=======================

Names the frames accept, one canonical spelling per idea and how parity with pandas and polars is checked.
See :doc:`../guides/data/pandas-polars` for the guide.

.. _pandas-polars-names:

Names: one per idea
-------------------

A method has one canonical name, the polars one.
Examples are ``fill_null``, ``is_null``, ``is_not_null``, ``cast``, ``is_in``, ``drop_nulls``, ``n_unique``, ``cum_sum``, ``forward_fill``, ``group_by``, ``sort``, ``unique``, ``gather`` and ``head``.

- A pandas spelling is an alias, the same object under another name.
  So ``s.cumsum`` **is** ``s.cum_sum``.
- The aliases come from one table, ``python/dftracer/utils/_aliases.py``, that each class reads when it is built.
- A pandas name whose keywords or result differ from the canonical method is a small function in its class.
  The tables below mark it **own**.

So each call gives what its own library gives:

.. code-block:: python

   df.sort_values("a", ascending=False, na_position="first")  # pandas result
   df.groupby("k").sum()                                       # pandas result
   df.sort("a", descending=True, nulls_last=False)             # polars result

Aliases by class
----------------

Each row gives a canonical name and the other names that reach it.

``Series``
~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Canonical
     - Aliases
   * - ``agg``
     - ``aggregate``
   * - ``cast``
     - ``astype``
   * - ``isna``
     - ``isnull``
   * - ``notna``
     - ``notnull``
   * - ``drop_nulls``
     - ``dropna`` (own)
   * - ``fill_null``
     - ``fillna`` (own)
   * - ``is_in``
     - ``isin``
   * - ``n_unique``
     - ``nunique``
   * - ``product``
     - ``prod``
   * - ``arg_max``
     - ``argmax``, ``idxmax``
   * - ``arg_min``
     - ``argmin``, ``idxmin``
   * - ``cum_sum``
     - ``cumsum``
   * - ``cum_prod``
     - ``cumprod``
   * - ``cum_max``
     - ``cummax``
   * - ``cum_min``
     - ``cummin``
   * - ``search_sorted``
     - ``searchsorted``
   * - ``to_list``
     - ``tolist``
   * - ``forward_fill``
     - ``ffill``, ``pad``
   * - ``backward_fill``
     - ``bfill``, ``backfill``
   * - ``kurtosis``
     - ``kurt`` (own)
   * - ``gather``
     - ``take`` (own)
   * - ``iloc``
     - ``iat``, ``at`` (own), ``loc`` (own)
   * - ``rdiv``
     - ``rtruediv``
   * - ``truediv``
     - ``divide``, ``div``
   * - ``mul``
     - ``multiply``
   * - ``sub``
     - ``subtract``
   * - ``sort``
     - ``sort_values`` (own)
   * - ``top_k``
     - ``nlargest`` (own)
   * - ``bottom_k``
     - ``nsmallest`` (own)
   * - ``unique``
     - ``drop_duplicates`` (own)
   * - ``is_between``
     - ``between`` (own)
   * - ``rename``
     - ``alias`` (polars)
   * - ``copy``
     - ``clone`` (polars)
   * - ``head``
     - ``limit`` (polars)
   * - ``__invert__``
     - ``not_`` (polars)

``Expr``
~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Canonical
     - Aliases
   * - ``isna``
     - ``isnull``
   * - ``notna``
     - ``notnull``
   * - ``is_in``
     - ``isin``
   * - ``cast``
     - ``astype``
   * - ``fill_null``
     - ``fillna`` (own)
   * - ``cum_sum``
     - ``cumsum``
   * - ``cum_prod``
     - ``cumprod``
   * - ``cum_max``
     - ``cummax``
   * - ``cum_min``
     - ``cummin``
   * - ``forward_fill``
     - ``ffill``
   * - ``backward_fill``
     - ``bfill``
   * - ``is_between``
     - ``between`` (own)
   * - ``starts_with``
     - ``startswith``
   * - ``ends_with``
     - ``endswith``

``DataFrame``
~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Canonical
     - Aliases
   * - ``agg``
     - ``aggregate``
   * - ``cast``
     - ``astype``
   * - ``drop_nulls``
     - ``dropna`` (own)
   * - ``fill_null``
     - ``fillna`` (own)
   * - ``group_by``
     - ``groupby`` (own)
   * - ``sort``
     - ``sort_values`` (own)
   * - ``unique``
     - ``drop_duplicates`` (own)
   * - ``gather``
     - ``take`` (own)
   * - ``top_k``
     - ``nlargest`` (own)
   * - ``bottom_k``
     - ``nsmallest`` (own)
   * - ``div``
     - ``divide``, ``truediv``
   * - ``mul``
     - ``multiply``
   * - ``sub``
     - ``subtract``
   * - ``prod``
     - ``product``
   * - ``rdiv``
     - ``rtruediv``
   * - ``applymap``
     - ``map``
   * - ``isna``
     - ``isnull``
   * - ``notna``
     - ``notnull``
   * - ``bfill``
     - ``backfill``
   * - ``ffill``
     - ``pad``
   * - ``head``
     - ``limit`` (polars)
   * - ``copy``
     - ``clone`` (polars)
   * - ``select``
     - ``select_seq`` (polars)
   * - ``with_columns``
     - ``with_columns_seq`` (polars)

``LazyFrame``, ``GroupBy`` and ``LazyGroupBy``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 30 40

   * - Class
     - Canonical
     - Aliases
   * - ``LazyFrame``
     - ``agg``
     - ``aggregate``
   * - ``LazyFrame``
     - ``sort``
     - ``sort_values`` (own)
   * - ``LazyFrame``
     - ``unique``
     - ``drop_duplicates`` (own)
   * - ``LazyFrame``
     - ``gather``
     - ``take``
   * - ``LazyFrame``
     - ``head``
     - ``limit`` (polars)
   * - ``LazyFrame``
     - ``select``
     - ``select_seq`` (polars)
   * - ``LazyFrame``
     - ``with_columns``
     - ``with_columns_seq`` (polars)
   * - ``GroupBy``
     - ``agg``
     - ``aggregate``
   * - ``GroupBy``
     - ``prod``
     - ``product``
   * - ``dftracer.utils.typing.LazyGroupBy``
     - ``agg``
     - ``aggregate``
   * - ``dftracer.utils.typing.LazyGroupBy``
     - ``prod``
     - ``product``

Shared keywords
---------------

A name on ``Series``, ``DataFrame``, ``LazyFrame`` and ``Expr`` takes the same keywords on each:

- ``fill_null(value)``
- ``shift(n)``
- ``clip(lower, upper)``
- ``cast(dtype)``, where ``dtype`` is a ``DType``, its name, its code or a Python type
- ``head(n)``
- ``sort(by, *, descending=False, nulls_last=False)``, with ``by`` on a frame

Nulls, NaN and sort order
-------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Rule
   * - ``sort``
     - Nulls come first by default, as in polars.
       A NaN sorts after every number and apart from the nulls.
   * - ``sort_values(by, ascending=True, na_position="last")``
     - Keeps the pandas defaults, with nulls last.
       pandas treats a NaN as missing, but ours stays a value.
   * - Every sort
     - Stable in every mode.
       Equal values and nulls keep their input order, also with ``descending=True`` and nulls first.
       The engine sort takes ``nulls_last`` itself, per key for a frame.
   * - Lazy sort with nulls first
     - Not pushed into a source that sorts, because such a source orders nulls last.
   * - ``first_valid_index()``, ``last_valid_index()``
     - Skip nulls only.
       A NaN is a value here, where pandas skips it.
   * - ``equals``, ``compare``
     - Follow pandas for a NaN.
       Two NaN at the same position are equal, and ``compare`` does not list them.
   * - ``unique(maintain_order=False)``
     - The polars result: the distinct values, a null kept once, sorted with nulls first.
       With ``maintain_order=True``, in order of first occurrence.
   * - ``drop_duplicates(keep="first")``
     - The pandas result: first-occurrence order, one null kept.
   * - ``arg_sort(descending, nulls_last=False)``
     - Has the ``sort`` keywords and default.
       So ``s.gather(s.arg_sort())`` is ``s.sort()``, and equal values and several nulls keep their index order.

Other methods:

- ``search_sorted(element, side="left")`` takes a scalar (an int) or values.
  ``side`` is ``"left"``, ``"right"`` or ``"any"``.
- ``mul``, ``sub``, ``add`` and ``truediv`` take a Series or a scalar.
- ``s.is_null()`` is the Bool mask, and ``s.is_null_at(i)`` is the bool for one row.

skew and kurt
-------------

The engine has two estimators for each moment.
The population moment is the polars value.
The unbiased estimator is the pandas value.

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Call
     - Gives
   * - ``Series.skew()``, ``Series.kurt()``
     - The pandas estimators
   * - ``DataFrame.skew``, ``DataFrame.kurt``, group-by ``skew`` and ``kurt``
     - The pandas estimators
   * - ``agg("skew")``, ``agg({"x": "kurt"})``, ``agg(out=("x", "skew"))``, lazy ``skew()`` and ``kurt()``
     - The pandas estimators, in memory and when a plan spills
   * - ``Series.skew(bias=True)``, ``Series.kurtosis(fisher=True, bias=True)``
     - The population moments
   * - ``kurtosis(bias=False)``
     - The unbiased one
   * - ``DataFrame.kurtosis``
     - The same value as ``Series.kurtosis``, per column
   * - ``Expr.skew()``
     - The population value, as polars.
       ``bias=False`` gives the pandas estimator, and ``Expr.kurt`` takes it too.
   * - Aggregates ``skew``, ``kurt`` and the strings ``"skew:col"``, ``"kurt:col"``
     - The population moments
   * - Aggregates ``skew_unbiased``, ``kurt_unbiased``
     - The pandas estimators

``skew`` is one name in both libraries.
The ``Series`` names follow pandas and the ``Expr`` names follow polars.

Edge values:

- The pandas estimators give NaN below three values for ``skew`` and four for ``kurt``, and for a constant column, as pandas 3.
  pandas 2 gives 0.0 there.
- The population moments give NaN for one value or a constant column, and null for no values.
- ``kurtosis(bias=False)`` gives null below four values.

Accessors: ``.dt`` and ``.str``
-------------------------------

Where pandas and polars share a name, the object decides the shape.

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Name
     - On a ``Series`` (pandas shape)
     - On an ``Expr`` (polars shape)
   * - ``dt.year``, ``dt.dayofyear``
     - Property, gives a ``Series``
     - Method, such as ``col("t").dt.year()``
   * - ``dt.weekday``
     - Property, Monday is 0
     - Method, Monday is 1
   * - ``str.partition(",")``
     - A frame of three columns
     - One list column
   * - A polars-only name
     - Method, polars result
     - Method, polars result
   * - A pandas-only name
     - Property
     - Method

- The polars-only names are ``dt.epoch``, ``dt.iso_year``, ``dt.ordinal_day``, ``dt.week``, ``dt.truncate``, ``str.count_matches``, ``str.strip_chars_start``, ``str.strip_chars_end``, ``str.strip_prefix``, ``str.strip_suffix`` and ``str.to_titlecase``.
- Examples of pandas-only names are ``dt.dayofweek``, ``dt.is_month_start``, ``dt.floor`` and ``dt.tz_localize``.
- An ``Expr`` method takes the keywords of the ``Series`` method of the same name.
  These are ``pat``, ``case``, ``regex``, ``n``, ``errors``, ``expand``, ``width``, ``sub``, ``repl`` and ``freq``.
- A method on a column of the wrong type raises ``DFTUtilsValueError``, on a ``Series`` and when an ``Expr`` runs.

What an expression cannot do raises ``NotImplementedError`` and says so:

- ``str.get_dummies``
- ``str.cat()`` without ``others``
- ``str.extractall``
- ``decode(errors="strict")``
- ``expand=True`` on ``partition`` and on ``split``

Time units, dates and times
---------------------------

- ``dt.as_unit(unit)`` (pandas) and ``dt.cast_time_unit(time_unit)`` (polars) change the unit of a Timestamp or Duration and keep the instant.
- A coarser unit floors toward negative infinity.
  The exception is ``cast_time_unit`` on a Duration, which truncates toward zero, as polars does.
- A value that does not fit 64 bits in a finer unit raises ``DFTUtilsValueError``.
  Polars wraps it.
- ``dt.date`` gives a Date32 column.
- ``dt.time`` gives the time of day in the column's own unit.
  That is Time32 for seconds and milliseconds, and Time64 for microseconds and nanoseconds.
- ``dt.date`` and ``dt.time`` give the wall time in the column's zone, as every ``.dt`` part does.
- ``dt.timetz`` is ``dt.time``, because a time-of-day column has no zone to carry.

Group-by methods
----------------

- ``col("v").arg_max()`` and ``arg_min()`` give the position within the group of the first extreme present value.
  A group with none gives null.
  They need the rows in input order, so ``TraceViewer.agg`` refuses them.
- ``groupby(k)["v"].nlargest(n)`` and ``nsmallest(n)`` give the keys, the row position as ``index`` and the value.
  Only ``keep="first"`` is supported.
- ``groupby(k)["v"].unique()`` gives a List column of the first-seen distinct values.
- ``is_monotonic_increasing`` and ``is_monotonic_decreasing`` give a Bool column.
- All of these are in key order.
- ``groupby(k).corrwith(other)`` correlates each column with the paired column of ``other``.
  Rows pair by position, and only ``method="pearson"`` is supported.

Math and bitwise methods
------------------------

- The polars math methods work on a ``Series`` and an ``Expr``.
  They are ``sin``, ``cos``, ``tan``, ``cot``, ``arcsin``, ``arccos``, ``arctan``, ``sinh``, ``cosh``, ``tanh``, ``arcsinh``, ``arccosh``, ``arctanh``, ``cbrt``, ``log10``, ``erf`` and ``erfc``.
- A Float32 column stays Float32, and any other numeric column gives Float64.
- A value outside the domain is NaN, such as ``arcsin(2)``.
- ``bitwise_count_ones``, ``bitwise_count_zeros``, ``bitwise_leading_ones``, ``bitwise_leading_zeros``, ``bitwise_trailing_ones`` and ``bitwise_trailing_zeros`` give a UInt32 column.
  They count within the width of an integer or Bool column.
- ``bitwise_and``, ``bitwise_or`` and ``bitwise_xor`` reduce a column to a value of its own type.
  They give ``None`` when no value is present.
  On an ``Expr`` they run per group in ``group_by().agg``.

Removed names
-------------

.. list-table::
   :header-rows: 1
   :widths: 45 55

   * - Removed
     - Use
   * - ``ColumnExpr``, ``Field``
     - ``Expr`` and ``col``
   * - ``TraceViewer.query``, ``explain_query``
     - ``duql`` and ``explain_duql``
   * - ``TraceViewer.limit``
     - ``head``.
       ``Series.limit``, ``DataFrame.limit`` and ``LazyFrame.limit`` stay as the polars alias of ``head``.
   * - The native ``Series.cast(type_id)``
     - ``cast``, which takes the dtype

Which names exist
------------------

Two checks keep this page true.

**Coverage.** ``scripts/api_coverage.py`` compares the public names of the installed pandas and Polars classes with ours.
It fails on a name that is neither ours nor in ``scripts/api_coverage_exclude.txt``.
Each line of that file gives one reason:

- ``out-of-scope``
- ``python-semantics``
- ``needs-kernel``, which names the missing engine kernel or dtype
- ``deprecated-upstream``

``scripts/api_coverage.py --report`` prints the table per class.

**Parity.** ``tests/python/test_pandas_parity.py`` and ``tests/python/test_polars_parity.py`` run each method we have in the library and in ours on the same data.

- The methods whose result differs are listed with their reasons in ``tests/python/parity_findings_pandas.txt`` and ``parity_findings_polars.txt``.
- A line there is one case (``kind.method#N[input]``), and the case must fail.
  So a fixed case fails the run until its line is deleted.
- A case that is not listed must match the library exactly.
  NaN and null are different values, a bool is not an int, and the dtype is compared with its width and unit.

Same name, different result
---------------------------

A method that both libraries spell the same way but that gives another result is one method of ours.
It follows pandas on a ``Series`` and ``DataFrame``, and Polars on an ``Expr``.

- ``Expr.quantile`` defaults to ``nearest``, as Polars does.
- ``Expr.percentile`` defaults to ``linear``, as numpy does.
- ``Expr.str.find`` gives null for no match.

The cases listed as findings:

- ``Series.quantile`` defaults to ``linear``.
  Polars uses ``nearest``. Pass ``interpolation`` to choose.
- ``Series.str.find`` gives -1 for no match, where Polars gives null.
- ``rank``, ``ge``, ``gt`` and the comparison operators treat a NaN as IEEE does.
  Polars ranks it above every number.
