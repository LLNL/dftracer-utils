:description: Use the DataFrame, Series and LazyFrame with pandas or polars muscle memory: the index model, loc and iloc, group-by functions, the accessors, expression column ops, and what is left out on purpose.

The pandas and polars surfaces
================================

The frame types are a drop-in for both pandas and polars.
Swap ``pandas`` (or ``polars``) for ``dftracer.utils`` and most code runs unchanged, on the SIMD engine, eagerly or as a plan.

- polars names are canonical.
- The pandas spellings are aliases from one table, with pandas keywords and pandas results, on the same objects.
- Every method here is a composition of engine ops (nothing runs in Python per row).
- Every value is checked against pandas or polars on the same data in ``tests/python/test_pandas_surface.py`` and ``test_polars_surface.py``.

``benchmarks/dataframe_vs_pandas_polars.py`` is the proof at scale.
Its pandas column and ours are the same code (``df[df["v"] > 0.5]``, ``groupby("k")["v"].agg(["sum", "mean"])``, ``nlargest``, ``.str.contains``).
They are checked for the same result and timed side by side, see :doc:`../runtime/performance`.

A float group ``sum`` or ``mean`` adds with plain adds in an order the frame fixes: fixed chunks of rows, or fixed lanes of rows, merged in a fixed order, so all threads read the rows at once.
Its bits are the same on every run and for any thread count, but can differ from pandas' bits, which come from a Kahan sum in row order.
Most often only the last digits differ, by about 1e-15 of the sum of the group's magnitudes.
When large values of both signs cancel, more digits can differ.
A partial sum that passes the largest double where the rows in order do not is not the result.
The sum of a float group is within the error of plain adds (1e-12 of the sum of the group's magnitudes) of the exact sum of its cells, and infinite only where the exact sum passes the largest double or lies within that error of it, where the rounding at the edge may give ``inf``, as pandas does; the mean is finite where the mean of the cells is, and a ``Float32`` mean is taken from the sum before it is rounded to ``Float32``.
An infinite or NaN cell gives an infinite or NaN sum.
This holds on every route: the eager group-by, ``group_by_dynamic`` and the other windows, a lazy plan of any batch size, a stream, a filter the fold reads, a computed value, a plan that spills groups, a plugin or query fold, and a process under a hard memory limit.
A chunk or batch whose cells could add up past the largest double is summed in two parts, the cells under a limit as they are and the others scaled by ``2**-64``; partial sums are merged with a check that moves a sum that would pass the largest double to the scaled part.
A merge adds partial sums plainly, as the rest of the group-by does, so a cell smaller than the last digit of a partial sum that is already large can be lost, which the error above allows.
Under a hard memory limit the two parts are asked for first, and when the limit leaves no room for them the group-by raises ``MemoryError`` instead of giving a sum it cannot check.
An integer ``sum`` is exact, a ``mean`` of integers divides the exact integer sum by the count and rounds once, and a sum of whole numbers in a ``Float64`` column is exact.
A lazy filter before a group-by admits its mask, its kept rows and the group-by's ids and tables first, then folds only the kept rows.
When not even one chunk's table fits the budget, the group-by streams instead, which can spill groups to disk.
When the memory left under the hard limit does not hold what the plan admits, the group-by streams instead.
Its sums then add in another order, so their last bits can differ.
The streamed group-by writes its groups to disk when the room left does not hold them.
It fails with an out-of-memory error only when not even one batch of groups fits.
A ``group_by_dynamic`` that does not fit as one frame streams too, and holds only its open windows, which go to disk when the room left does not hold them.

``dftracer.utils.pandas`` and ``dftracer.utils.polars`` are compatibility namespaces.
They re-export the same engine classes that ``dftracer.utils`` exports, with the pandas or polars module-level functions beside them.
So ``import dftracer.utils.polars as pl`` reads like polars.
They are the one place a name has a second import path.

Two pages split off from this one: :doc:`pandas-index` covers the index, ``loc``, ``iloc``, levels and label lookup, and :doc:`../../reference/pandas-polars-names` lists the names and how parity is checked.

Reshape
-------

``stack`` and ``unstack`` move columns into the row labels and back, on the
native sort, take, unpivot and pivot.

- ``df.stack()`` makes the columns the innermost index level of a Series, row by row (each row's columns in column order), under the existing levels (or the positions for a frame with no index).

  - The default is pandas 3's implementation (``future_stack=True``): every cell is kept, null ones too, and ``dropna`` and ``sort`` raise ``ValueError``.
  - ``future_stack=False`` drops null cells unless ``dropna=False``.
  - Pandas 2 defaults to ``future_stack=False``, so pass the keyword to get the same on both.
  - The columns must share a type or all be numeric (pandas gives an object Series for text and numbers; this raises).
  - A frame has flat column names, so ``level`` is 0, -1 or ``[0]``, and the result is never a frame.

- ``s.unstack(level=-1, fill_value=None, sort=True)`` moves a level (a name, a position, a negative position or a list) into the columns.

  - The other levels are the sorted index.
  - Each label of the level is a column, named with its text.
  - For a list of levels the name is the text of a tuple, and the tuples come in order of first appearance.
  - A cell the Series has no value for is null, or ``fill_value`` (a null the Series itself holds stays null; text takes a text fill and numbers a number).
  - ``sort=False`` keeps the order of first appearance, as pandas 3.1 does (earlier pandas returns values under the wrong labels).
  - A label pair that occurs twice is ``ValueError("Index contains duplicate entries, cannot reshape")``.
  - A Series with fewer than two levels is a ``ValueError`` too.

- ``df.unstack(...)`` does the same for each column of a frame with a MultiIndex.
  A frame cannot hold two-level column names, so a column is named with the text
  of the tuple ``(column, label)``, the name ``from_pandas`` gives a MultiIndex
  column. A frame with one index level (or none), or with every level named,
  gives a Series labelled by the column name and the old labels, as pandas.
- ``unstack`` is the pandas method. The Polars ``DataFrame.unstack(step, how,
  columns, fill_values)``, which cuts a column into a frame of ``step`` rows, is
  not offered under that name; the coverage check cannot list a name that exists
  as excluded.
- ``fill_value`` takes a number for number columns, a string for text and a
  ``bool`` for Bool columns; any other kind is a ``TypeError`` (pandas mixes the
  kinds in an object column). A frame whose columns are all null next to numbers
  is stacked as pandas stacks it, the null column taking the numbers' type.
- The name of the column level is lost: ``s.unstack().stack()`` has an unnamed
  last level where pandas keeps the level's name.
- The pandas ``groupby(keys).size()`` is a Series under the keys, so
  ``df.groupby(["a", "b"]).size().unstack()`` works as in pandas. A reduction of
  one column, ``g["c"].sum()``, is still a one-column frame: use
  ``g["c"].sum()["c"].unstack()``.

.. code-block:: python

   df = DataFrame({"a": [1, 1, 2], "b": ["x", "y", "x"], "v": [1.0, 2.0, 3.0]})
   counts = df.groupby(["a", "b"]).size().unstack(fill_value=0)   # columns x, y
   wide = df.set_index(["a", "b"])["v"].unstack("b")              # a is the index
   long = wide.stack()                                           # (a, column) -> v

Reindex and align
-----------------

``reindex``, ``reindex_like`` and ``align`` work on a Series and a DataFrame as
in pandas 2 and 3, over the same label hash as ``loc``.
``reindex(labels)`` (or ``index=``) gives the rows of the labels you ask for, in that order, with the
labels you gave as the new index.
A label with no row gets a null, and an
integer column that gains a null becomes Float64, as pandas.

``fill_value`` fills only the new rows and keeps the column type when it fits.
That means an integer in range for an integer column, any number for a float column or a string for a string column.
A float into an integer column widens it.
A value a column cannot take is a ``TypeError`` (pandas 3).
Pandas 2 makes the column ``object``.

Labels that equal the index, row for row, return the frame unchanged even when
they repeat.
Otherwise a repeated label is a ``ValueError`` ("cannot reindex on
an axis with duplicate labels").
A frame or Series with no index has the labels ``0 .. n-1``.
A MultiIndex takes a list of tuples naming every level.
A scalar key is a ``ValueError``, where pandas gives all-NaN.

``method`` fills a label that has no row from the row of the nearest label.

- ``'ffill'`` or ``'pad'`` takes the row before it.
- ``'bfill'`` or ``'backfill'`` takes the row after it.
- ``'nearest'`` takes the row on either side, and a tie takes the larger label.

Rules for ``method``, ``limit`` and ``tolerance``:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Option
     - Rule
   * - ``method``
     - Needs labels that increase or decrease, found by binary search.
       Raises ``ValueError`` for any other order.
       On decreasing labels "before" and "after" follow the label order, as pandas.
   * - ``limit``
     - Caps how many labels one row fills (the exact match counts for nothing).
       Needs increasing labels and targets that do not decrease.
   * - ``tolerance``
     - Bounds ``|target - label|``, in label units or as a timedelta for timestamp, date and duration labels.
   * - ``limit`` or ``tolerance`` with no method
     - A ``ValueError``.
   * - ``nearest`` and ``tolerance`` on text labels
     - A ``TypeError``.
       On a MultiIndex a ``NotImplementedError``.
   * - A fill ``method`` with ``columns=``, a tolerance per label and ``level=``
     - Not supported.

Column labels must be strings.
``reindex(columns=[...])`` adds a column of nulls (Float64) or of ``fill_value`` for a name the frame lacks.
``reindex_like(other)`` is ``reindex`` on the labels (and, for a frame, the columns) of ``other``.

``align(other, join=...)`` gives the two objects on the join of their row labels.

- ``outer`` (default) gives the sorted union, nulls last.
- ``inner`` gives the common labels in the order of the first.
- ``left`` and ``right`` give one side's labels.

A repeated label meets every row that has it (the first object's rows outermost), and labels that are equal stay as they are.

A DataFrame aligns:

- its columns too (``axis=None``)
- only the rows (``axis=0``)
- only the column names (``axis=1``)

Against a Series it needs ``axis``, and a Series against a DataFrame aligns on the rows.
Missing rows and columns are nulls (Float64 for an integer column).
``fill_value`` fills the nulls of a Series result, and only the new rows and columns of a frame result, as pandas.

.. code-block:: python

   s = DataFrame({"k": [10, 20, 30], "v": [1, 2, 3]}).set_index("k")["v"]
   s.reindex([20, 40, 10])                       # [2.0, NaN, 1.0] under 20, 40, 10
   s.reindex([20, 40], fill_value=0)             # stays integer: [2, 0]
   s.reindex([5, 15, 35], method="ffill", tolerance=10)   # [NaN, 1.0, 3.0]
   left, right = s.align(other, join="inner")    # the common labels, first object's order

Time on the index
-----------------

These act on a Timestamp index level, as on a pandas ``DatetimeIndex``, for a ``DataFrame`` and a ``Series``:

- ``resample``
- ``asfreq``
- ``at_time``
- ``between_time``
- ``tz_localize``
- ``tz_convert``

A MultiIndex takes ``level=`` (a name, a position or a negative position), and ``resample`` takes ``on=`` for a column.
An index that is not a Timestamp is a ``TypeError``, as pandas.
That covers a default index, integers and several levels with no ``level=``.

``resample(rule, closed, label, on, level, origin, offset)`` takes a ``rule``:

- A fixed width: ``"5s"``, ``"30min"``, ``"2h"``, ``"1D"``, any count of them.
- A calendar rule: ``"W"``, ``"W-WED"``, ``"ME"``, ``"MS"``, ``"QE"``, ``"QS"``, ``"YE"`` or ``"YS"``, with a count such as ``"2ME"``.

It uses the pandas defaults for ``closed``, ``label``, ``origin`` and ``offset``.
The default for ``closed`` and ``label`` is right for ``W``, ``ME``, ``QE`` and ``YE``.
The default ``origin`` is ``start_day``.
``epoch``, ``start``, ``end``, ``end_day`` and a timestamp also work.

The result has one row per bin from the first to the last, so a bin with no row is listed.
Such a bin holds:

- 0 for ``sum``, ``count``, ``size`` and ``nunique``
- 1 for ``prod``
- null for the rest

The result is indexed by the bin label, and the index name is that of the index.
The aggregations are:

- ``sum``, ``prod``, ``mean`` and ``median``
- ``min``, ``max``, ``count`` and ``size``
- ``first``, ``last``, ``std``, ``var`` and ``nunique``
- ``ohlc``
- ``agg`` (a name, a list, a dict or ``out=(column, name)``)

``r["a"]`` and ``r[["a", "b"]]`` pick columns.
Each is one group-by over the bin number, joined onto the grid of bins.

These are not done.

- A function in place of a name.
- ``ddof`` other than 1.
- ``apply``, ``ffill`` and ``interpolate`` of the resampler.
- ``B`` and the other business-day rules.
- A Timedelta or Period index.

``ohlc`` of a frame names its columns ``<column>_open``,
``<column>_high``, ``<column>_low`` and ``<column>_close`` where pandas has two column
levels.
A list of names in ``agg`` of a frame likewise gives ``<column>_<name>``.
A frame with an Int64 index or ``on=`` column (DFTracer timestamps) still takes the
old form, which is ``unit="us"``, ``group_by_dynamic`` with fixed left-closed bins.

``asfreq(freq, method, how, normalize, fill_value)`` is a reindex onto
``date_range(first, last, freq)`` by the same label lookup as ``reindex``.
A grid instant takes the row at exactly that time.
``method="ffill"`` / ``"bfill"`` and
``fill_value`` fill only the rows the grid adds.
A row that is there keeps its own nulls.
``normalize`` moves the labels to midnight.
The index must hold each instant once.

``at_time(time)`` and ``between_time(start, end, inclusive)`` take a ``datetime.time`` or text (``"09:30"``, ``"9:30:15.5"``, ``"9:30AM"``) and keep the index.

- They compare at microseconds as pandas does, so an instant is cut to microseconds first.
  A time of ``09:30:00.0000009`` is ``09:30:00``.
- An end before the start wraps past midnight.
- They compute the time of day from the ticks with integer arithmetic, so no new kernel.

``tz_localize`` and ``tz_convert`` check the zone at the call with the same error kinds as pandas:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Zone
     - Error
   * - An unknown name
     - ``KeyError``
   * - An empty name
     - ``IndexError``
   * - ``"UTC+1"``
     - ``ValueError``

They take every spelling of UTC that pandas treats as zero offset (``UCT``, ``Etc/GMT``, ``Zulu``, ``Greenwich`` and the rest).
The engine reads the zone files from the directories of :doc:`/environment` (``DFTRACER_UTILS_TZDIR``), after the ``zoneinfo.TZPATH`` directories and the ``tzdata`` package that Python gives it.

``tz_localize`` and ``tz_convert`` act on the zone:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Call
     - Rule
   * - ``tz_localize``
     - Reads a naive index as wall times in the zone.
       ``None`` turns an aware index into its wall times.
   * - ``tz_convert``
     - Changes only the zone the type shows, and no instant moves.

Two keywords say what a wall time that happens twice or never becomes:

- ``ambiguous``: ``"raise"``, ``"infer"``, ``"NaT"`` or a boolean array.
- ``nonexistent``: ``"raise"``, ``"shift_forward"``, ``"shift_backward"``, ``"NaT"`` or a ``timedelta``.

These read the wall time in its zone for an aware column:

- every ``.dt`` part
- ``strftime`` (``%z`` the offset, ``%Z`` the abbreviation)
- ``floor``, ``ceil`` and ``round``
- ``normalize``, ``date`` and ``time``

So do ``resample``, ``asfreq``, ``at_time`` and ``between_time``.
A day of a zone with daylight saving time is 23 or 25 hours long, as pandas.
A naive column and a UTC column keep the direct path.

``dt.replace_time_zone(time_zone, ambiguous=, non_existent=)`` and
``dt.convert_time_zone(time_zone)`` are the polars names of ``tz_localize`` and
``tz_convert``. ``ambiguous`` takes ``"raise"``, ``"earliest"``, ``"latest"``
or ``"null"``, and ``non_existent`` takes ``"raise"`` or ``"null"``, as polars.

Two differences from pandas are kept on purpose.

- ``nonexistent="shift_forward"`` and ``"shift_backward"`` give the instant of the change.
  That is the first instant after the gap, and one tick before it.
  Pandas rounds to the next or previous whole hour.
  This differs for a gap that does not end on the hour (``Australia/Lord_Howe``, ``Pacific/Chatham``).
- A fixed offset such as ``"+0530"`` is +05:30.
  Pandas reads it as +05:00.

``floor``, ``ceil`` and ``round`` of an aware column fail with ``ValueError``
when the rounded wall time happens twice or never, as pandas does.

.. code-block:: python

   ts = df.set_index("time")
   ts.resample("1h").sum()                           # empty hours are 0
   ts["bytes"].resample("5min", label="right").ohlc()
   ts.resample("ME").agg(total=("bytes", "sum"))
   ts.between_time("09:00", "17:00", inclusive="left")
   ts.asfreq("1min", method="ffill")

Several columns can be assigned at once from a frame or a list of Series.
The targets and the value's columns pair by position.
The value's own names are ignored, as in pandas.
A target that does not exist is added.
A count or row mismatch is a ``ValueError`` that names it before any column changes.

.. code-block:: python

   df[["a", "b"]] = other[["x", "y"]]          # a gets x, b gets y
   df[["p", "q"]] = [s1, s2]                   # one Series per target
   df.loc[mask, ["a", "b"]] = selected         # the selected rows only

Replace
-------

``Series.replace`` and ``DataFrame.replace`` take pandas' forms:

- ``replace(old, new)``
- ``replace([old, ...], new)``
- ``replace([old, ...], [new, ...])`` (paired by position)
- ``replace({old: new, ...})``

Every match is found on the original values and applied together, so ``{1: 2, 2: 1}`` swaps.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Value
     - Rule
   * - A new ``None`` or ``pd.NA``
     - Makes the value null and keeps the column type.
   * - A new NaN
     - Makes it NaN.
   * - An old ``None`` or ``pd.NA``
     - Matches the nulls.
   * - An old NaN
     - Matches the NaN values.

A null is not a NaN, so pass both to catch both.

The column keeps its type.
A float into an integer column widens it.
A string needs a string column and a number a numeric one (``TypeError`` otherwise).
An old value the column type cannot hold matches nothing.
Bool, list and temporal columns raise on a
Series and are left alone by the frame form.

No form is ever ignored.
A call does one of three things.
It changes the values it names.
It leaves a column alone because no old value can match its type, or because it is a bool, list or temporal column.
It raises an error that names the problem.

.. code-block:: python

   s.replace([float("inf"), float("-inf")], pd.NA)   # infinities to null
   df.replace({0: None})                             # zero to null in every column that can hold it

Formulas as text: ``eval``
--------------------------

``df.eval(expr)`` evaluates Python expressions over the columns.
It is lowered by the same code as the source tier of ``apply`` and never run as Python code.
The text is parsed with ``ast``.

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Input
     - Result
   * - A bare name
     - A column or a ``KeyError``.
   * - A construct with no engine form
     - Raises ``DFTUtilsTranspileError`` naming it.
   * - ``df.eval("a / b")``
     - A Series.
   * - ``df.eval("m = a / b")``
     - A new frame with ``m`` added or replaced.
   * - ``df.eval("a.sum() / a.count()")`` or ``df.eval("math.sqrt(4)")``
     - One Python value, or None when the aggregate has no value (NaN on a numpy column of ``from_pandas``).
   * - Several lines
     - Run in order, each seeing the columns the lines before it made (with their types).
       Every line but the last is an assignment, and a last expression line returns its value.

The pandas operator rule applies:

- ``&`` and ``|`` mean ``and`` and ``or``, so a comparison needs no parentheses.
- ``a > 1 & b < 2`` is ``(a > 1) and (b < 2)``, where plain Python reads ``a > (1 & b) < 2``.
- ``&`` binds tighter than ``|``.
- ``~`` negates a mask.

The pandas ``.str`` accessor spelling works.
``func_name.str.contains("close|open")`` is a regex search, as in pandas.

These forms are supported.

- Column names and number literals.
- ``+ - * /`` with a number on either side.
- ``//`` and ``%``.
  Integer columns give integers, as Python does.
- ``**`` of columns and numbers on either side, such as ``a ** b`` or ``2 ** a``.
  Two integers give an integer that wraps around past 64 bits, and a negative exponent on an integer raises ``ValueError``, as pandas does.
  ``x ** 0`` and ``1 ** x`` are 1 on a null row too, and a Bool column raises ``TypeError``.
- Unary ``- +``.
  ``-`` of an unsigned column wraps around and keeps the type, as pandas does.
  ``-`` of a Bool is its logical not, as on the pandas ``boolean`` type.
- The aggregates ``sum``, ``mean``, ``median``, ``count``, ``min``, ``max``, ``prod``, ``nunique``, ``any``, ``all``, ``std(ddof=1)``, ``var(ddof=1)`` and ``quantile(q)`` of a column or a computed value, such as ``a / a.sum()`` or ``(a > 1).sum()``.
  Each one runs as an engine reduction before the line and skips nulls and NaN.
  A text column takes only ``count``, ``nunique``, ``min`` and ``max``.
  ``ddof`` is 0 or 1.
  An aggregate with no value, such as ``a.max()`` of an empty column, makes arithmetic with it null, where pandas raises ``TypeError`` for some operators.
- ``rank(method=, ascending=)``, ``cumsum``, ``cumprod``, ``cummax``, ``cummin``, ``diff(n)`` and ``shift(n)``, each over the rows in order.
- ``< <= > >= == !=``, chains too.
- ``and``, ``or``, ``not`` and ``x if c else y``.
  As in pandas, ``not`` and ``~`` of a signed integer are its bitwise not, so ``not 1`` is -2.
  An unsigned column raises.
  ``not`` of a Bool constant stays the logical not, as Python 3.16 drops ``~`` on a bool.
  Inside a call argument, such as ``@f(not True)``, it raises.
- Arithmetic on constants, such as ``x * (2 + 3)`` or ``x + @n * 2``, folds with Python's rules, as pandas does.
  A zero divisor of two constants, such as ``1 / 0``, raises ``ZeroDivisionError``.
  An integer column ``//`` or ``%`` a constant 0 gives 0, as pandas does on ``Int64``.
  A number ``//`` or ``%`` an integer column, such as ``7 // y``, keeps the column's integer type, and a zero divisor gives null.
  pandas gives that type only when no divisor row is 0, and ``Float64`` with inf or NA when one is.
  A folded integer that does not fit in int64 raises, such as a ``clip`` bound.
  An ``isin`` item can go up to the uint64 limit.
  An argument of constants, such as ``@f(2 * 3)``, reaches the function as one number.
- ``in`` and ``not in`` a list of constants, and ``x.isin([...])``.
  An item may be arithmetic on constants, such as ``x.isin([1 + 1])``.
  The list holds numbers, bools or strings, and an empty list matches nothing.
- ``True`` and ``False`` in a comparison, as a Bool value or as 1 and 0 against a number.
- ``x is None``.
- ``abs``, ``min``, ``max``, ``int``, ``float``, ``round`` (whole numbers) and ``len``.
- The ``math`` constants, such as ``math.pi`` and ``math.inf``, and any ``math`` function of constants, such as ``math.log(8, 2)`` or ``math.sqrt(a.sum())``, with no keyword arguments.
  ``@math.pi`` is the same when ``local_dict`` or the caller has ``math``.
- The one-argument ``math`` functions of a column, such as ``math.sqrt``, ``log1p``, ``sin`` and ``floor``.
  Outside the domain they give NaN or an infinity, as numpy.
- The string methods ``lower``, ``upper``, ``strip``, ``lstrip``, ``rstrip``, ``startswith``, ``endswith``, ``replace`` and ``contains``.
- ``x.str.split(sep).str[i]`` and ``rsplit`` for one part, null past the end, each with ``n``.
  A ``split`` separator of two or more characters has no regex character, where pandas reads it as a regex.
- ``@name`` for a Python variable.
  It can be a number, a string, a bool, a list, a NumPy array or a Series.
- ``@f(...)`` and ``@np.sqrt(...)`` call a Python function on the Series of their arguments.
  The function gives a Series or a 1-D NumPy array of the frame's length, or a scalar.
- A bare ``f(...)`` or ``np.sqrt(...)`` of a function or a module in ``local_dict`` is the same call, where pandas raises.
  ``abs``, ``min``, ``max``, ``int``, ``float``, ``len``, ``round`` and ``math`` keep their engine forms, unless ``local_dict`` gives that name another function.
- A number constant ``in`` a list, such as ``x > 1 and 1 in [1, 2]``, inside a larger expression.
  A string constant ``in`` a constant raises, as pandas gives an answer that depends on the container.
- A compare of two number, Bool or string constants, such as ``b and "a" < "b"``, is a Bool constant inside a larger expression.
  ``==`` and ``!=`` of two string constants raise, as pandas gives False for ``"a" == "a"``.
- A condition that is a constant alone, such as ``1 == 1``, ``True`` or ``1 in [1, 2]``, is that Bool on every row of a frame with at least one column.
- A number ``in`` a column and ``isin`` of one value raise ``TypeError``, as pandas tests the index labels for the first.
  An operator result such as ``(x + 1)`` ``in`` a string raises ``TypeError`` too, as pandas does.
  So does ``isin`` of a computed value such as ``x.isin(1 + 1)``, and ``not`` or ``~`` of a float.
- A NumPy ufunc such as ``@np.equal(x, 3)`` runs on the exact values and gives null where an argument is null.
  As in pandas, ``@np.power(x, 0)`` is 1 and ``@np.bitwise_or(b, True)`` is True on a null row.
  A NaN result is null, as pandas reads it on a nullable column, except from ``negative``, ``positive`` and ``absolute``.
  A null row runs on the value pandas stores there (NaN, 1 or False), and an operator ufunc such as ``np.divide`` ignores NumPy float errors, as in pandas.
  On a column, a ufunc takes only Bool, Int64, UInt64 and Float64 columns with no NaN, Python Bools and real numbers, NumPy arrays of these four types with one value per row and no NaN, lists or tuples of one Python Bool or real number type, each below 2**63 in size, in the arithmetic and compare ufuncs, and a nested call only when it is a NumPy ufunc of a column.
  It raises for other values, such as a narrower column type, a NumPy scalar, text, a null, a NaN or a pandas Series, as pandas promotes them in other ways, and where pandas and NumPy give different answers:
  ``bitwise_and``, ``bitwise_or`` or ``bitwise_xor`` of a Bool and a number,
  ``divide``, ``floor_divide``, ``remainder`` or ``power`` of a Bool column,
  ``floor_divide`` or ``remainder`` of whole numbers by a divisor column, array or list that holds a zero, and ``fmod`` of whole numbers by any zero,
  an unsigned integer column or array with a signed or Bool column or array, a list on an unsigned column, a result that is not Bools or numbers,
  a keyword argument such as ``out=``, a ufunc that does not give one value per row such as ``matmul`` or ``divmod``,
  and a list or array of another length than the frame.
  A variable reaches the function as given, so a NumPy array keeps its own dtype, as in pandas.
  On NumPy arrays alone it gives the NumPy answer, as pandas does.
  An argument is a constant, a variable or column text; a constant phrase such as ``1 in [1]`` raises.
  Another function gets the Series, where NumPy reads a null as NaN.
- ``x.isna()``, ``isnull()``, ``notna()`` and ``notnull()``.
- On an integer column, ``fillna``, ``clip``, ``where`` and ``mask`` keep its type.
  A whole float, such as ``x.fillna(2.0)``, counts as its integer.
  When the column holds a null, pandas holds it as a nullable type.
  Then a value the type cannot hold, such as ``x.fillna(0.5)``, ``x.clip(0, 2.5)`` or ``u.fillna(-1)`` on a ``UInt64`` column, raises the error and message of pandas.
  pandas raises only when a row is replaced, but the engine raises before it reads a row.
  A column with no null widens as a NumPy column does in pandas, such as ``x.clip(1.5, 2.5)`` to ``Float64``.
  A ``clip`` bound that no value of the type passes, such as ``u.clip(-1)``, replaces nothing, as in pandas.

Nulls propagate as the column operators
propagate them (``a > 1`` is null where ``a`` is), where pandas compares NaN as
false.
``(x.isna() | x == 0)`` is true where ``x`` is null or NaN, as in pandas.

These forms are not supported, each with an error that names it.

- ``@`` matrix products and backtick column names.
- ``inplace``.
- ``skipna=``, ``rank(pct=)`` and ``pct_change``.
- Bitwise ``&`` ``|`` ``~`` on integer columns.
- Attribute access.
- Subscripts other than a split part.
- Lambdas and comprehensions.
- String methods beyond the list.

A ``LazyFrame`` has no ``eval``, because an aggregate needs a whole pass over the rows before the line runs.
Call ``collect()`` first, or write the formula with ``col("a")`` expressions.

.. code-block:: python

   df.eval("m = a / b\nn = m * 100\nn + c")      # three lines, one result
   df.eval("io_cat == 3 and func_name.str.contains('close') and ~func_name.str.contains('dir')")
   df.eval("(x.isna() | x == 0) & (y.isna() | y == 0)")
   df.eval('host = proc_name.str.split("#").str[1]')
   df.query("time_range in @keys", local_dict={"keys": [1, 3]})
   df.eval("share = a / a.sum()\nabove = a > a.mean()\nstep = a.diff()")
   df.eval("(a - a.mean()) / a.std()")
   df.eval("math.pi * a ** b")
   df.eval("a.sum() / a.count()")                # one number

Left out, and why
------------------

- ``to_period``: a Period is a span, not an instant; ``dt.floor``,
  ``resample`` and the calendar parts give the same buckets.
- ``dt.strftime`` takes the directives of ``Series.dt_format`` only. Other
  directives raise ``ValueError``.
- ``MultiIndex`` methods, ``align`` / ``reindex``: they follow the row index
  (``Series`` labels exist, the lookup and reindex methods do not yet).
- Plotting, styling, ``attrs`` / ``flags``, the file writers beyond
  Parquet / CSV / IPC: not this engine's layer.
- ``GroupBy.fillna(value)``: pandas deprecates it; ``ffill`` / ``bfill``
  are the spellings.

NaN and null
------------

A float column can hold a null and a NaN, and they are two different things.
A null is a missing value.
A NaN is a number that is not a number, a value of the column.
The Polars names see them apart and the pandas names see them as one.

The Polars names keep NaN as a value.

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Names
     - See
   * - ``is_null``, ``is_not_null``, ``fill_null``, ``drop_nulls``
     - Only the nulls.
   * - ``is_nan``, ``is_not_nan``, ``fill_nan``, ``drop_nans``
     - Only the NaN.

- ``is_nan`` and ``is_not_nan`` give null for a null row.
- ``fill_nan(None)`` turns each NaN into a null.
- These names exist on ``Series``, ``Expr``, ``DataFrame`` and ``LazyFrame``.
- ``is_nan`` and ``is_not_nan`` exist only on ``Series`` and ``Expr``, as in Polars.
- A frame applies ``fill_nan`` and ``drop_nans`` to its float columns and leaves the other columns as they are.
- A column of another type has no NaN, so ``fill_nan`` and ``drop_nans`` return it unchanged.

The pandas names treat NaN as missing, as pandas does.

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Call
     - Rule
   * - ``isna``, ``isnull``, ``notna``, ``notnull``
     - True or false for a null and for a NaN of a float column.
       On a column of any other type they test only the nulls.
   * - ``fillna(value)``
     - Fills the nulls and the NaN.
       Runs ``fill_nan(value)`` then ``fill_null(value)``.
       On a frame it also takes a ``{column: value}`` mapping.
   * - ``dropna()``
     - Drops the rows with a null or a NaN.
       Runs ``drop_nulls()`` then ``drop_nans()``.
       On a frame it keeps its ``how``, ``thresh``, ``subset`` and ``axis`` keywords.

Inside the library, a method that must see only the nulls uses the Polars name.
``first_valid_index`` and ``last_valid_index`` skip nulls only.

A function given to ``apply`` and an expression given to ``df.eval`` use the pandas names as pandas does.
``lambda x: x.isna()``, ``lambda x: x.fillna(0)`` and ``df.eval("x.isna()")`` treat a NaN of a float column as missing.
``x is None`` tests only the nulls.

The quantile of a group is exact.
``col("x").quantile(q, interpolation)``, ``percentile(p)`` and ``median()`` keep every present value of the group, 8
bytes each.
They merge partial states by concatenation, and spill across groups under
the aggregation memory budget.
When the values of a group do not fit in memory, a lazy group-by under a memory budget or a hard limit sorts them on disk.
In any other plan one group's values must fit in memory when the group is finalized.
``approx_quantile(q)`` is the bounded-memory DDSketch
estimate.
A reduction over no rows with no key is one row (``sum`` 0, the rest
null), typed as the columns are, and a ``sum`` of a text column raises as it
does over rows, in every way a plan runs. A trace scan whose pushed filter
keeps no chunk gives the column names and no row for ``sum``, ``min``, ``max``
and ``mean``.

See also
---------

- :doc:`dataframe` for the engine-first frame API.
- :doc:`time-windows` for the window functions and time buckets.
- :doc:`series` for the column op catalog.
