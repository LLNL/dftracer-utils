:description: How the native columnar engine works: typed columns, encodings, Highway SIMD vectorization, and zero-copy Arrow export.
:page-type: concept

.. _columnar-engine:
.. _columnar_engine:
.. _how-the-columnar-engine-vectorizes:
.. _simd:

The columnar engine
===================

.. seealso::

   :doc:`../cpp_api/dataframe` for the C++ ``dataframe`` API reference.
   :doc:`dataframe-model` for column encodings and memory layout.
   :doc:`fused-scan` for batch event parsing.

What this explains: how ``dftracer-utils`` computes over trace data using a native columnar engine.
The engine processes typed columns with portable SIMD kernels and exports data to Arrow without copying.
Results from the View aggregation path materialize into this engine.
A completed query produces a columnar batch ready for Arrow, pandas, or further kernel operations.

Engine architecture and column encodings
----------------------------------------

- **Columns, not rows**: a batch consists of typed columns in contiguous memory buffers.
  Analytics scan individual columns sequentially, ensuring cache efficiency and clean vectorization.
- **Encodings**: a column uses one of six encodings.
  A ``FLAT`` column stores contiguous values.
  A ``CONSTANT`` column stores one value across a logical length.
  A ``DICTIONARY`` column stores values indexed into a base dictionary.
  A ``SELECTION`` column provides a view over a base column without data movement.
  A ``VIEW`` column holds 16-byte views for string or binary data, matching Arrow ``string_view``.
  Values up to 12 bytes sit inline in the view.
  Longer values store a prefix, a buffer index, and an offset into buffers held by the column.
  A ``CHUNKED`` column stores rows across multiple underlying chunks in sequence.
  Dictionary and selection encodings store repeated strings once, such as host names and categories.
  A View scan builds a dictionary over views when a batch contains repetitive values.
  It selects a dictionary when distinct values are at most a quarter of the row count.
  Otherwise, the scan creates a direct view column.
  Both representations point into the scan string table.
  Concatenating string columns preserves views and dictionaries over existing buffers without copying bytes.
- **SIMD kernels**: filters, comparisons, and reductions evaluate through Highway.
  A kernel is written once and dispatched at runtime to the widest vector instruction set supported by the host CPU.
- **Zero-copy Arrow export**: batches export through the Arrow C Data Interface without rebuilding cells.
  Data crosses into pandas or pyarrow without allocations.
  The one copy is text that ``from_arrow`` read as ``string`` or ``binary``: the engine holds it as views and copies it back into that type.
  A joined ``large_string`` or ``large_binary`` column is held as views too, and Arrow has no large view type, so its export copies the same way.
  An empty result exports as a valid empty struct.
- **Operators**: relational and reshape operations are native ``DataFrame`` methods that return ``DataFrame`` objects.
  These include ``join``, ``asof``, ``interval``, ``window``, ``gap_fill``, ``unnest``, ``explode``, ``melt``, ``pivot``, and ``concat``; see :doc:`../api/dataframe`.
  Per-column operations are native ``Series`` methods; see :doc:`../api/series`.
  These include ``sort``, ``argsort``, ``rank``, ``rolling``, and ``search_sorted``.
  Arrow conversion occurs only at user boundaries.

.. mermaid::

   graph LR
       Scan["Fused scan"] --> Batch["dataframe::DataFrame<br/>(typed columns)"]
       Batch --> Kernels["SIMD kernels<br/>(Highway)"]
       Kernels --> Arrow["Arrow C Data<br/>(zero-copy)"]
       Arrow --> Pandas["pandas / pyarrow"]

How the engine fits the query pipeline
--------------------------------------

The View serves as the query interface, returning columnar batches upon execution.
An index record scan groups, buckets, aggregates, and collects data in a single pass:

.. code-block:: python

   records = (
       viewer.group_by("cat", "name")
             .time_bucket(1_000_000)   # 1 second buckets, microsecond ts
             .agg(...)                 # the metrics to compute
             .collect_index_records()  # -> IndexRecords of frames, Arrow-ready
   )
   frame = records.regular.to_pandas()  # complete calls and producer aggregates

Because results are already columnar and Arrow-compatible, converting to pandas copies no data.
In C++, the same execution path returns a ``dataframe::DataFrame``, and ``dataframe::to_arrow`` exports it.

Portable SIMD: one kernel, many instruction sets
------------------------------------------------

A filter or comparison over a million rows is fast only if it processes several values per CPU instruction.
Hand-writing loops for SSE4, AVX2, and AVX-512 on x86, or NEON and SVE on ARM, multiplies kernel implementations.
That duplication creates a maintenance burden across targets.

Engine kernels in ``src/dftracer/utils/dataframe/kernels/`` are written once against `Highway <https://github.com/google/highway>`_.
Highway is vendored at version 1.4.0 in ``cmake/modules/Dependencies.cmake``.
This portable library compiles a templated body against several vector targets.
It dispatches to the widest instruction set supported by the host CPU, chosen once at load time.
A kernel file includes ``hwy/foreach_target.h`` to compile per target inside an ``HWY_NAMESPACE``.
It exports variants with ``HWY_EXPORT`` and reaches them through ``HWY_DYNAMIC_DISPATCH``:

.. code-block:: cpp

   // dataframe/kernels/arithmetic.cpp
   #undef HWY_TARGET_INCLUDE
   #define HWY_TARGET_INCLUDE "dftracer/utils/dataframe/kernels/arithmetic.cpp"
   #include <hwy/foreach_target.h>
   #include <hwy/highway.h>
   // ... AddKernel etc. defined once inside HWY_NAMESPACE ...
   HWY_EXPORT(AddKernel);
   // at the call site:
   HWY_DYNAMIC_DISPATCH(AddKernel)(t, pa, pb, po, n);

The kernel body is written against ``hn::ScalableTag<T>`` and operations like ``Lanes``, ``Load``, ``Gt``, and ``Set``.
It contains no architecture-specific instructions.
A machine lacking extended vector instruction sets executes the same source through Highway's scalar target.
One kernel runs on laptops, AVX-512 nodes, and ARM servers without architecture-specific branching.

Batches, not rows: why the scan feeds kernels this way
------------------------------------------------------

Vectorizing kernels pays off only when input data is contiguous and typed.
Iterating over parsed JSON objects defeats vectorization before a kernel begins.
The trace scan ensures that never happens.
As described in :doc:`fused-scan`, the parser turns each event into a plain batch.
It passes the entire batch to every fold as a single unit instead of dispatching virtual calls per event.
A fold ``step`` receives a ``dstd::Span<const FoldEvent>`` or the raw batch seen in plugin ``on_batch``.
Processing the entire span amortizes per-event overhead across the batch.

A ``Series`` maintains this batch-grained structure in the :doc:`dataframe-model`.
Column encodings keep data dense and typed so SIMD kernels operate efficiently.
A ``FLAT`` column provides contiguous memory that kernels load directly.
``CONSTANT`` and ``SELECTION`` avoid materializing redundant data.
``DICTIONARY`` allows string predicates to compare compact integer keys instead of full byte sequences.
Each encoding keeps data dense and typed, satisfying the requirements of portable SIMD.

.. mermaid::

   graph LR
       Scan["Fused scan<br/>(parse once)"] --> Batch["POD batch<br/>(no per-row dispatch)"]
       Batch --> Series["Series<br/>(FLAT/CONSTANT/DICTIONARY/SELECTION/VIEW/CHUNKED)"]
       Series --> Kernel["Highway kernel<br/>(one body, runtime-dispatched)"]
       Kernel --> ISA["SSE4 / AVX2 / AVX-512 / NEON<br/>(picked at load time)"]

Why vectorization and batched scans belong together
---------------------------------------------------

Portable SIMD and batch-at-a-time processing solve throughput from complementary angles.
Highway eliminates redundant kernel implementations across CPU architectures.
The fused scan delivers contiguous, typed data in batch increments.
Either optimization in isolation leaves performance on the table.
A vectorized kernel fed one row at a time is bottlenecked by dispatch overhead.
Conversely, a batched scan feeding scalar loops underutilizes available vector registers.
Together, they enable multi-gigabyte trace queries to execute at native vector width without architecture-specific code.

Native frame and column operations
----------------------------------

A materialized ``DataFrame`` carries operations that stay entirely in the engine.
Each operation is a C++ ``dataframe`` primitive in ``batch_ops`` or the kernels.
The same operations back both the Python API and the C++ engine.
Arrow is never in the loop during execution.
These conversion methods convert only at the edge:

- ``to_arrow()``
- ``to_pandas()``
- ``to_polars()``

``DataFrame`` is picklable and imports into Arrow without copies via ``__arrow_c_stream__``.
``to_ipc()`` serializes the frame to an Arrow IPC byte stream for transport, readable without pyarrow.

Arrow interop goes through the Arrow C Stream Interface, crossing boundaries without materialized copies.
``__arrow_c_stream__`` is implemented on ``Series``, ``DataFrame`` and ``LazyFrame``.
This enables these calls:

.. code-block:: python

   pa.chunked_array(series)
   pa.table(df)
   pl.DataFrame(lf)
   pa.RecordBatchReader.from_stream(lf)

A ``LazyFrame`` stream executes the query in a background task, converting one batch per ``get_next`` call.
Its ``release`` callback cancels the query and waits for background execution to stop.

C++ provides matching functions in ``dftracer/utils/arrow/stream.h``.
``to_arrow_stream`` exports a ``dataframe::Series``, a ``dataframe::DataFrame``, or a ``dataframe::LazyFrame``.
To import, use ``series_from_arrow_stream``, ``dataframe_from_arrow_stream``, and ``lazyframe_from_arrow_stream``.
A lazy frame pulls one batch per scan from its stream and rejects repeated scans.
When a failure occurs, ``get_next`` returns ``EIO`` and records the message in ``get_last_error``.
A non-``None`` ``requested_schema`` is rejected.

The first batch of a ``LazyFrame`` stream fixes its schema.
When every query source declares its columns, subsequent batches must share that exact schema.
A batch with mismatched columns terminates the stream with ``EIO``.
Use ``collect()`` when columns vary across declared sources.
When a source is schemaless, the stream adds an ``_extra`` string column.
Columns absent from the first batch, or whose types change, are packed into ``_extra`` as a JSON object per row.
``Series.from_arrow`` also accepts a ``pyarrow.ChunkedArray`` and preserves one chunk per batch.

The tables below list the complete operation catalog, linking to Python references.
C++ ``dataframe`` methods mirror them directly.
See :doc:`../cpp_api/dataframe`.

``hash_partition`` and ``concat`` form the distributed shuffle and merge pair:

1. Split partitions with ``hash_partition`` so equal keys co-locate.
2. Execute ``group_by`` or ``join`` locally.
3. Re-aggregate the concatenated partial results.

``concat`` acts as a UNION ALL operation:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Mode
     - Rule
   * - ``how="vertical"`` (the default)
     - It requires an identical schema across inputs.
   * - ``how="diagonal"``
     - It performs a schema union.
       It unions distinct columns, fills absent columns with nulls and promotes mixed numeric types to float.

.. list-table:: DataFrame operations
   :header-rows: 1
   :widths: 22 78

   * - Category
     - Operations
   * - Projection
     - :py:meth:`~dftracer.utils.DataFrame.select`, :py:meth:`~dftracer.utils.DataFrame.rename`, :py:meth:`~dftracer.utils.DataFrame.with_column`, :py:meth:`~dftracer.utils.DataFrame.with_row_index`
   * - Row selection
     - :py:meth:`~dftracer.utils.DataFrame.filter`, :py:meth:`~dftracer.utils.DataFrame.query`, :py:meth:`~dftracer.utils.DataFrame.head`, :py:meth:`~dftracer.utils.DataFrame.tail`, :py:meth:`~dftracer.utils.DataFrame.slice`, :py:meth:`~dftracer.utils.DataFrame.reverse`, :py:meth:`~dftracer.utils.DataFrame.take`, :py:meth:`~dftracer.utils.DataFrame.sample`
   * - Ordering
     - :py:meth:`~dftracer.utils.DataFrame.sort`, :py:meth:`~dftracer.utils.DataFrame.sort_by`, :py:meth:`~dftracer.utils.DataFrame.sort_by_multi`, :py:meth:`~dftracer.utils.DataFrame.top_k`, :py:meth:`~dftracer.utils.DataFrame.topk`
   * - Relational
     - :py:meth:`~dftracer.utils.DataFrame.join`, :py:meth:`~dftracer.utils.DataFrame.group_by`, :py:meth:`~dftracer.utils.DataFrame.group_by_dynamic`, :py:meth:`~dftracer.utils.DataFrame.concat`, :py:meth:`~dftracer.utils.DataFrame.union`, :py:meth:`~dftracer.utils.DataFrame.distinct`, :py:meth:`~dftracer.utils.DataFrame.unique`, :py:meth:`~dftracer.utils.DataFrame.drop_duplicates`
   * - Reshape
     - :py:meth:`~dftracer.utils.DataFrame.melt`, :py:meth:`~dftracer.utils.DataFrame.unpivot`, :py:meth:`~dftracer.utils.DataFrame.pivot`, :py:meth:`~dftracer.utils.DataFrame.unnest`, :py:meth:`~dftracer.utils.DataFrame.explode`, :py:meth:`~dftracer.utils.DataFrame.to_dummies`
   * - Time / windows
     - :py:meth:`~dftracer.utils.DataFrame.window`, :py:meth:`~dftracer.utils.DataFrame.gap_fill`, :py:meth:`~dftracer.utils.DataFrame.asof`, :py:meth:`~dftracer.utils.DataFrame.interval`
   * - Nulls / inspection
     - :py:meth:`~dftracer.utils.DataFrame.drop_nulls`, :py:meth:`~dftracer.utils.DataFrame.fill_null`, :py:meth:`~dftracer.utils.DataFrame.is_duplicated`, :py:meth:`~dftracer.utils.DataFrame.is_unique`, :py:meth:`~dftracer.utils.DataFrame.describe`, :py:meth:`~dftracer.utils.DataFrame.null_count`, :py:meth:`~dftracer.utils.DataFrame.keys`, :py:meth:`~dftracer.utils.DataFrame.column_index`
   * - Distributed
     - :py:meth:`~dftracer.utils.DataFrame.hash_partition`
   * - Expressions
     - :py:meth:`~dftracer.utils.DataFrame.apply`
   * - Interop
     - :py:meth:`~dftracer.utils.DataFrame.from_arrow`, :py:meth:`~dftracer.utils.DataFrame.from_pandas`, :py:meth:`~dftracer.utils.DataFrame.from_polars`, :py:meth:`~dftracer.utils.DataFrame.from_parquet`, :py:meth:`~dftracer.utils.DataFrame.from_dict`, :py:meth:`~dftracer.utils.DataFrame.from_numpy`, :py:meth:`~dftracer.utils.DataFrame.to_arrow`, :py:meth:`~dftracer.utils.DataFrame.to_pandas`, :py:meth:`~dftracer.utils.DataFrame.to_polars`, :py:meth:`~dftracer.utils.DataFrame.to_ipc`

.. list-table:: Series operations
   :header-rows: 1
   :widths: 22 78

   * - Category
     - Operations
   * - Reductions
     - :py:meth:`~dftracer.utils.Series.sum`, :py:meth:`~dftracer.utils.Series.min`, :py:meth:`~dftracer.utils.Series.max`, :py:meth:`~dftracer.utils.Series.mean`, :py:meth:`~dftracer.utils.Series.median`, :py:meth:`~dftracer.utils.Series.quantile`, :py:meth:`~dftracer.utils.Series.variance`, :py:meth:`~dftracer.utils.Series.stddev`, :py:meth:`~dftracer.utils.Series.skewness`, :py:meth:`~dftracer.utils.Series.kurtosis`, :py:meth:`~dftracer.utils.Series.count`, :py:meth:`~dftracer.utils.Series.product`, :py:meth:`~dftracer.utils.Series.mode`, :py:meth:`~dftracer.utils.Series.nunique`, :py:meth:`~dftracer.utils.Series.arg_min`, :py:meth:`~dftracer.utils.Series.arg_max`, :py:meth:`~dftracer.utils.Series.all`, :py:meth:`~dftracer.utils.Series.any`, :py:meth:`~dftracer.utils.Series.is_sorted`, :py:meth:`~dftracer.utils.Series.dot`
   * - Elementwise math
     - :py:meth:`~dftracer.utils.Series.abs`, :py:meth:`~dftracer.utils.Series.clip`, :py:meth:`~dftracer.utils.Series.round`, :py:meth:`~dftracer.utils.Series.ceil`, :py:meth:`~dftracer.utils.Series.floor`, :py:meth:`~dftracer.utils.Series.trunc`, :py:meth:`~dftracer.utils.Series.sign`, :py:meth:`~dftracer.utils.Series.negate`, :py:meth:`~dftracer.utils.Series.sqrt`, :py:meth:`~dftracer.utils.Series.exp`, :py:meth:`~dftracer.utils.Series.log`
   * - Cumulative / windowed
     - :py:meth:`~dftracer.utils.Series.cumsum`, :py:meth:`~dftracer.utils.Series.cummax`, :py:meth:`~dftracer.utils.Series.cummin`, :py:meth:`~dftracer.utils.Series.cum_prod`, :py:meth:`~dftracer.utils.Series.cum_count`, :py:meth:`~dftracer.utils.Series.diff`, :py:meth:`~dftracer.utils.Series.pct_change`, :py:meth:`~dftracer.utils.Series.shift`, :py:meth:`~dftracer.utils.Series.interpolate`, :py:meth:`~dftracer.utils.Series.rolling`, :py:meth:`~dftracer.utils.Series.rolling_var`, :py:meth:`~dftracer.utils.Series.rolling_std`, :py:meth:`~dftracer.utils.Series.rolling_median`, :py:meth:`~dftracer.utils.Series.rolling_quantile`, :py:meth:`~dftracer.utils.Series.ewm_mean`, :py:meth:`~dftracer.utils.Series.ewm_std`
   * - Ordering / selection
     - :py:meth:`~dftracer.utils.Series.sort`, :py:meth:`~dftracer.utils.Series.argsort`, :py:meth:`~dftracer.utils.Series.rank`, :py:meth:`~dftracer.utils.Series.top_k`, :py:meth:`~dftracer.utils.Series.bottom_k`, :py:meth:`~dftracer.utils.Series.head`, :py:meth:`~dftracer.utils.Series.tail`, :py:meth:`~dftracer.utils.Series.reverse`, :py:meth:`~dftracer.utils.Series.slice`, :py:meth:`~dftracer.utils.Series.take`, :py:meth:`~dftracer.utils.Series.filter`, :py:meth:`~dftracer.utils.Series.search_sorted`
   * - Distinct / binning
     - :py:meth:`~dftracer.utils.Series.unique`, :py:meth:`~dftracer.utils.Series.value_counts`, :py:meth:`~dftracer.utils.Series.cut`, :py:meth:`~dftracer.utils.Series.qcut`, :py:meth:`~dftracer.utils.Series.sample`
   * - Masks / predicates
     - :py:meth:`~dftracer.utils.Series.gt`, :py:meth:`~dftracer.utils.Series.ge`, :py:meth:`~dftracer.utils.Series.lt`, :py:meth:`~dftracer.utils.Series.le`, :py:meth:`~dftracer.utils.Series.eq`, :py:meth:`~dftracer.utils.Series.ne`, :py:meth:`~dftracer.utils.Series.compare`, :py:meth:`~dftracer.utils.Series.is_between`, :py:meth:`~dftracer.utils.Series.is_in`, :py:meth:`~dftracer.utils.Series.is_null`, :py:meth:`~dftracer.utils.Series.is_nan`, :py:meth:`~dftracer.utils.Series.is_finite`, :py:meth:`~dftracer.utils.Series.is_infinite`, :py:meth:`~dftracer.utils.Series.is_unique`, :py:meth:`~dftracer.utils.Series.is_duplicated`, :py:meth:`~dftracer.utils.Series.logical`, :py:meth:`~dftracer.utils.Series.logical_not` (``&``, ``|``, and ``~`` between masks)
   * - Arithmetic
     - :py:meth:`~dftracer.utils.Series.add`, :py:meth:`~dftracer.utils.Series.sub`, :py:meth:`~dftracer.utils.Series.mul`, :py:meth:`~dftracer.utils.Series.div`, :py:meth:`~dftracer.utils.Series.add_scalar`, :py:meth:`~dftracer.utils.Series.sub_scalar`, :py:meth:`~dftracer.utils.Series.mul_scalar`, :py:meth:`~dftracer.utils.Series.div_scalar`
   * - Strings
     - :py:meth:`~dftracer.utils.Series.str_eq`, :py:meth:`~dftracer.utils.Series.str_contains`, :py:meth:`~dftracer.utils.Series.str_starts_with`, :py:meth:`~dftracer.utils.Series.str_ends_with`, :py:meth:`~dftracer.utils.Series.str_matches`, :py:meth:`~dftracer.utils.Series.str_like`, :py:meth:`~dftracer.utils.Series.str_len_bytes`, :py:meth:`~dftracer.utils.Series.str_len_chars`, :py:meth:`~dftracer.utils.Series.str_find`, :py:meth:`~dftracer.utils.Series.str_slice`, :py:meth:`~dftracer.utils.Series.str_split`, :py:meth:`~dftracer.utils.Series.str_replace`, :py:meth:`~dftracer.utils.Series.str_replace_all`, :py:meth:`~dftracer.utils.Series.str_regex_replace`, :py:meth:`~dftracer.utils.Series.str_strip`, :py:meth:`~dftracer.utils.Series.str_lstrip`, :py:meth:`~dftracer.utils.Series.str_rstrip`, :py:meth:`~dftracer.utils.Series.str_pad_start`, :py:meth:`~dftracer.utils.Series.str_pad_end`, :py:meth:`~dftracer.utils.Series.str_zfill`, :py:meth:`~dftracer.utils.Series.to_lowercase`, :py:meth:`~dftracer.utils.Series.to_uppercase`
   * - Nulls / structure
     - :py:meth:`~dftracer.utils.Series.drop_nulls`, :py:meth:`~dftracer.utils.Series.fillna`, :py:meth:`~dftracer.utils.Series.cast`, :py:meth:`~dftracer.utils.Series.dictionary_encode`, :py:meth:`~dftracer.utils.Series.materialize`, :py:meth:`~dftracer.utils.Series.share`, :py:meth:`~dftracer.utils.Series.child`, :py:meth:`~dftracer.utils.Series.num_children`
   * - Interop
     - :py:meth:`~dftracer.utils.Series.from_arrow`, :py:meth:`~dftracer.utils.Series.from_pandas`, :py:meth:`~dftracer.utils.Series.from_polars`, :py:meth:`~dftracer.utils.Series.from_numpy`, :py:meth:`~dftracer.utils.Series.from_list`, :py:meth:`~dftracer.utils.Series.to_arrow`, :py:meth:`~dftracer.utils.Series.to_pandas`, :py:meth:`~dftracer.utils.Series.to_numpy`, :py:meth:`~dftracer.utils.Series.to_polars`

``group_by``, ``group_by_dynamic``, and ``pivot`` take per-group aggregates.
Supported aggregations include ``sum``, ``min``, ``max``, ``count``, ``mean``, ``var``, ``std``, ``skew``, and ``kurt``.
They also support ``first`` and ``last``, which select the first and last non-null values in row order.
``first`` and ``last`` merge order-independently, ensuring consistent parallel and distributed results.

Aggregate result types follow consistent rules across ``collect()``, lazy plan schemas, and spilled aggregate state:

.. list-table::
   :header-rows: 1

   * - Aggregate
     - Column type
     - Result type
   * - ``min``, ``max``, ``first``, ``last``
     - Timestamp, Date32, Date64, Time32, Time64, Duration
     - Column type, preserving unit and timezone
   * - ``sum``
     - Duration
     - Matching Duration
   * - ``mean``
     - Timestamp, Duration
     - Matching type, computed as exact integer sum divided by count
   * - ``sum``, ``min``, ``max``, ``first``, ``last``
     - Other numeric column
     - Int64, Uint64, or Float64, matching signedness or float
   * - ``count``, ``count_valid``
     - Any column
     - Int64
   * - ``mean``, ``var``, ``std``, ``skew``, ``kurt``
     - Other column
     - Float64

Summing a Timestamp column produces Int64 without a time unit.

A group without values returns null for ``min``, ``max``, ``first``, ``last``, and ``mean``.
It returns zero for ``sum`` and ``count_valid``.
Shortcut aggregations like ``group_by(keys).max()`` retain temporal columns in their original types.

Moment statistics ``variance``, ``stddev``, ``skewness``, and ``kurtosis`` reduce values with Highway SIMD passes.
``abs``, ``clip``, and ``round`` are Highway kernels.
``rank`` reuses the SIMD ``argsort`` kernel.
``cumsum``, ``cummax``, ``cummin``, and ``rolling`` execute sequential scans using running accumulators or monotonic deques.

Relational and ordering operations share parity on the View interface.
``TraceViewer`` exposes ``group_by``, ``agg``, ``join``, ``limit``, ``sort_by``, and ``topk``.
The View records operations in its execution plan and applies ordering to aggregated results with the same SIMD kernels.
Because the underlying implementation is identical, calling ``view.group_by(...).agg(...).topk("count", 10)`` produces the same rows as ``view.group_by(...).agg(...).collect().topk("count", 10)``.

Fixed-width numeric sorting in ``sort_by`` and ``topk`` uses Highway ``VQSort`` and ``VQPartialSort``.
This pairs order-preserving keys with indices.
Strings, nested types, and columns with null values use a stable scalar sort.
``quantile`` sorts values using SIMD ``VQSort``.

.. code-block:: python

   batch = view.group_by("cat").agg("count", "sum:dur").collect()
   worst = batch.sort_by("sum_dur", descending=True).head(10)   # all in the engine
   p99 = batch["sum_dur"].quantile(0.99)
   merged = part_a.concat(part_b, part_c)                        # distributed merge

Write your own column kernel
----------------------------

This section is for power users authoring custom column kernels and expressions in Python.

``columnar`` evaluates a Polars-style column expression on the native dataframe engine.
The engine uses a native SIMD columnar format backed by Highway kernels and returns a native ``Series``.
Every unit is a column.
The expression reads typed columns and produces a column.
A scanned ``View`` batch is a ``DataFrame`` of typed columns.
Arrow, pandas, or polars appear only upon explicit request through zero-copy edge conversions:

.. code-block:: python

   batch = view.group_by("cat").agg("count", "sum:dur").collect()  # -> DataFrame

   avg = (F.sum_dur / F.count).apply(batch)   # -> Series, all in the engine
   avg.to_arrow()                             # pyarrow.Array, zero-copy
   avg.to_pandas()                            # pandas Series

   batch.to_arrow()    # pyarrow.Table
   batch.to_pandas()   # pandas DataFrame
   batch.to_polars()   # polars DataFrame

``collect()`` returns a ``DataFrame`` directly.
Post-aggregation derived metrics remain entirely within the engine without creating intermediate Arrow structures.
``apply`` accepts a ``DataFrame``, a dictionary mapping names to ``Series``, or a ``pyarrow.Table``.
Table columns import into the engine at the boundary without copy overhead.

``apply`` compiles the expression to a flat program.
It evaluates the program fused in one parallel chunked pass named ``vec_eval``.
The column processes in cache-sized chunks.
Each chunk executes the entire expression through a stack machine over SIMD kernels on input slices without copying data.
Intermediate buffers stay chunk-sized instead of allocating full columns.
Chunks execute across runtime worker threads using ``Runtime::parallel_for``.
The result matches the per-node path, which serves constant or unfused expressions.

.. code-block:: python

   from dftracer.utils import F, lit

   ms = F.dur * lit(0.001) + F.ts     # int * float lit + float -> float
   bucket = F.dur.ilog2()             # log2 bucket, a SIMD prim kernel
   rate = F.bytes / F.dur             # SIMD float division

``F.dur`` or ``col("dur")`` references a column.
``lit(...)`` marks a scalar, ensuring strings are not mistaken for column references.

Each operator lowers to a SIMD kernel on typed columns.
These include ``dftu_series_add``, ``dftu_series_mul_scalar``, ``dftu_series_div``, ``dftu_series_cast`` and ``dftu_series_prim``.
Mixed integer and float operands promote to ``double`` through casts.
Arithmetic operations and scalar broadcasts evaluate over numeric columns.

Numeric primitives are unary methods over 64-bit integer columns.
These include ``ilog2``, ``bit_width``, ``popcount``, ``clz``, ``ctz`` and ``mix64``.
They share ``prims.h`` with the JIT plugin path, guaranteeing identical results.

Chunked columns evaluate chunk by chunk, retaining chunked structure.

Scalar comparisons like ``F.dur > lit(1000)`` lower to ``dftu_series_compare`` and yield boolean columns.
Combine boolean masks with ``&``, ``|``, and ``~`` using ``dftu_series_logical``.
``where(source, pred)`` evaluates the predicate on the engine into a mask, then filters matching rows.
Passing a ``DataFrame`` calls ``DataFrame.filter`` with ``dftu_series_filter`` and returns a ``DataFrame`` within the engine.
Passing a ``pyarrow.Table`` returns a filtered ``pyarrow.Table``:

.. code-block:: python

   from dftracer.utils import where, F, lit

   slow = where(batch, (F.dur > lit(1000)) & (F.ret >= lit(0)))   # DataFrame

Comparisons are numeric scalar predicates for now.
String predicates remain in the ``col`` and ``Expr`` DSL.
That DSL also compiles to an index query string for scan-time pushdown.

A comparison can also take another column expression on its right side, such as ``col("a") >= col("b")``.
This applies in eager ``DataFrame.filter`` and lazy ``LazyFrame.filter``.

- The engine compares the two columns row by row via ``expr_cmp_expr``.
- Rows where either side is null are excluded.
- Comparing incompatible types, such as a string and an integer, raises an error naming both types.
- Such a comparison cannot push down to a trace scan, and calling ``to_duql()`` raises ``TypeError``.

What's next
-----------

- :doc:`dataframe-model` for ``Series``, ``DataFrame``, and column encodings.
- :doc:`fused-scan` for the single-pass, batch-grained trace scan.
- :doc:`../guides/data/dataframe` for working with DataFrames in user queries.
- :doc:`../cpp_api/dataframe` for the C++ ``dataframe`` API reference.
- :doc:`../api/dataframe` for the Python DataFrame API reference.
