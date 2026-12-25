:description: Why dftracer-utils computes in its own native columnar engine rather than Arrow or pandas, and how columns, encodings, and types are shaped.

The DataFrame model
====================

What this explains: why dftracer-utils computes over trace data in its own
native columnar engine rather than handing every operation to Arrow or
pandas, and how that engine is shaped. For the operations themselves, see the
:doc:`columnar-engine` and :doc:`../guides/data/dataframe` guides.

Columns are the unit of work, not rows
------------------------------------------

A ``dataframe::DataFrame`` (``include/dftracer/utils/dataframe/dataframe.h``)
is a named, ordered set of ``dataframe::Series``. This is the RecordBatch/DataChunk
shape used by most columnar engines. A query result, a plugin's output batch,
and the events a fused scan folds all end up as this same type.
Choosing columns over rows is what makes the rest of the engine possible.
An analytic that filters on ``dur > 1000`` touches one contiguous buffer, not one field inside every row struct scattered across memory.
So it is both cache-friendly and directly vectorizable.

Encodings: not every column pays for its own storage
----------------------------------------------------------

A ``Series`` is not always materialized as a flat buffer. ``types.h`` defines
six encodings a column can carry:

- **FLAT**: values contiguous in memory, the default and the only encoding a
  raw buffer view is valid over.
- **CONSTANT**: one value with a logical length ``N``; a column that is the
  same for every row (a constant added by an operator, a scalar broadcast)
  costs one value, not ``N`` copies of it.
- **DICTIONARY**: ``value[i] = base[codes[i]]``. A repeated string field
  (host name, file path, category) is stored once in the dictionary and
  referenced by a small integer code per row.
- **SELECTION**: ``value[i] = base[sel[i]]``, a view over a base column with
  no data movement. Filtering, sorting, and slicing frequently return a
  SELECTION rather than copying matched rows, so a chain of row operations
  does not repeatedly reallocate the whole column.
- **VIEW**: a string or binary column of 16-byte Arrow views. A value of up
  to 12 bytes sits inline and a longer one points into a buffer the column
  keeps alive, so ``filter`` and ``take`` copy no string bytes.
- **CHUNKED**: the rows of several columns of the same type, each in any
  other encoding, in order. A streamed ``collect`` returns chunked columns
  (the morsels it read) instead of copying them into one buffer.

An operator picks the cheapest encoding that is still correct for what it
is producing; string predicates, for instance, evaluate directly against a
DICTIONARY without decoding it back to FLAT first. The six encodings are why
the columnar engine can hold a trace-sized amount of string-heavy data
without collapsing it all to raw bytes up front.

Every kernel reads every encoding.
Expressions, ``unique``, ``value_counts``, ``is_in``, ``filter``, ``take``, ``sort``, joins and ``group_by`` read view, dictionary and selection columns in place.
They run string predicates once per dictionary entry.

- A chunked column is evaluated chunk by chunk and the result stays chunked.
- A kernel that still needs flat buffers materializes its input first (``dftu_series_materialize``, or the ``DFTU_FLAT_INPUT`` macro that wraps it).
  So a non-flat column never reaches raw pointer arithmetic that assumes FLAT.
- A view over a view composes into one selection rather than nesting.

Any type, like Parquet
----------------------

A ``Series`` carries a ``TypeId`` and, where the type needs them, its
parameters:

- A ``Timestamp`` carries its unit and timezone.
- A ``Decimal128`` / ``Decimal256`` carries its precision and scale.
- A ``FixedSizeBinary`` / ``FixedSizeList`` carries its width.
- ``List`` / ``LargeList`` / ``Struct`` / ``Map`` carry their child fields.

The set mirrors Arrow's, so a column crosses the Arrow C Data Interface without loss in either direction.
This includes ``string_view`` and ``binary_view`` arrays, which need ``pyarrow>=16`` on the Python side.
A plugin source declares a nested column the same way (``dftu_schema_add_field`` /
``add_child_field``).

``Unknown`` is a schema-only marker.
A plan whose source cannot know a column's type without scanning reports ``Unknown`` for that column rather than guessing.
An example is an ``args.<key>`` column, whose type can differ between traces.
A real ``Series`` never carries it.
A dispatch switch over column data refuses it at the boundary the way it refuses an out-of-range value.

A timezone is type metadata.
The ticks of a Timestamp column are always UTC instants, and ``tz_convert`` never moves them.
``tz_localize`` reads wall times in a zone and gives the instants.
The calendar kernels (parts, ``strftime``, rounding, ``date``, ``time``) of a column with a zone read the wall time through the zone files the engine loads.
A naive or UTC column is read directly.

SIMD kernels, dispatched once
--------------------------------

Filters, comparisons, reductions, and string predicates are written against
`Highway <https://github.com/google/highway>`_
(``src/dftracer/utils/dataframe/kernels/``), a portable SIMD library.
A kernel is written once.
Highway dispatches it at runtime to the widest instruction set the running CPU actually supports (AVX2/AVX-512 on x86, NEON/SVE on ARM).
The codebase does not carry separate hand-written paths per architecture.
It does not fall back to scalar code on hardware that could do better.

Compute stays in the engine; Arrow is the edge
---------------------------------------------------

The DataFrame is not a wrapper around Arrow's ``RecordBatch``. It is its own
in-memory representation, purpose-built for the encodings above and for
kernels that operate directly on those encodings. Arrow, and by extension
pandas, NumPy, and polars, only enter at the boundary: a ``DataFrame`` exports
through the Arrow C Data Interface with no cell rebuilt and no copy, except
that text ``from_arrow`` read as ``string`` or ``binary`` (held as views) and
joined ``large_string`` or ``large_binary`` text are copied back into that
type. The
string columns of a View export as ``string_view`` arrays, or as dictionaries
of ``string_view`` values.
That is what makes it free to hand a query result to a Python caller or a plugin.

The alternative is to compute in Arrow's own kernels, or to convert to pandas before doing anything.
That would make every filter or aggregation pay a conversion cost.
It would also tie the engine's data model to whatever encodings Arrow happens to support.
Keeping computation inside the engine and treating Arrow purely as an export format avoids both.
It is also what keeps a multi-stage query (filter, group, aggregate, sort) from materializing an intermediate at every step.

.. mermaid::

   graph LR
       Series["Series<br/>(FLAT/CONSTANT/DICTIONARY/SELECTION/VIEW/CHUNKED)"]
       Kernels["SIMD kernels<br/>(Highway)"]
       DF["DataFrame"]
       Arrow["Arrow C Data Interface<br/>(zero-copy)"]
       Series --> Kernels --> DF --> Arrow

This is also why the query and plugin surfaces are typed against
``DataFrame``/``Series`` directly (see :doc:`fused-scan`) rather than against Arrow types.
The fold that produces a query result and the kernel that post-processes it are both native to the same columnar model.
Arrow appears only when the result actually leaves the process.

See also
--------

- :doc:`columnar-engine` and :doc:`../guides/data/dataframe` for the
  operations available on a ``DataFrame``/``Series``.
- :doc:`../cpp_api/dataframe` for the generated API reference.
- :doc:`fused-scan` for how a scan folds events into this engine.
- :doc:`architecture` for where the DataFrame sits in the overall query path.
