:description: Register a table source, a frame builder and a plan node from a plugin so a plan scans or transforms data your code produces.

Register sources and plan nodes from a plugin
=============================================

Make the engine scan a table your plugin builds, or run a step of your own inside a plan.
A source is a table with a schema and a cursor.
A node is a cursor that takes an input cursor and returns an output cursor.
Names follow the rules in :doc:`plugin-ops-udfs`.

Before you begin
----------------

- A plugin that builds and loads. :doc:`plugin-basics` writes one.

Steps
-----

1. Write a source class and register it with ``source<S>``.
2. Build frames without copying.
3. Write a node and register it with ``node<N>``.
4. Read the example plugins, one per kind.

Sources
-------

**A source** (``DFTU_SVC_PROVIDERS``). A ``dftu_source_vt`` is the C mirror
of the engine's ``Source`` / ``Cursor`` pair:

- ``schema`` names the columns without a scan.
  ``schema_types`` optionally types them, nested types included.
- ``scan`` opens a cursor honoring a ``dftu_scan_request`` (projection, filters, limit, budget).
  It reports per filter how completely it applied it (``DFTU_PUSHED_NO`` / ``INEXACT`` / ``EXACT``).
  The host re-applies anything short of exact.
- The cursor's ``next`` pulls one frame at a
  time, synchronously or through a ``pending`` task.
  ``DFTU_END`` ends the stream.

Every ``dftu_source_vt`` and ``dftu_cursor_vt`` callback takes the ``dftu_ctx*`` first and returns a ``dftu_status``.
A negative status is the error, with the message the callback set on the ctx.

``dftu_lazyframe_from_provider(name)`` then scans it like a file, from any language.
The vtables live in ``plugins/abi/providers.h``.
The host wraps one as a C++ provider in the dataframe registry, so the dataframe library itself knows no plugin type.

An optional ``apply`` callback lets the source absorb whole ops at plan time:

- filter
- projection
- aggregation
- sort
- top-N
- limit
- tail
- join

See the planning hooks in :doc:`../data/lazyframe`.

In C++, write the source as a class and let ``plugins/plugin/source.h`` build the vtables.
The class names its columns and scans.
Each planning hook is optional, and only the ones it defines are wired up.

Requests arrive as views:

- ``ExprView`` with ``as_compare`` / ``as_logical`` / ``as_not`` / ``as_str_pred`` / ``as_is_in``
- ``SortView``
- ``AggregationView``
- ``JoinView<S>`` with the other side as ``S``

Results are owned C++ values (``OwnedDataFrame``, ``Applied<S>``).

- ``scan``, ``next`` and the planning hooks return a ``dstd::Result``, and an error fails the call with its status and message.
- A failed cursor fails the scan with it.
- For a failed planning hook the host logs the message and applies the op itself.
- ``scan`` also receives the cursor's ``Host``.
- A cursor whose ``next`` takes ``(std::int64_t, const Host&)`` in place of ``(std::int64_t)`` gets a ``Host`` that is good for that call.

.. code-block:: cpp

   #include <dftracer/utils/plugins/plugin.h>
   namespace pl = dftracer::utils::plugins;

   class Range {                        // rows id = lo..hi-1
    public:
       dstd::Vector<dstd::String> names() const { return {"id"}; }
       struct Cursor {
           pl::OwnedDataFrame frame;
           dstd::Optional<pl::OwnedDataFrame> next(std::int64_t) {
               if (!frame) return dstd::nullopt;
               return std::move(frame);
           }
       };
       pl::ScanResult<Cursor> scan(const pl::ScanView&, const pl::Host&) const;
       // `id > k` becomes a narrower range; anything else stays with the engine.
       dstd::Optional<pl::Applied<Range>> apply_filter(pl::ExprView p) const {
           auto c = p.as_compare();
           if (!c || c->column != 0 || c->op != pl::CmpOp::Gt)
               return dstd::nullopt;
           const pl::ScalarView k = c->rhs();
           if (k.kind() != pl::ScalarKind::I64) return dstd::nullopt;
           return pl::Applied<Range>{dstd::make_unique<Range>(k.i64() + 1, hi_)};
       }
       // ...
   };

   return pl::plugin(ctx, h, config)
       .source<Range>("me.range", dstd::make_unique<Range>(0, 1000))
       .build(out);

A source also votes on the filters it absorbed.
``ScanResult::filters`` holds one
``Pushed`` per ``ScanView::filters`` entry.
The vote is ``Pushed::Exact`` when the rows the
cursor hands out already satisfy it.
It is ``Pushed::No`` or no entry when the engine
must apply it.

A node reads its operands through ``OpArgs``: ``i64``, ``f64``,
``str``, ``column`` and ``column_index`` by position, plus ``OpArgs::size()``.

**Building a frame.** ``plugins/plugin/frame.h`` makes the frames and columns
that a plugin gives away, and copies no data. ``Column`` takes the plugin's
buffers by move and borrows them through ``dftu_series_new_flat_borrowed`` or
``dftu_series_new_string_borrowed`` (see Arrow in :doc:`plugin-results`).
The factories are:

- ``from_int64``, ``from_int32``, ``from_uint64`` and ``from_double``.
- ``from_bool``, which is bit-packed with one bit per row.
- ``from_timestamp`` and ``from_duration``.
  The ABI carries no time unit, so both read as micro.
- ``from_strings`` from offsets and bytes.
- ``from_static_*`` for memory that
  the plugin owns for the whole process, which it neither copies nor frees.

Every one takes its values as a ``dstd::Span`` (``bytes`` as a
``dstd::StringView``), so a borrowed table needs no separate row count.
The ``from_static_*`` factories take these arguments:

- ``from_static_int64``, ``from_static_int32``, ``from_static_uint64``,
  ``from_static_double``, ``from_static_timestamp`` and ``from_static_duration``
  take a ``dstd::Span<const T>``.
- ``from_static_bool`` takes its bit-packed bytes and a row count.
- ``from_static_strings`` takes the offsets and the bytes, where the rows are the offsets minus one.

``FrameBuilder`` names each column and builds the frame with
``dftu_dataframe_new``. A null column, or a column whose row count differs from
the first, is an error, and the builder frees everything it made.

``OwnedDataFrame`` is the one owner of a frame in the plugin surface: a
source, a node, a format, a UDF result and a named result all hand it back.
``get()`` borrows the handle, ``release()`` gives it away, and the destructor
frees it with ``dftu_dataframe_free``. It owns the columns it was built from,
so the buffer a ``Column`` borrowed is freed exactly once: when the last column
that uses it is gone. That is the base column, and any column that a filter, slice,
take or share made from it.

.. code-block:: cpp

   dstd::Vector<std::int64_t> ids(1024, 0);
   dstd::Vector<std::int32_t> offsets{0, 3, 7};
   dstd::String bytes("abcd");
   pl::FrameBuilder builder;
   builder.add("id", pl::Column::from_int64(std::move(ids)));
   builder.add("name",
               pl::Column::from_strings(std::move(offsets), std::move(bytes)));
   dstd::Result<pl::OwnedDataFrame> frame = builder.build();
   if (!frame) return std::move(frame).error();
   return std::move(*frame);  // the host frees the frame and its buffers

``examples/plugins/range_provider.cpp`` is the smallest complete provider.
It registers ``range_provider.numbers``, a table of ``rows`` rows (its config
key, 10 by default) with the int64 columns ``i`` and ``square``.
It hands the rows out in frames of 1024.
It honors a projection and leaves filters and sorting
to the engine.
``tests/plugins/test_example_range_provider.cpp`` collects it,
projects it and sets ``rows``.

Services a cursor can use
-------------------------

**The cursor host.** A provider's ``scan`` and a node's ``open`` receive a
``const dftu_plugin_host*`` that stays valid until the cursor's ``destroy`` has
returned.

It serves the services of a fold callback's host that need no scan:

- ``DFTU_SVC_MEMORY``, ``DFTU_SVC_IO`` and ``DFTU_SVC_FS``
- ``DFTU_SVC_JSON`` and ``DFTU_SVC_YAML``
- ``DFTU_SVC_SKETCH`` and ``DFTU_SVC_OPS``
- The registration groups, which refuse at run time.

It returns NULL for the services that belong to one scan:

- ``DFTU_SVC_TASK`` and ``DFTU_SVC_FILEIO``
- ``DFTU_SVC_AGG`` and ``DFTU_SVC_RESULT``
- ``DFTU_SVC_PORTS`` and ``DFTU_SVC_DUQL``
- ``DFTU_SVC_TRACE``

Its ``resolve`` and ``intern`` find nothing, since a cursor has no intern table.
A cursor reserves memory through it like a fold slice.
The reservations are charged to the pool of the plugin, one budget shared with its folds.

When another holder of the process budget asks the pool
for bytes, the host runs the reclaimers of the cursor's reservations between two
of its ``next()`` calls, on the thread that drives it.
A reservation the cursor
still holds when its ``destroy`` returns is released by the host, which logs an
error.

**Library lifetime.** The host keeps a plugin's shared library loaded while
anything made from it is alive: a registered node, provider, index
extension, op, UDF or UDAF, and the plans and cursors that hold one.
Unloading the plugin
removes its names at once, so no new lookup finds them.
The plugin's own
``destroy`` runs after the last holder is gone, and the library is closed
after it.
A node or provider calls its own ``destroy(self)`` before that, so it
may use the plugin's global state.

A plugin never counts
references itself, since the host takes them.
An op registered by a plugin's
factory is covered the same way.
An op registered with ``dftu_op_register``
from plain C code is not tied to any library.

Plan nodes
----------

**A plan node** (``DFTU_SVC_NODES``; the ``dftu_node_vt`` is in
``plugins/abi/nodes.h``). Register it from the factory through
the service.
The host gates the name to ``<plugin>.<name>`` and unregisters
the node when the plugin unloads, so no new plan finds it.

A ``dftu_node_vt`` is a cursor that takes an input cursor and returns an
output cursor.
It is one of two kinds:

- A streaming op takes one morsel in and gives one out, with state kept between
  morsels.
  Examples are sessionize, coalesce and a GPU kernel.
- A breaker drains the input on the first ``next`` and emits one frame.

``output_schema`` declares its
columns from the input's, so the optimizer can type the plan around it.
The optimizer may not push a filter or projection through the node.
The input comes in the order that the step before it gives, which is source
order for a scan, so a node can keep state from one row to the next.
``explain`` names it.

``LazyFrame::op(name, args)`` / ``dftu_lazyframe_op`` stacks it on a
plan like any built-in step.
Duql reaches it with ``call ns.n()`` and no
arguments (see :ref:`duql-plugin-functions`).
The node then reads the columns
the plan carries at that point.
After a ``select`` these are the names that
``select`` gives, not the scan's own.
Undeclared columns are dropped before
a node, so a plan names a field in a ``select`` to pass it.

The cursor's optional slots let it take
part in the plan's machinery.
``narrow`` forwards a join's key set to its input.
``open`` receives the plan's memory budget in bytes and the cursor host,
through which the cursor reserves memory
(:doc:`../runtime/memory-budget`).

In C++, ``plugins/plugin/node.h`` does the same for a node class:
``output_schema(SchemaView in, OpArgs args, SchemaBuilder& out)`` and
``open(InputCursor in, OpArgs args, std::uint64_t memory_budget, const Host& host)``
returning a cursor like a source's. ``memory_budget`` is the plan's budget in bytes,
never 0.
A node that holds state sizes its spill threshold and its output
frames from it.

``InputCursor`` owns the upstream.
``next()`` pulls it, running an upstream
task to completion when it has to.
It is destroyed exactly once, by the
node when ``open`` succeeds and by the host when it fails.

.. code-block:: cpp

   struct Double {
       void output_schema(const pl::SchemaView& in, const pl::OpArgs&,
                          pl::SchemaBuilder& out) const { in.copy_all(out); }
       struct Cursor {
           pl::InputCursor in;
           dstd::Optional<pl::OwnedDataFrame> next(std::int64_t rows);  // pull, transform
       };
       dstd::UniquePtr<Cursor> open(pl::InputCursor in, const pl::OpArgs&,
                                    std::uint64_t, const pl::Host&) const {
           return dstd::make_unique<Cursor>(Cursor{std::move(in)});
       }
   };

   return pl::plugin(ctx, h, config).node<Double>(
       "me.double", dstd::make_unique<Double>()).build(out);

``examples/plugins/sessionize.cpp`` is a complete streaming node.
It keeps the last ``ts`` of each ``pid`` across frames and appends an int64 ``session``
column.
It opens a new session when the gap from one row of that pid to the
next is more than a second (``ts`` is in microseconds).
``select pid, ts |
call sessionize.gaps()`` runs it from duql.

**Plans inside a plugin.** ``OwnedLazyFrame`` (``result_registry.h``) is the fluent facade over ``dftu.lazy.*``.

- Build a plan from a frame (``dftu_dataframe_lazy``) or a registered source.
- Chain ``filter`` / ``with_column`` / ``group_by`` / ``join`` / ``sort_by`` / ``topk`` / ``pivot`` / ``group_by_dynamic`` / ...
- Every step goes through ``dftu_svc_ops::run_lazy``, so the plugin links nothing.
- Hand the plan out with ``emit_result_lazyframe``.
  The caller gets a ``LazyFrame`` it can keep composing, and nothing runs until they collect.

A failed step yields an empty handle every later step short-circuits on.
So a chain fails once, at the end, not with a crash in the middle.
``emit_result_frame`` emits an eager frame the same way.

``tests/plugins/reference_plugin.c`` is the conformance plugin: it
touches every service slot, registers an op, a source, a state and a node,
and is the one file to read for the exact C of each.

Examples by kind
----------------

**Examples by kind.** ``examples/plugins/`` builds one small plugin per kind,
and ``ctest -R examples/plugins/`` loads each example that loads on its own
through ``dftracer_plugin check`` and runs the golden tests it ships in
``examples/plugins/tests/``:

.. list-table::
   :header-rows: 1
   :widths: 14 34 52

   * - Kind
     - File
     - What it shows
   * - fold
     - ``examples/plugins/duration_report.cpp``
     - A fold that writes its report through the host fileio service.
   * - fold
     - ``examples/plugins/duration_histogram.cpp``
     - A fold that emits its histogram as named results.
   * - fold
     - ``examples/plugins/event_counter.c``, ``process_*.c``
     - The C fold ABI: a batch, a port pair, cross-worker accumulators.
   * - udf
     - ``examples/plugins/duration_udfs.cpp``
     - Two scalar UDFs duql calls by name.
   * - aggregate
     - ``examples/plugins/stats_udafs.cpp``
     - Two UDAFs, one of them parallel-safe over a group.
   * - sink
     - ``examples/plugins/csv_sink.cpp``
     - A sink that writes every frame of a plan to a CSV file.
   * - format
     - ``examples/plugins/csv_reader.cpp``
     - A format that reads a CSV file, typed per column and chunked.
   * - node
     - ``examples/plugins/sessionize.cpp``
     - A streaming node that appends a session number per pid.
   * - provider
     - ``examples/plugins/range_provider.cpp``
     - A provider whose table is built in code, honoring a projection.

What's next
-----------

- :doc:`plugin-index-extensions` adds pruning evidence to the index.
- :doc:`plugin-file-formats` teaches the engine to read a new file kind.
- :doc:`../data/lazyframe` lists the planning hooks a source can absorb.
- :doc:`../../cpp_api/plugins` lists the host services behind each accessor.
