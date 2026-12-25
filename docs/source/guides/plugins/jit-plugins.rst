:description: Write a plugin in Python with @jit.plugin, compile it to a native plugin, run it in a scan and read the result tables.

Write a JIT plugin in Python
============================

A class decorated with ``@jit.plugin`` is AST-compiled to a C plugin, built to a cached shared library and loaded through
:class:`~dftracer.utils.plugins.Plugins` like a hand-written plugin. Use it to count and aggregate events in the fused scan without writing C. This plugin counts, per ``(pid, event-name)``, how many events referenced a file:

.. literalinclude:: ../../../../examples/jit/ref_maps.py
   :language: python
   :pyobject: NameEdges

Each example on this page is a file in ``examples/jit/`` that a test runs, and each starts with ``from dftracer.utils import jit``. It is the Python equivalent of the C plugin in :doc:`/guides/plugins/plugin-basics`.

Before you begin
----------------

- Install ``dftracer.utils`` and have a trace folder to scan. See :doc:`/getting-started/installation`.
- Know the scan model. See :doc:`/concepts/jit-design` for why the body is a small subset.

Declare state and write the per-event method
---------------------------------------------

The event ``e`` exposes the parsed fields (``pid``, ``tid``, ``name``, ``cat``,
``ts``, ``dur``, ``fhash``, ``hhash``, and args when declared); ``jit.NONE`` is
the absent-field sentinel. ``jit.map`` infers ``Map[tuple[int, str], int]`` so a
type checker validates the subscript and the ``+= 1``.

Running it
----------

There is no build step to run yourself. Passing the class to
:class:`~dftracer.utils.plugins.Plugins` (``from dftracer.utils.plugins import
Plugins``) compiles it to a cached native ``.so``
and loads it, exactly like a hand-written plugin. Each map comes back keyed by
its attribute name in the run's results:

.. literalinclude:: ../../../../examples/jit/ref_maps.py
   :language: python
   :start-at: plugins = Plugins([NameEdges])
   :end-at: df = run.results["edges"]
   :dedent: 4

Working with results (NumPy / pandas)
-------------------------------------

The per-event fold runs in compiled C, not Python. There is no NumPy in the hot
loop, which is the point. The interop happens on the *output*: each map comes
back as a small :class:`~dftracer.utils.DataFrame` that crosses to NumPy,
pandas, or Arrow cheaply (zero-copy where the dtype allows).

.. literalinclude:: ../../../../examples/jit/ref_maps.py
   :language: python
   :start-at: tbl = run.results["n"]
   :end-at: total = int(values.sum())
   :dedent: 4

So the pattern is: aggregate in the fused native scan, then do the NumPy / pandas
analysis on the (much smaller) result tables. If you instead want vectorized math
over *raw* events, that is the columnar :doc:`DataFrame / View </concepts/columnar-engine>`
path, not a plugin.
Richer aggregations
-------------------

The value is any aggregate, and a plugin can keep several maps. This one, per
category, keeps the event count, the total and mean duration, the slowest event
name, and an approximate top-k of event names, all in one pass:

.. literalinclude:: ../../../../examples/jit/ref_maps.py
   :language: python
   :pyobject: CatStats

Two contribution shapes cover the vocabulary.

- Additive aggregates (``count``, ``sum``) take ``+= <expr>``.
- Every other aggregate takes ``.observe(x)``.

The argument-style aggregates (``argmin`` / ``argmax`` / ``topk`` / ``bottomk``) keep a payload at the extreme of a score.
They take a ``by=`` keyword.

A single key can carry several aggregates at once with a ``record``.
Write ``value=dict(n=jit.count(), dur=jit.sum())`` then ``self.m[(k,)].n += 1`` / ``self.m[(k,)].dur += e.dur``.

Percentiles
-----------

``jit.quantiles`` keeps a mergeable DDSketch per key, so p50/p90/p99-style
latency percentiles come out of the one pass without collecting the values.
Pass the quantiles you want; each becomes a result column:

.. literalinclude:: ../../../../examples/jit/ref_maps.py
   :language: python
   :pyobject: Lat

The map materializes to a ``count`` column plus one f64 column per quantile,
named ``p50``, ``p90``, ``p99`` (a non-integer like ``0.999`` becomes
``p99_9``). The estimates are approximate. DDSketch holds ~1% relative error, which is
what makes them mergeable and O(1) in memory.

What the compiler does for you
------------------------------

- **Declare state, write one method**: a plugin is a class with scan state
  (plain annotated fields or ``jit.map`` attributes).
  It has one ``@jit.each_event`` method (what to do per event) or one ``@jit.each_batch`` method (what to do per
  batch of columns).
  Optional ``@jit.finalize`` and ``@jit.task`` methods run
  after the scan.

- **Typed keys and rich values**: a map's key is a tuple of typed fields (``jit.i64``, ``jit.str_``, ``jit.bytes``) and its value is an aggregate.
  The vocabulary is broad:

  - ``count``, ``sum``, ``min`` / ``max``, ``mean``
  - ``variance`` / ``stddev``
  - ``quantiles`` (DDSketch percentiles)
  - ``argmin`` / ``argmax``
  - ``topk`` / ``bottomk`` / ``approx_topk``
  - ``sample``, ``distinct``, ``set``, ``list``
  - ``record`` (several aggregates on one key)

  A ``jit.map`` lowers to a host aggregation accumulator keyed by its key columns.
  It is the same ``DFTU_SVC_AGG`` surface a C plugin uses.

- **Statically checked**: a body is a deliberately small subset.
  It has conditions, locals, exceptions, files and JSON values, then map or state updates.
  Anything outside it raises ``JitError`` at decoration time, never a silent miscompile.
  ``jit.map`` infers the ``Map[tuple[K], V]`` type so a type checker validates
  your keys and values.

- **Compiled once, computed once**: a subexpression used by more than one map in
  the same block is hoisted to a local and evaluated a single time per
  event, never re-run per map.
  An example is a hash key such as ``jit.fastrange(jit.mix64(e.hhash), 256)``
  fed to several maps.
  The hoist stays inside
  its ``if`` guard, so a guarded expression keeps its execution condition.

- **One lookup per key**: several plain maps always subscripted at the same key
  (``self.n[(e.pid,)] += 1``; ``self.tot[(e.pid,)] += e.dur``; ...) are coalesced
  into one internal table.
  So the per-event hash lookup happens once for all of
  them instead of once per map.
  They still come back as the separate tables you
  declared. The coalescing is invisible, like the CSE above.

Key and value expressions can call numeric primitives such as ``jit.ilog2`` and ``jit.fastrange``. Plain annotated fields can replace ``jit.map``. Both are listed in :doc:`/reference/jit`, under :ref:`jit-numeric-primitives` and :ref:`jit-plain-state`.

.. _jit-store:

Persistent state: ``jit.Store``
-------------------------------

``jit.Store[K, V]`` is a persistent key-value field. Declare it by annotation
and read and write it with explicit keys from the body:

.. literalinclude:: ../../../../examples/jit/ref_state.py
   :language: python
   :pyobject: Seen

``K`` is an ``int``, a ``str`` or a ``Tuple`` of those and ``V`` is an ``int``
or a ``float``. ``get(key, default)`` returns the stored value or the default;
``put(key, value)`` writes one. The methods mirror :class:`dftracer.utils.store.Namespace`,
and keys and values go through the same encoding, so Python reads and writes the
namespace as a ``Namespace[K, V]``:

.. literalinclude:: ../../../../examples/jit/ref_state.py
   :language: python
   :start-at: store = Store.open
   :end-at: value = store.snapshot()
   :dedent: 8

The namespace is the plugin name plus the field name.
The host registers the field ``runs`` as ``plugin.<plugin name>.runs``.
So the same plugin keeps one namespace across runs, and two plugins that use the same field name keep separate
data.

The plugin name is the stem of the plugin's ``.so``.
For a plugin built into the cache it is the class identity.
That is the package, module and class, each byte outside ``[a-z0-9_-]`` written as ``_``.
So a change of the body keeps the data.
For ``build(out=...)`` it is the file name.
The field name must be lowercase ASCII ``[a-z0-9_]``.
The namespace is ``durable`` and ``shared`` with format version 1.
A shared namespace keeps the keys of every writer, and the newest write of a key wins.

Scope rules follow :doc:`/c_api/plugins`.
The store is the store of the index root the scan reads.
It is lent only while a fold callback runs.
A scan over two index roots fails the call.
The keys live in the whole-root scope.

``get`` reads from a
snapshot taken when the batch starts.
So it sees what earlier runs and earlier
folds committed and not what this fold's own ``put`` calls wrote.
Those are committed when the batch ends and read back in the next run.
The puts of a batch to all the ``Store`` fields of a plugin commit together, so a later run reads all of them or none.
Keep totals of the
scan in plain state and use a ``Store`` to carry a value to the next run.
These fail the run with an error that names the field:

- A stored value of the other type, such as a ``float`` in an ``int`` field.
- A missing string key.
- A failed commit.

A ``Series``, ``DataFrame`` or ``Expr`` is valid only inside one ``step`` call
and cannot outlive it.
So a field annotated with one, or a ``Store`` whose value is one, is a compile error.
Fold the batch into plain state instead.

Talking to another plugin
--------------------------

Two JIT plugins loaded in the same run can pass a batch-scoped value between them.

- ``jit.publish`` declares a port this plugin writes.
- ``jit.consume`` declares a port it reads.

It is the same mechanism the hand-written C++ ``Host::publish_port`` / ``consume_port`` API uses (see :doc:`inter-plugin-comms`).

The wire id of a port comes from the class and the attribute it is assigned to.
``jit.consume(Producer.sig)`` names the producer's attribute itself, so the producer class is declared first.
A string name is for a hand-written producer only.

Declaring a port compiles to a name in the plugin's ``provides`` / ``consumes``.
So the host orders the fold itself, and there is no load order to get right.

A publish port is written with ``self.<port> += <expr>`` inside ``each_event``.
The host sums the per-event contributions into one per-batch total and publishes it once the batch finishes.

A consume port is read as a plain scalar, ``self.<port>``.
It gives the value the producer published for the current batch (``0`` when no producer has published yet):

.. literalinclude:: ../../../../examples/jit/ref_state.py
   :language: python
   :pyobject: Producer

.. literalinclude:: ../../../../examples/jit/ref_state.py
   :language: python
   :pyobject: Consumer

``of`` picks the wire width shared by both ends (``jit.u64`` / ``jit.i64`` / ``jit.f64``).
It must match on both the publisher and the consumer.

- A consume port is read-only (writing to it raises ``JitError`` at decoration time).
- A publish port is write-only (reading it likewise raises).
- A missing producer degrades to reading ``0``.

The ordering rule matters here exactly as it does in C++.
A producer's ``step`` must run before the consumer's for the same batch.
The declared ``provides`` / ``consumes`` guarantee this regardless of load order.

A JIT plugin can publish for a hand-written C++ consumer and vice versa.
Both sides go through the same ``DFTU_SVC_PORTS`` machinery.

.. _jit-config:

Runtime configuration
---------------------

A plugin takes load-time settings through a dataclass. Annotate the class with
``config: Cfg``, where ``Cfg`` is a (frozen) dataclass, and read each field in
the body as ``self.config.<field>``:

.. literalinclude:: ../../../../examples/jit/ref_state.py
   :language: python
   :start-at: @dataclass(frozen=True)
   :end-at: self.slow[(e.pid,)] += 1

.. literalinclude:: ../../../../examples/jit/ref_state.py
   :language: python
   :start-at: plugins = Plugins([Slow]
   :end-at: plugins = Plugins([Slow]
   :dedent: 4

Defaults come from the dataclass: a field the config leaves out takes its
default, and a field with no default is required. Plugins checks the values
before it loads the plugin.
It raises ``JitError`` that names the field when a
required field is missing, a key is not a field, or a value has the wrong type.
An ``int`` is accepted for a ``float`` field.
A ``bool`` is not an ``int``.
A
field of any other type, such as a list, is a compile error that points at the
field in the dataclass.

In the body a numeric field is a number.

- A ``bool`` field may stand alone as a guard (``if self.config.enabled:``).
- A ``str`` field compares with an event string (``e.name == self.config.label``) and may be a ``str_`` key.
  It cannot be used in arithmetic.
- ``self.config.cap is None`` and ``is not None`` test an ``Optional`` field.
  Read as a number, an unset field is ``0``.

Each loaded ``Plugins`` instance holds its own config, so two instances of one
plugin with different values can run side by side, one after the other or on
different threads. A ``str`` value (NUL bytes included) is copied into the
instance when it loads and freed when the instance is destroyed; the plugin
never reads the caller's string after the load. An ``Optional`` field that the
config sets to ``None`` stays unset even when the dataclass default is a value.

Index summaries: ``jit.summary``
--------------------------------

``@jit.summary`` compiles a Python class to a native index extension, a summary
that a build stores per chunk and a query reads to skip chunks. The class
declares its state as annotated ``int`` or ``float`` fields with a default (the
state of an empty chunk), and three methods:

``add(self, value)``
   Runs for each non-null, non-NaN value of each path in a chunk.
   Values are widened to a double, which is exact up to 2**53.
   A chunk that holds an integer with a magnitude above 2**53 (a nanosecond timestamp, say) stores
   nothing and is never skipped.
   A filter on an integer literal above 2**53 has no evidence.

``merge(self, other)``
   Folds the state of another chunk into ``self``. The build merges the chunks
   into the file state, which a query uses to rule out the whole file.

``may_contain(self, cond)``
   Takes a ``jit.Cond`` (``cond.op`` and ``cond.value``).
   It returns ``False`` only when the state proves that no value in the chunk
   satisfies the filter leaf ``path <op> cond.value``.
   ``cond.op`` is one of ``jit.EQ``, ``jit.LT``, ``jit.LE``, ``jit.GT`` and ``jit.GE``.

   These leaves have no evidence and never reach it:

   - A leaf with another operator.
   - An ``any()`` leaf.
   - A non-numeric literal.
   - A path the summary does not take.

   Soundness is yours, because a wrong ``False`` drops matching rows.

.. code-block:: python

   import dftracer.utils as dft
   from dftracer.utils import jit

   @jit.summary(name="acme.size_range", paths=["args.size"])
   class SizeRange:
       n: int = 0
       lo: float = 0.0
       hi: float = 0.0

       def add(self, value):
           if self.n == 0 or value < self.lo:
               self.lo = value
           if self.n == 0 or value > self.hi:
               self.hi = value
           self.n += 1

       def merge(self, other):
           if other.n > 0:
               if self.n == 0 or other.lo < self.lo:
                   self.lo = other.lo
               if self.n == 0 or other.hi > self.hi:
                   self.hi = other.hi
               self.n += other.n

       def may_contain(self, cond):
           if self.n == 0:
               return False
           if cond.op == jit.EQ:
               return self.lo <= cond.value and cond.value <= self.hi
           if cond.op == jit.GE:
               return self.hi >= cond.value
           return True

   so = jit.build(SizeRange)
   with dft.plugins.load_plugin(so):
       ix = dft.index.Indexer("traces/", summaries={"size": ["acme.size_range"]})
       ix.ensure()
       print(ix.explain_text("size >= 1000"))
       # traces/a.pfw.gz: read 2 of 12 chunks
       #   summary size acme.size_range: skipped 10 of 12 chunks

The body is a small subset.
It has ``self`` fields, locals, numbers and booleans, ``+ - * /``, comparisons (chained too), ``and``, ``or`` and ``not``.
It also has conditional
expressions, ``min``, ``max`` and ``abs``, ``if`` and ``elif`` and ``else``,
assignments and augmented assignments, and ``return`` in ``may_contain``.
A construct outside it raises ``JitError`` with its line and column.

The built plugin is plain C that links no Python.
After the build, a query runs
the summary on native threads and no Python code runs.
It still prunes when the class has been deleted.
A chunk whose path holds a string, or several
types, stores nothing for the summary and is never skipped. The build hashes the
compiled body into the extension's params hash, so a changed body rebuilds the
data, and ``version`` rebuilds it by hand. A path in ``summaries`` that lists
only registered summaries keeps no built-in summary; list ``"zonemap"``,
``"bloom"`` or ``"counts"`` next to it to keep one.

Other ways to do it
-------------------

Conditions, batch hooks, locals, exceptions, files, JSON and YAML values, ``async`` finalize tasks and channels are in :doc:`/reference/jit`. Use :ref:`jit-conditions` for ``if`` guards in a per-event body and :ref:`jit-batch-hooks` for column reductions. A raw body (``@jit.each_event(raw=True)``) splices C or C++ into the per-event loop and is described under :ref:`jit-raw-bodies`.

.. _jit-scalar-udfs:

Scalar UDFs
~~~~~~~~~~~

``@dft.udf`` applies the same idea to one function.
A typed scalar ``def f(x: float, n: int) -> float`` is compiled to a native scalar UDF that expressions and duql call by name, with no GIL at run time.

Its body is a per-row subset:

- Arithmetic and comparisons
- ``and`` / ``or`` / ``not``
- ``a if c else b``
- ``abs``, ``min``, ``max`` and ``math`` functions
- ``if`` / ``elif`` / ``else``

A body outside it is a located ``JitError``.
``@dft.udf(batch=True)`` keeps a function as Python, called once per batch on numpy arrays.
See :doc:`python-udfs`.


What's next
-----------

- :doc:`/reference/jit` for each language rule, error message and lowering.
- :doc:`python-udfs` for scalar UDFs.
- :doc:`inter-plugin-comms` for ports between plugins.
- :doc:`/tutorials/extending-the-engine` for a guided path.
- :doc:`/api/jit` for the JIT module API.
