:description: Build the .dftindex sidecar once and keep it fresh so later queries skip decompression, from Python, C++, or the CLI.

Build and use a trace index
============================

Reading a trace cold means decompressing it end to end. An index is a sidecar,
built once per trace directory, that lets a later query skip most of that work.
This page builds one and keeps it fresh. For what it holds and how a query
prunes chunks, see :doc:`../../concepts/indexing-and-pushdown`.

The index lives in a ``.dftindex`` directory next to the trace files (or where
``index_dir`` points). Building is idempotent: on unchanged traces a second
build does nothing, so you can call it at the top of every script.

.. tab-set::

   .. tab-item:: Python

      ``Indexer`` builds the checkpoint, bloom-filter and aggregation tiers.
      ``ensure()`` checks what is
      already built and only builds what is missing:

      .. code-block:: python

         import dftracer.utils as dft

         with dft.index.Indexer(files=["trace.pfw.gz"]) as ix:
             status = ix.ensure()
             print(status.total_files, status.ready, status.needs_work)

         # Or point at a whole directory:
         with dft.index.Indexer("traces/") as ix:
             ix.ensure()

      ``files`` is one path or a list of paths. Each is a file, a directory
      (scanned recursively) or a glob (``*``, ``?``, ``[...]``, ``**``), as for
      ``TraceViewer``. Several folders may share one ``index_dir``, and
      building or forcing one leaves the data of the others.

      ``ensure()`` builds what is missing or stale and does nothing when the
      index is fresh; call ``status()`` on its own to inspect what needs work
      without building. ``build(force=True)`` rebuilds every tier regardless
      of what already exists.

      Both ``require_checkpoint`` and ``require_bloom`` default to ``True``.
      Every build also makes the aggregation tier, with one standard config
      (1 s windows, percentiles on); ``aggregation_config`` customizes it:

      .. code-block:: python

         from dftracer.utils.index import Indexer, AggregationConfig

         with Indexer(
             "traces/",
             aggregation_config=AggregationConfig(time_interval_ms=5000),
         ) as ix:
             ix.ensure()  # one fused pass builds all three tiers

      The bloom tier always covers ``name``, ``cat``, ``pid``, ``tid`` and the
      file, host and command hashes. It also indexes other paths of each file,
      most frequent first, while their evidence fits ``stats_share`` (default
      0.05, so 5%) of the file's compressed size, at least 8 MiB. ``path_budget``
      is an optional count ceiling on top of that; 0 (the default) means no
      count limit. A path outside the cap can still be filtered on; it never
      skips a chunk. See :ref:`the evidence cap <index-evidence-cap>` for what is kept.

      ``BloomConfig`` changes this. ``fields`` names args fields to index
      in full (a bloom filter and min/max per chunk, no cap), including
      nested ones (``"io.off"``), named as a filter names them (``"size"`` or
      ``"args.size"``). ``stats_share`` and ``path_budget`` set the
      cap described above; both can also be set per record schema with
      ``index: {stats_share: 0.2, path_budget: 50}``, and a schema setting
      overrides the build's. A ``stats_share`` outside (0, 1] or a negative
      ``path_budget`` is an error. An index built without a requested field,
      or with other settings, rebuilds its zone map, bloom and count evidence
      once on the next ``ensure()``. Postings, stats and the catalog are kept. Example:

      .. code-block:: python

         from dftracer.utils.index import BloomConfig, Indexer

         with Indexer("traces/", require_bloom=BloomConfig(fields=["io.off"])) as ix:
             ix.ensure()

      Each field costs index space and build time in proportion to its
      distinct values per chunk, so index the fields you filter on, not every
      arg.

   .. tab-item:: C++

      A plain ``View`` query builds the index itself the first time it touches
      a genuinely unindexed file. See :ref:`indexing-first-touch` below. For
      an explicit build (warming the index ahead of serving traffic, or
      refreshing one that already exists), use ``Indexer``
      (``dftracer/utils/trace/index/indexer.h``), the same path the Python
      ``Indexer`` drives:

      .. code-block:: cpp

         #include <dftracer/utils/trace/index/indexer.h>

         using namespace dftracer::utils::trace::index;

         IndexerOptions options;
         // Args fields indexed by name, besides the automatic ones.
         options.bloom->fields = {"io.off"};

         Indexer indexer = Indexer::open({"trace.pfw.gz"}, options);
         IndexStatus status = indexer.build();  // blocks on the default runtime
         // status.indexed is 0 when every file was already fresh.

      ``build`` skips fresh files, so it is idempotent like the Python and CLI
      paths; ``rebuild`` rebuilds every file. Inside a coroutine, call the
      async form instead: ``co_await indexer.build(scope)``.

   .. tab-item:: CLI

      ``dftracer_index`` builds the index for a directory (or the files it
      discovers under it) without any Python or C++ in your own code:

      .. code-block:: console

         $ dftracer_index traces/
         $ dftracer_index traces/ --force   # rebuild every tier

      Selected flags (see ``dftracer_index --help`` for the full list):

      .. list-table::
         :header-rows: 1
         :widths: 32 68

         * - Flag
           - Meaning
         * - ``PATH``
           - Trace files or a folder of ``.pfw.gz`` files, as arguments (default ``.``)
         * - ``--index-dir``
           - Directory for the ``.dftindex`` store (default: next to the data)
         * - ``-f`` / ``--force``
           - Force index recreation even if already built
         * - ``--checkpoint-size``
           - Checkpoint size for gzip indexing, in bytes
         * - ``--dimensions``
           - Args fields to index by name (bloom filter and min/max, no
             cap), nested ones included, comma-separated, e.g.
             ``io.off,mode``.
             A fixed field name such as ``pid`` or ``fhash`` keeps
             that field's own index.
         * - ``--schema``
           - A registered record schema id for every file (default:
             detected per file)
         * - ``--memory-budget``
           - Bytes the build may hold at once (default: about a third of
             available memory); accepts units such as ``4GB``
         * - ``--stats-share``
           - Fraction of a file's compressed size that automatic evidence
             may use, in (0, 1] (default 0.05, at least 8 MiB)
         * - ``--path-budget``
           - Optional ceiling on how many other paths get evidence (default
             0, no count limit)
         * - ``--expected-entries``
           - Expected entries per chunk, for bloom filter sizing (default 1024)
         * - ``--false-positive-rate``
           - Bloom filter false positive rate (default 0.01)
         * - ``--executor-threads``
           - Worker threads for parallel indexing (default: CPU core count)

Read one file's checkpoints or stored row sets
----------------------------------------------

After a build, ``get_checkpoint_indexer(path)`` returns the checkpoint details
of one file (lines, max bytes, members). ``rowset(name)`` returns a stored row
set of the record schema as a DataFrame. Pass a ``Runtime`` to control the
thread pool:

.. code-block:: python

   from dftracer.utils.index import Indexer
   from dftracer.utils.runtime import Runtime

   with Runtime(threads=8) as rt:
       with Indexer(files=["trace.pfw.gz"], runtime=rt) as ix:
           ix.build()
           ckpt = ix.get_checkpoint_indexer("trace.pfw.gz")
           print(f"Lines: {ckpt.get_num_lines()}")
           files = ix.rowset("files")

Reuse and incremental builds
-----------------------------

Every build entry point (``Indexer.ensure()``, ``Indexer::build`` and
``dftracer_index`` without ``--force``) checks the existing store first and only
does work for files that are missing or out of date. Add new trace files to a
directory and re-run the same build: only the new files get indexed.

.. _indexing-first-touch:

A first query on a fresh file builds the index for you
-----------------------------------------------------------

You do not have to index before you query a file that has never been indexed.
The first aggregation query on a fresh file (no ``.dftindex`` yet, no time
range) takes a one-pass "bootstrap". It answers the query and builds the full
index as a byproduct, for any record schema:

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         from dftracer.utils.trace import TraceViewer

         # No prior Indexer call needed: the first touch builds the index.
         df = TraceViewer("traces/").group_by("cat").agg("count").collect()

   .. tab-item:: C++

      .. code-block:: cpp

         #include <dftracer/utils/trace/views/view.h>

         using namespace dftracer::utils;
         using namespace dftracer::utils::trace::views;

         // .get() blocks a non-coroutine caller like main(); co_await
         // instead inside async code.
         View view = View::from_directory(dstd::Path("traces/")).get().value();
         auto df = view.group_by({GroupKey::cat()})
                       .agg({AggSpec(AggOp::Count)})
                       .collect()   // -> coro::CoroTask<DataFrame>
                       .get();

This bootstrap only fires for that clean-first-touch case. Once an index
exists, every View checks it when the View is created.
A file whose size or modification time differs from the index record, or whose
checkpoint size changed, is indexed again before the View reads the index.
The file is indexed through the same resolver ``dftracer_index`` uses.
That resolver replaces all of that file's evidence.
A file already checked in this process with the same size and time costs one
``stat``. So a View over a trace that was appended to or replaced reads the
new content; the first View after the change pays the rebuild. A change that
keeps both the size and the modification time is not seen.

Upgrading the library can invalidate an index: a build with another
``FORMAT_VERSION`` rebuilds it. Changing a bloom setting rebuilds only the
extensions it affects. Changing the aggregation config (such as
``time_interval_ms``) rebuilds the partials and leaves the other extensions.
Until then, queries the partials cannot answer read the traces. An index is
cheap to rebuild, so you only let the next build run. See
:ref:`index-aggregation-partials` for which queries the partials answer.

Inspect, rebuild or drop one extension
--------------------------------------

The index is split into extensions (see :doc:`../../concepts/indexing-and-pushdown`):

- ``zonemap``, ``bloom``, ``counts`` and ``postings`` prune chunks.
- ``dft.stats``, ``dft.metadata``, ``core.members``, ``core.catalog`` and ``core.rowset`` hold the rest.

``extensions`` chooses which of the four pruning ones a build makes.
The default is all four.

- Use the manifest to see what each file has.
- Use ``explain`` to see why a filter reads the chunks it reads.
- Use ``rebuild_extension`` or ``drop_extension`` to act on one extension.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         import dftracer.utils as dft

         with dft.index.Indexer("traces/") as ix:
             ix.ensure()
             for f in ix.manifest():
                 print(f["path"], [e["name"] for e in f["extensions"] if e["current"]])

             for f in ix.explain('name == "read"'):
                 print(f["path"], "reads", f["read"], "of", f["chunks"])
                 for e in f["extensions"]:
                     print("  ", e["name"], "rules out", e["removed"])

             ix.drop_extension("counts")      # removed from every file
             ix.ensure()              # built again: still requested
             ix.rebuild_extension("bloom")    # rewrites bloom only

         # Build without counts; a later build does not add it back.
         with dft.index.Indexer("traces/", extensions=["zonemap", "bloom", "postings"]) as ix:
             ix.ensure()

   .. tab-item:: C++

      .. code-block:: cpp

         IndexerOptions options;
         options.extensions = {"zonemap", "bloom", "postings"};
         Indexer indexer = Indexer::open({"traces/"}, options);
         indexer.build();

         for (const FileExplain& f : indexer.explain(R"(name == "read")"))
             for (const ExtensionPrune& e : f.extensions)
                 std::printf("%s: %s rules out %zu chunks\n", f.path.c_str(),
                             e.name.c_str(), e.removed.size());

         indexer.rebuild_extension("bloom");
         std::string json = to_json(indexer.manifest());

   .. tab-item:: CLI

      ``dftracer_info --report detailed`` prints each file's extensions, and
      marks one whose build failed or that an older version wrote.

``explain`` reports, per file:

- The chunks the query reads for its data events.
- For each pruning extension, the chunks it would rule out if it were the only one.
- How many chunks each summary kind (``zonemap``, ``bloom``, ``counts`` or ``postings``) skips for each filtered path.
  This is ``summaries`` in Python (C++ ``FileExplain::summaries``).

``explain_text`` (C++ ``to_text``) prints one line for each, such as ``summary size zonemap: skipped 12 of 24 chunks``.
It writes nothing.

A dropped extension is built again by the next build only while ``extensions`` names it.
``core.members``, ``core.rowset`` and ``dftracer.agg`` cannot be rebuilt or dropped alone.

Choose the summaries of a path
------------------------------

By default every path gets every summary of ``extensions``. ``summaries`` picks
the summaries of single paths in place of that.
A path that is only ever tested for equality keeps a bloom filter and no ranges.
A path that is only ever compared keeps ranges and no bloom filter:

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         import dftracer.utils as dft

         ix = dft.index.Indexer(
             "traces/",
             summaries={"args.fhash": ["bloom"], "size": ["zonemap"]},
         )
         status = ix.ensure()

         # One row per stored summary per chunk: path, chunk, summary, bytes
         # and hash_version (null for a summary that holds no hash).
         rows = dft.index.Index(status.index_dir).summaries("traces/a.pfw.gz")
         print(rows.to_pandas().groupby(["path", "summary"]).bytes.sum())

         print(ix.explain_text("size >= 2000"))

   .. tab-item:: C++

      .. code-block:: cpp

         IndexerOptions options;
         options.summaries = {{"args.fhash", {"bloom"}}, {"size", {"zonemap"}}};
         Indexer indexer = Indexer::open({"traces/"}, options);
         indexer.build();

A path is named as in a filter (``size``, ``args.size`` or a nested ``io.size``).
A path that is not a fixed field is indexed by name like a ``BloomConfig.fields`` entry.
The fixed fields are ``name``, ``cat``, ``pid``, ``tid``, ``hhash``, ``fhash``, ``shash``, ``ts`` and ``dur``.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Case
     - Result
   * - A list for a path
     - It holds ``zonemap``, ``bloom`` or ``counts``, once each.
       Each must be among ``extensions``.
   * - ``postings``
     - It is built for ``name`` only and is not a choice.
   * - An empty or repeated path, or an unknown summary
     - An ``InvalidArgument`` error (``DFTUtilsValueError`` in Python) that names it.
   * - A change of ``summaries``
     - It rebuilds the zonemap, bloom and counts of the indexed files.
       The same choice does not rebuild.
   * - A path whose summary is not built
     - It reads every chunk for the filters that summary would judge.
       It never skips a chunk wrongly.
   * - A file read by a plugin file format
     - It follows the same choices per column.

``Index.summaries(file)`` (C++ ``summary_rows``) lists what is stored for a file
in the index at ``status.index_dir``.

Hash a value as the index does
------------------------------

``dft.index.hash_value(x)`` returns the canonical typed hash the index builds
its bloom filters and posting lists with, the one a plugin gets from
``dftu_svc_index.hash_value``. The type rules are in
:doc:`../../concepts/indexing-and-pushdown`. It takes ``None``, ``bool``,
``int``, ``float``, ``str`` and ``bytes``. Any other type is a ``TypeError``
and an int outside int64 and uint64 an ``OverflowError``.

Index traces that are not dftracer traces
------------------------------------------

Any gzip of JSON lines can be indexed. A file whose first lines are not
dftracer events is indexed with the ``generic`` record schema: every field,
nested ones included, becomes a path, and filters on those paths skip
chunks. Detection is per file; set the schema to skip it or to override it:

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         with dft.index.Indexer(files=["requests.ndjson.gz"]) as ix:
             ix.ensure()                     # detected as generic
             print(ix.explain('op == "read"'))       # chunks the filter skips

         with dft.index.Indexer("traces/", schema="dftracer") as ix:
             ix.ensure()

   .. tab-item:: C++

      .. code-block:: cpp

         IndexerOptions options;
         options.schema = "generic";  // empty detects each file's
         Indexer indexer = Indexer::open({"requests.ndjson.gz"}, options);
         indexer.build();
         std::string schema = indexer.files().front().schema;

   .. tab-item:: CLI

      .. code-block:: console

         $ dftracer_index logs/ --schema generic

Read a generic trace with a ``TraceViewer`` (C++ ``View``) as usual.
Columns are named by path, without an ``args.`` prefix (``op``, ``io.off``,
``hosts.1``), and filters, ``select``, sorting, ``group_by`` on any path and
every aggregate read them:

.. code-block:: python

   tv = dft.trace.TraceViewer("requests.ndjson.gz")
   tv.duql('op == "read" and io.off > 4096').select("op", "lat").collect()
   tv.group_by("op").agg("count", "sum:lat").collect()

The ``generic`` schema binds no time or duration field.
These raise an error on generic records:

- ``time_range`` and ``time_bucket``.
- The occupancy aggregates.
- ``call_tree`` and ``flamegraph``.
- The dftracer-only group keys ``io_cat`` and ``acc_pat``.

The keys ``fhash`` and ``hhash`` group on the fields of those names.
``file_path``, ``file_name``, ``host_name`` and ``rank`` need row sets that the schema's source must define.
Without them they raise an error that names the row set.
Declare your format as a record schema to use them.

A viewer reads files of one schema. Mixing dftracer traces and generic files in
one viewer raises an error naming both. An empty file, or one of metadata
only, takes no vote. A directory viewer and the indexer list every ``*.gz``
file, so ``.jsonl.gz`` and ``.ndjson.gz`` sit next to ``.pfw.gz``. A plain
``.pfw``, ``.jsonl`` or ``.ndjson`` file is not listed; gzip it first.

.. _describe-your-own-record-format:

Describe your own record format
-------------------------------

A record schema declares the typed fields of a format.
These are the fields a record must hold (detection), the fields that play the
time, duration and entity roles (trace operations), and the fields indexed past
the path budget.
Declare it as a YAML or JSON file or as a Python class.
Both give the same schema (see :doc:`../../reference/record-schema`):

.. tab-set::

   .. tab-item:: YAML

      .. code-block:: yaml

         # schemas/access_log.yaml: nginx access logs written as JSON lines.
         id: access_log
         fields:
           remote_addr: {type: string}
           status: {type: int}
           ts_ms: {type: int, role: time, unit: ms}
           request_time: {type: float, role: duration, unit: s}
           upstream: {type: string, always_index: true}
           tags: {type: json, optional: true}

      Put the file where the index finds it: in ``<index_dir>/schemas/``,
      next to the ``.dftindex`` store (beside the data by default), or in a
      directory named by ``DFTRACER_UTILS_SCHEMA_PATH`` (``:``-separated).

   .. tab-item:: Python

      .. code-block:: python

         from typing import Optional

         from dftracer.utils.schemas import Json, RecordSchema, field

         class AccessLog(RecordSchema, id="access_log"):
             remote_addr: str
             status: int
             ts_ms: int = field(role="time", unit="ms")
             request_time: float = field(role="duration", unit="s")
             upstream: str = field(always_index=True)
             tags: Optional[Json]

      The class registers the schema when Python defines it.

List a path, such as a unique blob, under ``index: {never_index: [...]}`` to keep it out of the index while queries still read it.

Register the schema before the files are indexed, then index and read them
as usual:

.. code-block:: python

   with dft.index.Indexer(files=["access.ndjson.gz"]) as ix:
       ix.ensure()
       print(ix.explain('upstream == "u2"'))   # reads the u2 chunks only

   tv = dft.trace.TraceViewer("access.ndjson.gz")
   tv.duql("""tags == '["api", "v1"]'""").group_by("status").agg("count").collect()
   tv.time_range(1_700_000_000_000_000, 1_700_000_001_000_000).collect()
   tv.time_bucket(1_000_000).agg("count").collect()

``time_range`` takes microseconds, as for dftracer traces; the schema's
``unit`` converts the field, and the time field's index skips chunks
outside the range. Records without a numeric time are left out of the
time operations but stay in plain row queries.

A field reads as its declared type: an ``int`` field keeps integers and whole
numbers and reads anything else as null. A ``json`` field reads an object or
array as canonical JSON text (no spaces, keys sorted), so ``'["api", "v1"]'``
matches however the records space it. Index evidence covers the leaves under a
``json`` field (``tags.0``), so ``any(tags) == "v1"`` filters by element and
skips chunks (see :doc:`duql`).

``schemas.explain(path)`` shows each schema's detection share for a file.
``TraceViewer.schema_tree()`` shows the indexed paths with their types, counts
and declared fields.

Each file records the id of its schema, so every process that reads the
index must register the same schema; a missing one is an error that names
the id. Editing a schema rebuilds the files detected as it on the next
build. To read a file as another schema without rebuilding, name it on the
viewer: ``TraceViewer(paths, record_schema="generic")``, C++
``View::record_schema("generic")``, or ``dftracer_view --schema generic``.

Read records as schema class objects
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A schema class also reads records back as objects, one per selected record,
after the viewer's filters and time window:

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         for log in dft.trace.TraceViewer("access.ndjson.gz").duql("status >= 500").rows(AccessLog):
             print(log.upstream, log.request_time)

      ``rows`` collects the fields first, so use ``collect()`` for bulk
      work.

Bound the memory an index build uses
-------------------------------------

An index build holds each file's chunk evidence until the file is written,
and several files are built at once. ``memory_budget`` caps that the same way
``TraceViewer.memory_budget`` caps a scan: 0 (the default) is about a third of
available memory, and a byte count or a size such as ``"4GB"`` sets it. A file
that does not fit waits its turn. The index holds the same data whatever the
budget; a build that spills is slower. See
:ref:`how the budget is shared <index-build-memory>`.

.. tab-set::

   .. tab-item:: Python

      .. code-block:: python

         with dft.index.Indexer("traces/", memory_budget="2GB") as ix:
             ix.ensure()

   .. tab-item:: C++

      .. code-block:: cpp

         IndexerOptions options;
         options.memory_budget = 2ULL << 30;
         Indexer::open({"traces/"}, options).build();

   .. tab-item:: CLI

      .. code-block:: console

         $ dftracer_index traces/ --memory-budget 2GB

The budget does not cover the aggregation partials or the per-file totals that
grow with distinct values (file blooms, file statistics, the path catalog).

Traces cut short
----------------

A job killed while writing its trace leaves the last gzip member cut short.
The index and every reader decode that member up to the cut and keep its
complete lines, so a query sees every event up to the last full line. A member
whose data is corrupt is dropped.

Such a trace is reported as truncated, because the recovered lines have no
gzip checksum to check. ``IndexStatus.truncated`` (Python) and
``IndexStatus::truncated`` (C++) list it, and ``Indexer::files`` flags it. A
trace that is still being written looks truncated too. Once it grows, the next
build indexes it again.

See also
--------

- :doc:`../../concepts/indexing-and-pushdown` for what the index holds and how
  pushdown uses it.
- :doc:`duql` for the predicates that get pushed down.
- :doc:`../../cpp_api/indexer` for the generated C++ indexer API reference,
  and :doc:`../../c_api/indexer` for the same calls in the C ABI.
- :doc:`../../cli` for ``dftracer_index``.
- :doc:`../../api/trace_viewer` and :doc:`../data/dataframe` for reading the
  trace once it is indexed.
