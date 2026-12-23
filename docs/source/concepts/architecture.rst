:description: How the codebase is layered into five libraries and the path a query takes from a .pfw.gz file to a result in C++, C, or Python.

Architecture
============

What this explains: how the codebase is layered, and the path a query takes
from a ``.pfw.gz`` trace file on disk to a result the caller can use, in C++,
C, or Python.

Layered libraries, one dependency direction
-------------------------------------------

The C++ build produces layered libraries, each as both a shared and a
static variant (``src/CMakeLists.txt``), aggregated behind
``dftracer::utils``:

- ``dftracer_utils_runtime`` is the async runtime: coroutines, the task
  executor and scheduler, the io backend, the pipeline machinery, and shared
  primitives (string interning, sharded maps, the error type). It knows
  nothing about traces.
- ``dftracer_utils_comm`` is the distributed layer: the communicator, its
  groups, collectives and channels, and the local backend. It links the
  runtime and no MPI. The MPI backend is ``dftracer_utils_comm_mpi``, built
  with ``-DDFTRACER_UTILS_ENABLE_MPI=ON`` and loaded at run time, so it is the
  only library that links MPI.
  A communicator is built from four providers behind small interfaces:

  - bootstrap (rank discovery and timers)
  - messaging (ordered point to point)
  - collectives (the native ones of a backend, or linear ones over messaging)
  - bulk (expose, pull and push, built on messaging when the backend has no bulk of its own)

  The rules above them are the same for every backend.
  Every call is an ``Op``.
  A group aborts on a failed collective.
  A continuation is posted to the executor and never runs on a progress thread.
  A call ends exactly once.
  ``Communicator::start`` takes ``local``, ``mpi`` or ``auto``, so the tools have one code path.
  A run with no launcher is a group of one rank.
  :doc:`../guides/runtime/communicator` shows the calls.

  The MPI backend runs the collectives of a group on the nonblocking collectives of MPI, each group on a communicator of its own.
  These are a barrier, a broadcast, a gather, an all-gather, an all-to-all, and a reduction.
  The reduction gives the same result bit for bit as the fold in rank order.
  It does so for an integer ``Sum``, ``Min`` or ``Max``, or any built-in operation when the call allows any order.
  Other reductions gather the contributions and fold them in rank order.

  An MPI request cannot be cancelled.
  So a call that ends early (an abort, a deadline or a cancel) fails at once with the error of its group, while the request stays with the context.

  Suppose a context stops while a native request is still pending after a short wait, because a peer never matched the call.
  Then it prints one line on stderr and ends the job with ``MPI_Abort`` with a non-zero status instead of ``MPI_Finalize``.
  So the job never hangs.
  A call moves its data in rounds of at most 1 GiB, so the size of a call has no limit of the int count of MPI.
  The communicator of a group is made on a thread of its own, and freed when the group is released.

  The ``_object`` calls of a group decide per pair of ranks whether a value crosses a codec.
  These calls are ``all_gather_object``, ``gather_object``, ``broadcast_object`` and ``all_to_all_object``.
  A rank in the process of the sender gets the sender's object itself, shared and read-only, with no codec call.
  A value is serialized once, and only when a rank in another process reads it.
  Each receiving process deserializes it once and shares that copy among its ranks.

  A rank also exposes memory to its peers, which is the bulk capability (``Group::expose``, ``pull``, ``push`` and ``unexpose``).

  - ``expose`` gives a small descriptor, ``BufferRef``, that the owner sends to a peer by any other call.
    It holds the owner, an id, a 64-bit size, an access mode (read only, write only or read write) and a memory kind.
    Only host memory works now.
  - A peer copies the exposure into its own buffer with ``pull`` and writes into it with ``push``.
    A buffer too short for the range is an error (``ChannelError::TooBig``), never a silent cut.
    The call gives the byte count.

  The owner keeps the memory valid until the ``Op`` of ``unexpose`` has completed, which happens when no transfer on it is left.

  In one process a transfer is a copy in ranges.
  Between processes a range of at most 64 KiB moves in one message.
  A larger range is driven by its receiver, which asks for one range at a time.
  The bytes in flight toward it from one peer never pass a credit that is a share of the memory budget of its process.
  So a transfer of any size streams and is never refused for its size.
  A cancel, a deadline or a stopped token ends one transfer and leaves the group alone.
  An abort of the group or of the owner's process ends it with the error of the group.

  A deadline that passes on a collective ends the group with an error.
  The error names the call, its sequence number, how long it waited, the ranks that arrived and the ranks that did not.
  The error of a channel or bulk call names the group, the world rank and the age.
  ``Communicator::pending()`` lists the calls of the collective sequence that have not ended.
  Each entry has its group, kind, sequence number, rank and age.
  A call with a deadline or a trace is timed from its own start, and any other from the start of its slot, so that a call reads no clock.

  ``Communicator::stats()`` gives, for each group and kind of call, how many calls started, ended well, failed and were cancelled.
  It also gives the bytes they sent and received.
  A collective call is counted under the group mutex that it takes anyway, so it adds no atomic read-modify-write.
  A call is counted before any waiter sees it end.
  A group that no handle names any more is counted in the row of group 0.

  When ``DFTRACER_UTILS_COMM_TRACE`` names a directory, each rank also writes one DFTracer event file there.

  - The file is ``comm-<rank>-<pid>-<n>.pfw`` (``n`` numbers the communicators of the process).
  - It has one complete event for each call that ended.
  - ``cat`` is ``comm`` and ``name`` is the kind of call.
    ``args`` hold the group, the sequence number, the bytes and the status.
  - The tools that read ``.pfw`` files read it.
  - When the variable is unset a call pays one branch for it.
  - A trace that cannot be made or written logs one warning that names the path.

  For tests and chaos runs, ``FaultMessaging`` wraps any messaging provider.
  By seeded rule, it delays, reorders, drops or kills what passes through it.
  A delay runs on the timers of the process and never sleeps a provider thread.
  A reorder holds messages and releases them in a seeded order across streams only, so each stream stays in order.

  A lost message is lost.
  The deadline of the call that waited for it names the rank that never arrived.
  A killed rank fails its sends and receives.
  The groups that hold it abort with one error that names it, so each collective that still waits for a rank, and each channel and bulk call that the group still holds, ends with that error.
  The same seed gives the same decisions for the same messages.
  The limit of a drop rule counts the messages of one stream.

- ``dftracer_utils_store`` is the key-value store engine: data files, the
  writer and its committer, and the snapshot that reads them. It links only
  the runtime and knows nothing about traces.
- ``dftracer_utils_fileio`` is the file format layer: gzip readers and
  writers, line streams, the parallel writers and hashing. It links the
  runtime and the JSON library and knows nothing about traces.
- ``dftracer_utils_json`` is the simdjson-backed JSON layer: parsing and
  the JSON value type.
- ``dftracer_utils_yaml`` is the YAML layer.
  It has a reader with a line index for block YAML, and a flow parser that keeps a flat tape of 12-byte entries and no tree.
  It reports errors without exceptions.
  It refuses anchors, aliases, tags, complex keys, directives and null keys.
  It reads a text too large for memory in chunks (``Records``).
  It also has a block-style writer.
  It parses and writes buffers and does no I/O.
  It links only memory, dstd and common, and the trace and domains libraries link it.
- ``dftracer_utils_duql`` is the duql filter language: the predicate IR, the string
  codec, and the evaluator.
- ``dftracer_utils_dataframe`` is the columnar SIMD engine: ``Series`` /
  ``DataFrame``, the Highway kernels, and the Arrow bridge. It also holds the
  duql parts that call the dataframe (``vectorize``, ``lookup``, ``overlap``
  and ``group_fold``) in ``dataframe/query/``, so it links ``dftracer_utils_duql``.
- ``dftracer_utils_trace`` is the trace layer: the index (build, plan, cache,
  schemas), the views and folds, the trace reader and the Arrow interchange.
  It links every library above it and never includes ``dftracer_utils_domains``.
- ``dftracer_utils_plugins`` is the plugin host: the loader, the fold adapter,
  the host services, the providers and the host ops. It links every library
  above it and never includes ``dftracer_utils_domains``.
- ``dftracer_utils_domains`` depends on the libraries above and holds the
  work done with traces: analysis (comparator, statistics, provenance),
  workload (genesis, DLIO, replay, fake traces) and the server.

Each library keeps its sources in one folder of the same name under
``src/dftracer/utils/``, and the namespace follows the folder: the comparator
sits in ``domains/analysis/comparator/`` and in the namespace
``dftracer::utils::domains::analysis::comparator``. The CTest check
``library_folders`` fails when a source sits outside the folder of its library.

The dependency runs one way, down this list.
Nothing in ``runtime`` knows what a DFTracer event looks like.
Nothing in ``trace`` or ``domains`` reimplements scheduling, I/O, JSON parsing, or the columnar kernels.
This split is why the coroutine runtime can be reasoned about (and tested) on its own.
It is also why domain code never has to touch a raw file descriptor or worry about which io backend is active.

.. mermaid::

   graph TB
       Runtime["dftracer_utils_runtime<br/>runtime, coro, io, pipeline"]
       Comm["dftracer_utils_comm<br/>communicator, groups"]
       Store["dftracer_utils_store<br/>key-value store engine"]
       Io["dftracer_utils_fileio<br/>gzip, line streams, writers"]
       Json["dftracer_utils_json<br/>simdjson-backed parsing"]
       Yaml["dftracer_utils_yaml<br/>YAML reader and writer"]
       Query["dftracer_utils_duql<br/>predicate IR, evaluator"]
       DF["dftracer_utils_dataframe<br/>Series/DataFrame, SIMD kernels"]
       Trace["dftracer_utils_trace<br/>index, views, trace reader"]
       Plugins["dftracer_utils_plugins<br/>plugin host"]
       Util["dftracer_utils_domains<br/>analysis, workload, server"]
       Store --> Runtime
       Comm --> Runtime
       Io --> Runtime
       Io --> Json
       Json --> Runtime
       Query --> Runtime
       Query --> Json
       DF --> Runtime
       DF --> Query
       Trace --> Runtime
       Trace --> Store
       Trace --> Io
       Trace --> Json
       Trace --> Yaml
       Trace --> Query
       Trace --> DF
       Plugins --> Trace
       Util --> Plugins
       Util --> Trace
       Util --> Yaml

The domain logic itself is grouped by what it does rather than by a shared base class:

- Readers and the fused scan are under ``trace/``.
- The index is under ``trace/index/``, in layers.
  ``store`` is for index storage and ``gzip`` for checkpoints.
  ``extensions`` is for blooms, dimension stats and stored row sets.
  ``schemas/dft`` is for the dftracer-specific statistics and aggregation.
  Then come ``build``, ``plan`` for pruning and ``cache`` for rollups.
  A CTest check keeps each layer from including a higher one.
- Comparison is under ``domains/analysis/comparator``.
- The columnar engine is under ``dataframe/``.
- The duql filter language is under ``duql/``.
- The plugin C ABI is under ``plugins/`` in ``include/``, and the plugin host is under ``plugins/host/``.

See :doc:`fused-scan`, :doc:`indexing-and-pushdown`, and
:doc:`dataframe-model` for each of those in turn.

From trace file to result
--------------------------

A query over a trace directory moves through the same handful of stages
regardless of which entry point started it (a CLI binary, the Python
``TraceViewer``, or a C++ ``View``):

.. mermaid::

   graph LR
       Files[".pfw.gz files"] --> Index["index<br/>(bloom + stats + checkpoints)"]
       Index --> Prune["predicate pushdown<br/>(prune chunks)"]
       Prune --> Scan["fused scan<br/>(parse once, fold N ways)"]
       Scan --> DF["DataFrame<br/>(columnar batch)"]
       DF --> Out["Arrow / pandas / CLI / plugin"]

1. **Index.** ``dftracer_index`` (or an equivalent library call) builds a
   per-file index in a ``.dftindex`` store.
   The index holds bloom filters over field values (hashed by type, so ``42`` and ``42.0`` are one value).
   It holds min/max statistics per chunk.
   It also holds checkpoints that mark where a compressed member starts.
   See :doc:`indexing-and-pushdown`.
2. **Prune.** Given a query, the chunk pruner consults the index to decide
   which chunks of which files can possibly match, before any decompression
   happens. A query that touches a narrow slice of a large trace set never
   decompresses the rest.
3. **Fused scan.** The surviving chunks are decompressed and parsed once. Every
   analytic that wants a look at the events (built-in aggregation, statistics,
   comparison, or a loaded plugin) rides that single traversal instead of
   re-reading the trace per analytic. See :doc:`fused-scan`.
4. **DataFrame.** The scan folds its output into the native columnar engine
   (``dataframe::DataFrame``).
   CLI tools print it, the HTTP server serves it, and it crosses zero-copy into Arrow, pandas, or NumPy at the Python boundary. See :doc:`dataframe-model`.

Where C++, C, and Python sit
------------------------------

The engine itself is C++20. Two thinner layers sit on top of it, not
alongside it:

- The **plugin C ABI** (``plugins/abi.h``) is a small set of C structs and
  function pointers. A plugin links nothing from the internal C++ library, so
  it stays compatible across releases; it sees interned string ids and
  Arrow-shaped batches, not internal C++ types. See the
  :doc:`../c_api/plugins` guide.
- The **Python extension** (``dftracer_utils_ext``) is a single CPython
  extension, raw C-API, that exposes the runtime, the DataFrame engine, the
  indexer, and ``TraceViewer``. Data crosses the boundary through the Arrow C
  Data Interface with no copy, the same mechanism the plugin ABI uses for
  batches.

Both layers exist so that the compute stays in one place. A Python caller and
a compiled plugin end up running the same C++ kernels over the same columnar
batches; neither reimplements parsing, indexing, or the SIMD kernels on its
own side of the boundary.

See also
--------

- :doc:`async-runtime` for what ``dftracer_utils_runtime`` actually runs.
- :doc:`fused-scan` for how one pass serves many analytics.
- :doc:`indexing-and-pushdown` for the bloom/stats/checkpoint index and pruning.
- :doc:`dataframe-model` for the columnar result type.
- :doc:`../getting-started/index` for the concrete build and install steps.
