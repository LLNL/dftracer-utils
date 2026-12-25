:description: Look up every dftracer_server HTTP REST API endpoint, query parameter, filter syntax, and JSON response format.

REST API
========

Every ``dftracer_server`` endpoint returns a single JSON response over ``HTTP/1.1`` with keep-alive connections and supports filtering through query parameters.
For startup flags, authentication, error codes, and client timeouts, see :doc:`../guides/serving/http-server`.
For task-oriented visualization queries and caching details, see :doc:`../guides/serving/viz-api`.

Trace Data API
--------------

GET /api/files
~~~~~~~~~~~~~~

List all indexed trace files.

**Response:**

.. code-block:: json

    {
        "files": [
            {
                "path": "trace1.pfw.gz",
                "has_bloom_data": true,
                "has_checkpoint_index": true
            }
        ],
        "count": 1
    }

GET /api/files/info
~~~~~~~~~~~~~~~~~~~

Get detailed metadata for a specific trace file.

**Query Parameters:**

- ``file`` (string): Path to the trace file, such as ``trace1.pfw.gz``. Required.

**Response:**

.. code-block:: json

    {
        "path": "trace1.pfw.gz",
        "has_bloom_data": true,
        "has_checkpoint_index": true,
        "size_mb": 45.2,
        "compressed_size": 47185920,
        "num_lines": 1234567,
        "num_checkpoints": 29,
        "uncompressed_size": 943718400
    }

GET /api/info
~~~~~~~~~~~~~

Get global metadata about all trace files (time bounds and file listing) and their record schema.
``schema.fields`` names the fields that play each trace role.
For dftracer traces, those fields are ``ts``, ``dur``, ``pid``, ``tid``, and ``name``.
For a path schema, they are the time, duration, entity, and lane roles plus the label.
The label is the name role, else a field named ``name``, else the first string field without a role.
An empty string marks a role that the schema does not bind.
For a path schema, bounds come from the time role's zone map converted to microseconds, ending at the latest time plus the longest duration.

**Response:**

.. code-block:: json

    {
        "file_count": 3,
        "schema": {
            "id": "dftracer",
            "decoder": "dftracer",
            "fields": {"time": "ts", "duration": "dur", "entity": "pid",
                       "lane": "tid", "label": "name", "entity_name": "pid"}
        },
        "time_range": {
            "min_timestamp_us": 1000000,
            "max_timestamp_us": 10000000
        },
        "files": [
            {
                "path": "trace1.pfw.gz",
                "has_bloom_data": true,
                "has_checkpoint_index": true,
                "min_timestamp_us": 1000000,
                "max_timestamp_us": 5000000
            },
            {
                "path": "trace2.pfw.gz",
                "has_bloom_data": true,
                "has_checkpoint_index": true,
                "min_timestamp_us": 3000000,
                "max_timestamp_us": 7000000
            }
        ]
    }

GET /api/rowset
~~~~~~~~~~~~~~~

Look up values in a row set of the files' record schema source by key.
The reply maps each matching ``key`` to its ``value`` column, omitting keys with no matching row.
For dftracer traces, the built-in row sets are:

.. list-table::
   :header-rows: 1
   :widths: 25 35 40

   * - Row set
     - Key column
     - Value column
   * - ``files``
     - ``fhash``
     - ``path``
   * - ``hosts``
     - ``hhash``
     - ``name``
   * - ``strings``
     - ``shash``
     - ``value``
   * - ``ranks``
     - ``pid``
     - ``rank``

Use ``GET /api/rowset`` to resolve those interned hashes back to strings.

**Query Parameters:**

- ``name`` (string): The row set, such as ``files``. Required.
- ``key`` (string): The key column, such as ``fhash``. Required.
- ``value`` (string): The value column, such as ``path``. Required.
- ``keys`` (string): One key or several separated by commas. Required.

.. code-block:: bash

    curl "http://localhost:8080/api/rowset?name=files&key=fhash&value=path&keys=314c1a1cdb22a136"

**Response:**

.. code-block:: json

    {"names": {"314c1a1cdb22a136": "/data/train/img_0.npz"}}

Unknown hashes are absent from the reply.

POST /api/cancel
~~~~~~~~~~~~~~~~

Cancel an in-flight request by its ``X-Request-Id`` header.
Every request the router dispatches is registered under the ``X-Request-Id`` header it arrived with.
Posting that ID here interrupts the in-flight scan cooperatively.

**Query Parameters:**

- ``id`` (string): The request ID to cancel. Required.

**Response:**

.. code-block:: json

    {"cancelled": true}

Time units
~~~~~~~~~~

All timestamps and durations in the server API are **microseconds**.
If a trace declares a different unit via its ``CM`` ``time_metric`` metadata event (``NS``, ``MS``, or ``SEC``; absent means ``US``), the server resolves that unit once per trace.
It then converts every request bound and response value to microseconds, so clients always work in microseconds regardless of the trace's native unit.

Visualization API
-----------------

GET /api/viz/events
~~~~~~~~~~~~~~~~~~~

Query events optimized for visualization with time-range windowing, lane grouping, and summary aggregation.
Returns events binned and aggregated for rendering in trace viewers.

**Query Parameters:**

- ``begin`` (double): Time window start, normalized if ``ts_normalize=1``. Required.
- ``end`` (double): Time window end, normalized if ``ts_normalize=1``. Required.
- ``summary`` (integer): Summary level; ``1`` gives full detail and higher values aggregate shorter events. Required.
- ``file`` (string): Specific trace file to query. Defaults to all files.
- ``ts_normalize`` (integer): Set to ``1`` by default to normalize timestamps relative to global minimum, or ``0`` to use raw timestamps.
- ``limit`` (integer): Maximum events to return. Defaults to ``0`` for unlimited.
- ``pid`` (integer): Process ID filter.
- ``tid`` (integer): Thread ID filter.
- ``cat`` (string): Category filter.
- ``lanes`` (JSON): Lane filtering as URL-encoded JSON, described under Lane Filtering below.
- ``filters`` (JSON): Complex filtering as a URL-encoded JSON array, described under Complex Filtering below.
- ``duql`` (string): A raw :doc:`duql` predicate, ANDed with the other filters.

**Response:**

.. code-block:: json

    {
        "events": [
            {
                "name": "MPI_Send",
                "ph": 1,
                "ts": 234567,
                "dur": 12345,
                "pid": 1,
                "tid": 1,
                "args": {}
            }
        ],
        "metadata": {
            "begin": 0,
            "end": 1000000,
            "count": 1,
            "limit": 0,
            "truncated": false,
            "ts_normalized": true,
            "global_min_timestamp_us": 1000000
        }
    }

**Timestamp Normalization:**

When ``ts_normalize=1`` (default), the client sends ``begin`` and ``end`` values relative to the global minimum timestamp.
The server de-normalizes query bounds for the scan and normalizes response timestamps.
``global_min_timestamp_us`` is included in ``metadata`` for client-side denormalization.

**Summary Level:**

The summary level sets a minimum duration threshold: ``time_range / (viewport_width * summary_level)``, where ``viewport_width`` defaults to ``1920``.
Events shorter than this threshold are filtered out at higher summary levels.

**Lane Filtering:**

Filter events by lane using URL-encoded JSON:

.. code-block:: bash

    # Filter by process ID
    curl "http://localhost:8080/api/viz/events?begin=0&end=1000000&summary=1&lanes=%5B%7B%22field%22%3A%22pid%22%2C%22value%22%3A%221%22%7D%5D"

The ``lanes`` parameter accepts a JSON array or object:

.. code-block:: json

    [{"field": "pid", "value": "1"}]

**Complex Filtering:**

The ``filters`` parameter accepts a URL-encoded JSON array of field/operator/value objects:

.. code-block:: json

    [
        {"field": "pid", "op": "=", "value": 1},
        {"field": "dur", "op": ">=", "value": 0}
    ]

Supported operators are ``=``, ``>=``, ``<=``, ``>``, and ``<``.

**Example:**

.. code-block:: bash

    # Get events for visualization in normalized time range [0, 1M]
    curl "http://localhost:8080/api/viz/events?begin=0&end=1000000&summary=1"

    # Same query with raw timestamps and PID filter
    curl "http://localhost:8080/api/viz/events?begin=1000000&end=2000000&summary=1&ts_normalize=0&pid=1"

GET /api/viz/untimed
~~~~~~~~~~~~~~~~~~~~

Return records written without a clock (``ts`` equal to ``0``, such as CUDA activity), covering both events and aggregated records.
The timeline starts at the first start above ``0`` and cannot place them.
The viewer counts them in its status bar and pages through them in the "no time" tab.

**Query Parameters:**

- ``duql`` (string): Filter predicate, as for ``/api/viz/events``.
- ``file`` (string): Specific trace file to query.
- ``offset`` (integer): First record of the page. Defaults to ``0``.
- ``limit`` (integer): Records per page, at most ``10000``. Defaults to ``1000``.

**Response:** ``count`` covers every matching record.
``events`` holds the requested page sorted longest first, with ``dur`` in microseconds and ``ph`` set to ``1`` for an event or ``3`` for an aggregated record.

.. code-block:: json

    {"events": [{"name": "cudaLaunchKernel", "cat": "CUDA", "pid": 1,
                 "tid": 2, "dur": 7, "ph": 1}],
     "count": 3, "offset": 0, "limit": 1000}

GET /api/viz/breaks
~~~~~~~~~~~~~~~~~~~

Return globally idle time gaps and multi-run detection for several distinct app runs stored back-to-back in one trace.
No time window is required.
When the trace has dftracer ``start`` records, ``run`` is the span from the first process start to the last process end.
A process with no ``end`` record ends at its last event.
``outside`` counts the data events that start outside ``run``, such as records with a bad clock.

**Query Parameters:**

- ``ts_normalize`` (integer): Normalize timestamps to the global minimum. Defaults to ``1``.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/breaks"

.. code-block:: json

    {"gaps": [{"begin": 50000, "end": 900000}], "multi_run": true,
     "run": {"begin": 0, "end": 1800000}, "outside": 2}

GET /api/viz/density
~~~~~~~~~~~~~~~~~~~~

Behaves like ``/api/viz/events``, but buckets sub-pixel events per ``(pid, tid, pixel-column)`` into aggregated *density* blocks so zoomed-out views keep showing where activity occurs.
Returns full-size events (with ``args``, for the detail panel) plus a ``density`` array of blocks.
Takes the same ``begin``, ``end``, and ``summary`` parameters as ``/api/viz/events``, with ``summary`` defaulting to ``2`` and ``width`` defaulting to ``1920``.

Optional ``group_by=<column>`` splits blocks by an event column.
The column is a top-level field, or an ``args`` key when the event has no such field.
Write ``args.<key>`` to read only the ``args`` key.
Each block gets a ``group`` value.

A hash column keeps the raw key and adds a ``group_names`` map in metadata.
The map comes from a row set:

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Hash column
     - Row set
   * - ``fhash``, ``cwd``
     - ``files``
   * - ``hhash``
     - ``hosts``
   * - ``exec_hash``, ``cmd_hash``
     - ``strings``

Events missing the column, or referencing a column that does not exist, group under ``(none)`` on the client and are never dropped.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/density?begin=0&end=999999999&summary=2"
    curl "http://localhost:8080/api/viz/density?begin=0&end=999999999&summary=2&group_by=cat"

.. code-block:: json

    {
      "events": [],
      "density": [
        {"pid": 100, "tid": 100, "ts": 0, "dur": 24457,
         "count": 910, "total": 22044, "depth": 0}
      ]
    }

GET /api/viz/columns
~~~~~~~~~~~~~~~~~~~~

Return the complete set of groupable columns in the trace (top-level scalar fields plus ``args`` keys) for the lane-grouping UI.
Columns are read from the index's path catalog, with a summary scan as fallback for older indexes.
``ready`` is ``false`` while that fallback scan is still running.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/columns"

.. code-block:: json

    {"columns": ["cat", "name", "mhost", "fhash"], "ready": true}

GET /api/viz/counters
~~~~~~~~~~~~~~~~~~~~~

Return per-bucket read/write bytes and I/O operation counts over a time range for bandwidth and IOPS tracks.
Takes ``begin``, ``end``, ``summary``, optional ``buckets``, and ``duql``; returns a ``buckets`` array aggregated server-side in parallel.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/counters?begin=0&end=999999999&summary=1"

.. code-block:: json

    {"buckets": [{"ts": 0, "read_bytes": 4096, "write_bytes": 0,
                  "read_ops": 1, "write_ops": 0}]}

GET /api/viz/stats
~~~~~~~~~~~~~~~~~~

Return server-side per-name aggregation over a time range for the Analyze panel.
Returns a ``names`` table with ``count``, ``total``, ``avg``, ``min``, and ``max`` per operation name.
Takes ``begin``, ``end``, and ``summary``.
Whole-trace, unfiltered queries are served from a prebuilt summary.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/stats?begin=0&end=999999999&summary=1"

.. code-block:: json

    {
      "count": 100, "total_dur": 5000,
      "names": [{"name": "read", "count": 50, "total": 2500,
                 "avg": 50, "min": 10, "max": 90}]
    }

GET /api/viz/histogram
~~~~~~~~~~~~~~~~~~~~~~

Return the duration distribution of matching events in ``[begin, end]``.
Includes exact percentiles (``p50``, ``p99``, and others) plus a log-spaced ``buckets`` histogram.
Narrow to one operation by folding ``name == "..."`` into the ``duql`` query.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/histogram?begin=0&end=999999999&summary=1"

.. code-block:: json

    {"min": 10, "max": 900, "p50": 150, "p99": 880, "buckets": []}

GET /api/viz/proctree
~~~~~~~~~~~~~~~~~~~~~

Infer the process fork hierarchy and return a ``nodes`` array with one entry per process.
Each node includes parent links, spawn and first timestamps, resolved ``host``, ``rank`` from ``PR`` metadata, and per-process ``bytes``, ``io_ops``, and ``io_busy``.
Drives lane ordering and grouping in the viewer.
Respects ``?file=`` for per-node trees on multi-node traces.

For a path record schema, each entity value is a root node.
A text entity's ``pid`` is a stable 31-bit hash of it, and ``label`` holds the value.

``host`` and ``rank`` come from row sets of the source.
Each row set is keyed by a column named as the entity field.

.. list-table::
   :header-rows: 1
   :widths: 25 35 40

   * - Field
     - Row set
     - Column
   * - ``host``
     - ``hosts``
     - ``name``
   * - ``rank``
     - ``ranks``
     - ``rank``

Without those row sets, both fields are empty.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/proctree"

.. code-block:: json

    {"nodes": [{"pid": 100, "parent": -1, "host": "node01", "rank": "0",
                "bytes": 16384, "io_ops": 4, "io_busy": 600.0}]}

GET /api/viz/calltree
~~~~~~~~~~~~~~~~~~~~~

Merge events into a flamegraph tree from ``ts`` and ``dur`` containment, folding identical name-paths together.
Each node carries inclusive ``total``, exclusive ``self``, ``count``, and ``children``.
Takes ``begin``, ``end``, and ``summary``.
Pass ``group=pid`` to keep each process's tree separate.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/calltree?begin=0&end=999999999&summary=1"

.. code-block:: json

    {
      "name": "root", "total": 5000, "self": 0, "count": 0,
      "children": [{"name": "read", "total": 2500, "self": 2500, "count": 50}]
    }

GET /api/viz/layers
~~~~~~~~~~~~~~~~~~~

Return whole-trace reference data: the operation-name to category ``layers`` map, plus ``total_files`` declared via ``FH`` metadata and ``io_files`` touched by an I/O event.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/layers"

.. code-block:: json

    {"layers": {"read": "POSIX", "write": "POSIX"},
     "total_files": 2, "io_files": 2}

GET /api/prov/graph
~~~~~~~~~~~~~~~~~~~

Return the provenance graph (entities, activities, and cause/effect edges) assembled from dftracer provenance-mode records.

**Query Parameters (all optional):**

- ``file`` (string): Limit to one trace file.
- ``io`` (integer, default ``1``): Attribute POSIX and STDIO I/O, including files and mounts, to activities.
- ``all_files`` (integer, default ``0``): Keep interpreter and system files such as ``.py``, ``.so``, and ``/proc``.
- ``mounts`` (string): Extra mount points, comma-separated.

.. code-block:: bash

    curl "http://localhost:8080/api/prov/graph"

.. code-block:: json

    {"entities": [{"hash": "f0f014be4d558b8f", "type": "structure",
                   "id": "out.pdb", "store": "file", "uri": "out.pdb", "pids": [1]}],
     "activities": [{"aid": "1-a-1", "name": "fold", "activity": "compute",
                     "pid": 1, "ts": 0, "dur": 5, "used": [],
                     "generated": ["f0f014be4d558b8f"]}],
     "stats": {"entities": 1, "activities": 1, "dangling_hashes": 0}}

GET /, /api, and /api/openapi.json
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``GET /`` (and ``/index.html``) serve the embedded :doc:`../trace-viewer` web UI.
``GET /api`` serves the interactive API explorer page.
``GET /api/openapi.json`` returns the OpenAPI 3.1 specification for every endpoint above, generated from the server's own route table so external tools can consume it too.
None of these pages contain trace data; they query the API.

Event Filtering
---------------

``GET /api/viz/events`` and the other ``/api/viz/*`` endpoints that scan events filter through a query built server-side from several sources, all ANDed together:

- ``pid``, ``tid``, and ``cat``: Equality filters on the top-level fields.
- ``lanes``: A URL-encoded JSON array or object selecting lanes, such as ``[{"field": "pid", "value": "1"}]``.
- ``filters``: A URL-encoded JSON array of field/operator/value predicates:

  .. code-block:: json

      [
          {"field": "pid", "op": "=", "value": 1},
          {"field": "dur", "op": ">=", "value": 500}
      ]

  Supported operators are ``=``, ``>=``, ``<=``, ``>``, and ``<``.

- ``duql``: A raw :doc:`duql` predicate, such as ``dur >= 1000 and cat == "POSIX"``, spliced in verbatim. This is what the timeline's duql box sends.

.. code-block:: bash

    curl "http://localhost:8080/api/viz/events?begin=0&end=2000000&summary=1&cat=POSIX"
    curl "http://localhost:8080/api/viz/events?begin=0&end=2000000&summary=1&duql=dur%20%3E%3D%201000"

Use ``GET /api/rowset`` to turn an interned hash (``fhash`` or ``hhash`` from a response) back into its string.

See also
--------

- :doc:`../guides/serving/http-server` for starting the server, flags, security, error codes, and timeouts.
- :doc:`../guides/serving/viz-api` for task-oriented visualization queries and caching.
- :doc:`../trace-viewer` for the web UI hosted at ``/``.
- :doc:`duql` for the predicate language accepted by ``duql``.
- :doc:`../cli` for offline CLI alternatives.
