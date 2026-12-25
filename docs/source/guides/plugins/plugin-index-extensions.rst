:description: Add pruning evidence to the trace index from a plugin so queries read only the chunks that can match.

Add an index extension from a plugin
====================================

Store your own per-chunk summary in the index and use it to skip chunks at query time.
You register one extension from the plugin factory.
The host runs it during every index build and asks it about each filter leaf at query time.

Before you begin
----------------

- A plugin that builds and loads. :doc:`plugin-basics` writes one.

Steps
-----

1. Register the extension from the factory with ``DFTU_SVC_INDEX``.
2. Fill the ``dftu_index_extension`` members.
3. Take typed columns instead of record lines when you can.
4. Load the plugin set for the index build and for the queries.

Index extensions (DFTU_SVC_INDEX)
---------------------------------


An index extension adds pruning evidence to the index.
While a plugin set that registered it is loaded, every index build runs the extension's builder
over each file it indexes, in the same pass as the built-in extensions.
The build stores the bytes the builder returns for each chunk and for the file.
When a
query runs, the host asks the extension, for each filter leaf, which chunks'
bytes may hold a match, and reads only those chunks. The declarations are in
``dftracer/utils/plugins/abi/index.h``.

Register from the factory, which is the only place registration is allowed:

.. code-block:: c

   const dftu_svc_index* index =
       (const dftu_svc_index*)h->get_service(h->h, DFTU_SVC_INDEX);
   index->register_extension(ctx, h->h, "myplugin.range", &g_ext, NULL);

The name must be ``<plugin>.<name>``, and a name already registered in the
process fails the load. ``dftu_index_extension`` holds:

.. list-table::
   :header-rows: 1
   :widths: 28 72

   * - Member
     - Contract
   * - ``version``, ``params_hash``
     - Data built with another version or params hash is not used, and the
       next build rebuilds it. ``params_hash`` identifies the configuration
       that shapes the bytes.
   * - ``max_payload``
     - The largest payload stored (0 means 1 MiB). A larger payload is
       dropped, so that chunk or file prunes nothing.
   * - ``make_builder`` / ``destroy_builder``
     - One builder per file, used by one thread. NULL stores nothing for the
       file.
   * - ``step``
     - The next record lines of the current chunk, borrowed for the call. A
       negative status stores nothing for the chunk or the file, and the host
       logs it once with the message set on the ctx. May be NULL when the
       extension takes columns.
   * - ``columns`` / ``step_column``
     - The paths whose typed columns the extension takes, as a NULL-ended array
       (``{"*", NULL}`` for every path), and the call that receives each one.
       See `Typed columns`_ below. At least one of ``step`` and ``step_column``
       is required, and the host refuses to register an extension that has
       neither.
   * - ``finish_granule`` / ``finish_file``
     - Append the chunk's or the file's payload through ``dftu_index_out``;
       the host owns the bytes. No bytes stores nothing, and a negative status
       stores nothing and is logged.
   * - ``compile`` / ``release``
     - Prepare a ``dftu_index_leaf`` (path, ``any``, operator, literal as a
       ``dftu_value``, and ``type``, the dtype of the column the leaf targets
       or ``DFTU_TYPE_UNKNOWN``), or return NULL when the extension has no
       evidence for it.
   * - ``may_match`` / ``file_may_match``
     - 0 only when the payload proves that no record satisfies the leaf.
       ``file_may_match`` may be NULL.

Typed columns
-------------


An extension that lists ``columns`` gets a typed column per path and per chunk in place of record lines.
So it does no JSON parsing of its own and sees values the way the host does.
The host reads the column from the parse the index build already did.
It calls ``step_column(ctx, builder, name, name_len, column)`` once per requested path and chunk, before ``finish_granule``.

A path is the name a filter uses:

- ``name``, ``cat``, ``pid``, ``tid``, ``ts``, ``dur``
- ``fhash`` and ``hhash``
- ``args.<key>``

Some record schemas also look for a bare name under ``args``.
When a file holds the values of such a name only there, the leaf that ``compile`` gets names the column, ``args.<name>``.
An extension that lists that column and compiles nothing for it gets the bare name next.

- ``column`` has one row per record of the chunk, null where the record has no
  value for the path. It is ``DFTU_TYPE_INT64``, ``DFTU_TYPE_UINT64``,
  ``DFTU_TYPE_FLOAT64`` or ``DFTU_TYPE_STRING``, and borrowed: it is valid
  until the call returns, so copy what you keep and never free it.
- A path with no value in the chunk is not called.
  A path whose values have no single type in the chunk is not called either.
  An example is an integer and a float, or a number and a string.
  The host stores nothing for that chunk and for the
  file, so that chunk is never pruned.
- ``step`` and ``columns`` may both be set. The host then calls each, and a
  failure of either stores nothing for the chunk.

The host also gives the plugin its own value hash, so a bloom filter or a
posting list the plugin builds agrees with the one the host probes:

.. code-block:: c

   uint64_t h = index->hash_value(leaf->value);     /* a literal */
   index->hash_series(column, hashes, n);           /* a whole column */

Every integer hashes as an int64, a whole double equals the integer (``42.0``
equals ``42``), every NaN is one value, ``-0.0`` equals ``0`` and a string
never equals a number. Store ``index->hash_version`` with the bytes and have
``may_match`` return nonzero for bytes of another version.
``tests/plugins/index_columns_plugin.c`` is a complete extension of this kind:
a min and max and a bloom filter over typed columns.

Soundness and loading the plugin set
------------------------------------

Missing, stale or failed data, a chunk without a payload, and an extension
that is not registered all prune nothing, so an index built with a plugin
stays correct without it. Soundness of a 0 answer is the plugin's contract:
the host cannot check it, and a wrong 0 drops matching rows.

Load the plugin set for the build and for the queries that should use it, and keep it loaded while they run:

- C++ ``Plugins::builder().add(path)``
- Python ``dftracer.utils.plugins.Plugins``
- ``dftracer_index --plugin path``

``Indexer::manifest`` and ``explain`` list the extension by name, and ``rebuild_extension`` and ``drop_extension`` accept it.
``tests/plugins/index_minmax_plugin.c`` is a complete extension over record lines: per chunk min and max of one number.

What's next
-----------

- :doc:`plugin-file-formats` indexes a file format and teaches the engine to read it.
- :doc:`plugin-sources-nodes` registers a source and a plan node.
- :doc:`write-and-test-a-plugin` proves the plugin with golden tests.
- :doc:`../../cpp_api/plugins` lists the host services behind each accessor.
