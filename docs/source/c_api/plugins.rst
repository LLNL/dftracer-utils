:description: The stable plugin C ABI: fill a dftu_plugin struct and reach host services through dftu_plugin_host and its dftu_svc_* extension groups.

Plugins
=======

.. seealso::

   :doc:`../guides/plugins/plugin-basics` for the plugin guide, :doc:`../guides/plugins/jit-plugins` to author a plugin in
   Python, and :doc:`../cpp_api/plugins` for the C++ SDK that wraps this ABI.

The stable plugin C ABI. A plugin includes only ``abi.h``.
It is an umbrella over one header per service group under ``abi/``.
The plugin fills a ``dftu_plugin`` struct.
Host services are reached through ``dftu_plugin_host::get_service``
by string id (for example ``dftu.svc.agg``).
Each answers a ``dftu_svc_*`` struct or NULL.
Every table starts with ``struct_size``.

Every callback takes the host-owned ``dftu_ctx*`` first and returns a
``dftu_status``: negative is an error, which the callback reports with
``dftu_fail(ctx, code, message)``, and a long loop polls ``dftu_check(ctx)``
and returns what it gives. Every host service call takes the caller's ``ctx``
first and returns a ``dftu_status`` with results in out-parameters. The host
copies the message, and it names the plugin and the callback in the error the
caller sees.

A plugin library exports two symbols. ``dftracer_plugin_info`` returns a
``dftu_plugin_info`` with the ABI version the plugin was built against; define
it with ``DFTU_PLUGIN_INFO(name, version)``. The loader reads it before it runs
any plugin code and refuses a plugin that has none, whose ABI major differs from
the host's, or whose ABI minor is newer than the host's. ``dftracer_plugin`` is
the factory.

Every record a plugin hands the host starts with ``struct_size``.
The host accepts a size from the size of that record before its trailing optional
callbacks up to the host's own ``sizeof``.
It copies that many bytes into a zeroed record of its own and reads only that copy.
A callback the plugin's headers did not have reads NULL, and the host skips it.
A smaller or a larger size is
refused at the call that hands the record over, with a message that names the
record.

The shape of these headers is recorded, not only the version.
``cmake/plugin_abi_manifest.txt`` holds one line for each of these:

- A struct size and alignment.
- A field offset and size.
- An enumerator value.
- An integer and string ``DFTU_*`` constant.
- A typedef underlying type.
- A function pointer spelling, with the parameter names stripped, so a rename changes nothing.

The ctest ``plugin_abi_manifest`` rebuilds it from the headers
and fails on any difference.
So a shape change records the new manifest in the
same commit (``cmake --build <build dir> --target plugin_abi_manifest_update``).

CI also diffs that file against the newest release tag of the form
``v``\ *major*\ ``.``\ *minor*\ ``.``\ *patch* that carries one.
An added line passes.
So does a struct that grew while its alignment and its old fields
stayed put.
A removed or changed line fails unless the ``abi`` major in
``VERSION`` moved.
The reason is that a plugin built against the tag reads a field that is
gone or moved.

.. code-block:: c

   #include <dftracer/utils/plugins/abi.h>

Core: the descriptor, the host and the values
----------------------------------------------

``dftu_plugin`` is the fold a plugin fills.
It has ``make_slice`` / ``on_batch`` or
``transform`` / ``merge`` / ``on_finalize``, plus the optional ``reads``,
``plan_duql``, ``provides`` / ``consumes`` and ``config_keys``.
``dftu_plugin_host`` is what the host lends back.
``dftu_value`` is the config tree.

.. doxygenfile:: dftracer/utils/plugins/abi/core.h
   :project: dftracer-utils

.. doxygenfile:: dftracer/utils/plugins/abi/plugin.h
   :project: dftracer-utils

.. doxygenfile:: dftracer/utils/plugins/abi/value.h
   :project: dftracer-utils

.. _plugin-batch-commit:

A batch is all or nothing
-------------------------

The host applies what ``on_batch`` or ``transform`` asked for after the callback returns ``DFTU_OK``:

#. It checks that the memory has room for the batch, and spills an accumulator over the budget.
#. It updates the registered states.
#. It commits the store groups as one group.
#. It folds the batch into the accumulators.
#. It publishes to the ports and hands a rewritten batch on.

A batch fails when:

- the callback fails
- the host refuses an ``agg_accumulate``, or a ``put``, ``fold``, ``erase``, ``erase_range`` or ``commit`` of the store, also when the callback ignored the error
- a batch handle of the store is freed or committed a second time
- the store refuses the group, or a registered state fails to update
- a hard memory limit (``DFTRACER_UTILS_MEM_HARD_LIMIT``) leaves no room for what the batch can add

Another call that fails, such as ``agg_new``, does not fail the batch when the callback goes on.

When a batch fails, no store write, no accumulator row and no port publish of the batch happens, and the scan ends with the error.
The batches before it keep their results.

A task that ``on_batch`` waits for can write and commit store batches on another thread.
Do not leave a thread or a task behind that writes, commits or frees them after the callback returned.
The host has closed the batch by then, so such a commit is in no batch or in a later one.

The host cannot take these back when a batch fails:

- a channel send
- a latest or phase value
- memory of the plugin's own slice
- a registered state that already updated, which then gives no result

Service groups
--------------

One header per ``DFTU_SVC_*`` id. Every slot is optional to the plugin; a
missing group comes back NULL from ``get_service``.

``dftu.svc.ops``: run any registered engine op on handles the plugin holds,
register the plugin's own (``<plugin>.<name>``), and register a scalar UDF
that duql calls by name or a user-defined aggregate.

.. doxygenfile:: dftracer/utils/plugins/abi/ops.h
   :project: dftracer-utils

.. doxygenfile:: dftracer/utils/dataframe/c_api_udf.h
   :project: dftracer-utils

.. doxygenfile:: dftracer/utils/dataframe/c_api_udaf.h
   :project: dftracer-utils

``dftu.svc.agg``: host-owned mergeable accumulators, and ``register_state``
for a plugin's own mergeable state type (spilled by the host through its
``serialize`` pair).

.. doxygenfile:: dftracer/utils/plugins/abi/agg.h
   :project: dftracer-utils

``dftu.svc.providers``: register the plugin as a named source a
``LazyFrame`` can scan.

.. doxygenfile:: dftracer/utils/plugins/abi/providers.h
   :project: dftracer-utils

``dftu.svc.nodes``: register a named plan node that ``dftu_lazyframe_op``
stacks on a plan; the host unregisters it before the plugin unloads.

.. doxygenfile:: dftracer/utils/plugins/abi/nodes.h
   :project: dftracer-utils

``dftu.svc.result``: emit a named result (bytes, a frame or a lazy plan) the
caller reads back after the scan.

.. doxygenfile:: dftracer/utils/plugins/abi/result.h
   :project: dftracer-utils

``dftu.svc.ports``: per-batch producer to consumer channels between plugins.

.. doxygenfile:: dftracer/utils/plugins/abi/ports.h
   :project: dftracer-utils

``dftu.svc.task``: async work. A job is a typed recipe (an input value in, an
output value out) that can be piped, fanned out and raced; a task is one run of
a job. ``spawn`` runs a function on a pool worker, and ``drive`` runs a step in
rounds for a fan-in whose count is known only at run time.

.. doxygenfile:: dftracer/utils/plugins/abi/task.h
   :project: dftracer-utils

``dftu.svc.io``, ``dftu.svc.fileio``, ``dftu.svc.trace``:
files, the file readers and writers (line and chunk readers over plain and gzip
files, the gzip line writer, the parallel writer, whole-file gzip and the file
helpers) and trace files.

.. doxygenfile:: dftracer/utils/plugins/abi/io.h
   :project: dftracer-utils

.. doxygenfile:: dftracer/utils/plugins/abi/fileio.h
   :project: dftracer-utils

.. doxygenfile:: dftracer/utils/plugins/abi/trace.h
   :project: dftracer-utils

``dftu.svc.fs``: the runtime file system layer. Whole-file and positioned
reads and writes, directory listing and search, existence, creation and removal,
and batched stat.

.. doxygenfile:: dftracer/utils/plugins/abi/fs.h
   :project: dftracer-utils

``dftu.svc.index``: register an index extension. The host hands its builder
every record line of a file during an index build, or the typed columns of the
paths it names.
It asks the builder, per filter leaf, which chunks may hold a match.
It also hashes values and columns with the host's own value hash.

.. doxygenfile:: dftracer/utils/plugins/abi/index.h
   :project: dftracer-utils

``dftu.svc.duql`` and ``dftu.svc.sketch``: duql filters against events, and
quantile sketches.

.. doxygenfile:: dftracer/utils/plugins/abi/duql.h
   :project: dftracer-utils

.. doxygenfile:: dftracer/utils/plugins/abi/sketch.h
   :project: dftracer-utils

The plan node and source vtables (``dftu_node_vt``, ``dftu_source_vt``,
``dftu_cursor_vt``) are documented in ``abi/nodes.h`` and ``abi/providers.h``
above. The dataframe ABI keeps only the calls that take a name:
``dftu_lazyframe_from_provider``, ``dftu_lazyframe_op``,
``dftu_provider_unregister`` and ``dftu_node_unregister``: see :doc:`dataframe`.

Numeric primitives
------------------

Header-only ``dftu_*`` helpers for plugin and raw JIT bodies: bit counting, log2
bucketing, power-of-two rounding, integer sqrt/gcd, alignment, and fast integer
hashing. The JIT layer lowers ``jit.ilog2`` and friends to these.

.. doxygenfile:: dftracer/utils/plugins/prims.h
   :project: dftracer-utils

``dftu.svc.json`` and ``dftu.svc.yaml``: JSON and YAML. Both ids serve the same
table type. A document parses into a ``dftu_value`` tree with line and column
errors, and a streaming writer builds a document in memory.

.. doxygenfile:: dftracer/utils/plugins/abi/format.h
   :project: dftracer-utils

``dftu.svc.memory``: the host's memory manager. A plugin has one pool, named
after it, for its blocks and its reservations. A reservation grows or fails
cleanly and may carry a reclaimer that the host calls when a grow needs room.

.. doxygenfile:: dftracer/utils/plugins/abi/memory.h
   :project: dftracer-utils

``dftu.svc.store``: the store of the index root the scan reads, in the
plugin's own namespaces. Every call forwards one function of the store C ABI
(``dftracer/utils/store/c_api.h``) with the same arguments, handles and
meaning, except that an error goes to the callback's ``ctx``. The host owns
the store, so a plugin opens nothing: no open, close, pack, drop, flush,
publish, fail or refresh, and it never sees a directory.

The plugin passes a name of its own, ``<ns>``, and the host registers it as ``plugin.<plugin name>.<ns>``.
A plugin therefore reaches only its own namespaces, and two plugins that choose the same ``<ns>`` keep separate data.

A name is refused with ``DFTU_E_INVALID`` and a message that names it when it:

- is empty
- contains ``..``
- starts with ``.``
- starts with ``dftu.`` or ``server.``
- holds a byte outside ``[a-z0-9_.-]``

``commit`` takes one batch.
``commit_group`` takes an array of batch handles and their count, of any namespaces and scopes of the plugin.
The whole group commits or none of it does, and a reader sees all of it or nothing.
A host whose ``struct_size`` is smaller than the one you built with has no ``commit_group``.
The batches apply in the order of the array.

.. code-block:: c

   dftu_store_batch_t* group[2] = {runs, totals};
   dftu_status status = store->commit_group(ctx, host->h, group, 2);

In ``on_batch`` and ``transform`` the host commits every group of the call as one, after the callback returns (see :ref:`plugin-batch-commit`).
A refusal by the store, such as a batch that joins a copy with other parameters, then fails the batch, and the call returns only the error of a bad handle or count.
In any other callback the call writes at once and returns the error of the group.

A group of more than 1 GiB is refused with ``DFTU_E_INVALID``, and so is a handle that is in the group twice.
A commit consumes every batch of the group whether it commits or is refused, so free none of them after the call.
In ``on_batch`` and ``transform`` a second ``commit`` or free of a handle is refused and fails the batch.
In any other callback the handle is gone after the first one, so never pass it again.
Two threads can use different batch handles at the same time, but never let two calls name one batch handle at once.

A commit is not durable by itself.
A snapshot of the same process sees the
group once its bytes reach a published extent.
A reader in another process
sees it after the host flushes its writer at the end of the fold, or earlier
once the group's extent fills.
A snapshot can be up to a second old, so read a
value back in a later fold, not in the call that wrote it.

The plugin has no flush of its own, because the host holds the one writer of the directory.
The host flushes that writer once, from the fold's finalize, whichever fold of the
plugin committed.
A failed flush fails the run.
A group is synced to disk when one of its namespaces is durable, so a machine
crash can still lose a committed group of other namespaces.

The store is the one writer per process of that directory, so a batch needs no
open or close of its own. The data events of a scan are of one index root:
events of a second root make every call of this group fail with
``DFTU_E_INVALID`` and a message that names both roots. A part of a trace that
is read and gives no data event does not count, unless the scan gives none at
all.

When the scan reads a saved row view, the store is that of the view, which is a cache.
It goes with the view when a trace changes, when the views pass the size limit of the cache or when the view is saved again.

A namespace, batch or snapshot handle belongs to the store directory the host
lent, compared by that directory rather than by the fold's address. Every fold
of one index root lends the same directory, so a handle a slice step made works
in the same plugin's master finalize. A handle of another root, or a stale one
from a fold that ended, is refused with ``DFTU_E_INVALID``, because namespace
ids are sequential per writer and an id alone would reach another store's
namespace. A NULL handle of any of those, and of a cursor, is refused with
``DFTU_E_INVALID`` and a message that names it.

A fold callback's host answers this group from its first unit on, since the
unit's index carries the root. A handle's cursor host and the build host answer
NULL, because neither runs over one trace folder.

.. doxygenfile:: dftracer/utils/plugins/abi/store.h
   :project: dftracer-utils
