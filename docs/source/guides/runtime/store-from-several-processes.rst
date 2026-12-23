:description: Write one key-value store from several processes or hosts, and know which call fails when the store cannot order the writers.

Write one store from several processes
======================================

.. admonition:: Goal
   :class: goal

   Let several processes or hosts write one store, so that each reader sees whole changes in one order.

Each process opens the store by its path and writes its own batches:

.. code-block:: python

   import os
   from dftracer.utils.store import Store

   store = Store.open("/tmp/my-store")
   artifacts = store.namespace("artifacts", shared=True, raw=True)
   with store.batch(artifacts, "/data/run1") as batch:
       batch.put(b"rank-%d" % os.getpid(), b"done")
   store.flush()

``shared=True`` keeps the keys of every writer.
Without it, the copy of a scope that becomes visible last replaces the others.

Before you begin
----------------

- All writers of one store run this version or a later one.
  An older writer takes no lock, so its changes are not ordered with the others.
- The file system has advisory locks that hold across all hosts that write.
  `Check the locks of a cluster mount`_ shows how to test this.

When a batch becomes visible
----------------------------

A plain batch becomes visible at the next ``flush`` or ``close``, or once its extent fills.

- A commit takes no lock.
- The first batch of a copy gets its generation when it becomes visible.
- A ``publish``, ``flush`` or ``close`` waits for the batches whose commit started before it.
  So each batch whose commit returned is in what they show.
- A commit that starts after a ``close`` began fails with ``InvalidArgument``.
- Two closes of one store at once run as one close.
  The second waits for the first and returns its result.

What the locks order
--------------------

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Lock file
     - Taken by
   * - ``.publish.lock``, inside the store folder
     - Each change that readers see
   * - ``.<folder>.root.lock``, next to the store folder
     - The calls that make, install, replace or adopt a store folder, and a forced index rebuild

A change that readers see is one of these:

- a publish, a drop, a fail or an erase
- a ``flush`` or ``close`` that shows batches, or the record of a full extent
- a pack or an adopt
- the install or replace of a store folder

The process also decides inside the lock what the change touches, such as the generation of a new copy or which scopes a remove drops.
So two processes never give one scope the same generation.
A change never lands on a scope that another process changed after it was read.

The second lock file is outside the folder, so a replace or a removal of the folder does not remove it.
An open of a folder that a replace swaps waits until the new folder is in place.

When a call fails
-----------------

.. list-table::
   :header-rows: 1
   :widths: 40 25 35

   * - Case
     - Result
     - What to do
   * - The store folder is gone
     - ``NotFound``
     - Open the store again
   * - The path names another folder, and the old one may come back
     - ``Io``
     - Open the store again
   * - A ``flush`` cannot read the data file of another process
     - ``Timeout``, and the batches stay hidden
     - Call ``flush`` again
   * - A ``close`` cannot take the lock
     - It fails, and the batches stay hidden
     - Call ``close`` again
   * - The lock table is full (``ENOLCK``)
     - A few more tries, then ``Timeout``
     - Try again later
   * - The file system has no advisory locks
     - ``Unsupported``
     - See `Write without file locks`_
   * - A removal cannot move the store folder aside
     - It fails, and the store and its handles stay as they were
     - Remove it again

A store stays bound to the folder it opened.
After the folder is removed, replaced or swapped for a copy, the next change fails as the first two rows say.

At exit, a writer that still cannot take the lock shows nothing more.

Adopt another store folder
~~~~~~~~~~~~~~~~~~~~~~~~~~

``store::Store::adopt`` in C++ moves the data files of one store folder into another on the same file system.
Close every writer of the source folder first.
When it fails for one of these reasons, it moves nothing.

.. list-table::
   :header-rows: 1
   :widths: 65 35

   * - Case
     - Result
   * - Both folders hold a scope that reads differently in each
     - ``InvalidArgument``
   * - It cannot read a data file of either folder
     - ``Timeout``
   * - The source folder is missing
     - ``Io``

In a namespace with ``shared=True`` the two folders may hold different keys of one scope, and the result holds the keys of both.
Only a key with two values reads differently there.

Another ``Io`` error can come after some files moved.
Those files stay moved, so call ``adopt`` again to move the rest.

Write without file locks
------------------------

Set ``DFTRACER_UTILS_STORE_SINGLE_WRITER=1`` when only one process writes the store.
The stores of this process that name one folder then share one lock, also when one names it through a symlink.
An adopt and the replace of a store folder still fail with ``Unsupported``.

Check the locks of a cluster mount
----------------------------------

Some mounts give each host its own lock and report no error, so the store cannot detect them.
Two hosts can then hold the lock at once, and their changes are not ordered.
Lustre does this with ``localflock``, and NFS with ``local_lock=flock`` or ``local_lock=all``.

#. Hold the lock on one host:

   .. code-block:: bash

      flock /mnt/store/.publish.lock sleep 60

#. Try it on a second host while the first one holds it:

   .. code-block:: bash

      flock -n /mnt/store/.publish.lock true

The second command must fail.
If it passes, write the store from one host only.

What's next
-----------

- :doc:`key-value-store` to read, erase and pack the data.
- :doc:`communicator` to send data between ranks.
- :doc:`../../concepts/architecture` for where the store sits in the library.
- :doc:`../../api/store` for each Python call.
- :doc:`../../environment` for each environment variable.
