:description: Add your own analysis that rides the fused scan, from Python, C++ or C, and build on the coroutine runtime.

Extend
======

Add your own analysis that rides the fused scan, from Python, C++ or C, and
build your own workflows on the coroutine runtime. These pages are for power
users. For a first analysis, start at :doc:`../getting-started/index`.

Lessons
-------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Extending the engine
      :link: ../tutorials/extending-the-engine
      :link-type: doc

      Your own analysis as a Python JIT plugin, step by step.

   .. grid-item-card:: Write a plugin by hand in C++
      :link: ../tutorials/write-a-c-plugin
      :link-type: doc

      Scaffold, build and run a compiled plugin.

Plugins
-------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: JIT plugins in Python
      :link: plugins/jit-plugins
      :link-type: doc

      Write a plugin as a Python class that compiles to native code.

   .. grid-item-card:: Write a compiled plugin
      :link: plugins/plugin-basics
      :link-type: doc

      Compile a plugin with the C++ SDK or the raw C ABI: entry point,
      reads, config and events.

   .. grid-item-card:: Read a plugin's results
      :link: plugins/plugin-results
      :link-type: doc

      Get frames back from a plugin and check what it registered.

   .. grid-item-card:: Aggregate in a plugin
      :link: plugins/plugin-aggregation
      :link-type: doc

      Mergeable aggregation, quantile sketches, duql filters and pushdown.

   .. grid-item-card:: Async work, I/O and writers
      :link: plugins/plugin-async-io
      :link-type: doc

      Run async tasks and I/O, and write output from a plugin.

   .. grid-item-card:: Add ops and UDFs
      :link: plugins/plugin-ops-udfs
      :link-type: doc

      Register your own ops and scalar functions.

   .. grid-item-card:: Add sources and plan nodes
      :link: plugins/plugin-sources-nodes
      :link-type: doc

      Feed the engine from your own source and add plan nodes.

   .. grid-item-card:: Extend the index
      :link: plugins/plugin-index-extensions
      :link-type: doc

      Store your own summaries in the trace index.

   .. grid-item-card:: Read your own file format
      :link: plugins/plugin-file-formats
      :link-type: doc

      Teach the engine a new trace file format.

   .. grid-item-card:: Write and test a plugin
      :link: plugins/write-and-test-a-plugin
      :link-type: doc

      Scaffold a project, then prove it with golden tests.

   .. grid-item-card:: Write a sink plugin
      :link: plugins/write-a-sink
      :link-type: doc

      Take the rows of a query and write them where you want them.

   .. grid-item-card:: Write a UDF in Python
      :link: plugins/python-udfs
      :link-type: doc

      Register a Python function as a scalar UDF, compiled or per batch.

   .. grid-item-card:: Share data between plugins
      :link: plugins/inter-plugin-comms
      :link-type: doc

      Publish and consume batch-scoped ports in one scan.

   .. grid-item-card:: Author a job
      :link: plugins/compose-ops
      :link-type: doc

      Write a small async transform and pipe it, fan it out or race it.

Runtime and C ABI
-----------------

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Use the library from C
      :link: core/c-abi
      :link-type: doc

      Parse queries and operate on columns through the C ABI.

   .. grid-item-card:: Concurrency patterns
      :link: pipelines/patterns
      :link-type: doc

      Fan-out, fan-in, racing tasks and streaming channels.

   .. grid-item-card:: Coordinate ranks
      :link: runtime/communicator
      :link-type: doc

      Groups, collectives, channels and bulk transfers, in one process or
      under MPI.

   .. grid-item-card:: Add your own I/O backend
      :link: runtime/custom-io
      :link-type: doc

      Change how I/O runs or where the bytes live.

   .. grid-item-card:: Store your own data
      :link: runtime/key-value-store
      :link-type: doc

      Atomic batches, snapshots and merging small files.

.. toctree::
   :hidden:

   ../tutorials/extending-the-engine
   ../tutorials/write-a-c-plugin
   plugins/jit-plugins
   plugins/plugin-basics
   plugins/plugin-results
   plugins/plugin-aggregation
   plugins/plugin-async-io
   plugins/plugin-ops-udfs
   plugins/plugin-sources-nodes
   plugins/plugin-index-extensions
   plugins/plugin-file-formats
   plugins/write-and-test-a-plugin
   plugins/write-a-sink
   plugins/python-udfs
   plugins/inter-plugin-comms
   plugins/compose-ops
   core/c-abi
   pipelines/patterns
   runtime/communicator
   runtime/custom-io
   runtime/key-value-store
   runtime/store-from-several-processes
