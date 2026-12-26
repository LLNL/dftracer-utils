:description: The environment variables dftracer-utils reads at runtime from the core, CLI, plugin build backend, and Python bindings, with defaults and effects.

Environment Variables
======================

Environment variables dftracer-utils reads at runtime: from the C++ core, the
CLI binaries, the plugin/JIT build backend, and the Python bindings. Each row
gives the effect and the value when the variable is unset.

These are runtime knobs, read through ``Env::get`` (C++) or ``os.environ``
(Python) while a process runs. They are not the same as the ``DFTRACER_UTILS_*`` CMake configure
options (``-D...=ON/OFF``) baked into the binary at build time. See
:ref:`build-options` for those, including ``DFTRACER_UTILS_VALGRIND_MODE``,
which despite the name-space overlap is a compile-time macro, not something
you set in the environment.

Runtime and scheduler
----------------------

.. list-table::
   :header-rows: 1
   :widths: 32 14 54

   * - Variable
     - Default
     - Effect
   * - ``DFTRACER_UTILS_THREADS``
     - usable CPUs (see ``DFTRACER_UTILS_HW_CONCURRENCY``)
     - Fixes the compute worker-thread count of the process runtime (e.g.
       ``1`` for a single-threaded async loop), also over every later
       request to change it. Any value ``> 0`` overrides the
       requested/detected count; non-positive or unparsable values are
       ignored.
   * - ``DFTRACER_UTILS_IO_THREADS``
     - one per compute worker
     - Fixes the I/O backend (io_uring/kqueue) thread-pool size independently
       of the compute pool. Same parsing rule as ``DFTRACER_UTILS_THREADS``.
       While files are written, the io_uring backend can add as many threads for
       those writes.
   * - ``DFTRACER_UTILS_IO_URING_SQPOLL_IDLE_MS``
     - ``0``
     - Above 0, asks the io_uring backend for SQPOLL: one ring, and a kernel
       thread that takes requests with no system call. That thread spins for this
       many milliseconds after its last request, so it holds a core while I/O
       runs. A kernel that refuses it, such as one before 5.11, runs without it.
   * - ``DFTRACER_UTILS_IO_BACKEND``
     - ``auto``
     - Forces the I/O backend of every runtime that would pick one itself:
       ``auto``, ``io_uring``, ``epoll``, ``kqueue`` or ``threadpool``. A
       backend this platform or build lacks, or any other value, stops the
       runtime from starting with an error; it never falls back. Use
       ``threadpool`` to trace the tools with DFTracer's preload, which sees
       only libc calls and so misses io_uring.
   * - ``DFTRACER_UTILS_COMM``
     - ``auto``
     - The backend a tool starts its ranks on: ``local``, ``mpi`` or ``auto``.
       ``auto`` is MPI under an MPI or PMIx launcher and one local rank
       otherwise. The option ``--comm`` wins over it.
   * - ``DFTRACER_UTILS_COMM_PATH``
     - unset
     - The one directory searched for ``libdftracer_utils_comm_mpi``. When it
       is unset, the directory of the comm library is searched first and the
       loader path second.
   * - ``DFTRACER_UTILS_COMM_TRACE``
     - unset
     - A directory. When it is set and not empty, each rank writes
       ``comm-<rank>-<pid>-<n>.pfw`` there, with ``n`` the number of the
       communicator in the process, a DFTracer event file with one event for
       each communicator call that ended. It is read once, when a communicator
       starts, and the files are written when the communicator ends.
   * - ``DFTRACER_UTILS_COMM_MPI_CHUNK_BYTES``
     - ``1073741824`` (1 GiB)
     - The most bytes one MPI message of the MPI backend carries. A longer
       payload goes in several messages. A value above 1 GiB is lowered to it, and
       one below 1 is raised to 1. Meant for tests.
   * - ``DFTRACER_UTILS_HW_CONCURRENCY``
     - the usable CPUs
     - Overrides the usable CPU count that sizes the thread pools when the
       variables above are left at their defaults. Unset, the count is the
       smallest of the CPUs the machine reports, the CPU affinity mask (Linux)
       and the CPU quota of the process's cgroup rounded up (Linux, cgroup v2
       ``cpu.max`` or v1 ``cpu.cfs_quota_us``), and never ``0``. The quota is
       read once per process.
   * - ``DFTRACER_UTILS_ELASTIC``
     - enabled
     - Set to ``0``, ``false``, or ``off`` to disable elastic (work-stealing,
       load-scaled) scheduling when the process runtime is made. A pipeline or
       ``Runtime`` that asks for eager or elastic changes it later. Any other
       value, or leaving it unset, keeps elastic scheduling on.

Many worker processes on one host
---------------------------------

A process that sizes its runtime from the usable CPUs assumes it has the host
to itself. Forty-eight worker processes can each start a runtime of every usable CPU, with
an I/O thread for each.
Each also takes a third of the available memory.
They can run into the thread limit of the user (``RLIMIT_NPROC``) or of the
cgroup (``pids.max``).

Two things keep the default sizes in bounds. The usable CPU count honours the
cgroup quota, so a container that holds 8 CPUs starts 8 workers whatever the
host has. When the cgroup sets ``pids.max``, the default compute and I/O thread
counts are lowered until the pools and about 8 fixed threads fit in the
threads the group has left. A count you set (an argument or an environment
variable) is kept as given. A limit on the user, ``RLIMIT_NPROC``, counts the
threads of every process of the user and is not read.

For workers that split a host, give each its share.
``worker_share(workers)`` returns the share of one of ``workers`` processes:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Part of the share
     - Value
   * - Compute threads and I/O threads
     - The usable CPUs divided by ``workers``, at least 1.
   * - Memory budget
     - The budget this process would use divided by ``workers``, at least 64 MiB.
       That budget is ``DFTRACER_UTILS_MEM_BUDGET``, else a third of the available memory.
   * - ``env`` field
     - ``DFTRACER_UTILS_THREADS``, ``DFTRACER_UTILS_IO_THREADS`` and ``DFTRACER_UTILS_MEM_BUDGET`` with those values.
       A launcher uses it to set the environment of the processes it starts.

``apply_worker_share(workers)`` takes the share inside a worker.
It sets the three variables and applies them in place:

- The memory budget is applied at once.
- The thread counts of the process runtime are applied when it already exists (the I/O pool only grows).

Use it as the initializer of a ``ProcessPoolExecutor`` or a ``multiprocessing.Pool`` (see :doc:`guides/runtime/performance`).

Applying a share again in one process gives the same share for the same worker
count.
It gives the share of the new count for another count.
This holds because each share is taken from the budget the process had before
the first one.

The Dask helpers of ``dftracer.utils.dask`` do this for you. Each time one of
them uses a client, it compares the workers in ``client.scheduler_info()`` with
the ones it has shared out. When the worker processes of a host changed, because
workers joined (``scale``, ``adapt``), left, or were restarted by their nanny, it
runs ``apply_worker_share`` with the new count on every worker process of that
host. Workers that run inside the client's own process (a cluster of threads)
and a client with no scheduler, such as the in-process client, are left alone.

Memory and kernels
-------------------

.. list-table::
   :header-rows: 1
   :widths: 32 14 54

   * - Variable
     - Default
     - Effect
   * - ``DFTRACER_UTILS_SPILL_DIR``
     - a node-local disk
     - Directory for every spill file of a collect, sort, group-by, join,
       window or plugin state. When it is unset the writable node-local disk
       mount with the most free space is used (never RAM-backed or network),
       else the system temp directory or ``~/.cache/dftracer-utils/spill``,
       whichever is writable and not RAM-backed (a network file system
       qualifies). A RAM-backed directory is never chosen: with nothing else
       usable, or a set directory that cannot be created or written, the run
       fails. Each query makes a ``dftu_lazy_<host>_<pid>_<random>``
       directory in it and removes it when it ends; the first query of a
       process also removes such directories of the same host left by processes that no
       longer exist. See :doc:`guides/runtime/memory-budget`.
   * - ``DFTRACER_UTILS_SPILL_COMPRESS``
     - ``auto``
     - ``on``, ``1`` or ``zstd`` compresses every spilled morsel with zstd
       level 1 (a morsel that does not shrink, or one whose compressor does not
       fit in the hard memory cap, is stored raw); ``off`` or ``0``
       stores them raw. ``auto``, unset or any other value compresses only
       when the spill file is on a network file system, where the bytes
       written cost more than the compression.
   * - ``DFTRACER_UTILS_TZDIR``
     - unset
     - Directories, separated as in ``PATH`` (``:``, and ``;`` on Windows), searched for time zone files (TZif)
       such as ``America/New_York``. They come after the directories the host
       program set and before ``TZDIR`` and the system zoneinfo directories
       (``/usr/share/zoneinfo``, ``/usr/lib/zoneinfo``,
       ``/usr/share/lib/zoneinfo``, ``/etc/zoneinfo``). The first directory
       that holds the zone wins.
   * - ``DFTRACER_UTILS_MEMORY_BACKEND``
     - the build option
     - ``page_heap`` or ``system``. Picks the allocator backend, read once
       before the first allocation. Unset or empty uses the CMake option of the
       same name (``page_heap``, and ``system`` in the sanitizer presets). Any
       other value stops the process at the first allocation.
   * - ``DFTRACER_UTILS_MEM_DECAY_MS``
     - ``200``
     - Milliseconds an idle page or run stays backed before the heap gives it
       back to the operating system. ``0`` gives it back at the first slow
       path. Read once before the first allocation. A value that is not a whole
       number up to ``4294967295`` stops the process at the first allocation.
       A lower value makes the heap more aggressive: peak memory falls and a
       run can take longer, because freed pages must be mapped again. A higher
       value is more relaxed: runs can be a little faster and peak memory
       rises. Tune it when the default does not fit your memory limit.
   * - ``DFTRACER_UTILS_JCC_KERNELS``
     - ``auto``
     - ``plain``, ``jcc`` or ``auto``.
       Picks the build of the hot kernels.
       These are the string-match kernels (equals, contains, starts with, ends with, like, search and matches) and the trace prefilter that tests a line before it is parsed.
       Read once at the first call.

       - ``jcc`` is the same code assembled with branch padding against the Intel Jump Conditional Code erratum, on x86-64 builds whose compiler supports it.
       - ``auto`` uses ``jcc`` on an affected Intel CPU and ``plain`` elsewhere.
       - ``jcc`` on a build without it, or any other value, logs a warning and falls back to ``plain`` or ``auto``.
   * - ``DFTRACER_UTILS_MEM_BUDGET``
     - a third of the available memory
     - The sum of reservations that the memory manager accepts, in bytes or
       with a unit such as ``4GB``. Unset or ``0`` uses a third of the
       available memory (the cgroup limit when there is one). A value that is
       not a byte size is an error that names the variable.
   * - ``DFTRACER_UTILS_MEM_HARD_LIMIT``
     - 90% of the process limit
     - Bytes of heap the process may hold from the operating system, in bytes
       or with a unit. An allocation that would pass it ends the process with
       a message that names the variable and the size asked for. Unset or
       ``0`` uses 90% of the cgroup limit, or of the memory of the machine
       when there is none. A bad value is an error that names the variable.
   * - ``DFTRACER_UTILS_MEM_LIMIT_HEADROOM``
     - 5% of the limit, at least 256 MB
     - How far below the limit the memory counted against it may grow before
       holders are asked to give bytes back. The limit is that of the cgroup,
       else the memory that is free when it is first read. In a cgroup the
       memory of every process in the group counts, not only this one. Bytes
       or a unit. A bad value is an error that names the variable.
   * - ``DFTRACER_UTILS_MEM_SPILL_HEADROOM``
     - 2% of the budget, at least 32 MB
     - How far past the budget a pool that is spilling may reserve, so that
       the spill can allocate its buffers. Bytes or a unit. A bad value is an
       error that names the variable.
   * - ``DFTRACER_UTILS_MEMORY_DEBUG``
     - ``0``
     - ``1`` turns on the heap debug checks, read once before the first
       allocation: a record of the caller and size of each live block, a
       redzone behind each block, a fill pattern on freed blocks and double
       free detection. Each allocation is slower and freed blocks stay counted
       for a while. At exit it prints to stderr the 20 call sites with the
       most live bytes, the highest peak bytes and the most allocations. Any
       value other than ``0`` or ``1`` stops the process at the first
       allocation.
   * - ``DFTRACER_UTILS_MEMORY_EXIT_CHECK``
     - ``0``
     - For test runs. ``1`` makes the process print a leak report and exit
       with status ``70`` when blocks that no host buffer owns are still live
       at exit or a scratch pool leaked. Do not set it for a normal run. The
       Python extension turns it off at import. Any value other than ``0`` or
       ``1`` stops the process at the first allocation.
   * - ``DFTRACER_UTILS_MEMORY_REPORT``
     - ``0``
     - ``1`` prints one line to stderr at exit, such as
       ``dftracer-utils memory: peak=... live=... measured=... limit=...
       heap_peak=... used_peak=...``.
       The fields:

       - ``live``, ``measured`` and ``limit`` are the values at exit.
       - ``peak`` is the most live bytes seen when the counters were read, so a tool that never reads them shows ``0``.
       - ``heap_peak`` is the most bytes the page heap had mapped at once, exact for any run.
         Mapped address space can far exceed what the process touches.
       - ``used_peak`` is the most bytes in use, read each time the page heap has mapped another 64 MiB.
         It can trail the true peak by that much.

       Both ``heap_peak`` and ``used_peak`` are ``0`` on the system backend.
       The report works with the exit check on or off.
   * - ``DFTRACER_UTILS_STRING_PREDICATE``
     - ``auto``
     - Scan used by the string class predicates (``isalpha``, ``isdigit`` and
       so on): ``bits`` or ``rows``. Any other value picks per column from the
       mean string length. Both give the same result. A test and benchmark
       hook.
   * - ``DFTRACER_UTILS_STRING_SCALAR``
     - unset
     - Any value runs the byte-at-a-time reference instead of the vector
       string kernels. A test and benchmark hook.
   * - ``DFTRACER_UTILS_GROUPBY_STITCH``
     - unset
     - Any value makes ``group_by`` build its result through the stitch path
       instead of writing it in place. A test switch.

duql
-----

.. list-table::
   :header-rows: 1
   :widths: 32 14 54

   * - Variable
     - Default
     - Effect
   * - ``DFTRACER_UTILS_DUQL_PATH``
     - unset
     - ``.duql`` macro files or directories, ``:``-separated. Loaded after the
       query's own macros and ``--duql-path``. See :doc:`guides/core/duql`.
   * - ``DUQL_LOOKUP_MAX_ROWS``
     - ``1000000``
     - Row cap of an in-memory lookup side. A larger side fails the query.
   * - ``DUQL_LOOKUP_MAX_BYTES``
     - ``268435456``
     - Byte cap of an in-memory lookup side.
   * - ``DUQL_FILL_MAX_ROWS``
     - ``10000000``
     - Row cap of the grid a ``fill`` builds. See :doc:`reference/duql`.
   * - ``DUQL_PIVOT_MAX_COLUMNS``
     - ``1024``
     - Column cap of a ``pivot`` with no ``in`` list.

Index storage and indexing
--------------------------

.. list-table::
   :header-rows: 1
   :widths: 32 14 54

   * - Variable
     - Default
     - Effect
   * - ``DFTRACER_UTILS_DASK_WORKER_TIMEOUT``
     - ``60``
     - Seconds ``distributed_index``, the Dask viewer and ``DaskFrame`` wait for a
       first Dask worker when the cluster has none. Then they raise
       ``TimeoutError`` naming the scheduler. ``0`` does not wait: they raise at
       once. A negative or non-numeric value means ``60``. Read by the Python
       package only.
   * - ``DFTRACER_UTILS_INDEX_STORE_REFRESH_MS``
     - ``1000``
     - The shortest time in milliseconds between two looks for the data files
       that other processes wrote to the index store.
       ``0`` looks at each read.
   * - ``DFTRACER_UTILS_INDEX_RANGE_BYTES``
     - unset
     - Compressed bytes of one range of a gzip trace that a worker of the index
       build inflates.
       Unset or ``0``: half the checkpoint size, at least 4 MiB.
       A range that starts inside a member reads the end of that member a
       second time, so a range should be longer than the members of the trace.
       Values under 64 KiB are raised to 64 KiB.
   * - ``DFTRACER_UTILS_STORE_DIRECT_READS``
     - ``0``
     - ``1`` reads the closed data files of the index store past the page
       cache: with ``O_DIRECT`` on Linux and ``F_NOCACHE`` on macOS.
       Each read takes the aligned window around its bytes.
       A file system that refuses direct reads, such as tmpfs before Linux 6.6,
       gets cached reads, and so does a data file still being written.
       Leave it off for tools that query the same index again and again,
       since only the page cache keeps the bytes between runs.
       A value that is not an integer makes the store open fail.
   * - ``DFTRACER_UTILS_STORE_SINGLE_WRITER``
     - ``0``
     - ``1`` lets a store on a file system without advisory locks publish.
       Its changes are then ordered only inside this process, so set it only
       when one process writes the store.
       ``0`` makes such a publish fail with ``Unsupported``.
       The stores of this process that name one folder, also through a
       symlink, share one lock.
       An adopt and the replace of a store folder fail with ``Unsupported``
       also with ``1``.
       A lock that works on one host only, such as Lustre ``localflock`` or
       NFS ``local_lock=flock``, does not fail, so this setting cannot help
       there: writers on several hosts need ``flock`` that holds across the
       cluster.
       A full lock table (``ENOLCK``) is tried again a few times and then
       fails with ``Timeout``, which a later try can pass.
   * - ``DFTRACER_UTILS_SCHEMA_PATH``
     - unset
     - Record schema spec files or directories, ``:``-separated, registered
       on first use of the schema registry. See
       :doc:`reference/record-schema`.
   * - ``DFTRACER_UTILS_INDEX_SIZE_FACTOR``
     - ``3``
     - Multiplier applied to total input bytes to size the scratch reservation
       when staging an index build to local scratch. Non-positive values are
       treated as ``1``.
   * - ``DFTRACER_UTILS_INDEX_SCRATCH``
     - auto-detected best local mount
     - Forces the scratch staging root. A path is used directly (validated
       writable and roomy); ``off``, ``none``, ``0``, or ``false`` disables
       scratch staging entirely.
   * - ``DFTRACER_UTILS_INDEX_STAGE``
     - stage only for network destinations
     - Controls when an index build stages to local scratch before publishing
       to its final destination. ``never``, ``off``, or ``0`` disables
       staging; ``always`` forces staging even for local destinations.
   * - ``DFTRACER_UTILS_CACHE_MAX_BYTES``
     - ``2G``
     - Size cap for each query cache store (rollups and materialized views
       in ``rollups/`` and ``views/`` inside ``.dftindex``). A size such as
       ``512M`` or ``4G``. When a store grows past the cap, the least
       recently used entries are removed.
   * - ``DFTRACER_UTILS_VIZ_RESULT_STORE_BYTES``
     - ``67108864`` (64 MiB)
     - Most bytes of stored viz responses that ``dftracer_server`` keeps for
       one trace folder in its index store. A plain number of bytes. A folder
       that would pass it drops its stored responses and starts again. See
       :doc:`guides/serving/viz-api`.

Logging
--------

See :doc:`guides/tools/logging` for the full logging guide (Python API, CLI
flags, and the C++ ``logger`` API these variables initialize).

.. list-table::
   :header-rows: 1
   :widths: 32 14 54

   * - Variable
     - Default
     - Effect
   * - ``DFTRACER_UTILS_LOG_LEVEL``
     - ``info``
     - Initial log level: ``trace``, ``debug``, ``info``, ``warn`` /
       ``warning``, ``error``, or ``off`` / ``none``. An unrecognized value is
       ignored.
   * - ``DFTRACER_UTILS_LOG_COLOR``
     - ``auto``
     - Color mode: ``always`` / ``1`` / ``on``, ``never`` / ``0`` / ``off``, or
       ``auto`` (color when stderr is a TTY, honoring the variables below).
   * - ``DFTRACER_UTILS_LOG_FILE``
     - stderr
     - Path to append log output to instead of stderr.
   * - ``NO_COLOR``
     - unset
     - Any value disables color under ``auto`` mode (the `NO_COLOR
       <https://no-color.org/>`_ convention).
   * - ``FORCE_COLOR``, ``CLICOLOR_FORCE``
     - unset
     - Either set forces color under ``auto`` mode even when stderr is not a
       TTY.
   * - ``TERM``
     - n/a
     - ``dumb`` disables color under ``auto`` mode.

These are read once at logger initialization (process start, or Python
extension import); ``set_log_level`` / ``set_log_color`` and the CLI's
``--log-level`` override them afterward.

Monitor (coroutine/task instrumentation)
------------------------------------------

.. list-table::
   :header-rows: 1
   :widths: 32 14 54

   * - Variable
     - Default
     - Effect
   * - ``DFTRACER_UTILS_MONITOR``
     - off
     - Enables the coroutine/task monitor and selects its mode: ``tree``,
       ``deep``, ``trace``, or any other non-empty value for ``summary``.
       ``0`` or ``false`` disables it, unless ``DFTRACER_UTILS_MONITOR_FILE``
       is also set.
   * - ``DFTRACER_UTILS_MONITOR_FILE``
     - unset (no CSV)
     - Path to write a CSV of monitor events. Setting only this (without
       ``DFTRACER_UTILS_MONITOR``) still enables ``summary`` mode.
   * - ``DFTRACER_UTILS_MONITOR_MIN_US``
     - ``0`` (no filter)
     - Minimum event duration in microseconds for an entry to appear in
       monitor output.

Plugin and JIT build
----------------------

Read by the Python compile backend (``python/dftracer/utils/_build.py``)
shared by the ``@jit.plugin`` decorator and the ``dftracer_plugin``
console-script.

.. list-table::
   :header-rows: 1
   :widths: 32 14 54

   * - Variable
     - Default
     - Effect
   * - ``DFTRACER_UTILS_PLUGIN_INCLUDE``
     - bundled package headers, then a source-tree parent walk
     - Overrides the directory containing ``dftracer/utils/plugins/abi.h``,
       the plugin C ABI header. Takes priority over the other two lookups.
   * - ``CXX``
     - ``c++``
     - Compiler used to build plugins and JIT-compiled bodies. Falls back to
       ``shutil.which("c++")`` then ``shutil.which("clang++")`` then
       ``"c++"`` when unset; it always selects a C++ compiler regardless of
       what ``CXX`` names.
   * - ``DFTRACER_UTILS_PLUGINS``
     - unset
     - Plugin shared libraries that every dftracer tool, the Python extension and the server load once.
       They load at the first call that reads a trace.
       Separate the paths by ``:``.

       - An empty item is skipped.
       - A path named twice loads once.
       - A path that does not load is an error that names it.
         The tool exits with 1 and Python raises at the first read.
       - A failure does not mark the load done.
         The next call retries the paths that are not loaded yet, so a missing file can be created and the process go on.
       - Only the tools that pick a reader (``dftracer_index``, ``dftracer_view``, ``dftracer_run``, ``dftracer_server``) load it.
         They load it after the arguments are parsed, so ``--help`` and ``--version`` never depend on it.
       - A plugin the variable loaded can be named again by ``--plugin`` or ``Plugins(path)``.
         The second load shares the first.

       The file formats, ops and index extensions the plugins register are then available to every reader in the process.
       See :ref:`Plugins for the whole process <plugins-global>`.
   * - ``DFTRACER_UTILS_JIT_CACHE``
     - ``~/.cache/dftracer-utils/jit``
     - Directory for content-hashed compiled plugin/JIT shared objects, so an
       unchanged source never recompiles.

See also
---------

- :ref:`build-options` in :doc:`developers`: the
  ``DFTRACER_UTILS_*`` CMake configure options (build-time, not
  environment variables).
- :doc:`guides/tools/logging`: the logging guide (Python/CLI/C++ APIs on top
  of the log variables above).
