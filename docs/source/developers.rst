:description: Set up a dftracer-utils development environment: clone, install dev dependencies, and build the C++ components with the CMake presets.

Developer's Guide
=================

This guide contains information for developers contributing to dftracer utilities.

For more detailed development information, see the `DEVELOPERS_GUIDE.md <https://github.com/llnl-asr/dftracer-utils/blob/develop/DEVELOPERS_GUIDE.md>`_ in the repository.

Development Setup
-----------------

1. Clone the repository:

   .. code-block:: bash

      git clone https://github.com/llnl-asr/dftracer-utils.git
      cd dftracer-utils

2. Install development dependencies:

   .. code-block:: bash

      pip install -e ".[dev]"

3. Build the C++ components:

   .. code-block:: bash

      cmake --preset dev
      cmake --build --preset dev

Build from source
-----------------

Wheels cover most users (see :doc:`getting-started/installation`).
Build from source to change the code, pick build options or link the C++ libraries from a build tree.

Build the Python extension
~~~~~~~~~~~~~~~~~~~~~~~~~~

You need a C++20 compiler, CMake 3.23+, and Ninja. The build is driven by
scikit-build-core, so a plain ``pip install`` compiles the extension:

.. code-block:: bash

   git clone https://github.com/llnl-asr/dftracer-utils
   cd dftracer-utils
   pip install -e ".[dev]"     # editable, with test/lint/type tooling

Build the C++ libraries and C ABI
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The C++ libraries and the C ABI build with CMake **presets** (Ninja generator;
build dirs land under ``build/build-<preset>/``).

.. code-block:: bash

   git clone https://github.com/llnl-asr/dftracer-utils
   cd dftracer-utils

   cmake --preset dev            # RelWithDebInfo, shared + static, no Python
   cmake --build --preset dev

The build produces layered component libraries, each as shared and static.
The main ones:

- ``dftracer_utils_runtime``, the async runtime (coroutines, tasks, I/O backend,
  pipelines, common primitives).
- ``dftracer_utils_comm``, the distributed transports (the transport interface,
  the local transport, the MPI helpers and the MPI transport). MPI is linked
  only by this library.
- ``dftracer_utils_store``, the key-value store engine (data files, writer, snapshot).
- ``dftracer_utils_fileio``, file formats (gzip readers and writers, line
  streams, parallel writers, hashing).
- ``dftracer_utils_json``, JSON parsing (simdjson-backed).
- ``dftracer_utils_yaml``, YAML reading and writing.
- ``dftracer_utils_duql``, the duql filter language (predicate IR, string codec, evaluator).
- ``dftracer_utils_dataframe``, the columnar SIMD engine (``Series`` /
  ``DataFrame``, Highway kernels, the Arrow bridge, query execution / masking).
- ``dftracer_utils_trace``, the trace layer (index, views, trace reader, Arrow).
- ``dftracer_utils_plugins``, the plugin host, the plugin ABI and the C++
  plugin SDK.
- ``dftracer_utils_domains``, the work done with traces (comparison,
  statistics, provenance, genesis, DLIO, replay, the server).

You do not link these individually, ``find_package(dftracer_utils)`` and the
``dftracer::utils`` target pull the whole set transitively (see below).

Prerequisites
^^^^^^^^^^^^^

.. tab-set::

   .. tab-item:: Ubuntu / Debian

      .. code-block:: bash

         sudo apt-get install cmake ninja-build build-essential pkg-config zlib1g-dev

      The system zlib (``zlib1g-dev``) is needed only to build the tests.
      The library bundles zlib-ng as a static archive with hidden symbols.

   .. tab-item:: macOS

      .. code-block:: bash

         brew install cmake ninja pkg-config

      The Apple SDK provides the zlib that the tests use, and the library
      bundles zlib-ng as a static archive with hidden symbols. On Linux the I/O backend uses io_uring, on
      macOS it uses kqueue, selected automatically at configure time.

Presets
^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Preset
     - What it configures
   * - ``dev``
     - RelWithDebInfo, shared + static, no Python. The default.
   * - ``dev-python``
     - ``dev`` plus the Python bindings (``DFTRACER_UTILS_BUILD_PYTHON=ON``).
   * - ``debug``
     - Full Debug with verbose logging.
   * - ``tests``
     - Tests + debug logging + Python, for the C++ suite.
   * - ``asan`` / ``tsan`` / ``ubsan`` / ``asan-ubsan``
     - Sanitizer builds (each has matching build/test presets).

.. _build-options:

Build options
^^^^^^^^^^^^^

Pass with ``-D`` at configure time, for example
``cmake --preset dev -DDFTRACER_UTILS_BUILD_PYTHON=ON``.

**Build targets**

.. list-table::
   :header-rows: 1
   :widths: 42 12 46

   * - Option
     - Default
     - Effect
   * - ``DFTRACER_UTILS_BUILD_SHARED``
     - ``ON``
     - Build the shared libraries.
   * - ``DFTRACER_UTILS_BUILD_STATIC``
     - ``ON``
     - Build the static libraries.
   * - ``DFTRACER_UTILS_SINGLE_LIBRARY``
     - ``OFF``
     - Build one ``libdftracer_utils`` from every area, and install only that library and its ``dftracer_utils`` package.
       The per-area packages such as ``dftracer_utils_runtime`` are not built or installed.
   * - ``DFTRACER_UTILS_BUILD_BINARIES``
     - ``ON``
     - Build the ``dftracer_*`` command-line tools.
   * - ``DFTRACER_UTILS_BUILD_PYTHON``
     - ``OFF``
     - Build the CPython extension.
   * - ``DFTRACER_UTILS_BUILD_EXAMPLES``
     - ``ON`` with the tests
     - Build the containment and plugin examples under ``examples/``.
       They are never installed.
   * - ``DFTRACER_UTILS_BUILD_BENCHMARKS``
     - ``OFF``
     - Build the standalone benchmarks.
   * - ``DFTRACER_UTILS_BUILD_WEB_UI``
     - ``OFF``
     - Rebuild the web UI with npm during the build (needs Node/npm).

**Features**

.. list-table::
   :header-rows: 1
   :widths: 42 12 46

   * - Option
     - Default
     - Effect
   * - ``DFTRACER_UTILS_ENABLE_VECTORSCAN``
     - ``ON``
     - Vectorscan for yes/no regex matches. ``OFF`` downloads
       nothing and runs every regex on PCRE2. See `Vectorscan build needs`_.
   * - ``DFTRACER_UTILS_ENABLE_MPI``
     - ``OFF``
     - MPI support (distributes ``dftracer_view --flamegraph`` across ranks).
   * - ``DFTRACER_UTILS_ENABLE_PCH``
     - ``OFF``
     - Precompiled headers (faster cold builds). ccache cannot cache GCC's, so leave it off when using ccache.

**Packaging and dev**

.. list-table::
   :header-rows: 1
   :widths: 42 12 46

   * - Option
     - Default
     - Effect
   * - ``DFTRACER_UTILS_LOCAL_PACKAGES``
     - ``ON``
     - Prefer system installs of the dependencies over the vendored (CPM)
       copies. Turn ``OFF`` to build them from source for portable wheels.
   * - ``DFTRACER_UTILS_TESTS``
     - ``OFF``
     - Build the C++ test suite (the ``tests`` preset sets this).
   * - ``DFTRACER_UTILS_COVERAGE``
     - ``OFF``
     - Coverage instrumentation.
   * - ``DFTRACER_UTILS_DEBUG``
     - ``OFF``
     - Debug mode with verbose logging.
   * - ``DFTRACER_UTILS_LOGGER_LEVEL_TRACE``
     - ``ON``
     - Compile in TRACE logging + coroutine auto-tracing (still runtime-gated
       by ``DFTRACER_UTILS_LOG_LEVEL``); ``OFF`` strips it for a minimal build.
   * - ``DFTRACER_UTILS_ENABLE_ASAN`` / ``_UBSAN`` / ``_TSAN``
     - ``OFF``
     - Address / UndefinedBehavior / Thread sanitizer (also via the ``asan``,
       ``ubsan``, ``tsan`` presets).
   * - ``DFTRACER_UTILS_VALGRIND_MODE``
     - ``OFF``
     - Build for Valgrind (disables io_uring; Valgrind <3.23.0 bug #428364).
   * - ``DFTRACER_UTILS_HASH_SEED``
     - ``104723``
     - Hash seed, as a compiler define (``-DDFTRACER_UTILS_HASH_SEED=<n>`` in
       ``CXXFLAGS``), not a CMake cache variable.

The sanitizer, coverage, and test toggles all have matching presets (``asan``,
``ubsan``, ``tsan``, ``asan-ubsan``, ``tests``), prefer those over setting the
options by hand.

Dependencies (simdjson, nanoarrow, Highway, zstd, and others) are
vendored via CPM and cached under ``.cpmsource/``; see the
`THIRD-PARTY-NOTICES <https://github.com/llnl-asr/dftracer-utils/blob/develop/THIRD-PARTY-NOTICES.md>`_
for the full list and licenses.

Vectorscan build needs
^^^^^^^^^^^^^^^^^^^^^^

With ``DFTRACER_UTILS_ENABLE_VECTORSCAN=ON``, CMake gets three build-time
inputs and builds Vectorscan 5.4.12 as a static library:

- ``ragel`` from ``PATH``, or Ragel 6.10, which CMake downloads and builds at
  configure time.
- Boost headers 1.61 or later from the system, or the Boost 1.86 release,
  which CMake downloads through CPM.
- Vectorscan 5.4.12, which CMake downloads through CPM.

Ragel and Boost are needed at build time only; nothing new ships at run time.
A Linux x86_64 build uses Vectorscan's fat runtime, which picks SSE4.2, AVX2
or AVX-512 at run time.

For an offline build, fill ``CPM_SOURCE_CACHE`` (``.cpmsource/``) ahead of
time. The Ragel, Boost and Vectorscan sources join the other vendored
dependencies there. With the option ``OFF``, none of them is needed.

Running Tests
-------------

Python Tests
~~~~~~~~~~~~

.. code-block:: bash

   make test-py

C++ Tests
~~~~~~~~~

.. code-block:: bash

   cmake --preset tests
   cmake --build --preset tests
   ctest --preset tests --output-on-failure

Both suites are the gate for every commit; run them one after the other,
not side by side (the two builds compete for cores and the slow tests time
out).

Sanitizers, Valgrind and a second compiler
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``asan``, ``ubsan``, ``asan-ubsan`` and ``tsan`` presets build the C++
suite under the sanitizer and run it the same way (``cmake --preset
asan-ubsan && cmake --build --preset asan-ubsan && ctest --preset
asan-ubsan``).
ASan plus UBSan is the fuzzing harness.
The Hypothesis properties below and the byte-mutation loop in the
``agg_deserialize`` tests reach every C entry point.
So a sanitized run of the suite is the fuzz run, with no separate framework or
corpus.

Valgrind and gcc 12 run in Docker (the host's Docker, any platform):

.. code-block:: bash

   make valgrind-cpp        # memcheck over the C++ suite
   make valgrind-py         # memcheck over the Python suite, our frames only
   make docker-test-gcc12   # build and test with gcc 12 (C++ scope)
   scripts/docker-test.sh gcc12 both -j 4   # C++ and Python under gcc 12

``VALGRIND_CTEST_FILTER`` and ``VALGRIND_PYTEST_FILES`` narrow a Valgrind
run to a subset; ``tests/valgrind/ours_only.py`` keeps only findings whose
stack passes through our code. The gcc 12 run is there to catch an ICE or a diagnostic clang does not give.
``-j`` also caps the Python extension build (``CMAKE_BUILD_PARALLEL_LEVEL``).
The pip build in the container runs out of memory at the default.

Property tests and the op matrix
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``tests/python/test_properties.py`` runs `Hypothesis <https://hypothesis.readthedocs.io/>`_ properties (a dev dependency) over random typed columns with nulls at random lengths.

- A view equals its flat twin under every column op.
- Arithmetic, windows and group-by agree with pandas.
- A serialized aggregate merges to the same answer.

``tests/python/test_op_encoding_matrix.py`` runs every registry op (``op_info`` / ``op_run``) against every column encoding.
So a kernel that assumes FLAT fails there rather than in a plugin.

``scripts/check_op_parity_doxygen.py`` is the parity gate.
Every public ``Series`` / ``DataFrame`` / ``LazyFrame`` method is backed by a
registered op.
This holds for C++ (read from the Doxygen XML) and for Python
(``tests/python/test_op_parity.py`` runs that half under pytest).
Every registered op is reachable from Python.
So the three surfaces cannot drift apart.

Struct Layout
-------------

A struct member that only some values of a tag use lives in a ``union`` (trivially copyable members) or a ``std::variant`` keyed by that tag.
The struct holds the tag.
Members are declared by decreasing alignment, so padding shows in review.

``tests/layout/test_sizes.cpp`` asserts the size and alignment of the structs on hot paths:

- ``dftu_series``
- ``DataType``
- ``Field``
- ``Morsel``
- ``AggSpec``
- ``WindowColumn``
- ``FoldEvent``
- ``TLookup``

A change that grows one past its budget raises the budget and says why.
A smaller layout for a hot-path struct needs a benchmark that shows it is no slower.
``FoldEvent`` keeps its size because the smaller layout added an allocation per event.

Code Coverage
-------------

To run tests with coverage:

.. code-block:: bash

   make coverage

Benchmarks
----------

The standalone benchmarks build with ``-DDFTRACER_UTILS_BUILD_BENCHMARKS=ON``
and run by hand; they are not part of CTest. Use a release build:

.. code-block:: bash

   cmake --preset release -DDFTRACER_UTILS_BUILD_BENCHMARKS=ON
   cmake --build --preset release --target index_bench view_api_bench

``index_bench`` measures index build time, index size, decode throughput,
pruning time per file, a fixed query set and peak memory for each input (a
``.pfw.gz`` file or a directory scanned recursively). It picks the query
values from the first events of each input, so it runs on any trace:

.. code-block:: bash

   build/build-release/src/index_bench --out new.json \
       --baseline benchmarks/baselines/index_bench.json \
       <input> [<input> ...]

With ``--baseline`` it exits 1 when a metric is more than 5 percent worse.
It judges by the lower bound of a bootstrap 95 percent interval of the median
ratio.
Index size and peak memory are judged directly. The committed baseline
records the machine, compiler and inputs it was measured on; compare only on
the same machine. To re-record it after an intended change, run the same
inputs with ``--out benchmarks/baselines/index_bench.json`` and no
``--baseline``. ``--build-runs``, ``--runs`` and ``--warmups`` trade time for
tighter intervals (defaults 3, 10 and 2).

Building Documentation
----------------------

To build the documentation locally:

.. code-block:: bash

   cd docs
   make html

The built documentation will be in ``docs/build/html/``.

Code Style
----------

Python
~~~~~~

This project uses ``ruff`` for linting/formatting and ``ty`` for type checking.
Both are run via ``uvx`` (no install needed):

.. code-block:: bash

   # Lint and format check
   make lint

   # Type check
   make typecheck

   # Or directly
   uvx ruff check python/ tests/python/
   uvx ruff format --check benchmarks docs examples python scripts tests setup.py
   uvx ty check python/

   # Auto-fix lint issues
   uvx ruff check --fix python/ tests/python/

   # Auto-format
   uvx ruff format benchmarks docs examples python scripts tests setup.py

Configuration is in ``pyproject.toml`` under ``[tool.ruff]``.

C++
~~~

This project uses ``clang-format`` (v19.1.7) for C++ code formatting:

.. code-block:: bash

   make format        # auto-fix
   make check-format  # check only (CI uses this)

Conventions beyond formatting (checked in review):

- **C++20**, no compiler extensions. Use ``#ifndef`` header guards, not
  ``#pragma once``.
- **Namespaces mirror directories** (``dftracer::utils``,
  ``dftracer::utils::utilities``, ``...::internal``).
- **Constants** are ``UPPER_SNAKE_CASE`` (not ``kCamelCase``); keep
  module-specific constants with their module, not everything in
  ``common/constants.h``.
- **Fixed-width integers** use the ``std::``-qualified types from
  ``<cstdint>`` / ``<cstddef>`` (``std::int64_t``, ``std::size_t``), not the
  global unqualified names.
- **Comments** explain the non-obvious "why"; do not narrate what the code
  plainly does, and match the surrounding comment density.
- **Pure ASCII** in code, comments, and docs: write ``-`` (not an em-dash),
  plain quotes, and ``->`` (not a unicode arrow).

Logging and Tracing
~~~~~~~~~~~~~~~~~~~~

The library has its own small logger (namespace ``dftracer::utils::common::logger``).
Configure it once at startup with functions; emit with macros:

.. code-block:: cpp

   #include <dftracer/utils/common/logging.h>

   dftracer::utils::common::logger::init();  // reads env, defaults to Info
                                             // + auto color

   DFTRACER_UTILS_LOG_ERROR("cannot open {}: errno={}", path, e);
   DFTRACER_UTILS_LOG_INFO("processed {} files", n);
   DFTRACER_UTILS_LOG_DEBUG("resolved {} checkpoints", k);

   // the first argument is a string literal in the dstd::fmt syntax; a wrong
   // hole count or argument type does not compile, in every build
   // change verbosity at runtime
   dftracer::utils::common::logger::set_level(
       dftracer::utils::common::logger::Level::Debug);

Levels are ``Trace < Debug < Info < Warn < Error < Off``.
Each level is **compile-gated** by the build (``LOGGER_LEVEL_*``) and **runtime-gated** by the current level:

- A compiled-out level costs nothing.
- A compiled-in but disabled level costs one predicted branch with its arguments left unevaluated.

All levels including Trace are compiled in by default.
Build with ``-DDFTRACER_UTILS_LOGGER_LEVEL_TRACE=OFF`` to strip every Trace-level construct (the scope tracer and coroutine auto-tracing) for a minimal build.

Set the runtime level without a rebuild via ``DFTRACER_UTILS_LOG_LEVEL`` (see :doc:`getting-started/installation`).
Control color with ``ColorMode`` / ``NO_COLOR`` / ``FORCE_COLOR``.

**Scope tracing.** ``DFTRACER_UTILS_TRACE_SCOPE`` logs ``-> label`` on entry and
``<- label [ms]`` on exit, only when Trace is enabled. With no argument the label
is the function name; extra arguments are formatted and appended:

.. code-block:: cpp

   coro::CoroTask<int> read_chunk(std::size_t off, std::size_t len) {
       DFTRACER_UTILS_TRACE_SCOPE("off={} len={}", off, len);
       ...  // "-> read_chunk: off=... len=..." now, "<- ... [x ms]" on return
   }

**Coroutine auto-tracing.** When Trace is enabled at runtime, every co_awaited
``CoroTask`` is traced automatically (``-> <function> (file:line)`` on entry,
``<- <function> [ms]`` on exit) with no annotation needed. The hook lives in the
task awaiter and the location is the coroutine's definition site. The output is a
flat stream, not an indented tree: under the multi-threaded executor coroutines
migrate across threads and interleave, so faithful indentation is impossible. For
a true nested call tree use the monitor (``DFTRACER_UTILS_MONITOR=tree``); scope
tracing and auto-tracing are the flat, greppable, per-line view.

Do not put ``DFTRACER_UTILS_LOG_DEBUG`` / ``TRACE`` or ``TRACE_SCOPE`` in a
genuine per-event/per-byte inner loop: the runtime gate is cheap per operation
but not free across billions of iterations. For structural coroutine/task
profiling, prefer the built-in monitor (``DFTRACER_UTILS_MONITOR``) instead.

Git Hooks
~~~~~~~~~

Install the project's pre-commit hooks:

.. code-block:: bash

   ./scripts/git-hooks.sh install

The pre-commit hook runs:

- **C/C++**: ``clang-format`` on staged ``.c/.cpp/.h/.hpp`` files
- **Python**: ``ruff check``, ``ruff format --check``, and ``ty check`` on staged ``.py/.pyi`` files
- **Web UI**: ``prettier``, ``eslint``, and ``tsc`` type-check when ``web/`` files are staged

Python checks require ``uvx`` or ``ruff`` in PATH; web checks require Node/``npm``
and ``web/node_modules``. Both are skipped gracefully if their tools are not
available, so the C++ workflow is unaffected.

To keep ``git blame`` pointing at the real authors, turn on the list of
formatting-only commits:

.. code-block:: bash

   git config blame.ignoreRevsFile .git-blame-ignore-revs

Append the full hash of a commit that only moves or reformats code to
``.git-blame-ignore-revs``. The ``blame_ignore_revs`` test rejects a hash
that changes more than whitespace or file names.

Web UI
~~~~~~

The trace viewer web UI lives in ``web/`` (SolidJS + Vite).
It is built into two self-contained pages that are embedded into
``dftracer_server`` at compile time.
They are ``dist/index.html`` (the timeline viewer at ``/``) and
``dist/api.html`` (the API explorer at ``/api``). See :doc:`trace-viewer`.

.. code-block:: bash

   cd web
   npm ci
   npm run build         # -> web/dist/index.html and web/dist/api.html

   npm run dev           # Vite dev server, proxies /api to :8080
   npm run typecheck     # tsc --noEmit
   npm run lint          # eslint
   npm run format        # prettier --write .

``web/dist/`` is git-ignored; the C++ build embeds whatever is present (or a
placeholder if absent), so the C++ build never requires Node. Configure with
``-DDFTRACER_UTILS_BUILD_WEB_UI=ON`` to have CMake build the UI (needs ``npm``).

Contributing
------------

1. Fork the repository
2. Create a feature branch
3. Install git hooks: ``./scripts/git-hooks.sh install``
4. Make your changes
5. Run tests and ensure they pass (``make test && make test-py``)
6. Run lint and type check (``make lint && make typecheck``)
7. Submit a pull request

Coding Guidelines
-----------------

- Follow the existing code style
- Write tests for new functionality
- Update documentation as needed
- Keep commits atomic and well-described
- All Python code must pass ``ruff check`` and ``ty check``
- All C++ code must pass ``clang-format`` check

Coroutine Development Guidelines
---------------------------------

dftracer utilities uses C++20 coroutines extensively for async I/O and concurrent pipeline processing.
Coroutines require careful handling of object lifetimes and capture semantics because coroutine frames
are heap-allocated and may outlive the caller's stack.

Capture Rules for Coroutine Lambdas
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The captures of a lambda coroutine live in the closure, not in the coroutine frame.
The closure must stay alive until the task ends.
``scope.spawn(fn)`` moves the closure into the frame of the child, so its captures live as long as the task.
Do not call the lambda yourself and pass the task it returns to ``scope.spawn(task)`` or ``co_await`` it from a temporary closure.
The closure then dies at the end of that statement, while the task still reads its captures.

.. code-block:: cpp

    // Right: spawn(fn) owns the closure for the life of the child.
    scope.spawn([filename]() -> coro::CoroTask<void> {
        co_await process(filename);
    });

    // Wrong: the temporary closure dies at the semicolon.
    // scope.spawn([filename]() -> coro::CoroTask<void> {
    //     co_await process(filename);
    // }());

The samples below show the lambda that is passed to ``scope.spawn``.

**Scalars (int, bool, size_t, enum): capture by value**

Cheap and always safe. The scalar value is copied into the closure.

.. code-block:: cpp

    int event_id = 42;
    auto task = [event_id]() -> coro::CoroTask<void> {
        // Safe: event_id is copied into the closure
        co_await channel.send(event_id);
    };

**Owning types (std::string, shared_ptr, unique_ptr): capture by value**

Safe because the closure owns a copy. Automatic cleanup when the child ends.

.. code-block:: cpp

    std::string filename = "trace.pfw.gz";
    auto task = [filename]() -> coro::CoroTask<void> {
        // Safe: the closure owns a copy of the string
        std::cout << "Processing " << filename << "\n";
        co_await something_async();
    };

**Large containers (std::vector, std::map): use pointer-by-value**

Avoid expensive deep copies. Use pointer-by-value (`auto* ptr = &vec; [ptr](...)`).

.. code-block:: cpp

    std::vector<Event> events = load_events();
    auto* events_ptr = &events;
    auto task = [events_ptr]() -> coro::CoroTask<void> {
        // Safe: events_ptr points to the vector in the caller's scope
        for (const auto& e : *events_ptr) {
            co_await process_event(e);
        }
    };
    
    // WRONG: Do NOT capture the entire vector
    // auto task = [events]() -> coro::CoroTask<void> { // BAD!
    //     for (const auto& e : events) { ... }
    // };

**Non-owning views (string_view, span<T>, raw T*, iterators): NEVER capture by value**

String_view and span are non-owning views. Capturing by value copies the view but NOT the underlying data.
The underlying data will be freed before the coroutine runs, leading to use-after-free bugs.
Use pointer-by-value instead.

.. code-block:: cpp

    std::string data = "important";
    std::string_view view = data;
    
    // WRONG: view points to freed memory
    // auto task = [view]() -> coro::CoroTask<void> {
    //     std::cout << view << "\n";  // Use-after-free!
    // };
    
    // CORRECT: use pointer-by-value
    auto* data_ptr = &data;
    auto task = [data_ptr]() -> coro::CoroTask<void> {
        std::string_view safe_view(*data_ptr);
        std::cout << safe_view << "\n";  // Safe
    };

**References (&var): NEVER capture by reference in coroutine lambdas**

References in coroutine lambdas dangle immediately. Use pointer-by-value or value capture instead.

.. code-block:: cpp

    int counter = 0;
    
    // WRONG: reference dangles
    // auto task = [&counter]() -> coro::CoroTask<void> {
    //     counter++;  // Undefined behavior!
    // };
    
    // CORRECT: use pointer-by-value
    auto* counter_ptr = &counter;
    auto task = [counter_ptr]() -> coro::CoroTask<void> {
        (*counter_ptr)++;  // Safe
    };

**Default capture ([&]): NEVER use in coroutine lambdas**

Default capture by reference captures all variables by reference, leading to dangling pointers.
Always use explicit capture lists.

.. code-block:: cpp

    int event_id = 42;
    std::string name = "event";
    
    // WRONG: all variables captured by reference
    // auto task = [&]() -> coro::CoroTask<void> { ... };
    
    // CORRECT: explicit captures by value or pointer
    auto* name_ptr = &name;
    auto task = [event_id, name_ptr]() -> coro::CoroTask<void> {
        co_await channel.send(event_id);
        std::cout << *name_ptr << "\n";
    };

Scope Lifetime Rules
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Always ensure the ``coro::Scope`` outlives all spawned tasks and channels.
``coro::with_scope`` does this: it joins the scope before it returns, also when its body ends with an error.
A channel that a child uses is declared outside the body of ``with_scope`` or is awaited out before the body can fail, since the locals of the body die when it ends with an error.

.. code-block:: cpp

    auto task = coro::with_scope([](coro::Scope& scope) -> coro::CoroTask<void> {
        auto channel = coro::make_channel<Event>(100);

        // Spawn producer; producer() pre-registers the slot eagerly
        scope.spawn([ch = channel->producer()]() mutable
                        -> coro::CoroTask<void> {
            auto guard = ch.guard();
            for (int i = 0; i < 100; ++i) {
                co_await ch.send(Event{i});
            }
            // ~ProducerGuard auto-releases; channel closes when last producer exits
            co_return;
        });

        // Consumer reads until channel closes
        while (true) {
            auto event = co_await channel->receive();
            if (!event) break;
            process(*event);
        }

        co_return;
    });

    // Blocks the caller until the scope is joined.
    runtime.block_on(std::move(task));

Channel Patterns
~~~~~~~~~~~~~~~~

Use bounded channels for backpressure control:

.. code-block:: cpp

    // Bounded channel: send() blocks if queue is full
    coro::Channel<Event> bounded_ch(1000);
    
    // Unbounded channel: send() never blocks (use carefully)
    auto unbounded_ch = coro::make_unbounded_channel<Event>();

HasherUtility Pattern
~~~~~~~~~~~~~~~~~~~~~

For hot loops, reuse a single ``HasherUtility`` instance with ``reset()``:

.. code-block:: cpp

    // Create once, reuse many times
    HasherUtility hasher;
    
    for (const auto& event : events) {
        hasher.reset();  // Clear state before each hash
        hasher.update(event.data);
        auto hash = hasher.hash();
        // ... use hash ...
    }

    // WRONG: allocating per-event is expensive
    // for (const auto& event : events) {
    //     HasherUtility temp_hasher;  // BAD!
    //     temp_hasher.update(event.data);
    //     auto hash = temp_hasher.hash();
    // }

Anti-Patterns to Avoid
~~~~~~~~~~~~~~~~~~~~~~

**Storing JsonValue / simdjson views beyond the parser's lifetime**

``JsonValue`` (and the underlying ``simdjson::ondemand::value`` /
``simdjson::dom::element``) is a non-owning view into the parser's buffer.
Never store it across the parser's or the input buffer's lifetime.

.. code-block:: cpp

    #include <simdjson.h>

    // WRONG: parser/buffer destroyed, but view stored
    JsonValue stored_value;
    {
        simdjson::ondemand::parser parser;
        auto padded = simdjson::padded_string::load("config.json");
        auto doc = parser.iterate(padded);
        stored_value = doc.find_field("root").value();
    }
    // stored_value now points into freed parser/buffer memory!

    // CORRECT: copy the data out before the parser goes out of scope
    {
        simdjson::ondemand::parser parser;
        auto padded = simdjson::padded_string::load("config.json");
        auto doc = parser.iterate(padded);
        auto data = serialize_json_value(doc.find_field("root").value());
        // data owns its copy; safe to use after the parser is destroyed
    }

**Instantiating Executor directly**

``Executor`` (``coro/executor.h``) is internal to the runtime and is not installed. Never create an ``Executor`` directly; use ``Runtime`` instead.

**Per-event SQL indexing**

Avoid querying the database for every event. Use bloom filters and per-chunk statistics instead.

.. code-block:: cpp

    // WRONG: N database queries for N events
    for (const auto& event : events) {
        auto result = db.query(event.key);  // BAD!
    }
    
    // CORRECT: batch statistics with bloom filters
    ScalableBloomFilter bloom;
    for (const auto& chunk : chunks) {
        bloom.add(chunk.key);
    }

**Concurrency**

Binaries use the coroutine + channel pattern for async work.

**Batch materialization**

Stream through channels incrementally; avoid materializing entire batches into vectors.

.. code-block:: cpp

    // WRONG: materializes entire batch
    std::vector<Event> batch;
    while (auto event = co_await channel.receive()) {
        batch.push_back(*event);
    }
    // process batch...
    
    // CORRECT: process incrementally
    while (auto event = co_await channel.receive()) {
        co_await process_event(*event);
    }
