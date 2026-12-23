:description: Make a plugin project, build it and prove it with golden tests.

Write and test a plugin
=======================

Two tools share the name ``dftracer_plugin``. They do different jobs.

- The C++ binary ``dftracer_plugin`` makes a CMake project with
  ``new <kind> <name>`` and checks a built plugin with ``check``. The sections
  "Make a project" to "Names" use it.
- The Python console script ``dftracer_plugin`` comes with the Python package.
  It makes one source file with ``new <name>`` and builds it with ``build``.
  ``check`` runs the check of the C++ binary, ``ops`` lists the host ops and
  ``cflags`` prints the compile flags. The section "Build from one source file"
  uses it.

If both are on your ``PATH``, the one first on ``PATH`` runs. To call the Python
one every time, run ``python -m dftracer.utils.plugin_cli`` in place of
``dftracer_plugin``, for example
``python -m dftracer.utils.plugin_cli build name_edges.cpp``.
The C++ binary makes a project that builds and proves a plugin on every machine
that runs it.

Make a project
--------------

This section uses the C++ binary.

.. code-block:: bash

   dftracer_plugin new udf my_udfs --dir ~/src

The kinds are ``fold``, ``udf``, ``aggregate``, ``format``, ``sink`` and
``node``. The name must be a C identifier. The command refuses a folder that
already exists. It writes ``CMakeLists.txt``, ``plugin.cpp``, ``README.md`` and
``tests/basic.test``. The project finds an installed dftracer-utils and needs
no file from this source tree.

.. code-block:: bash

   cmake -S my_udfs -B my_udfs/build -DCMAKE_PREFIX_PATH=<install prefix>
   cmake --build my_udfs/build

Check a built plugin
--------------------

.. code-block:: bash

   dftracer_plugin check my_udfs/build/my_udfs.so

``my_udfs/build/my_udfs.so`` is the module the project builds: ``CMakeLists.txt``
sets ``PREFIX ""`` and keeps the default module suffix.

The check runs in a child process, so a plugin that crashes or leaks cannot
stop the tool. The child loads the plugin, prints its name, version, ABI
version and every kind list, runs the golden tests, and unloads the plugin
with the memory debug mode and the exit check on. The parent prints each
golden test result, the child's leaks, or the signal that killed it. The exit
code is 0 only when everything passed.

Golden tests
------------

A ``*.test`` file is plain text, in the style of sqllogictest:

.. code-block:: text

   # a comment
   input data/sample.pfw.gz
   query
   select name, dur
   ----
   name	dur
   open	300

``input`` names a trace file, a trace folder or a file of a format the plugin
claims, relative to the ``.test`` file. It applies to every ``query`` block
after it, so the first block needs one and a block before any ``input`` line
fails with ``no input``. The query text is duql, run the way
``dftracer_view --duql`` runs it. The expected block holds one tab-separated
row per line, with the column names first, and a blank line ends it. An empty
expected block expects no rows. A row keeps its spaces and its empty cells as
written: only the line ending is dropped.

A plugin that carries a fold also runs that fold over every trace input, so the
golden test of a fold plugin proves that the fold ran.

How a value prints
------------------

A column header and every cell go in the file as they read, with a tab between
cells. A double follows the same rule as the engine's JSON output.
A whole value prints as an integer with no dot (``2``, ``91``).
Any other value prints in
the shortest form that reads back as the same double (``0.1234567``, ``91.5``,
``55.74255561017869``).
There is no fixed number of decimals, so no value is
rounded away.
Write the value you expect as the engine prints it, and let
``--record`` fill it in the first time.

A string cell keeps its own text.
A tab, a newline, a carriage return and a backslash are escaped as ``\t``, ``\n``,
``\r`` and ``\\``, so a row stays on one line.
A null prints as ``null``.

``query rowsort`` sorts the rows before the compare. ``query error <text>``
passes when the query fails with an error whose message holds ``text``.

`check` runs every ``*.test`` file under ``--tests DIR``, and none without it:

.. code-block:: bash

   dftracer_plugin check my_udfs/build/my_udfs.so --tests my_udfs/tests

Rewrite the expected output
---------------------------

.. code-block:: bash

   dftracer_plugin check my_udfs/build/my_udfs.so --tests my_udfs/tests --record

``--record`` writes what each query gave back into the ``.test`` file and
keeps the comments, the ``input`` lines, the queries and anything after the
last block. A block whose query failed keeps its expected output and still
fails the run, so a recorded run exits 0 only when every block ran. Read the
diff of the file before you commit it: a recorded run that exits 0 always
passes, so it proves nothing until you look at what changed.

Names
-----

A plugin may register a format or a sink under its own bare name, such as
``toy`` from plugin ``toy``, or under ``<plugin>.<name>``. Any other name is
refused at load. A name that belongs to another plugin or to ``dftu.`` is
refused too.

Build from one source file
--------------------------

This section uses the Python tool, not the C++ binary above.
The ``dftracer_plugin`` console script (installed with the Python package, ``python/dftracer/utils/plugin_cli.py``) scaffolds a template source and builds it.
So you need neither the lifecycle boilerplate nor the compiler flags by hand.

- Its ``new`` takes ``<name>`` with ``--cpp`` and ``-o DIR``, not a kind and ``--dir``.
- Where the C++ binary may shadow it, write ``python -m dftracer.utils.plugin_cli`` in place of ``dftracer_plugin``.
- This is distinct from the ``@jit.plugin`` DSL (:doc:`jit-plugins`), which writes and compiles a plugin from Python source at call time.

``dftracer_plugin new`` writes a template plugin (a per-``pid`` counter into a
mergeable map). The default is the raw-C template; ``--cpp`` emits the SDK
template against ``plugin.h``:

.. code-block:: bash

   dftracer_plugin new name_edges --cpp          # -> ./name_edges.cpp (SDK)
   dftracer_plugin new name_edges                # -> ./name_edges.c (raw ABI)
   dftracer_plugin new name_edges --cpp -o ./plugins   # into a chosen directory

``dftracer_plugin build`` compiles a source straight to a loadable ``.so``,
resolving the plugin include directory for you.
The directory is bundled with an installed wheel or found from a source checkout.
Override it with the ``DFTRACER_UTILS_PLUGIN_INCLUDE`` environment variable:

.. code-block:: bash

   dftracer_plugin build name_edges.cpp                  # -> ./name_edges.so
   dftracer_plugin build name_edges.cpp -o out/edges.so   # explicit output path

``dftracer_plugin cflags`` prints the flags ``build`` uses, for wiring a plugin into your own build system.
The flags are ``-std=c++20 -fPIC -shared -I<plugin-include-dir>``.
On macOS they add ``-undefined dynamic_lookup``, since a plugin ``.so`` loads into a host process rather than pre-linking against one.

``build`` and ``cflags`` always target a C++ compiler (``$CXX``, else ``c++`` / ``clang++``) even for a ``.c`` template, since the flags are C++20 flags:

.. code-block:: bash

   c++ $(dftracer_plugin cflags) -o name_edges.so name_edges.cpp

For a full compiled-and-run C++ walkthrough (scaffold, edit, build, run), see
:doc:`../../tutorials/write-a-c-plugin`.

What's next
-----------

- :doc:`plugin-basics` writes the plugin fold you build here.
- :doc:`plugin-results` runs the plugin and reads its result tables.
- :doc:`write-a-sink` writes a sink plugin.
- :doc:`../../cpp_api/plugins` lists the C++ SDK types and the host services.
