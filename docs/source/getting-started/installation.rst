:description: Install dftracer-utils with pip, or link its C++ libraries and C ABI from your own CMake project.

Installation
============

Install the Python package with pip. No compiler is needed on Linux
(x86_64 and aarch64, glibc 2.28 or later) and on macOS (arm64).

.. code-block:: bash

   pip install dftracer-utils

pip also installs ``dftracer-utils-native``, which holds the libraries, the
command line tools and the C and C++ headers. Each version of
``dftracer-utils`` needs one exact version of it, so do not install or upgrade it
on its own. On another platform pip builds both packages from source.

Verify it:

.. code-block:: bash

   python -c "import dftracer.utils as d; print(d.__version__)"

Development builds
------------------

A development build of the ``develop`` branch comes out after a night in which
all tests pass:

.. code-block:: bash

   pip install --pre dftracer-utils
   uv pip install --prerelease allow dftracer-utils

uv needs the option also when you name one development version, because that
version needs a development version of ``dftracer-utils-native``.

Check where a file comes from
-----------------------------

Each file on PyPI and in a GitHub release has a signed record of the commit and the
workflow that built it. PyPI shows it on the page of the file. To check a file
that you downloaded, use the GitHub CLI:

.. code-block:: bash

   gh attestation verify <file> --repo llnl-asr/dftracer-utils

Build from source
-----------------

To build from source, with the CMake presets and build options, see
:doc:`../developers`. A build from source gives you the C++ libraries and the C
ABI.

Link against dftracer-utils
---------------------------

Build the libraries as described in :doc:`../developers`. Install them
(``cmake --install build/build-dev``), or point ``CMAKE_PREFIX_PATH`` at the
build tree, then consume them from your own CMake project with ``find_package``:

.. code-block:: cmake

   find_package(dftracer_utils REQUIRED)

   add_executable(my_tool main.cpp)
   target_link_libraries(my_tool PRIVATE dftracer::utils)

The exported targets are:

- ``dftracer::utils`` (the default alias: shared, falling back to static).
- ``dftracer_utils::shared``.
- ``dftracer_utils::static``.

Linking any of them pulls in all the component libraries and their include directories transitively, so no manual ``-I`` / ``-l`` is needed.
The stable C ABI (``dftu_dataframe_*``, ``dftu_duql_*`` and the plugin ``abi.h``) ships in the same libraries.
A C consumer links the same target and includes the C headers.

For non-CMake build systems, a pkg-config file is installed for each library
under ``<prefix>/lib/pkgconfig``:

.. code-block:: console

   $ pkg-config --cflags --libs dftracer_utils_domains

Each file requires the libraries of ours that it needs. For a static link, add
``--static`` to get the archives of the bundled third-party libraries too.

The install holds only our own headers under ``<prefix>/include``. A static build
also installs the archives and CMake configs of its bundled libraries (simdjson,
zlib-ng, libdeflate, zstd, nanoarrow, pcre2, Highway), but no header
of theirs.

Next
----

You have it installed. Continue with your
:doc:`first analysis <../tutorials/first-analysis>`.
