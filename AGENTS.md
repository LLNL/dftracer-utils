# dftracer-utils

C++20 library, CLI tools and Python bindings for DFTracer traces.
CMake presets with Ninja; doctest and pytest; a SolidJS viewer in `web/`.

## Commands

```bash
# C++: build, all tests, one test
cmake --preset tests && cmake --build --preset tests
ctest --preset tests --output-on-failure
ctest --preset tests -R '<test-regex>' --output-on-failure
# Python
python -m pip install -e ".[dev]"          # again after each C++ change, or pytest runs the old extension
python -m pytest tests/python/<test_file>.py -q
python -m pytest tests/python -q
uvx ruff check python/ tests/python/ && uvx ruff format --check benchmarks docs examples python scripts tests setup.py
uvx ty check python/
# C and C++ format only (clang-format). Python uses the ruff lines above; web uses npm.
make format            # apply
make check-format      # verify; the pre-push hook runs it
# Web viewer
cd web && npm ci && npm run test && npm run typecheck && npm run lint && npm run format:check && npm run build
# Docs; this also generates the Doxygen XML. Never run `doxygen` by hand.
sphinx-build -j auto docs/source docs/build/html
# Operation parity, after a docs build. Use the platform's shared-library suffix.
scripts/check_op_parity_doxygen.py docs/doxygen/xml build/build-tests/lib/libdftracer_utils_dataframe.dylib
# Git hooks: the source of truth for pre-commit, commit-msg and pre-push checks
scripts/git-hooks.sh install
# One CI job in a container: test test-py lint typecheck format valgrind-cpp valgrind-mpi valgrind-py all
scripts/ci/run_ci_local.sh <job>
```

Sanitizer presets: `asan`, `asan-ubsan`, `tsan`, `ubsan`. Compiler floor: `make docker-test-gcc12`. Valgrind: `make valgrind-cpp`, `make valgrind-py`, `make valgrind-mpi`.
MPI tests build only with `-DDFTRACER_UTILS_ENABLE_MPI=ON`, and no preset sets it; they live in `tests/comm/mpi/` and the tools' `_mpi` tests, and ctest runs them under `mpiexec` at 1, 2 and 4 ranks. C++ has no MPI macro: CMake alone decides whether `comm_mpi` is built.
Each preset builds in `build/build-<preset>`. `.cpmsource` is the dependency cache. Do not delete it.
Run the C++ and Python suites one after the other; they compete for cores. The `tests` preset builds with `DFTRACER_UTILS_DEBUG=ON`, so release builds differ.

## Priorities

1. Correctness first.
2. Keep or improve performance in scan, expression, aggregation, serialization, coroutine and plugin paths.
3. Prefer the smallest complete design. No speculative abstractions, compatibility layers, aliases or fallback paths.
4. Finish a change end to end: C++, C ABI, Python, tests and docs in the same change.
5. Treat a failure as evidence. Fix the cause; do not suppress an error, warning, test or unsupported input.

## Where things go

- `include/dftracer/utils/<area>/` holds public C++ headers and the C ABI. `src/dftracer/utils/<area>/` holds implementations and private headers. `src/dftracer/utils/cli/` has one file per CLI tool, `src/dftracer/utils/python/` the native bindings, `python/dftracer/utils/` the Python wrappers and `dftracer_utils_ext.pyi`.
- `tests/<library>/` mirrors `src/dftracer/utils/<library>/`: a C++ test sits in the same sub path as the code it tests (`tests/trace/index/test_indexer.cpp` tests `src/dftracer/utils/trace/index/`). `tests/binaries/`, `tests/python/`, `tests/layout/` (struct size budgets), `tests/layering/`, `tests/tsan/`, `tests/ubsan/`, `tests/valgrind/`, `tests/zdefs/`, `tests/bench/`, `tests/cmake/` and `tests/package_consumer/` are separate. The ctest `test_folders` fails on any other folder directly under `tests/`.
- `web/src/` is the viewer source; `web/dist/` is generated and untracked. `docs/source/` is Sphinx.
- Sources are listed by hand, and no check finds a file that is missing from a list. Library sources and `DFTRACER_BINARIES` are in `src/CMakeLists.txt`. `tests/CMakeLists.txt` has `TEST_CPP_SOURCES` (doctest), `TEST_C_SOURCES` (C ABI tests, Unity) and `TEST_BINARY_SOURCES` (CLI tools). `tests/trace/`, `tests/fileio/`, `tests/plugins/`, `tests/domains/`, `tests/dataframe/`, `tests/arrow/`, `tests/duql/` and `tests/memory/` keep their own lists in their `CMakeLists.txt`. After you add a test, find it in `ctest --preset tests -N`.
- Each C++ test file is its own executable with `DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN`. Its ctest name is `<subdir>/<file>`, so `tests/duql/test_parser.cpp` runs with `ctest --preset tests -R duql/test_parser`.

### Areas and libraries

Sixteen libraries, each built shared and static as `libdftracer_utils_<library>`. A library links only the libraries in the rows above it. An area is a folder under `src/dftracer/utils/` and `include/dftracer/utils/`.

| Area | Library | Holds |
|---|---|---|
| memory | `memory` | the allocator: heap backends (page_heap, system), the manager with its pool tree, reservations and reclaimers, budget detection from cgroup and `/proc` files, the debug mode, the tracked-bytes gauges, `MemoryPool`, `Allocator`, `PoolAllocator` and `Arena`. Links no library of ours and includes only `include/dftracer/utils/dstd/clock.h` (header-only). `src/dftracer/utils/memory/heap.cpp` reads four variables with `std::getenv` (backend, decay, debug, exit check) because they must be fixed before the first allocation; the rest come from `memory::configure`, which `common` calls |
| dstd | `dstd` | hashing (`include/dftracer/utils/dstd/hash/`), eviction policies (`include/dftracer/utils/dstd/cache/`), `expected`, base64, the clocks (`include/dftracer/utils/dstd/clock.h`: every clock read goes through it, and the ctest `one_clock` refuses a direct read elsewhere), the string intern table, the small generic headers (ascii, bits, little_endian, int128, byte_view, const_string, no_destructor, type_name, to_chars, string_arena, ptr_hash, transparent_string_hash, coroutine_traits), the containers on `memory::Allocator` (`Vector`, `String`, `Span`, `HashMap`, `HashSet`, `Map`, `Set`, `Deque`, `UniquePtr`, `SharedPtr`), `PoolVector`, `PoolHashMap` and `PoolHashSet` on `memory::PoolAllocator`, the hasher `Hash`, `Function`, `Any` and `RawBuffer`. Links `memory` |
| common | `common` | logging, env, filesystem, memory budget, spill, the header-only helpers in `include/dftracer/utils/common/`. Links `memory` and `dstd` |
| coro | `coro` | coroutine tasks and awaitables, the Executor interface, RunLoop, TimerService, the coro monitor. Links `memory`, `dstd` and `common` |
| runtime | `runtime` | runtime, coroutines, tasks, pipeline, I/O backends, and `src/dftracer/utils/runtime/fs/`: async file system calls and parallel file discovery. Links `memory`, `dstd`, `common` and `coro` |
| comm | `comm` | the Communicator, Group, Op, channels and collectives over the `comm::backend` seams (`Bootstrap`, `Messaging`, `Collectives`), the local backend, the linear collectives, the codecs (`include/dftracer/utils/comm/codec.h`) and the backend loader (`Communicator::start` with `--comm local|mpi|auto` or `DFTRACER_UTILS_COMM`; `DFTRACER_UTILS_COMM_PATH`; the loader checks the API version and build stamp). Links `memory`, `dstd`, `common`, `coro` and `runtime`, and no transport library; `comm_no_upward` keeps it from including comm/mpi, `store`, `json`, `yaml`, `duql`, `fileio`, `dataframe`, `arrow`, `trace`, `plugins`, `domains`, `cli` or `python` |
| comm/mpi | `comm_mpi` | the MPI backend: a Context with one progress and one completion thread, `Bootstrap` and `Messaging` over MPI, and the entry `dftu_comm_mpi_entry` (`src/dftracer/utils/comm/mpi/c_api.cpp`). Links `memory`, `dstd`, `common`, `coro`, `runtime`, `comm` and MPI; built only with `-DDFTRACER_UTILS_ENABLE_MPI=ON`. The tools, the bundle and the Python extension do not link it: `comm` loads it at run time. `<mpi.h>` appears only in this folder (ctest `mpi_only_in_comm_mpi`), `comm_mpi_below` keeps it to the rows above it, and `tools_do_not_link_comm_mpi` checks the tools |
| store | `store` | key-value store engine: data files, writer, committer, snapshot, scope directory. Links `memory`, `dstd`, `common` and `runtime`, plus libdeflate (crc) and zstd |
| json | `json` | JSON parser, values, canonical form. Links `common`, not `runtime` |
| duql | `duql` | query language: syntax, lowering, evaluator, patterns. Links `common` and `json`, not `runtime` |
| fileio | `fileio` | gzip and plain file readers and writers, parallel writers, line types, hashing, the binary codec, and the file helpers (logical path, mtime, sampled file hash, size). Links `memory`, `dstd`, `common`, `coro`, `runtime` and `json`, plus zlib-ng and libdeflate |
| dataframe | `dataframe` | Series, DataFrame, LazyFrame, kernels, aggregation and their C ABI |
| dataframe/query | `dataframe` | duql parts that call dataframe (vectorize, lookup, overlap, group_fold); namespace `dataframe::query` |
| arrow | `arrow` | Arrow C Data Interface, C Stream Interface and IPC for dataframes (`include/dftracer/utils/arrow/`: the `Batch` owner and conversions, streams of a Series, DataFrame or LazyFrame and their imports, the schema reconciler, the IPC `Writer`, `Reader` and `scan_ipc`). Links `memory`, `dstd`, `common`, `coro`, `runtime`, `dataframe` and nanoarrow. Only the Python extension and tests link it; the `dftracer_utils` bundle does not contain it. The ctest `arrow_only_in_arrow` fails on an include of nanoarrow or an arrow header outside this library, `src/dftracer/utils/python/` and `tests/arrow/` |
| trace | `trace` | the index (`src/dftracer/utils/trace/index/`: build, plan, cache, schemas, extensions, gzip, on the store), views and folds, the trace reader (`src/dftracer/utils/trace/reader/`), chunk indexing and extraction. Links `memory`, `dstd`, `common`, `coro`, `runtime`, `json`, `duql`, `store`, `fileio` and `dataframe`, plus zlib-ng, libdeflate, zstd, yaml-cpp, vectorscan and simdjson |
| plugins | `plugins` | the plugin host (`src/dftracer/utils/plugins/host/`: loader, fold adapter, host services io/fs/fileio/task, providers, nodes, index extension adapter, config, state registry, host ops), the public plugin ABI headers and the C++ SDK in `include/dftracer/utils/plugins/`. Links every row above it except `comm`, `comm_mpi` and `arrow` |
| domains | `domains` | analysis (comparator, statistics, provenance), workload (genesis, dlio, replay, trace_gen), server (HTTP server, trace API, viz API). Links every library above it, plugins included |

- The folder is the library: a source sits in the folder of the library that compiles it, and its namespace follows the folder (domains/analysis/comparator is `dftracer::utils::domains::analysis::comparator`). Put a new file in the lowest library that has everything it calls. The one exception is `comm_mpi` in comm/mpi, and no other library's source sits there. The ctest `library_folders` checks both.
- Never include a header of a library in a lower row. The ctests `memory_no_upward`, `dstd_no_upward`, `common_no_upward`, `coro_no_upward`, `comm_no_upward`, `fileio_no_upward`, `trace_no_upward` and `plugins_no_upward` check those areas against the table (`trace` may not include `domains`, `cli` or `plugins`; `plugins` may not include `domains`, `cli` or `python`), and `lower_no_plugins` keeps every library above `plugins` in the table (and `yaml`) from including a plugins header. No check enforces the other rows.
- The `dftracer_utils` target bundles runtime, comm, store, fileio, dataframe, trace, plugins and domains, and `memory`, `dstd` and `common` come with runtime. The CLI tools and the Python extension link it. Plugins link only `dftracer_utils_dataframe`.
- A public header in `include/` includes only our headers, standard and system headers (`<mpi.h>` only in the MPI headers), and vendored headers in `include/dftracer/utils/dstd/vendor/` (small header-only files, upstream text unchanged under one line that names the source and version; no project check or formatter touches that folder). Every other third-party library comes through CPM and is used only in `src/`. The ctest `public_third_party_headers` enforces it.
- Only `include/` is installed. The build also puts `src/` on the include path, so a private header compiles anywhere, including in tests. A header in `include/` must not include one from `src/`.
- A header is public only if an outside user includes it for a supported job, a public header includes it, or its type is in a public signature. Everything else goes in `src/`. A header that public inline code needs but users must not call goes in a `detail/` folder (`include/dftracer/utils/coro/detail/`, `include/dftracer/utils/memory/detail/`) with namespace `<area>::detail`: installed, not documented, no stability promise. No C++ umbrella headers except `include/dftracer/utils/plugins/abi.h` and `include/dftracer/utils/plugins/plugin.h`. `cmake/public_headers.txt` lists every file in `include/`; add a new public header to it in the same change. The ctests `public_headers` and `public_headers_compile` check the list, and that each installed header compiles alone.

### Shared helpers

Before you add a function, type or constant, search by what it does with `rg` or the clangd index, and reuse or extend what is close.
Write new code only when nothing fits.

| Kind | Home | Rule |
|---|---|---|
| SIMD kernels | `src/dftracer/utils/dataframe/kernels/*_simd.cpp`, headers in `src/dftracer/utils/dataframe/internal/` | Highway (`hwy`) only, never raw intrinsics. A kernel goes in the lowest library that needs it, so `src/dftracer/utils/duql/substr_simd.cpp` stays in duql. |
| Tuning defaults, values that two or more libraries read, environment variable names with their defaults | `include/dftracer/utils/common/constants.h` | Variables use the `DFTRACER_UTILS_` prefix. Read them only through `common::Env::get` in `include/dftracer/utils/common/env.h`, never `getenv`. |
| Format values: key bytes, column family names, magic numbers | next to the code that reads and writes the format | Changing one breaks stored data. |
| Hashing and hash constants | `include/dftracer/utils/dstd/hash/` | `src/dftracer/utils/fileio/hash/` is the hasher pipeline utility built on these. |
| String formatting (`dstd::fmt`, `dstd::fmt_append`, `"..."_f`) | `include/dftracer/utils/dstd/fmt.h` | One format string, checked at compile time and sized once. `fmt_append` appends to a caller's `dstd::String` in a loop. |
| String parsing (`trim_ws`, `parse_bytes`, `human_bytes`) | `include/dftracer/utils/common/str_format.h` | |
| Trimming and validating one JSON trace line | `src/dftracer/utils/json/line.h` | |
| A data format (JSON, YAML, any later one) | its own library, `src/dftracer/utils/<format>/`, namespace `<format>` | Same names in every format: `Document::parse` gives a `Value` (`find`, `for_each_member`, `for_each_element`, `as_int`, `as_uint`, `as_double`, `as_bool`, `as_string`, `raw`, `is_object`, `is_array`); `Writer` appends to a caller's `dstd::String&` with `begin_object`/`end_object`, `begin_array`/`end_array`, `key`, `value`, `null`, `raw_value`, `member`, returns `void`, fatal on misuse in debug; `Reader` is kept for an event reader. No base class; generic code takes `template <class W>`. Output goes through `dstd::fmt_append` and `to_chars`; a double always prints a `.`. |
| Logging | `include/dftracer/utils/common/logging.h` | |
| Errors | `include/dftracer/utils/common/error.h`, `include/dftracer/utils/dstd/expected.h` | See C++. |

Update this section in the same change that moves or adds an area.

## API and ABI

Public behavior spans four surfaces, and a change updates every one it affects: the C++ declarations and implementations; the C ABI (`include/dftracer/utils/dataframe/c_api.h`, `include/dftracer/utils/plugins/abi.h`, `include/dftracer/utils/plugins/abi/` and their adapters); the native Python bindings, wrappers and `.pyi` declarations; and the operation registry, tests, examples and docs.

- The parity checks reject drift between `Series`, `DataFrame`, `LazyFrame`, the operation registry and Python.
- The op tables `include/dftracer/utils/dataframe/*.def` are append only. Never rename, reorder or reuse a row. `agg_ops.def` keeps the `Agg`, `AggOp` and `dftu_agg_op` enums in step. `tests/dataframe/test_op_parity.cpp` and `tests/python/test_op_parity.py` enforce the tables.
- A public method that is not an op, or a Python alias, goes into the tables at the top of `scripts/check_op_parity_doxygen.py` (`FOLDS`, `ALLOWLIST`, `PY_ALIASES`, `PY_ALLOWLIST`, `REACHED_AS`). `PYTHON_ONLY_DEBT` stays empty.
- `VERSION` holds the interface versions: `api`, `abi` (the plugin ABI), `index` (the on-disk index format), `table` (the dftu.table file format) and `duql`. `cmake/modules/Versions.cmake` writes them into the generated abi_version.h and versions.h headers. `index` is one number: a reader rebuilds an index of any other version. `table` and `duql` are MAJOR.MINOR: a reader accepts the same major and a minor no greater than its own, so a new optional header key raises the minor and a change old readers cannot read raises the major. The release version comes from the git tag, never from `VERSION`.
- Change the `abi` line whenever a plugin ABI header (`include/dftracer/utils/plugins/abi.h`, `include/dftracer/utils/plugins/abi/`, `include/dftracer/utils/dataframe/c_api.h`) changes shape. The host loads only a plugin with the exact same ABI version. An incompatible plugin must fail to load. No compatibility shim, no unsafe fallback.
- Format versions of internal caches and payloads (evidence, viz summary, native frame bytes) stay next to the code that reads and writes them.
- Each library keeps its C surface in its c_api.h and c_api*.cpp files; the plugin boundary keeps `include/dftracer/utils/plugins/abi.h`. The ctest `extern_c_only_in_c_api` allows `extern "C"` only in those files, the plugin folders, `include/dftracer/utils/dstd/vendor/` and `include/dftracer/utils/common/platform_compat.h`.
- Every `*abi.h` and `c_api*.h` header must compile as plain C. A new C ABI enum value needs its `static_assert` in `src/dftracer/utils/dataframe/c_api_enum_lockstep.cpp`.
- For an ownership-bearing C function, state allocation, transfer, lifetime, null, error and destruction behavior. Never pass C++ ownership or an exception across `extern "C"`.

## Index and storage

- Index keys are big-endian, laid out in `src/dftracer/utils/trace/index/store/layout.h` and mapped to store namespaces in `src/dftracer/utils/trace/index/store/store_layout.h`. A change to either breaks existing indexes.
- A rebuild decision uses every input: file mtime, file size, checkpoint size, aggregation interval, schema version.
- One index root can serve several trace directories through `--index-dir`. A stale check must not delete data that belongs to another directory.
- `cmake/scripts/check_index_layers.cmake` allows each include edge between index layers by name, and an edge it no longer needs also fails. The ctest `index_layers` runs it.
- `tests/trace/index/data/prune_oracle.txt` is a recording. Change it only for an intended pruning change, by running `DFTRACER_UTILS_PRUNE_ORACLE_RECORD=<path> ctest --preset tests -R trace/index/test_prune_oracle`.

## duql

- `scripts/duql.lark` is the grammar. The parser in `src/dftracer/utils/duql/syntax/` is written by hand. A syntax change updates both, `tests/duql/grammar_samples.duql` (valid samples, then invalid ones after `### invalid`), the grammar in `docs/source/reference/duql.rst` and the builder in `python/dftracer/utils/duql/`. The ctest `duql_grammar` checks the samples against the Lark grammar; no check covers the grammar in the docs.
- `tests/duql/golden_filters.jsonl` is frozen. It records the parser that duql replaced. Never regenerate it to make a test pass.

## C++

- C++20, no compiler extensions. Header guards are `#ifndef DFTRACER_UTILS_<PATH>_H` (such as `DFTRACER_UTILS_COMMON_ERROR_H`), never `#pragma once`. Namespaces follow directories under `dftracer::utils`.
- `using namespace` only in .cpp files, never in a header. `using namespace dftracer::utils;` is always fine there. A deeper directive is allowed only for the file's own area (a dataframe test may use `dftracer::utils::dataframe`), and never for `dstd` or `common`, whose prefixes stay visible. No namespace aliases. The ctest `no_header_using_namespace` checks headers, and `included_source_using` checks a .cpp that another file includes, which counts as a header.
- Every include uses angle brackets, never quotes and never `../`. A header of ours, public or private in `src/`, is `<dftracer/utils/...>`. A test or benchmark helper is its path from `tests/` or `benchmarks/`, such as `<memory/fresh_process.h>` or `<bench_counters.h>`. The ctest `no_quoted_includes` fails on a quoted include.
- Types (classes, structs, enums, aliases) are `PascalCase`. Functions, methods, public struct fields, locals and parameters are `snake_case`. Private members end in `_`. Template parameters are `T` or `PascalCase`. Globals start with `g_` and thread locals with `t_`. Files are `snake_case`, with `test_*.cpp` for tests and `*_bench.cpp` for benchmarks. Allowed exceptions: C ABI names (`dftu_*`, `DFTU_*`), std-like names in dstd and coro (`value_type`, `promise_type`, `iterator`, `is_x`, `is_x_v`, `x_t`, `nullopt`), Highway kernels and CPython glue (`Series_get_length`, `RuntimeType`).
- Words: a getter is `x()`, not `get_x()`, unless the name needs a verb. A count is `x_count`, except `num_rows`, `num_fields` and `num_children`, which match Arrow and pandas. A length is `x_size`; keep `length` only where Python or Arrow users expect it. A free function that builds an object is `make_x`, a named constructor is `from_x`, and `create_x` is not used. A bool starts with `is_`, `has_`, `can_` or `should_`. `try_x` is the form that reports failure in place of waiting or throwing.
- Constants are `UPPER_SNAKE_CASE`. Never a `k` prefix. Enum values are `CapitalCase` (`TypeId::Int64`, `Backend::PageHeap`). Strings that users type (environment variable values, CLI flags, Python names, duql keywords) keep their own spelling. Qualified fixed-width types: `std::int64_t`, `std::size_t`.
- Every name we define with a project prefix uses `DFTRACER_UTILS_`, never a bare `DFTRACER_`: macros, header guards, compile definitions, CMake options and variables, environment variables and CI variables. A bare `DFTRACER_` name belongs to DFTracer itself, such as `DFTRACER_INC_METADATA` or the shared distribution directory in `.gitlab/ci/`; keep those as DFTracer spells them.
- A parameter type states ownership. A view borrows: the values are owned elsewhere and outlive the call. An owning type takes or keeps them.
  | The function... | Sequence | Text |
  |---|---|---|
  | reads, keeps nothing | `dstd::Span<const T>` | `dstd::StringView` |
  | reads and hands the text to C, which needs the `'\0'` | | `dstd::CStringView` |
  | changes the caller's items in place | `dstd::Span<T>` | |
  | keeps or consumes it | `dstd::Vector<T>` by value, caller moves in | `dstd::String` or `dstd::SharedString` by value |
  | grows or shrinks the caller's container | `dstd::Vector<T>&` | `dstd::String&` |
  Never `const dstd::Vector<T>&` or `const dstd::String&` as a parameter: take the view. `const char*` only in the C ABI (`dftu_*`, `extern "C"`, `c_api*`, plugin ABI). At a C ABI entry, check a `const char*` for null, convert it once to a view (with the passed length when there is one, so no second `strlen`) and pass the view down. Never overload one name on `StringView` and `CStringView`: a literal matches both. A braced list does not convert to `Span` in C++20, so a caller with literals builds a named array.
  The ctest `param_ownership` fails on a `const Vector<T>&`, `const vector<T>&`, `const String&`, `const string&` or non-ABI `const char*` parameter. There is no allow list.
- Errors use `ErrorCode` and `expected` from `include/dftracer/utils/common/error.h` and `include/dftracer/utils/dstd/expected.h`.
- No exceptions outside the Python bindings (`src/dftracer/utils/python/`): no `throw`, `try`, `catch`, `exception_ptr` or `-fexceptions`, in tests and benchmarks too. A coroutine fails with `co_await coro::fail_with(error)` or `co_await` on an error result. The ctest `no_exceptions` enforces it. Python code that runs inside a coroutine must not throw either; an escaped exception ends the process.
- In hot paths, avoid allocations, copies, virtual dispatch, repeated parsing and materialization. No logging or tracing in per-event or per-byte loops. Keep lazy, streaming and zero-copy behavior where the surrounding API promises it.
- Make concurrency ownership explicit. Do not capture a reference that can die before its task or coroutine completes.
- GCC 12.1 miscompiles four coroutine shapes, and a ctest fails on each in `src/`, `include/`, `tests/` and `benchmarks/`: a `co_await` inside an `if`, `while`, `for` or `switch` header (`check_coro_conditions`), a lambda with a by-value capture inside a `co_await` expression (`check_coro_lambdas`), `co_await` on a braced temporary such as `co_await Awaiter{this}` (`no_coro_temp_awaiters`), and a braced temporary that is an argument inside a `co_await` expression such as `co_await f(Name{...})` (`check_coro_temp_args`). Await a named local instead: `auto op = f(...); co_await op;`. Clang shows none of them, so a Mac run does not prove the code safe.
- A compiler extension (`__int128`, `__builtin_*`, `__attribute__`) appears only in vendored code or in a wrapper: `include/dftracer/utils/dstd/int128.h`, `include/dftracer/utils/dstd/bits.h`, or a macro in `include/dftracer/utils/common/platform_compat.h` or `include/dftracer/utils/common/export.h`. MSVC has none of them, so a Windows port then changes only those headers. Move an old use into a wrapper when you touch its line.
- Members that exclude each other by a tag go in a `union` (trivially copyable) or a `std::variant` keyed by that tag. Declare members by decreasing alignment.
- `tests/layout/test_sizes.cpp` holds the struct size budgets. A change that grows a struct past its budget raises it and says why. Shrink a hot-path struct only when a benchmark shows it is no slower.
- Implementation comments default to none. Keep one only for a non-obvious constraint, an edge case, or borrowed-code attribution. Document a public API only where the signature does not show the contract: ownership, lifetime, units, thread safety, failure behavior, valid ranges.
- In a doc comment (`///` or `/** */`), name another documented class, function or member with `@ref Name`, not plain text or backticks, so Doxygen links it and warns when the target is renamed. `//` comments are never read by Doxygen, so they stay plain text.
- Pure ASCII in code, comments, tests, commit text and docs. UI text and UI assets may use more.

## Python

- Support the versions in `pyproject.toml` (3.10 and later; ruff targets `py310`).
- Keep wrappers, native handles and `.pyi` declarations consistent. Keep pandas and Polars compatible behavior where that surface is claimed.
- Do not move native engine behavior into Python to simplify a binding.

## Web

- SolidJS with TypeScript and Vite. Change source under `web/src/`, then run the Vite build: the server embeds the generated pages at C++ build time. Check a user-visible UI change in a browser, not only in unit tests.
- When `web/dist` is missing, the C++ build embeds a placeholder page and only prints a message. Build the viewer first, or configure with `-DDFTRACER_UTILS_BUILD_WEB_UI=ON`.
- `web/src/data/api.ts` and `web/src/data/types.ts` copy the routes in `src/dftracer/utils/domains/server/viz/api.cpp` by hand. Change both sides together.

## Tests and proof

- A bug fix reproduces the failure before the fix and exercises the same path after it.
- The published wheels are a pair: CI builds one full wheel with `-DDFTRACER_UTILS_NATIVE_DIR=dftracer_utils_native`, tests it, and `scripts/ci/packaging.py` splits it into `dftracer-utils` and `dftracer-utils-native` with no change to a binary. `pip install -e .` and a build from git keep all files in `dftracer/`. A new file that reaches the libraries, tools or headers from outside the paths in `scripts/ci/version.sh` goes into that list, or a Python-only release pins an old native package.
- CI picks its jobs from the changed files. Add the label `ci:full` to a pull request that fixes a failed night, and to one that changes concurrency, memory or spill code outside the `risky` paths of `.github/workflows/ci.yml`.
- A skipped test proves nothing. `duql_grammar` skips without `uv`, the typing tests skip without `uvx`, `tests/python/test_wheel_contents.py` skips unless `DFTRACER_UTILS_WHEEL` is set, and many Python tests skip when the extension does not import. Read the skip count and report what was skipped.
- Python tests run in parallel by file (`python -m pytest tests/python -q -n auto --maxprocesses 4 --dist loadfile`), in any file order. A test that measures peak memory, threads or time takes `@pytest.mark.serial`, and in ctest the property `RUN_SERIAL TRUE`, so it runs alone. A test must not depend on or leave process state: a registered record schema lasts for the process, so it must require a field that no other test's records have.
- Tests assert behavior, invariants, transitions, precedence and real errors. Do not test source text, field forwarding, implementation details, or that a mock returned its own input.
- For memory ownership, serialization, concurrency or compiler-sensitive code, use a sanitizer preset, Valgrind, or the GCC 12 container.
- A performance-sensitive change includes a benchmark or a measured comparison against the previous path.

## Docs

- Update guides, examples and the API reference when a public workflow changes; examples use the current API and run.
- `docs/source/guides/index.rst` lists only the three start-here guides and seven category pages (`query-traces`, `analyze-traces`, `dataframes`, `extend-the-engine`, `runtime-and-performance`, `scale-and-serve`, `standalone-tools`). A new guide gets a card and a toctree entry on its category page, not on the index.
- `docs/source/_ext_stub.py` stands in for the extension when the docs build without it, as `.venv_docs` and Read the Docs do. Declare every new module constant in `python/dftracer/utils/dftracer_utils_ext.pyi` and regenerate the stub with `python scripts/gen_ext_stub.py` (a test fails on drift), and build the docs once with `.venv_docs/bin/sphinx-build` and no `PYTHONPATH`, because a build that imports the real extension never runs the stub.

## Commits

- Conventional Commits for each commit subject and pull request title: `type(scope): description`, one lowercase imperative line, `!` after the scope for a breaking change. Types in use: `feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`, `bench`, `release`. The commit-msg hook rejects only empty and `WIP` subjects; review rejects the rest.
- A pull request does not change `CHANGELOG.md`. When a user can see the change, its description has a line that starts with `Changelog:` and says what the user sees.

## Releasing

Each step is the maintainer's to start. An agent prepares it and gives the command.

1. Get a green full CI run on the newest code of `develop`, because the publish job refuses a commit without one.
   - Nightly run: the full CI runs on `develop` every night. When it was green and no code was merged after it, there is no command to run.
   - Manual run, when code was merged after that night or the release cannot wait for the next one: `gh workflow run full.yml --ref develop`.

   A later commit that changes only `.md` files or the `.rst` files in `docs/` keeps the run valid.
2. Open a pull request that changes only `CHANGELOG.md`, with the title `docs: cut the X.Y.Z changelog`. Collect the `Changelog:` lines of the pull requests merged since the last tag, and read the title and the diff of each one that has none. Put them under a new `## [X.Y.Z] - YYYY-MM-DD` heading, group them as in the earlier sections, join lines on one feature, leave out fixes of unreleased code, and update the links at the end of the file.
3. After the merge, publish a GitHub release with the new tag `vX.Y.Z` on that commit and the new changelog section as its text. The tag sets the version, and `.github/workflows/python-publish.yaml` then builds and publishes the packages.

## Boundaries

Always:
- Read the implementation, its tests and its public declarations before you edit. Reuse the existing pattern.
- Search every call site before you change an exported symbol or contract.
- Make a clean cutover: migrate callers and remove obsolete code in the same change.

Never:
- Commit, amend, rebase, push, tag or open a pull request unless asked for that exact action.
- Bypass a hook with `--no-verify` or weaken a check to make a change pass.
- Format files the change does not touch.
