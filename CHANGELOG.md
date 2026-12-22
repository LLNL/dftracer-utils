# Changelog

All notable changes to dftracer-utils are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) with rules from [Common Changelog](https://common-changelog.org/), and this project adheres to [Semantic Versioning](https://semver.org/).

<!-- changelog-body -->

## [Unreleased]

### Changed

- Make a hard memory cap the default: this library's heap now stops at 90 per cent of the process limit (the cgroup limit, else the memory of the machine), also when nothing calls `memory::configure()`.
  Set `DFTRACER_UTILS_MEM_HARD_LIMIT` or `hard_cap` to choose the cap, and `hard_cap` to `memory::NO_HARD_CAP` to turn it off.
  The cap covers only this library's heap, so use an operating system limit for a ceiling on a whole job.
- Count the buffers of a JIT plugin batch and the rings of the io_uring backend under the hard memory cap.
  A buffer that the cap refuses fails the batch with an out-of-memory error, where the batch lost rows or nulls with no error.
- Make a float group sum or mean use plain adds in place of a Kahan sum, so every group-by takes less time.
  The last digits may differ from pandas, and by more where large values of both signs cancel.
  The same input and thread count give the same bits on every run, and an integer sum stays exact.
- Make group-by take less time for few and many groups, integer, float and text keys, several keys and several aggregates, on one thread and on many, eager, lazy and streamed.
- Make a lazy filter that keeps most rows, and a lazy filter before a group sum, take less time.
- Make small plans and plans of many steps build and run in less time.
- Make `group_by_dynamic` with tumbling windows check the time order in parallel.
- Make an index built with no bloom tier record its args columns, so the schema calls of a trace viewer list every args column without a scan.
- Require Python 3.10 or later, and publish wheels for Python 3.15.
  Python 3.8 and 3.9 stay on 0.0.14.
- Ship the libraries, tools and headers of the wheels in a second package, `dftracer-utils-native`, which pip installs with `dftracer-utils`.
  They are in `dftracer_utils_native/` and no longer in `dftracer/`, and each library ships once.
- Name development builds after the next version, such as `0.0.15.dev2612230700`, and publish one after a night in which all tests pass.
- Leave the example programs and plugins out of the wheels and the C++ packages, and build them only with the tests.
- Make each query's spill directory end in six random characters and give the temporary spill file no name where Linux supports O_TMPFILE, so a crash cannot leave that file behind.
- Make a bare `max(...)`, `min(...)` or `abs(...)` in `DataFrame.eval` and `query` call the function of that name in `local_dict`, so a one-argument `max(x)` works too.
  The engine forms stay for a name that `local_dict` does not give or gives as the built-in.
- Make an eval condition that is a constant alone, such as `1 == 1`, `True` or `1 in [1, 2]`, give that Bool on every row instead of an error.
- Make `isin` of one value in `DataFrame.eval` raise `TypeError`, as pandas does.
  An operator result such as `(x + 1)` `in` a string raises it too, as pandas does.
  A number `in` a column raises `TypeError` too, where pandas tests the index labels.
  So does `isin` of a computed value such as `x.isin(1 + 1)`.
- Make `not` and `~` of a signed integer in `DataFrame.eval` give its bitwise not, as pandas does, so `not 1` is -2 and `not x` works on a signed integer column.
  `not` and `~` of a float raise `TypeError`, as pandas does.
- Make arithmetic on constants in `DataFrame.eval`, such as `x * (2 + 3)` or `x + @n * 2`, give the pandas answer instead of an error.
  A call argument of constants, such as `@f(2 * 3)`, reaches the function as one number, as in pandas.
  An integer column `//` or `%` a constant 0 gives 0, as pandas does on `Int64`.
- Make an `Int64` column `//` or `%` an `Int64` column in `DataFrame.eval` give 0 on a row where the divisor is 0, as pandas does, instead of null.
  The result follows pandas `Int64` also for a column with no nulls, where pandas on NumPy `int64` gives a float.
- Count the read buffers, sort keys and gathered rows of an external merge under the hard memory limit.
  Each spill read asks for its own room, so an external merge no longer refuses work that fits.
- Count the nested columns that an in-memory scan copies under the hard memory limit, so a lazy plan over a list or struct column refuses instead of stopping the process.
- Count repeated list values in spill writes and missing fixed-size list cells and row keys in lazy pivots under the hard memory limit.
- Free the in-memory prefix before a spilled duplicate check sorts its rows and preserve their input order.
- Add a name length to `dftu_series_new_struct`, `dftu_series_field_name` and `dftu_schema_add_child_field`, so a struct field name with a NUL byte crosses the C API whole.
  Pass the lengths, or NULL to read each name up to its NUL, to `dftu_series_new_struct`, a `size_t*` (or NULL) to `dftu_series_field_name` and the name's byte count to `dftu_schema_add_child_field`.
- Make an Arrow export of a struct field name with a NUL byte fail with an error, because an Arrow schema cannot store that name.
  Before, the export cut the name at that byte.
  An `unnest` or a DUQL `expand` that would make such a name a column name fails the same way.
- Make a frame filter that keeps at least a quarter of the rows of a frame of 65536 rows or more hand each fixed-width column out as a view of the kept rows, so a column the caller never reads is never copied; a frame over NumPy memory still copies its rows.
- Make a group by on integer keys over a filtered frame read the kept rows of its columns in place for a sum, mean or quantile, with no copy of the rows.
- Make a large frame filter hand a text column in the view layout out as a view of the kept rows too; it still exports to Arrow in its own type.
- Make the row list of a large Bool mask build on every thread; a frame filter of millions of rows used only a few.
- Make `nunique` of a long text column of few short values count them without a number for each row, and make a group-by `nunique` count each group's distinct values in one native pass in place of four group-bys.
- Make the null count of a filtered column count on every thread.
- Make a filter that keeps under a quarter of a frame hand out views of the columns another frame still holds, so it copies only the columns no one else keeps alive.
- Make a lazy filter over an in-memory frame hand out views of the kept rows on the same terms, so a lazy plan no longer copies the columns the filter keeps.
- Make a lazy filter that a Float64 group sum or mean by one short-range integer key reads next skip the dropped rows in the fold, so the kept rows are not copied first.
- Make a lazy filter that a group-by reads next admit its mask, its kept rows and the group-by's ids and tables under the hard limit before it makes them.
  When they do not fit, the group-by streams instead, with sums that can differ in the last place, or fails with an out-of-memory error, where it ended the process.
- Make a group-by under the hard limit admit the text it keeps and writes (first, last, set unions of text and of lists, computed keys and values and each step of their expressions) before it makes it, so it fails with an out-of-memory error where it ended the process.
- Make a lazy group-by under the hard limit write its groups to disk when the room left cannot merge them, where it failed with an out-of-memory error.
- Make a lazy `group_by_dynamic` that does not fit under the hard limit as one frame stream with only its open windows, where it ended the process.
- Make a group-by with quantiles, sketches, sets, sorted lists, distinct counts or top values under the hard limit write its groups to disk or fail with an out-of-memory error, where it could end the process.
- Make an eager `group_by_dynamic` with gaps or null times admit its window pairs and the values it copies under the hard limit, so it fails with an out-of-memory error where it ended the process.
- Make a lazy group-by under the hard limit admit the groups it finishes, the spilled parts it reads back and each fold of its morsels at a new group a row and each merge of its partial states, with a growing sketch at its full size, and split a part or a morsel further when the room is short, where it could end the process.
- Make a streamed lazy filter under the hard limit admit the rows it keeps before it copies them, so it fails with an out-of-memory error where it could end the process.
- Make a streamed lazy filter under the hard limit ask room only for the rows it keeps and pull fewer morsels at once, so a group-by after it folds under a far lower limit.
- Make a lazy `is_duplicated` or `is_unique` under the hard limit sort its rows on disk when the room cannot count them, where it failed with an out-of-memory error.
- Make an external sort, a lazy pivot, a spill write and a UDAF that reads text from a dictionary admit their copies under the hard limit, so they fail with an out-of-memory error where they could end the process.
- Make a group-by under the hard limit count a full quantile sketch a group, the Float64 copy of a Decimal value and the slices of struct and list columns before it makes them, where it could end the process.
- Make reservations under the hard limit leave room for a page span per thread heap, so many threads cannot pass the limit together.
- Make a lazy plan under the hard limit keep a dictionary or view column of a morsel as it is when the room cannot hold its flat copy, where it could end the process.
- Make a lazy filter, a lazy pivot, a spill write and a group-by that keeps whole columns count the child index of a list or struct column under the hard limit, so they fail with an out-of-memory error where they could end the process.
- Make a slice under the hard limit count the bit-packed values and the null bitmap that it copies.
- Make a lazy `is_duplicated` or `is_unique` that sorts on disk free its counts and move its rows to disk first, so its sorts get the room.
- Make an external sort under the hard limit keep the room it asked for its merge until the merge ends.
- Make a group-by in row order count its full range table and states under the hard limit.
- Make a join of list columns whose items are text views keep the views, where it copied the text once for each view.
- Make `Series::strings` write each value once into the new column, with no buffer before it.
- Fix first and last of a LargeString or LargeBinary column giving a String column.
- Make the sum, difference or product of two filtered Int64 or Float64 columns read the kept rows once, with no copy of either column first.
- Make `Series` and `DataFrame` arithmetic take numpy's result type, such as Int8 for `int8 // 3`, Int16 for an Int8 and a UInt8 column, Float32 for a Float32 and an Int16 column and Float16 for Float16 arithmetic, where it widened to Int64, Float64 or Float32.
  An int outside a narrow integer column's range raises `OverflowError`, and an integer to a negative integer power raises `ValueError`, as in numpy, where they wrapped or gave a missing value.
- Make an expression refuse an int literal outside a narrow integer column, such as `col("u8") + -1`, where it wrapped.
- Take part in arithmetic with a bool column or a bool scalar, such as `s + True` or `5 - bool_series`, as numpy, where it raised `TypeError`.
- Make expression arithmetic in `DataFrame.eval`, `with_columns` and lazy plans take numpy's result type, such as Int16 for an Int8 and an Int16 column and Float64 for a UInt64 and an Int64 column, where it gave Int64 and could wrap.
- Take part in a `DataFrame` arithmetic op with a Float16 column, which the op left out.
- Take column buffers from the library heap, not the C library, so a lazy `filter` then `group_by` on glibc keeps no more memory at its peak than the eager steps, and the memory hard limit covers column buffers.
- Hold `string` and `binary` text that `from_arrow` reads as 16-byte views into the Arrow buffers, as polars does, so a filter, take or sort moves one view a row and copies no text.
  `to_arrow` still gives `string` or `binary`, and `large_string` stays as it is.
- Make a join whose left rows each meet at most one right row share the left columns when every row stays, and filter them by a mask when some leave, in place of a gather of every left column.
- Read flat text group keys of up to 16 bytes as two whole words when they sit inside the byte buffer, in place of two copies of their length.
- Reduce a whole flat column with no keys (sum, mean, var, std, min and max of floats and integers) in one parallel pass, in place of the per-row aggregate state, so lazy `sum` and `std` run as fast as the eager ones. A float sum, mean, var or std adds in a fixed pairwise order and can differ in its last bits.
- Count the distinct values of a whole integer or text column with no keys exactly, as `nunique` does, when there are fewer than the sketch keeps; the sketch is exact there too.
- Join the windows of a lazy expression that each give flat text into one flat column, one task per window, in place of 16-byte views built row by row on one thread; the joined column exports as `string`, as a one-window result does.
- Write the windows of a lazy expression with a fixed-width result into one column as each window finishes, in place of keeping every window part and copying them together; the parts no longer all live at once, so Linux reuses their pages instead of faulting them in again on each call.
- Copy the fixed-width parts of a concat by ranges of output rows, so one long part, such as the kept rows of a lazy `shift`, copies on many threads.
- Push the source projection of a lazy plan past `with_column`, so a filter and a group-by after it read only the columns the plan uses, in place of every column of the frame.
- Find the first row of each key of `drop_duplicates` and `unique` over up to four flat integer columns with small value ranges in a table per row chunk, in place of a group id for every row.
- Run the group-wise `cumsum`, `cumprod`, `cummax`, `cummin`, `diff` and `ffill` of a long frame in parallel.
  A float `cumsum` and `cumprod` keep the row loop, so their bits do not change.
- Run column arithmetic of a long column in parallel, and convert an `Int64` or `Int32` column that meets a float block by block in the output, so `col * 1e-6` or `col / 1e6` makes no float copy first.
- Keep a freed column buffer whose page heap run is larger than 1 MiB and smaller than 128 MiB backed in the page heap for the next op of its size, up to 256 MiB in all or a quarter of a job's memory budget, so an op on a long column does not fault its pages in again.
- Refuse a memory reservation or a fallible block that would take the heap past the hard limit less an eighth of it, at most 64 MiB, and give idle cached runs back before a block is refused at the limit, so work that reserves its memory first fails with an out-of-memory error, not an abort.
- Filter a frame's flat 4- and 8-byte columns straight from the mask bits, and find the kept positions once for all columns and the index.
- Compute an exact group `quantile` and `median` of a long frame from one buffer of values grouped by key, with a selection in place of a sort, in parallel, and number small-range integer and short text keys without a hash of each row in `drop_duplicates`, `unique`, `nunique` and the group transforms.
- Run string and math ops on a dictionary column once per distinct value and keep the codes, make `null_count` count null dictionary entries, and make `group_by` read a null dictionary entry as the null key, as the flat column does.
- Make `DataFrame.eval` and `DataFrame.query` answer as pandas `eval` on the nullable dtypes `Int64`, `string` and `boolean`.
  A comparison of a null text cell with another column now gives null, `"v" in s` tests `s.isin(["v"])` and not a substring, a `None` in an `isin` list matches the null rows of a text column only, and `== None`, a text column against a number and a Bool against a number now give an answer where they raised.
  `mask` now replaces a row whose condition is null, `where` and `mask` work on a text column, a missing fill value keeps the null, and an order compare of text with a number raises.
  An `in` list with a missing value or a Bool variable gives the answer of `isin`, where pandas 3 gives another.
  `+` joins two text values, `+True` and `-True` are 1 and -1, and a LargeString column answers as a String column.
- Make `DataFrame.query(expr)` take the pandas syntax of `DataFrame.eval` and keep the rows of `df[df.eval(expr)]`.
  Pass a duql predicate as `query(duql=...)`, which replaces the `dsl=` keyword and the positional duql text.
  A positional `not in` now keeps the null rows, as pandas does, where duql drops them.
- Make `DataFrame.memory_usage` return a Series of bytes labelled by column, with an `"Index"` row unless `index=False`, as pandas.
- Make `bool(series)` raise `ValueError`, as pandas does, and make `Series.items()` and `keys()` give the row labels.
- Rename `TranspileError` to `DFTUtilsTranspileError`, a `DFTUtilsValueError` in `dftracer.utils.errors`.
- Make `isin` take floats, bools, an empty list and integers above the int64 range, and compare integers with integers or floats exactly, as pandas does, so a float needle `2.0**53` does not match the integer `2**53 + 1`.
- Change the index, cache and store formats, so each index made by an earlier version is built again on first use.
  Every string is hashed with XXH3-64 and every value in a bloom filter or posting list is hashed by its type, so `args.size == 42` finds a column of `42.0`.
  A zone map keeps typed bounds and counts nulls and NaNs.
  Every index build now includes the aggregation tier with one standard config of 1 s windows, and `require_aggregation` and `comparison_index_config()` are gone.
  The index keeps every number field of a chunk as an exact column, keeps counters, system samples and pre-aggregated records in the aggregation partials and stores index extents on 8-byte boundaries.
  Genesis run ids change.
- Build the index on the new key-value store and remove RocksDB.
  The environment variables `DFTRACER_UTILS_INDEX_BACKEND`, `DFTRACER_UTILS_ROCKSDB_CACHE` and `DFTRACER_UTILS_ROCKSDB_MAX_OPEN_FILES` and the CMake settings `DFTRACER_UTILS_ROCKSDB_VERSION` and `DFTRACER_UTILS_ROCKSDB_PREFIX` are gone.
- Keep the query caches and materialized views inside the index root, in `.dftindex/rollups/`, `.dftindex/lookups/` and `.dftindex/views/`.
  Delete a `.dftindex-cache` folder next to the traces.
- Make index builds read each gzip trace once, use bounded memory and keep every core busy.
  Set `DFTRACER_UTILS_INDEX_RANGE_BYTES` to change the size of the range that each worker takes.
  A member that cannot be read now loses only its own bytes and the build goes on with a warning.
- Grow the index in place when a trace grows by whole gzip members, so a refresh costs only the new members.
- List only `*.gz` files when a tool, an indexer or a viewer discovers the traces in a folder, and gzip plain `.pfw`, `.jsonl` and `.ndjson` files first with `dftracer_pgzip`.
  The Python constant `TRACE_FILE_PATTERNS` is now `INPUT_FILE_PATTERNS`.
  The tools read the trace files in all subfolders of a folder input and skip folders that hold index data or split output.
- Regroup the Python API so that each public name has one import path.
  Import `TraceViewer` from `dftracer.utils.trace`, `Indexer` from `dftracer.utils.index`, `Runtime` from `dftracer.utils.runtime`, the `DFTUtils*Error` classes from `dftracer.utils.errors` and `Store` from `dftracer.utils.store`.
  Modules that hold no public names are now private, `dftracer.utils.columnar` is gone and each public module lists its API in `__all__`.
  The old top-level names and module paths are gone.
- Name the index location `index_dir` in Python, C++ and C, and in the JSON of `dftracer_stats`.
  The old spellings are gone.
- Make `TraceViewer` and `Indexer` take every input form through one expansion.
  An input is a file, a directory, a glob with `*`, `?`, `[...]` or `**`, or a list that mixes them, and each file is read once.
  A directory inside a list no longer raises `ValueError`, and `Indexer` now scans a directory recursively.
  A glob with no match is no files, and a missing path with no wildcard raises `DFTUtilsNotFoundError`.
- Change `Indexer` to `Indexer(files, ...)` with `ensure()`, `build(force=False)` and `status()`, which return an `IndexStatus`.
  The `directory` and `force_rebuild` arguments and the `resolve` and `ensure_indexed` methods are gone.
- Rename `collect_typed` and `typed` to `collect_index_records` and `index_records`, which return an `IndexRecords`, and rename the `dftracer_view` flag `--collect-typed` to `--index-records`.
  Rename the `morsel_rows` parameter of `LazyFrame.collect` and `LazyFrame.stream` to `batch_size`.
- Make the polars names canonical on `Series`, `Expr`, `DataFrame`, `LazyFrame` and the group-by classes, and build every pandas spelling from one alias table.
  `sort` puts nulls first as polars does, and `sort_values` keeps the pandas `na_position="last"` default.
  `Series.unique` keeps a null as one value, and `Expr.str` methods take the keywords of `Series.str`.
- Make the native `Series`, `DataFrame`, `LazyFrame` and `TraceViewer` the public classes, so a call runs the native method with no Python wrapper.
  `Series` cannot be subclassed from user code, and `TraceViewer` no longer subclasses `LazyFrame`.
- Raise a typed `DFTUtils*Error` from native calls by error code, and raise `DFTUtilsValueError` when a method meets a column of a type it does not take.
  An unknown column is a `DFTUtilsNotFoundError`, which is also a `KeyError`.
- Release the GIL around every `Series` kernel and every eager `DataFrame` op on 16384 or more rows.
- Count NaN as missing in the pandas names `isna`, `notna`, `fillna`, `dropna` and `hasnans` on float columns.
  The Polars names keep NaN as a value.
- Evaluate every item of `DataFrame.select` against the input frame, and refuse a text fill on a number column in `fillna` and `fill_null`.
- Key float group-by, `unique`, `value_counts`, join, `isin` and `mode` values as pandas and Polars do, so -0.0 is 0.0 and every NaN is one value.
- Give the pandas names the pandas result shapes.
  A row-selecting op on a frame with no index, such as `dropna`, `sort_values`, `tail` and `query`, keeps the original positions as an Int64 index.
  The Polars names and `LazyFrame` stay positional.
- Change the shape of the pandas `groupby` and `value_counts` results.
  `value_counts` returns a Series of counts labelled by the distinct values, `groupby(...).size()` returns a Series under the keys, and `nlargest`, `nsmallest`, `take` and `apply` lead with the group keys, as pandas 3.
  A row with a null or NaN key stays null in `transform`, `cumcount`, `rank` and `shift`, and `DataFrame.groupby` sorts by the keys with nulls last unless `sort=False` ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Make `to_pandas()` give the nullable dtypes for integer, bool and string columns that hold nulls, and `category` for a dictionary column.
  Make `to_polars()` give `Categorical` for a dictionary column, and read a pandas `RangeIndex` that does not start at 0 or has a step as row labels.
- Replace `jit.config(jit.i64)` with a dataclass config read as `self.config.<field>`, and declare a `jit.record` as monoid values.
- Key the PID queries of `Indexer` and `dask.assign_files_by_pid` by trace path, because a file id means nothing to a caller.
  `Index.find_stale_files()` reads one snapshot and no longer returns the `format_outdated` key.
- Build each `distributed_index` file on one worker, and merge the shards of the workers by moving their data files.
  Shard sets now live in `.dftindex/shards/` with `.dftindex/shards.json`.
- Take the inputs of every command line tool as positional paths, with files and folders mixed, and remove `-d`/`--directory` and `--files`.
  `dftracer_index`, `dftracer_split`, `dftracer_gen_dlio_config` and `dftracer_server` take one folder and no files.
- Use the same flags in every tool.
  Use `-f`/`--force`, `-o`/`--output` and `-q`/`--query`, and choose the `dftracer_info` report with `--report summary|detailed`.
  Byte size flags such as `--chunk-size` and `--read-batch-size` need a unit such as `4MB`.
  The tools use a new option parser, so `--help` and parse errors look different.
- Make a tool that fails print `Error: <message>` and exit with 1, with the error of the failed step.
  `dftracer_split` and `dftracer_gen_fake_trace` stop the other jobs at the first failure, and `--watchdog-task-timeout` covers the whole run.
- Make `dftracer_split` split traces without an index.
  It writes chunk files named `<app>-<group>_chunk<k>.pfw.gz` that end at the gzip member end nearest to `--chunk-size`, and `--memory-budget` bounds its writers.
- Replay the input files of `dftracer_replay` in parallel, one file at a time per executor thread.
  Replay sampling with a fixed seed now picks the same events on every platform and a different set than older versions did.
- Make `dftracer_stats`, `dftracer_info` and `dftracer_event_count` read a fresh index first, so they run faster, use less memory and write nothing.
  `dftracer_event_count` no longer takes `--checkpoint-size`.
- Keep the viz summary and viz responses of `dftracer_server` in the index store of each trace folder.
  `DFTRACER_UTILS_VIZ_RESULT_STORE_BYTES` bounds the responses of one folder to 64 MiB by default.
  The server answers 400 for a bad query and 500 for I/O and internal errors.
- Rename the environment variables, CMake options and macros that began with `DFTRACER_` to begin with `DFTRACER_UTILS_`.
  Set `DFTRACER_UTILS_CACHE_MAX_BYTES`, `DFTRACER_UTILS_DUQL_PATH`, `DFTRACER_UTILS_SCHEMA_PATH`, `DFTRACER_UTILS_INDEX_STAGE`, `DFTRACER_UTILS_INDEX_SCRATCH`, `DFTRACER_UTILS_INDEX_SIZE_FACTOR`, `DFTRACER_UTILS_JIT_CACHE`, `DFTRACER_UTILS_PLUGIN_INCLUDE` and `-DDFTRACER_UTILS_USE_ZLIB_NG`.
- Run the whole process on one runtime that `configure_default_runtime()`, `Runtime(threads=...)` and `dftu_runtime_new()` grow or shrink in place.
  A blocking `get()` from a thread that is not a worker now runs the task on that runtime, so the row order of a result with no sort is not fixed.
- Count the usable CPUs as the smallest of the machine CPUs, the affinity mask and the cgroup CPU quota, and keep the default thread counts within the cgroup `pids.max`.
- End the process with a message when memory runs out or an allocation would pass `DFTRACER_UTILS_MEM_HARD_LIMIT`, in place of `std::bad_alloc` or `MemoryError`.
  Lower the default of `DFTRACER_UTILS_MEM_DECAY_MS` from 1000 to 200 and give memory back to the system sooner.
- Give each executor worker its own io_uring ring for positional reads and writes, `close` and `fsync`.
  The backend needs Linux 5.6 or later and otherwise uses the thread pool.
- Split the C++ libraries and rename them.
  Add `memory`, `dstd`, `common`, `coro`, `runtime`, `comm`, `store`, `yaml`, `fileio`, `arrow`, `trace`, `plugins` and `domains`, each with a pkg-config file and a `find_package` name.
  Rename `libdftracer_utils_io` to `fileio`, `utilities` to `domains` and `core` to `runtime`, and move the headers and namespaces with them.
  A program that links the `dftracer_utils` target needs no change.
  Shared libraries take their SONAME from the `abi` line and their version from the `api` line of `VERSION`, and Linux shared libraries link with `-z defs`.
- Install only our own `include/` tree, and stop installing internal headers, the `trace/trace.h` umbrella and the `core/core.h` header.
  Include the headers you use, and use `Query::matches` to filter a raw event.
- Move Arrow conversion and IPC to the arrow library, which the Python module links.
  Use `arrow::to_arrow`, `arrow::series_from_arrow`, `arrow::dataframe_from_arrow`, `arrow::Writer` and `arrow::Reader`.
- Return a `dstd::Result` in place of raising from the C++ APIs of the runtime, store, json, duql, fileio, trace, dataframe and tool libraries.
  This covers `LazyFrame::collect`, `Indexer`, `View` terminals, `Source::scan`, `Runtime::block_on` and `TaskHandle::get`, and a builder keeps its first error.
  The libraries are built without exceptions, a misuse of a coroutine API ends the process, and Python keeps its exception types.
- Make the coroutine library throw and catch nothing.
  A task ends with `co_await coro::fail_with(error)`, a cancelled task ends at its wait, and `when_any` cancels and waits for its losers.
  A `coro::Scope` stops its children when one fails, and executor shutdown wakes every waiting coroutine with a cancelled error.
  Use `coro::Scope` or `coro::with_scope` in place of `CoroScope`, and `Runtime::block_on` in place of `Runtime::run_blocking`.
- Require a capacity of at least 1 for `coro::Channel` and add `coro::UnboundedChannel`, so `dftracer_replay --channel-capacity 0` is now an error.
- Rename the C API headers `abi.h` to `c_api.h` in `common`, `dataframe`, `duql`, `runtime`, `store`, `trace/index` and `trace/views`.
  The store and index C functions now return a `dftu_status`, give results through out-parameters and take a caller-owned `dftu_error`.
- Redesign the plugin C ABI around a status and a call context.
  Every callback takes a host-owned `dftu_ctx*` first and returns a `dftu_status`, every table starts with `struct_size`, and a plugin defines a `dftracer_plugin_info` record with `DFTU_PLUGIN_INFO` that the loader reads before it runs plugin code.
  The loader accepts an ABI version with the same major and a minor no greater than its own, and a plugin built before an optional trailing field loads unchanged.
  The plugin ABI header hash is gone, and the shape of the ABI is recorded in `cmake/plugin_abi_manifest.txt`.
- Make the C++ plugin SDK typed and free of exceptions.
  A call that can fail returns a `dstd::Result`, a plugin names no `dftu_*` type outside its entry point, and `DFTU_PLUGIN(name, version, ...)` writes the entry point.
  A plugin that declares a config key with an empty name fails to load.
- Replace `dftu.svc.coro` and `dftu.svc.compose` with `dftu.svc.task`, and replace `dftu.svc.writer` with `dftu.svc.fileio`.
  Run a task with the host service `run` in place of `dftu_task_run`.
- Keep a plugin library loaded while a node, provider, index extension, op or column from it is alive.
- Make a plan node of a plugin run on a plan with undeclared columns, with those columns dropped, where it was refused before.
- Pick the best vector instructions of the CPU at run time for the string length, case and UTF-8 kernels, and build a second set of string-match kernels with padding for CPUs with the Intel JCC erratum.
  Set `DFTRACER_UTILS_JCC_KERNELS` to `plain`, `jcc` or `auto`.
- Build zstd 1.5.7 from source with hidden symbols and bundle zlib-ng with hidden symbols, so a program that also loads the system zstd or zlib no longer binds to ours.
  Link Vectorscan only into the duql library.
- Make `DaskFrame.shuffle` and `DaskFrame.to_frame` keep the pieces of each partition as chunked columns, so a shuffle holds the input and one copy of its rows, not two.
- Send the frames of `DaskFrame.from_frames` and of a broadcast `DaskFrame.join` straight to the workers, so the client no longer holds a second copy for the scheduler.
- Pickle a `DataFrame` with protocol 5 as out-of-band column buffers, so Dask and other protocol 5 users send its columns with no copy and the receiver reads them in place.
- Make `DataFrame.from_pandas` convert the row index once, not once per column, so a frame with a `MultiIndex` imports much faster and with far less memory.
- Format the rows of `write_table` and the trace sinks on all runtime threads, in slices sized so the threads finish together.
- Escape JSON strings a run of plain bytes at a time.
- Read a table file in parts on all runtime threads at any size, so a read holds about one part of text and its compressed bytes, not the whole file.
  A table read in more than one part gives chunked columns, and a gzip member whose start is not marked no longer sends the rest of the file to one thread.
- Make `to_pandas` of a table frame build the row index in place and convert chunked columns one chunk at a time, so it holds about half the memory it did.
- Build the string and integer levels of a table's `MultiIndex` from the column dictionaries in `to_pandas`, so no Python object is made per row.
- Make `DataFrame.from_pandas` borrow the values of a nullable pandas column (`Int64`, `Float64`, `boolean`) in place of copying them.
- Make `group_by` with an 8, 16 or 32-bit integer key or value column take the fast fold, so it keeps about one word per group for each aggregate in place of a full statistics record.
- Make `DataFrame.from_dict` and the `DataFrame` constructor import the row labels of pandas columns that share one index once, and a `MultiIndex` level through its codes, in place of once per column.
- Make a group-by aggregate of a computed value, such as `col("x").where(col("c") == 1, float("nan")).sum()`, compute it one window of rows at a time, so the value is never held as a full column.
- Read YAML with our own reader in place of rapidyaml and yaml-cpp.
  A mapping with a duplicate key is now an error, and anchors, aliases, tags, complex keys, directives and null keys are refused with an error that names the feature.
- Convert between native columns and pandas, NumPy and polars with native code only.
  `to_pandas`, `from_pandas`, table files, `loc`, `reindex`, `where`, `unnest` and the dask viewer run no pyarrow kernel, and the pandas and table paths work without pyarrow.
  `to_pandas(arrow=True)` builds each column on the native buffers, and `from_polars` reads polars through the Arrow C stream with no copy.
- Make `Series.from_list` and `Series(data, dtype=...)` take any dtype spelling that `cast` takes, and NumPy scalars and arrays natively.
  A pyarrow type other than an integer, float, bool, string, binary, `date32`, timestamp or duration type now raises `TypeError`.
  A value that the integer dtype cannot hold now raises `OverflowError` in place of wrapping.
- Make `loc` writes and lookups build values in the full column type, so a decimal, time, `date64` or nested column keeps its type.
- Make `Series.from_numpy` raise `TypeError` for an array it cannot import, in place of trying pyarrow.
- Take and return `dstd::Path` and `dstd::PathView` for every filesystem path of the C++ library, in place of `dstd::String` and `dstd::StringView`.
  A path now joins with the host separator and no caller needs a string cast.
  Store keys, logical index paths, dotted JSON paths, URLs and globs stay text, and the C ABI and the Python API still take `const char*` and `str` or `os.PathLike`.

### Added

- Add `DFTRACER_UTILS_STORE_SINGLE_WRITER=1`, which lets a store on a file system without advisory locks publish when only one process writes it.
- Add typed null literals: `lit(None)` in `when(...).then(...).otherwise(...)` and `if_else` takes the type of the other arm, and `lit(None).cast(dtype)` is a null of that type.
- Accept computed values in a lazy `group_by(...).agg(...)`, such as `(col("a") * col("b")).sum()`.
- Add the C++ plan steps `defer_frame` and `LazyFrame::to_front(names)`, and `Source::has_columns`.
- Add signed provenance to each file on PyPI and in the GitHub releases, which `gh attestation verify` checks.
- Add `dftracer_plugin check` to the command that pip installs, which had only `new`, `build`, `ops` and `cflags`.
- Add a `NoSpace` error condition for a full disk or an exceeded quota, the `ErrorCode::NoSpace` code that maps to it, and `DFTU_E_NO_SPACE` for the C API and plugins.
- Add temporary files and folders, buffered reads and writes, vectored writes and file space controls to dstd.
- Add `dftu_series_new_string_uninit`, which makes a String or Binary column whose offsets and bytes the caller writes in place.
- Add `@f(...)` calls of a Python function to `DataFrame.eval` and `query`, as pandas `eval` runs them: each argument is a constant, a variable or the Series of its text, and the function gives a Series or a scalar.
- Make `DataFrame.eval` and `query` call a function that gives a 1-D NumPy array, a module function such as `@np.sqrt(x)`, and a bare `f(...)` or `np.sqrt(...)` of a function or a module in `local_dict`, as the `@` form.
  `abs`, `min`, `max`, `int`, `float`, `len`, `round` and `math` keep their engine forms.
- Add every one-argument `math` function, such as `math.log1p`, `math.sin` and `math.erf`, to `DataFrame.eval`, `query` and the source tier of `apply`.
- Add `n` to `str.split(...).str[i]` and `str.rsplit(...).str[i]` in `DataFrame.eval` and `query`, and take an `rsplit` separator that overlaps itself, such as `"##"`.
- Fold a number constant `in` a list, such as `x > 1 and 1 in [1, 2]`, and a compare of two number or Bool constants or an order of two strings, such as `"a" < "b"`, in `DataFrame.eval` and `query`, and read `s in @v` with a string `v` as `s.isin([v])`, as pandas.
  A string constant `in` a constant and `==` of two string constants raise, as pandas gives an answer that depends on the container.
- Run a NumPy ufunc in `DataFrame.eval` and `query`, such as `@np.equal(x, 3)`, on the exact values, with null where an argument is null and pandas' known values (`x ** 0` is 1, `True | NA` is True), and raise where pandas and NumPy give different answers, such as a bitwise ufunc of a Bool and a number, an integer `floor_divide` by a column with a zero or a keyword argument.
- Add per-element counts to `Series.repeat`, as `np.repeat(values, counts)` takes.
- Add a cast of a value column to a `list<T>` type, which gives one-value lists, and `list<T>` names for every scalar item type (`large_string`, `large_binary`, `float16`, dates, times, `timestamp[unit, tz=zone]`, `duration[unit]`, `decimal128`).
- Make `Series.where` and `mask` take an arm of empty lists of another item type.
- Make `DType.FLOAT16.is_float` true.
- Add `native=True` to `DaskTraceViewer.index_record_futures`, which gives the records as native frames.
- Write and read table list columns of `float16`, dates, timestamps and `decimal128(precision, scale)` items, with their item type in `elem_dtype`.
- Add `isin`, `str.split(sep).str[i]`, `True` and `False` and `@name` variables to `DataFrame.eval` and `DataFrame.query`, with the pandas `local_dict=` and `global_dict=` keywords.
- Add `abs(series)`, `+` on string Series, `Series(data, index=...)`, `Series.map` with a mapping, `cut(labels=..., include_lowest=...)` and `drop(errors="ignore")`.
  `Series(series, index=...)` looks the values up by the new labels and `Series.map` matches a key only when it equals the value exactly, as pandas does.
- Add exact `nunique` and `median` to the pandas `agg` forms, such as `agg(n=("v", "nunique"))`.
  A lazy group-by refuses `nunique`, because a streaming group-by has no exact distinct count.
- Add List columns to `write_table`, which stores each cell as a JSON array and keeps the item type of a list of integers, floats, bools or strings.
  A native read gives a List column with that item type, such as an Int32 child for `int32`, and `Series(..., dtype="list<int32>")` and `astype("list<T>")` build such a column with no pyarrow.
  A list field with no item type reads as JSON text.
- Add `dftracer.utils.formats.json` and `dftracer.utils.formats.yaml`, which read and write JSON and YAML files with the native parsers.
  `read_records` reads a large file in batches of bounded memory, a `Value` reads the parsed text with no copy, `Value.mutable()` edits a record and `Writer` writes plain or gzip files.
- Add a native row index to `DataFrame` and a native row label to `Series`, with pandas behavior.
  Label lookup, `reindex`, `align`, `loc`, `xs`, `droplevel`, `swaplevel`, `reorder_levels`, `sort_index(level=)`, `stack` and `unstack` use the labels.
  Arithmetic between two Series aligns on the labels, and Arrow IPC and the C stream interface carry the index names in the schema metadata key `dftracer.utils.index`.
- Add pandas time series on the row index, such as `resample`, `asfreq`, `at_time`, `between_time`, `tz_localize` and `tz_convert`.
  Calendar kernels of a zone-aware Timestamp column read the wall time of its zone, `tz_localize` takes `ambiguous` and `nonexistent`, and an unknown zone is an error.
- Add many Polars and pandas methods to `Series`, `Expr`, `DataFrame` and `LazyFrame`.
  This includes `fill_nan`, `drop_nans`, elementwise math such as `sin`, `cbrt` and `erf`, the bitwise methods and reductions, `log1p`, `expm1`, `pow`, `floordiv`, `mod`, the `str`, `dt` and `list` namespace methods, `dt.as_unit`, `dt.date`, `dt.time`, `SeriesGroupBy.nlargest` and `DataFrame.join` on the row index.
  A `nulls_last` argument on sort, `maintain_order` on `Series.unique`, `Series.duplicated`, `Series.round(decimals)` and `DataFrame.pivot_table` on several keys are new too ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Add the aggregates `Quantile` (exact), `ArgMaxPos`, `ArgMinPos`, `SkewUnbiased`, `KurtUnbiased`, `BitwiseAnd`, `BitwiseOr` and `BitwiseXor`.
  `Expr.quantile`, `percentile` and `median` are now exact, and `Expr.approx_quantile` is the DDSketch estimate.
- Add `Series.name`, kept through pandas and Polars conversions and pickle, and `DataFrame` repr and HTML output in the pandas layout ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Add `str.isascii`, `encode`, `decode`, `extractall`, `normalize`, `translate` and `wrap`, `col(...).duplicated(keep=)` and `col(...).sketch_quantile(q)` ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Add `dftracer.utils.concat(plans)`, `dftracer.utils.trace.discover_trace_files` and `DaskTraceViewer.index_record_futures`.
- Add `dftracer.utils.runtime.memory_budget_advice`, `worker_share` and `apply_worker_share`, so several worker processes on one host split its cores and memory budget.
- Add typed table files in the `dftu.table` format, with `table: 1.0` in `VERSION`.
  `LazyFrame.sink_trace`, `sink_table`, `DataFrame.write_trace` and `write_table` write a plan as DFTracer files, and `TraceViewer` reads tables, folders of parts and lists of them.
  A write stages its output, renames it into place and indexes it while it writes, `partition_by` writes Hive partitions, and `mode="error"` or `"overwrite"` picks what happens to an existing target.
  The generic `sink(path, *, format=...)` is for plugin formats only, and `DataFrame.from_pandas` carries the table header of its dtypes.
- Add the duql sinks `sink trace` and `sink table`, the builder methods `Pipe.sink_trace` and `Pipe.sink_table`, a `call` stage that runs a plan node, and the prefix `explain analyze`.
- Add `dftracer.utils.trace.TraceWriter`, which writes DFTracer records to a multi-member gzip or plain file.
- Add `Indexer(summaries=...)` to choose the summaries of single paths, `Index.summaries(file)` to list what an index stores and `dftracer.utils.index.hash_value`.
- Add `trace::views::LiveView` and the Python `LiveTraceViewer`, which follow gzip traces that are still being written, with `new_rows()` and `follow()`.
- Add `Indexer.build_async()` and `LazyFrame.collect_async()`, which return a `TaskHandle` that works with `asyncio`.
- Add `@dft.udf` to register a Python function as a scalar UDF, either compiled to native code from typed Python or called once per batch with numpy views.
  Add `with dft.udf.scope():` and `Udf.close()` to end its registration, and release the GIL around `group_by(...).agg(...)`.
- Add `@jit.plugin` features.
  They are a dataclass config, plain-container scan state, `jit.Store`, conditions, `@jit.each_batch`, exceptions such as `jit.Fatal`, `async def` tasks, `jit.open`, `jit.json` and `jit.yaml`, and channels, latest values and phase results.
  Every compile error names `<file>:<line>:<col>`, and the Python package passes `mypy --strict`.
- Add the library `libdftracer_utils_comm`, a `Communicator` with groups, collectives, channels and bulk transfer over `Local` or `Mpi` backends.
  `--comm local|mpi|auto` and `DFTRACER_UTILS_COMM` pick the backend in `dftracer_view`, `dftracer_genesis_gen_dist` and `dftracer_replay`, and the same binary runs under any MPI or PMIx launcher or with none.
  The MPI backend loads at run time from `libdftracer_utils_comm_mpi`, built with `-DDFTRACER_UTILS_ENABLE_MPI=ON`, so the tools no longer link MPI.
  `DFTRACER_UTILS_COMM_TRACE` writes a DFTracer file of the calls of each rank.
- Add a public key-value store API in C++, C and Python (`dftracer.utils.store.Store`), with batches, snapshots, shared namespaces and `Store::pack`.
- Add `dftracer_plugin new` and `dftracer_plugin check`, plugin golden tests and example plugins of every kind.
  `dftracer_plugin new <kind> <name>` writes a standalone CMake project, and `dftracer_plugin check <lib>` loads a plugin and runs its golden tests.
- Load plugins for the whole process from `DFTRACER_UTILS_PLUGINS`, and pick every reader with one content probe.
  `format=` of `scan_file`, `TraceViewer` and `Indexer` and `--format` of `dftracer_index`, `dftracer_view` and `dftracer_run` force a reader by name.
  `dftracer.utils.plugins.load_plugin(path)` returns a handle that unloads the plugin on close.
- Add plugin file formats, output sinks, scalar UDFs, user-defined aggregates that also run as window functions, plan nodes with a `plan` hook, index extensions on typed columns, and `explain` hooks.
  The index of a file format records its chunks, and `LazyFrame::scan_file` skips the chunks that the index rules out.
- Add the plugin services `dftu.svc.ports`, `dftu.svc.store`, `dftu.svc.memory`, `dftu.svc.json`, `dftu.svc.yaml`, `dftu.svc.fs`, `dftu.svc.fileio` and 26 more calls in `dftu.svc.io`.
  Set `DFTRACER_UTILS_PLUGIN_CHECK=1` to make the host validate every frame that a plugin returns.
- Add a zero-copy frame builder and typed column and frame views to the C++ plugin SDK, and the Arrow buffer getters and borrowed constructors of the dataframe C ABI.
- Add the memory manager of `libdftracer_utils_memory` with pools, reservations, reclaimers and the memory budget.
  `DFTRACER_UTILS_MEM_BUDGET`, `DFTRACER_UTILS_MEM_HARD_LIMIT`, `DFTRACER_UTILS_MEM_LIMIT_HEADROOM` and `DFTRACER_UTILS_MEM_SPILL_HEADROOM` set its limits.
  `DFTRACER_UTILS_MEMORY_BACKEND` picks `page_heap` or `system`, `DFTRACER_UTILS_MEMORY_DEBUG=1` finds heap misuse, `DFTRACER_UTILS_MEMORY_EXIT_CHECK=1` fails a run that leaks and `DFTRACER_UTILS_MEMORY_REPORT` prints the allocator peaks at exit.
  The page heap uses transparent huge pages for blocks of 2 MiB and more on Linux, and spilled bytes count toward the budget when the spill directory is on tmpfs.
- Add `DFTRACER_UTILS_IO_BACKEND` to force the I/O backend and `DFTRACER_UTILS_IO_URING_SQPOLL_IDLE_MS` to run io_uring with a kernel polling thread.
  Add async operations for the file system, sockets, futexes and epoll in `runtime::io`, a public `IoBackend` and a public `FileSystem` that takes a store for a path scheme such as `s3://`.
- Add `DFTRACER_UTILS_STORE_DIRECT_READS` to read the closed files of an index store past the page cache, off by default.
  Add `DFTRACER_UTILS_INDEX_STORE_REFRESH_MS` to set how soon a process sees the files that other processes wrote to an index.
- Add `--shard i/N` and progress output to `dftracer_genesis_gen_dist`, and split its groups between MPI ranks by default in a build with `DFTRACER_UTILS_ENABLE_MPI=ON` ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Add `concat` and `unpivot` of `large_list`, `fixed_size_list` and `map` columns, such as a column read from several Parquet row groups.
- Keep a nested column of several Arrow batches as chunks on import, with no copy, in place of joining it.
- Add casts between `string` and `large_string`, and between `binary` and `large_binary`, that keep the bytes and rewrite only the offsets.
- Add `Series.fmax` and `Series.fmin`, the row-wise larger or smaller value where a missing value loses, as `numpy.fmax` and `numpy.fmin`.
  A numpy scalar keeps its dtype in the result type, and a Python integer out of the column range raises `OverflowError`, as in numpy.
- Add `n` to `str.split` and `str.rsplit`, on a Series and in an expression, as pandas, where `rsplit` takes the splits from the end.

### Removed

- Remove `dftracer.utils.dfanalyzer`, which moves to the DFAnalyzer project, with `DaskTraceViewer.collect_typed_ipc_futures`, `dftracer.utils.arrow` and `dftracer.utils.index.open_readonly_indexer`.
- Remove `ColumnExpr`, `Field`, `TraceViewer.query`, `explain_query`, `TraceViewer.limit`, `DaskTraceViewer.limit`, `DaskTraceViewer.query`, `TraceViewer.export_trace`, `TraceViewer.sink_json`, the native `Series.cast(type_id)` and the `LazyFrame.sink(name, **options)` form.
  Use `Expr` and `col`, `duql` and `explain_duql`, `head`, `cast(dtype)` and `sink(path, format=...)`.
- Remove `read_arrow_files_parallel`, `TraceReaderIterator`, `_MemoryViewBatch`, `JsonDictValue`, `plan_work_units`, `enumerate_gzip_members` and the native `Runtime.shutdown()`.
  Read `.arrow` files with `pyarrow.ipc.open_file` and `DataFrame.from_arrow`.
- Remove `build_sst_batch`, `SstArtifactRegistry`, `IndexDatabase` and its file id calls, `resolve_local_staging`, and the `local_staging`, `shared_staging` and `flush_every_files` arguments of `distributed_index`.
  Use `build_index_batch` and `Index`, and find a file by its path.
- Remove `enable_aggregation_deterministic_ids`, `StringIntern::enable_deterministic_ids` and `StringIntern::try_get_or_insert`.
  The shards of one index need no equal string ids, so drop the call.
- Remove `set_default_runtime()`, `try_install_default_runtime()`, `clear_default_runtime_if()` and `dftu_set_default_runtime()`.
  Configure the one runtime with `configure_default_runtime()`, `Runtime(threads=...)` or `dftu_runtime_new()`.
- Remove the CMake options `DFTRACER_UTILS_ENABLE_ARROW`, `DFTRACER_UTILS_ENABLE_ARROW_IPC`, `DFTRACER_UTILS_ENABLE_ZSTD`, `DFTRACER_UTILS_ENABLE_LZ4` and `DFTRACER_UTILS_USE_ZLIB_NG`, and the LZ4 compression of the index.
  Every build links zstd and zlib-ng.
- Remove the `--duql` flag, the short forms `-e`, `-H`, `-p` and `-s` of `dftracer_gen_fake_trace`, `-c`, `-n` and `-s` of `dftracer_split` and `-l` of `dftracer_pgzip`, and the `--watchdog-idle-timeout` flag.
- Remove `-r`/`--recursive` of `dftracer_replay`, and `--index-dir` and `--force` of `dftracer_split`.
  Drop them from scripts that call these tools.
- Remove `common::str_cat`, `common::string_format`, `common::DFTUtilsException`, `common::throw_error`, `common::unwrap`, `duql::DuqlParseError`, `duql::parse_or_throw` and `DFTUtilsException::code()`.
  Use `dstd::fmt`, check the `dstd::Result` and use `Query::from_string` or `try_parse`.
- Remove the C++ `CoroScope`, `Task`, `TaskGraph`, `Pipeline` types, `runtime/compose.h`, `TaskExecutor::enqueue` and the `AsyncGenerator` methods `map`, `flat_map`, `filter`, `take` and `concat`.
  Use `coro::Scope`, `coro::parallel_map`, `coro::JoinSet`, the adaptors of `coro/stage.h`, `post` and the functions of `coro/stream.h`.
- Remove the plugin Arrow service `dftu.svc.arrow`, `DFTU_RESULT_KIND_ARROW`, `dftu_plugin::bytes`, `dftu_plugin::reclaim`, `dftu_cursor_vt::bytes` and `dftu_cursor_vt::reclaim`.
  A slice reserves its bytes through `dftu.svc.memory` and sets a reclaimer there.

### Fixed

- Fix `coro::with_timeout` giving a value after the time passed when the task never waits, such as a query that runs a slow UDF.
- Fix a cancel that was lost when it came as a task began to wait, so the task waited its full time.
- Give the overflow message of pandas for an integer too large for a nullable column on Python 3.13 and later.
- Fix lost, stale or mixed data when several processes change one store at once.
  Each change now takes an advisory lock in the store folder, so all writers of one store must run this version or a later one.
  A file system without advisory locks makes a change fail with `Unsupported`, and writers on several hosts need `flock` that holds across the cluster.
  The guide "Write one store from several processes" lists the locks and the errors.
- Fix index builds that ran at once on one file or one new index folder, which could mix or lose their data.
- Fix `Store::adopt` of two folders that hold one scope with different data, which merged them in no fixed order; it now fails with `InvalidArgument` and moves nothing.
  Two folders with different keys of one shared scope still merge.
- Fix `distributed_index` with Dask workers in their own processes and `dftracer_view` over MPI, where the merge refused the shards because their builders still held them open.
  A builder of your own calls `dftracer.utils.index.close_index_root` before another process merges its shard.
- Fix `distributed_index` and `consolidate_shard_set` into an index that already holds a file or an aggregation with other settings, which failed; the shard now replaces it.
- Fix an aggregated build into an index of merged shards, which could fail with "the id holds another string".
- Fix `distributed_index` after a merge that failed: the next call finishes that merge before it reads its input files, keeps the aggregation config of those shards and needs no worker for it.
  With `force=True` it removes those shards first.
- Fix `distributed_index` calls that run at once on one `index_dir`, which used the same shard folders.
  Each call now builds in a folder of its own.
- Fix `distributed_index` after a task that failed: it now waits for the other tasks and removes its shards, so no later call merges them.
- Fix `consolidate_shard_set`, which deleted the trace files of a shard whose index lies next to its traces.
- Fix `consolidate_shard_set` into the index of one of its own shards, which deleted the merged index.
- Fix `consolidate_shard_set` with a relative path or a link to a shard, which could report success without the shard.
- Fix `distributed_index` with a Dask client that is not the default one.
- Fix an append to a file whose aggregation or pruning data was missing or had other settings, which left the old chunks without it; such a file is now indexed whole.
- Fix two index builds of one file at once, where rows of the slower build stayed next to those of the last one.
- Fix a crash or a wrong name when a new string met an id that an index from disk already used.
- Fix a cache store open of a removed or replaced folder, which could keep the old writer or hang a process with one worker thread.
- Fix `DFTRACER_UTILS_INDEX_STAGE=always`, which did not stage when the scratch folder was on the mount of the index.
- Fix a `ViewFile` whose `uncompressed_size` is below the size of the file, where the scan read past the size and could mark the index current.
- Fix an `any()` filter that skipped chunks holding a match at an array position an older args record did not list.
- Fix the args record that an export wrote for members an append replaced while the export ran.
- Fix process aborts under a small hard memory cap; an allocation that does not fit now fails with `MemoryError` first.
- Fix a burst of parallel tasks that woke sleeping workers one after another.
- Fix a hang of `fork` while another thread starts or stops the process runtime.
- Fix a hang in the child of a `fork` that opens a store while the parent was writing to it.
- Fix a signed overflow in the rolling operations for a very large window.
- Fix two hangs in comm: a shutdown that meets a wait on an unfinished operation, and a bulk transfer whose end starts the next one.
- Fix the read of a Lustre stripe layout from two threads at once, which could mix the defaults of two file systems.
- Fix a closed Python UDF that its own function can reach, which was never freed.
- Fix the sum, mean, min and max of negative `decimal128` and `decimal256` values, and their cast to `float64`, which gave a value near zero or near 2^128.
- Fix a float group sum or mean that gave `inf` when a partial sum passed the largest double and the full sum does not, in every group-by, `group_by_dynamic`, query and plugin fold.
- Fix a `Float32` mean that was `inf` where the mean fits a `Float32`, and keep the sum, mean, min, max, first and last of a `Float32` column `Float32`.
- Fix the mean of an integer column whose sum passes `2**53`, which was rounded twice.
- Fix a group minimum or maximum of `-0.0` and `+0.0`, or of NaNs, that changed with the order of the rows; the minimum is now `-0.0` and the maximum `+0.0`.
- Fix `set_union` over a chunked list column, which raised, and a merge of typed and untyped `set_union` partials, which mixed values with their text and now raises.
- Fix lazy plans over `pivot`, `to_dummies` and `describe`, whose columns are known only when the plan runs: `loc`, `iloc`, `join`, `concat`, `rename`, `set_index`, `reset_index`, `drop_duplicates`, `group_by`, `rolling`, `resample`, `agg`, `asof`, `interval` and `compare_agg` after them now give the rows, index, types and errors of the eager frame.
  These steps copy their arguments at the call, so a later change does not reach the plan.
  An argument that is not a plain value, such as a callable or a numpy scalar, raises `TypeError` at the call.
- Fix lazy steps on a frame with an index, such as `shift`, `sum`, `mean`, `agg`, `gather_every` and `drop_duplicates`, which read the index columns as data or dropped them.
- Fix `cumsum`, `rank` and the other group-by transforms of a frame with an index, which ended the process, and their temporary columns, which could replace a data column of the same name.
- Fix lazy plans over a trace scan that dropped the columns the scan finds beyond its schema in `set_index`, `reset_index` and `drop_duplicates`.
- Fix a group-by with no key over a plan, which gave the wrong counts, no row for an empty input or `Float64` for every column.
- Fix lazy plans with no rows, such as `head(0)`, `slice(0, 0)` or `to_dummies` of an empty frame, which lost their columns or ended the process.
- Fix the types that `dtypes` and `output_schema()` give a column computed by a column op, which were the types of its input; a type that is known only when the plan runs shows as unknown.
- Fix an option of a column op with the wrong type or out of range, which was read as another number; it now raises an error that names the option.
- Fix a rolling op with a very large window, which ended the process.
- Fix a Bool mask of another length than the frame, or a mask that is not Bool, which ended the process or returned wrong rows; it now raises, and `dftu_dataframe_filter` returns NULL and logs the reason.
- Fix lazy plans of nested `concat` and `join` calls, whose time doubled with each level.
- Fix `explain(analyze=True)` of a plan that waits for its data, which gave other row counts than `collect()` or raised.
- Fix a Python process that did not exit when `collect_async()` or `stream()` was started and not read to the end.
- Fix a failed `collect_async()` or `build_async()` handle, which lost its Python exception after the first `get()` or kept the caller's frame alive.
- Fix a join of a plain plan with a lazy `pivot`, which ignored the memory budget.
- Fix the first read of the columns of a trace with an index but no list of its fields, which ignored the memory budget of the plan.
- Fix the right plan of a lazy `concat`, which ignored the memory budget of the whole plan.
- Fix a possible crash when two threads collect the same trace plan for the first time at once.
- Fix a hang when a Python step of a plan runs another plan after the process used a runtime of one thread.
- Fix a trace key that holds a NUL byte, `[` or `]`, which a scan, a select or a DUQL quoted key read as null or did not find.
  The column name writes a NUL as `\u0000` and a bracket as `\[` or `\]`.
- Fix `cast("list<decimal128>")` and `cast("list<timestamp>")` with no parameters, which raised or lost the unit and zone.
- Fix a `Decimal` with an exponent past 38 either way, which ran for a long time or gave a wrong value; it now raises `ValueError`.
- Fix a `datetime` or `Decimal` subclass whose methods return the wrong type, which crashed or gave a wrong value; it now raises `TypeError`.
- Fix a lazy `clip` with a NaN bound on an integer column, which was refused; a NaN bound is a missing bound.
- Put all source files in the source package, so pip can build it on a platform with no wheel.
  The 0.0.14 package lacks some of them.
- Fix a hang when one Python thread opens, merges or drops an index or a store, or runs `explain analyze`, while an index build on another thread reports progress.
  `distributed_index` with threaded Dask workers could stop this way.
- Fix a group-by on a text key and another key that could stop the process under the hard memory limit when it should refuse.
- Fix a group-by with a user-defined aggregate that did not count the state of each group under the hard memory limit, also when a spill reads it back.
- Fix a struct field name that holds a NUL byte, which `Series.data_type()`, `Series.field_name()`, `Series.structs()`, `Series.from_list()`, `Series.to_list()` and an empty lazy result cut at that byte.
- Fix a group-by that read a dictionary of Decimal values as their codes.
- Fix a streamed `group_by_dynamic` that gave its window column as text when its last batch added no window.
- Fix a percentile, histogram or sketch quantile of values that span a wide range counting a low value in a bin above it, which gave some groups a result too high, most often in a group-by of many rows.
- Fix `set_union` over a `float16`, `large_string` or `decimal128` column, or a list of one of those, which raised; `set_union(typed=True)` also takes a date or timestamp and keeps it, and a decimal, in its own type, with float16 values as `float64` and `large_string` values as `string`.
- Fix `dftracer_genesis_gen_dist` on a run with Variorum power from `dftracer_service`, which it skipped with `unknown host counter category cpu`.
  The power records of each family (`cpu`, `gpu`, `node`, `memory`, `network` and `other`) are now host gauges such as `cpu.power.socket_0` and `node.power.total`.
- Fix `dftracer_genesis_gen_dist` on a run with no `summary.json` whose PAPI sets differ only in non-PAPI counters such as `rocp_sdk:::SQ_WAVES:device=0`, which it merged into one set and skipped.
  Such sets are now split and named by those counters without the device number, and sets with distinct `PAPI_*` names keep their names and run ids.
- Fix `Series.to_arrow()` and `DataFrame.to_arrow()` of a filtered or taken column, which gave an Arrow dictionary type, to give the plain type of the column; an Arrow dictionary with int64 indices still exports as that dictionary.
- Fix `sort_values` over two or more keys where a number key is a filtered column, which crashed.
- Fix lazy string expressions such as `col(...).str.to_uppercase()`, `str.len_bytes()` and `str.contains()` over a `large_string` column, which raised `DFTUtilsValueError`, to read it as the eager string methods do.
- Fix a pandas `groupby(...).median()` and `quantile()`, which dropped the null key group with `dropna=False` and sorted the keys with `sort=False`, to keep the null group and the first-seen key order, as `sum` does.
- Fix a streaming join whose right side has no rows, which refused a list or struct column of the right side, and a lazy join with no result rows, which returned a frame with no columns; both now keep the types the eager join gives.
- Fix the memory of a long `group_by` with many groups, which held a window of row numbers per thread, so it grew with the thread count.
- Fix `dftracer_server` startup reading every event of the traces into memory to learn their column names, which took about 25 GB for one 80 MB trace file and got the server killed.
- Fix the timeline of a trace with aggregated (`ph=3`) records keeping every record in memory, so a whole-run view of a large trace no longer gets the server killed.
- Fix the `dftracer_server` viz endpoints taking a `begin` or `end` that is not a finite number, such as `nan` or `inf`; they now answer 400, and a negative or very large bound no longer overflows when it is converted.
- Fix the timeline keeping every event at least one pixel wide in memory until the scan ended; it now keeps only the longest ones the response can carry and folds the rest into density blocks as it scans.
- Fix the timeline and the stats of a trace whose processes declare different aggregation windows (`trace_interval_ms`); each process now draws and prorates over its own window, and a `?file=` view takes the declared window too.
- Fix `dftracer_server` viz requests over a window outside the data failing with "time_range needs a time role" when the trace folder holds an empty trace file.
- Fix a density response not saying it was cut short when only the look-back for aggregates before the view hit the `limit`.
- Fix a `dftracer_server` density request hanging when more lanes than its block cap fall in one column.
- Fix the timeline and the stats of a millisecond or second trace losing an event that opened shortly before the view.
- Fix `str.slice`, `str.get`, `str.slice_replace`, `str.head` and `str.tail` to count characters, not bytes, as pandas and polars do, so a part never cuts a UTF-8 character and `to_list()` no longer raises `UnicodeDecodeError`; a negative `stop` of `str.slice` and a negative `str.get` position now count from the end of each row, `str.head(-n)` drops the last `n` characters and `str.slice_replace` takes `None` for `start` and `repl`, as pandas does.
  `DataFrame.eval` takes `x.str[i]` on text.
- Raise `DFTUtilsNotFoundError` for a `TraceViewer` or a `LiveTraceViewer` whose file or folder does not exist on every read path, such as `time_bucket`, a plain `collect` and `snapshot`, where it raised `DFTUtilsIOError` with "Not a gzip trace" or "cannot stat".
- Fix `Series.sum` and `mean` of a float column to add in numpy's pairwise order, so the result has the bits pandas gives for a `Float64` column with numpy 2.3 and later: each run of values between two nulls is one pairwise sum.
  An older numpy adds a long run in blocks of 8192 values and can differ in the last bits.
- Fix the memory that a `group_by` and other steps keep on Linux, where spare vector capacity was not freed when exceptions are off.
- Fix a `group_by` variance and standard deviation of a group with an infinity to give NaN as pandas does, where it gave infinity.
- Fix `rolling(1).var()` and `rolling(1).std()`, which gave 0, to give a missing value as pandas and polars do.
- Fix `Series.where` and `Series.mask` with an int outside the column's range to widen the type as pandas does, where a positive int wrapped and a negative one raised.
- Fix a Bool compared with an Int64 or UInt64 value in `DataFrame.eval` and `query`, and `min` and `max` of the two, which gave a wrong answer near the integer limits, such as `b > x` for `x` of `-2**63`.
- Fix `Series.where` and `Series.mask` on a Float32 column with a float `other`, which raised `ValueError`, and keep Float16 there as pandas does.
- Fix `Series.rdiv`, `Series.full_like` and a group-by transform with an int outside the column's range, which wrapped (`300 / a uint8 Series` gave 44.0), to widen the type as pandas does.
  A group-by transform with no keys now gives the aggregate's own type, such as Int64 for the sum of an Int8 column.
- Fix `DataFrame.radd`, `rsub`, `rmul`, `rdiv`, `rfloordiv`, `rmod` and `rpow` with a scalar to compute as the `Series` op does, so `df.radd(2**63)` raises `OverflowError` where it gave a value.
- Add `2 // df`, `2 % df` and `2 ** df` on a `DataFrame`, which raised `TypeError`.
- Fix `//`, `%` and `**` of a float Series with an int outside the Int64 range, which raised `OverflowError`.
- Let a `Series` or `DataFrame` arithmetic op take a numpy scalar, such as `s + np.int64(1)` or `df.rfloordiv(np.int64(3))`.
  On a `Series` it gave a numpy array, and on a `DataFrame` it raised `TypeError`.
- Fix `+`, `-`, `*`, `//`, `%` and `**` of a UInt64 Series with an int above the Int64 maximum, or of a float Series with an int outside the Int64 range, which raised `OverflowError`.
  A negative int with an unsigned Series now raises `OverflowError` as in numpy, where it wrapped.
- Fix a numpy scalar on the left of a `Series` or `DataFrame` op, such as `np.int64(3) // df`, which gave a numpy array or failed inside numpy.
- Fix a lazy `col("a") / col("b")` over two integer columns, which divided as integers (1 / 2 gave 0), to give Float64 as its schema says, and make a lazy Bool - Bool raise an error in place of a crash.
- Fix lazy and expression arithmetic of two temporal columns, such as a Timestamp plus a Duration, which gave raw Int64 ticks, to give the Timestamp or Duration the eager operators give; an undefined pairing such as a Timestamp times a Duration, a Timestamp plus an integer column or a Duration times a float now raises an error, where it gave raw ticks or a truncated factor.
- Fix `pct_change` over a Duration, which failed in `Series.pct_change`, `col(...).pct_change()` and a `group_by` over a frame with a Duration column and returned the column unchanged in `DataFrame.pct_change`, to give the ratio of the ticks as pandas does.
  `DataFrame.pct_change` over a date, time, timestamp, Bool or Float16 column now raises `TypeError`, where it kept the column or failed inside the kernel.
  The lazy schema of `col(...).pct_change()` says Float64, or Float32 for a Float32 column.
- Fix `unstack(fill_value=...)` of a large_string column, which took a number fill and failed on a text fill.
- Fix a `group_by` `cumsum`, `cumprod`, `cummax`, `cummin` or `rank` over a float column with an infinity, which gave NaN in that row and in the rows after it, to keep the infinity.
  A NaN row stays NaN and the rows after it go on from the values before it, as pandas skips a NaN.
  A `cumsum` of `-inf` then a number gives `-inf`, as numpy gives, where pandas gives NaN.
- Fix `group_by` transforms over temporal columns, which gave Int64 ticks, dropped the column or failed.
- Fix `group_by` `cumsum`, `cumprod`, `cummax`, `cummin` and `rank` over a Bool column, which failed, to give the types pandas gives, and make `diff` and `pct_change` raise `TypeError` on one.
- Fix a `group_by` `rank` of a UInt64 column, which failed.
  A `cumsum` of a Duration gives a Duration of its unit, a `diff` of a Timestamp or Duration gives a Duration, `rank` ranks a Timestamp and `cummax` and `cummin` take a date column.
  A `cumsum`, `cumprod` or `pct_change` that pandas refuses, such as a `cumsum` of a timestamp, now raises `TypeError`, where the column was dropped.
- Fix `Series.cumsum`, `Series.diff` and `DataFrame.cumsum`, `diff`, `cummax` and `cummin` over a Duration or Timestamp column, which failed or kept the column unchanged, to give the Duration or Timestamp that pandas gives.
  A scan that pandas refuses, such as a `cumsum` of a timestamp, raises `TypeError`.
- Fix `diff` of a date or time column, which raised `TypeError`, to give a Duration as pandas gives, in `Series`, `DataFrame` and `group_by`.
  A Date32 diff counts seconds, a Date64 diff milliseconds and a time diff its own unit.
- Fix `cumsum`, `cumprod`, `cummax` and `cummin` of a Bool `Series` or `DataFrame` column, which failed, to give Int64 for a sum or product and Bool for a max or min.
- Fix `ffill` and `bfill` of a float column with a NaN, which kept the NaN, to fill over it as pandas does, also in `group_by`.
- Make `Series.pct_change` and `col(...).pct_change()` of a date or time column raise `TypeError`, where they failed inside the kernel, and refuse a `col(...)` running op that pandas refuses when the plan is built.
- Fix a lazy `group_by` `diff` and `pct_change` over a column with no declared type, which failed for a Duration and gave numbers for a Bool, to give the Duration ratio and refuse the Bool.
- Fix `cumsum`, `cumprod`, `cummax`, `cummin`, `diff` and `pct_change` of a Float16 column, which failed, to keep Float16 as pandas does, in `Series`, `DataFrame` and `group_by`.
  A `Series` scan rounds each step to Float16, as numpy does.
  A `group_by` `cumsum` or `cumprod` gives the Float32 values pandas computes, where pandas casts back to Float16 only when no value changes.
- Fix `diff` of an integer column, which gave an integer that could wrap or raise an overflow error, to give the float pandas gives, Float32 for Int8 and Int16 and Float64 for the other widths, in `Series`, `DataFrame`, `group_by`, lazy plans and windows.
  The difference is exact and rounds once, also when it is outside the Int64 range.
- Fix `cumsum` and `cumprod` of a narrow integer `Series` or `DataFrame` column, which kept the narrow type and wrapped, to give Int64 or UInt64 as pandas does.
- Fix `Series.fmax` and `Series.fmin` with a numpy float16 scalar or a 0-d numpy array, which raised `TypeError`, and with a numpy float32 scalar on a Float16 column, which failed, to give numpy's type and values.
  Two missing values give NaN where one of them is a NaN, as numpy does, and null where both are null.
- Fix `Series.where` and `Series.mask` with a numpy scalar other than `np.float64`, or a 0-d numpy array, which raised `TypeError`, to keep or widen the column as pandas does, such as Int64 for an Int8 column with `np.int64(300)`.
  A whole float, such as `256.0` or `np.float16(256)`, counts as an int on an int column, as pandas does, where it gave Float64.
- Fix `Series.mask` and `DataFrame.mask` at a null in `cond`, which kept the value, to take `other` as pandas does.
- Make `Series.where` and `Series.mask` with a number on a Bool or text column raise `TypeError`, where they gave a Float64 column or wrong values.
- Fix `is_nan`, `is_finite`, `is_infinite`, `isna`, `fill_nan`, `fill_null`, `drop_nans` and comparisons of a Float16 column, which gave False for a NaN, kept the NaN or failed, to give numpy's answer.
- Fix a compare of a Float32 column with a number, such as `s > 2.2`, which compared in Float64, to round the number to Float32 first as numpy and polars do.
- Fix a compare of a number column with a numpy float64, such as `s > np.float64(2.2)`, to compare in Float64 as numpy does, and add `expr_cmp_f64` for this compare in C++.
- Fix an expression over a Float16 column, such as `col("h") * 2`, which gave Float32, to give Float16 as numpy and the `Series` operators do, rounding each step and a number to Float16.
  `abs`, `floor`, `ceil`, `sign`, `sqrt`, `exp`, `log`, `clip`, a compare of two expressions and `when` now take a Float16 expression and give Float16 where numpy does, where they failed or gave Float64.
- Fix `clip` of a float column, which turned -0.0 into 0.0 at some rows, to keep -0.0 as pandas and polars do.
  A lower bound above the upper one now gives the polars result in an expression and swaps the bounds in `Series.clip`, as pandas does, where the result depended on the row position.
  `Series.clip` now takes a Float16 column, where it failed.
- Fix `Series.clip` of an integer column with a fractional bound or a bound past the column's type, which cut the bound to fit, to widen the column as pandas does, such as Float64 for `clip(1.5, 2.5)` and Int16 for an Int8 column with `clip(300)`.
  An expression `clip` with such a bound past the type now raises, as polars does.
  A NaN bound in `Series.clip` clips nothing on its side, and `DataFrame.eval("x.clip(2, 1)")` swaps the bounds, as pandas does.
- Fix `when`/`then`/`otherwise` and `DataFrame.eval` `clip` with a number past an integer column's type, which wrapped the number (300 gave 44 on an Int8 column), to widen to the narrowest type that holds it, as polars does, and raise when no integer type holds both.
  A UInt64 column now meets another unsigned column at UInt64 and raises beside a signed one, where both met at Int64 and wrapped values past 2**63.
  `DataFrame.eval` `where` and `mask` without a replacement keep a UInt64 column's type.
- Fix a cast to Float16, such as `astype("float16")`, which rounded twice through Float32, to round once as numpy does.
- Fix a `group_by` `cumsum`, `cumprod` and `diff` of a Float32 column to keep Float32, and a `cumprod` of an unsigned column to give UInt64, as pandas does.
  A Float32 `cumsum` adds with a Kahan sum in float32 and a `cumprod` multiplies in float32, as pandas does, so a row after an overflow stays infinite.
- Fix `pct_change` of a ratio that is not exact, such as 3 to 7, which was 1 to 6 units in the last place off the pandas value, and keep a Float32 column Float32, as pandas does, where it gave Float64.
- Make `Series.where`, `Series.mask` and `if_else` with a number on a temporal column raise an error, where they gave raw float ticks, and make `unstack(fill_value=0)` on a temporal column raise the `Invalid fill_value` error.
  A NaN `other` of any float type in `Series.where` or `Series.mask` on a temporal column gives a null, as pandas gives NaT.
- Fix a lazy `col("a") + col("b")` over two text columns, which failed in `with_columns`, to join the strings on every plan path.
- Fix the schema of a lazy `//`, `%` or `**`, which said the input column's type, such as Int8 for an Int8 and an Int16 column, where the data was Int16.
- Fix `Series.floordiv`, `mod` and `pow` with a numpy scalar such as `np.float32(1.5)`, which raised `TypeError`, and with a bool on a Bool Series, which gave Int64 where the operators give Int8.
- Fix the schema of an expression such as `col("b") + 1` on a Bool column or `col("d") + 1` on a Decimal column, which said Bool or Decimal while the data was Int64 or Float64.
- Fix `abs` of `-0.0` or a negative NaN in the last rows of a float column, which kept the sign, to clear it as numpy does.
- Fix a float remainder of zero to take the divisor's sign, so `-2.0 % -1` gives `-0.0` as Python and numpy do, also in `DataFrame.eval`.
- Fix integer `/`, `//` and `%` of the type's minimum by -1, which was undefined behaviour in C++, to wrap as numpy does.
- Fix `coro::first_success` and the workload replay, which built a channel in a coroutine frame at an address short of its cache-line alignment.
- Fix a `DataFrame` arithmetic op on a frame with no numeric column to raise `TypeError` as pandas does, where it gave an empty frame.
- Fix comparing a `Bool` Series with a number or another `Bool` Series, which raised, so a bool compares as 0 or 1 as in pandas.
- Fix `DataFrame.eval` and `query` to match nothing for a list value of another type than the column's in an `isin` or `in` list.
- Make `distinct`, `sample` and the other sketch aggregates read LargeString, Binary and LargeBinary cells as their bytes; they read each one as the integer 0, so every group counted one distinct value.
- Fix `drop_duplicates([])` to raise `ValueError`, as pandas does; it kept every row.
- Fix the `nearest` group `quantile` to send a half rank to the even one, as pandas does; it rounded the half up.
- Fix `Series.min`, `max`, `arg_min` and `arg_max` of a float column, and group-by `min` and `max`, to skip NaN in every row, as polars and pandas do; a NaN in the first row of a column or a group gave NaN or row 0. A column or group of only NaN gives NaN, and its first non-null row for the arg ops.
- Fix `DataFrame.eval` and `query` to give false for `==` and true for `!=` on a missing text cell, as a pandas `str` column does, and to match the missing rows for a `None` in an `isin` or `in` list.
- Fix the group-wise transforms (`cumcount`, `cumsum`, `cummax`, `cummin`, `diff`, `ffill`, `shift`) of a frame with no rows to keep their typed columns.
- Fix a scalar assigned to a new column of a frame with no rows to keep the type of the value, and `Series` of an empty NumPy array to keep its type.
- Fix `Series.isin` of a list that mixes text with other values to match the values of the column's own type, where it raised.
- Fix the grouped `col(...).quantile` and `percentile` aggregates to give what `np.quantile` gives on each group, infinities included; `GroupBy.quantile` keeps pandas' group formula.
- Fix `explode` of a null list cell whose offsets span items, which gave those items in place of one missing value.
- Fix `group_by` on a machine with many threads to hold less memory per group: a partition now takes at least 1024 groups, so the fixed state of a few hundred tiny partitions no longer outweighs the groups.
- Fix `write_table` of a float list column with a NaN or infinite item, which raised; the item is stored as the `"NaN"`, `"Infinity"` or `"-Infinity"` string a float cell uses.
- Fix reductions, `group_by`, mask filters, fills, string ops, sorts and the `Series` kernels on a chunked, dictionary, constant or selection column, and read these columns without a full copy.
  A row that is null at any layer is null, a constant string column reads as its value in place of null, `nunique` does not count a null dictionary entry and `sum`, `min`, `max` and `product` of an empty or all-null column give 0 or 1 in place of None.
  `rank`, `duplicated`, `is_in`, `take` and `materialize` work on a constant column at any depth, a variance of very large values in a long column is no longer inf and `describe` gives the right mean of an integer column whose sum passes the int64 range.
- Fix covariance, correlation and regression of very many rows, which could overflow before the division.
- Fix `cut` with a null break, which gave a column of null bins.
  The C call now returns NULL and Python raises `ValueError`, as pandas does.
- Fix `DataFrame.eval` comparisons and `min` and `max` of two number or string columns, which gave wrong rows for two unsigned or very large integer columns and for two infinities, and refused two string columns.
- Fix float floor division and modulo, which gave `1.0 // 0.1` as 10.0, to give 9.0 as Python and numpy do, also in `DataFrame.eval`, `query` and a traced `apply`.
  A float floor division by zero gives inf or NaN, as numpy and pandas give, in place of null, and a Uint64 column with a non-negative integer on either side stays Uint64 in place of wrapping to negative numbers or losing precision.
- Fix the exact median and quantile of more than 2^18 values, which read the wrong rank when the two middle values were far apart.
- Fix `groupby` on a key column named `size`, which gave the row counts in place of the key values in `size()`, `nunique()` and a named `nunique` aggregate.
  `groupby("size", as_index=False).size()` raises `ValueError`, as pandas does.
- Fix a lazy `group_by(...).agg(...)` with an output named as a group key, which silently dropped the aggregate, to raise an error.
- Give a `quantile` or `median` of zero as `0.0` in every layout, never `-0.0`.
- Fix `group_by` on a Bool key, which gave an Int64 key column, and the bitwise reductions of a selection, chunked or dictionary timestamp, date or duration column, which gave a value in place of raising `TypeError`.
- Fix `Series.map` with numpy integer or float keys and on a Float16 column, which matched no row.
- Fix `Series.quantile` next to an infinity, which gave infinity, to give NaN as numpy does.
  The median and the group quantile keep the pandas forms, so the median of `[1, inf]` is inf and of `[-1e308, 1e308]` is 0.
- Fix `group_by("host", "time_range")` on a frame and a lazy frame, which grouped by the first key only and dropped null keys of the first; every leading column name is now a key, as Polars reads it.
- Fix scalar assignment to an existing column, and a `loc` assignment with a row mask, which needed numpy.
- Fix nested columns of several Arrow batches or files in lazy `explode` with a memory budget, `head_by` on a struct key and `dftracer_view` output of list and struct fields, which crashed.
- Fix `Series.child` and `Series.num_children` on a nested column of several batches or after a `filter`, which gave no children.
- Fix a dictionary or selection over a nested column whose null rows hold unused codes, which failed to materialize.
- Fix `to_pandas(arrow=True)` of a nested column with `string_view` items.
- Fix an Arrow export or stream of batches whose text children differ in layout (dictionary, view or plain), which failed or read the wrong buffers; each batch now takes the stream schema.
- Fix a column of several Arrow batches with `string_view` children, such as `list<string_view>` or `struct<a: string_view>`, which exported empty strings or crashed.
  The exported Arrow schema now always describes the exported array.
- Fix `list<binary>`, `list<fixed_size_binary>` and `fixed_size_binary` columns of several Arrow batches, which stopped `to_arrow` and `to_list`.
- Fix a `filter` of a nested column followed by a collect in small batches, which gave a chunked column of lazy parts or no error for parts of different types.
- Fix the Arrow export of a list, large list, fixed-size list or map over a dictionary, and of a struct of dictionaries in several batches, whose schema did not describe its array.
- Fix an Arrow stream whose batches had different child layouts (a string view in one batch, plain text in the next): every batch now has the schema of the first one, and a batch of another layout is converted to it.
- Fix a diagonal `concat` of binary and large binary columns, which gave all nulls, and of fixed-size binary with a number, which now says the types are incompatible.
- Fix a chunked dictionary column, which was exported as plain text: it is exported as one dictionary.
- Fix `where` of two fixed-size binary columns of different widths, which read past the shorter values.
- Fix the null rows that a `where` or a concat adds next to a filtered `list`, `struct` or `map` column, which had the wrong nested type or crashed, and give a `fixed_size_binary` column the same null rows.
- Fix a join of dictionary columns over `large_string` or with null entries, which lost the dictionary.
- Fix a join of `list` or `map` parts whose joined offsets pass 32 bits, which wrapped the offsets and now fails with an error.
- Fix a diagonal concat of an all-null part next to a `list`, `struct`, `large_list`, `fixed_size_list` or `map` part, and a diagonal concat of a nested and a scalar column, which now fails with an error.
- Fix `where` on two struct columns with different fields, which merged the fields.
- Fix importing an Arrow stream or chunked array with no batch, which raised an error in place of giving no rows of its type.
- Fix `hash_partition` and `partition_id` sending null keys to different parts when different values sit under the nulls.
  A null dictionary entry now goes with the other nulls too.
- Fix `Series.group_by` grouping null keys by the values under them; all null keys now form one null group.
- Fix `rolling` sums and means, `is_sorted` and `search_sorted` reading the values under nulls.
  `is_sorted` now wants every null after the values, and `search_sorted` puts a null after every value.
- Fix a table read that stopped at an empty gzip member and lost the rows after it.
- Fix a table read that held all the text of one large gzip member in memory; such a member now streams.
- Fix `TraceViewer`, `Indexer` and `discover_trace_files` on a folder that holds traces and dftu.table files, such as checkpoints written next to the traces.
  They now read only the traces, and `Indexer.query_file_info` lists only the files of the indexer.
- Fix `DataFrame.from_dict` refusing a column of empty lists next to a pandas `Index`.
  A pandas `Index` now imports as a pandas `Series` does.
- Fix `to_pandas` with pandas 3 and pyarrow 17 on a column of view strings, such as the column names that `unstack` gives, which raised `ArrowNotImplementedError`.
- Fix a crash or a `NULL in or out for a sized value` error in a JIT plugin whose tasks run at once, such as the tasks of one `jit.all`.
- Fix `DataFrame.with_column`, `with_columns`, `assign` and `select` giving a frame with columns of different lengths.
- Fix a rare abort at interpreter exit when a daemon thread waits on a batch Python UDF.
  The thread now ends with a bare `SystemExit` and prints no traceback.
- Fix a segmentation fault when `argsort`, `top_k` or a frame `sort` read a column that is a selection, a view or a constant of numbers.
- Fix `group_by(...).agg(...)` so that `min`, `max`, `first`, `last`, `sum` and `mean` keep the type of a temporal column, `first` and `last` give null for a group with no value, and a spilled group-by keeps the unit and zone of a Timestamp key.
  The mean of an integer, Timestamp or Duration column now divides the exact sum.
- Fix the results of a keyless aggregation over no rows, `min`, `max`, `mean`, `median` and `std` of a column with no valid value, `Series.exp`, `log` and `clip` for infinities and NaN, and `Series.is_duplicated` for NaN and -0.0.
- Keep the rows with a null key in `col(...).<agg>().over(key)`, and return an empty frame from `GroupBy.median` and `GroupBy.quantile` of an empty frame ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Keep every digit of a double literal in a query built from an expression, and keep the real value of a double in a zone bound, so a filter on a small or large double no longer skips chunks that hold matches.
- Keep the columns of an empty result of a streaming `LazyFrame`, and keep the columns of an empty right side in a lazy join under a memory budget.
- Match `_` and `%` literally in `col(...).str.starts_with`, `ends_with` and `contains` of a `TraceViewer.filter` ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Key a NaN in a duql lookup as a group does, and fix duql `quantile(merge(x), q)` keeping the accuracy of the first sketch it read ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Fix a correlated duql sub-query on a trace with no index yet returning an empty frame ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Keep a line that a strict JSON parser refuses, such as a number too large for a double, an invalid escape, bad UTF-8 or a nesting deeper than 1024 levels.
  The index and the readers keep such a line and read it on demand, and a line that cannot be read in full is counted in `dropped_lines` with one warning per file.
- Fix a line that spans two chunks being lost when a query prunes chunks, and fix byte range reads that returned the tail of a line.
- Index every gzip member of a trace that has zero bytes between two members, and fill every stripe of the padded striped writer with whole gzip members.
  Files written to striped Lustre now read to their end with any gzip reader ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Fix aggregation queries that aborted or read the wrong chunks after a file was indexed again with another chunk size.
- Fix a forced index build or a rebuild of a changed trace file clearing the aggregation of other trace folders that share the same `index_dir`.
  A root whose config cannot be read back now makes the rebuild an error that names the root.
- Fix `dftracer_server` with an `--index-dir` shared by several trace folders deleting the whole index store of a stale folder.
- Fix a second `dftracer_index` run on unchanged files indexing every file again, and fix `dftracer_index` exiting with 0 when a file failed to index.
- Fix `dftracer_split` writing no output on Lustre when an input gzip member is larger than a stripe, and reporting 0 chunk files for a plain input.
- Fix `dftracer_stats`, `dftracer_info`, `dftracer_event_count` and `dftracer_view` building a missing index on every hardware thread when `--executor-threads` asked for fewer.
- Fix `dftracer_replay` reporting "No trace files" when it cannot read the trace directory, and make it exit with 1 for a bad `--filter-pid` or `--exclude-pid` token.
- Fix the CLI tools printing freed memory in `--help`, dumping core on an error that leaves the tool, and crashing with a stack overflow under the DFTracer preload on Linux.
- Fix crashes of tools built with GCC 12, such as `dftracer_view` dying with SIGILL on the first aggregate of a file and a gzip read from the middle of a file.
- Read the new index after one process deletes an index and builds it again at the same path.
- Make a build that starts while another build writes the same index wait for it, so `Indexer.build()` after a dropped `build_async()` no longer fails.
- Fix memory that grows with the thread count, and give freed memory back to the operating system when the work stops.
- Fix a runtime that ended the process when a thread could not be created, and fix a hang of a runtime with few threads when a task waits for other tasks.
- Fix `with_timeout` and query time limits that did not stop a task while it kept every worker thread busy.
- Raise `TimeoutError` when a Dask cluster has no worker, in place of waiting for ever.
  `DFTRACER_UTILS_DASK_WORKER_TIMEOUT` sets the wait in seconds, 60 by default.
- Fix a use after free when a plan ran a plugin op after `dftu_op_unregister` removed it, and fix a plugin channel that never closed when its sender did not call `channel_close`.
- Keep `dftracer_genesis_gen_dist` under `--memory-budget`, run again a group whose statistics do not fit instead of skipping it, and read runs that keep their time slices directly in the run directory ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Never spill to a RAM-backed directory.
  The fallback is the temp directory or `~/.cache/dftracer-utils/spill`, whichever is writable and not RAM-backed, and with neither the first spill fails with an error that names `DFTRACER_UTILS_SPILL_DIR` ([#112](https://github.com/llnl-asr/dftracer-utils/pull/112)).
- Fix a crash when a column of several `large_string` or `large_binary` Arrow chunks goes to Arrow or pandas.
- Fix `take` and `where` on `fixed_size_list` and `map` columns, which failed.
- Fix the import of an Arrow `null` column, such as an all-null polars column, which failed; it reads as a `string` column of nulls.
- Fix `reindex` with a tolerance on `date64` labels.
- Fix `to_pandas` of a dictionary column collected in several batches, which gave plain strings in place of a category.
- Fix the string children of a joined nested column, which came back as `string_view` in place of their own type.
- Fix a dictionary column collected in several batches: the table header stored it as `object`, `to_pandas` of an Arrow-dtype table column kept it a dictionary, and the native `to_polars` gave `String` in place of `Categorical`.
- Fix `where` on a `pyarrow.Table`, which made every field nullable and dropped its metadata.
- Fix `Series(series, dtype=pa.timestamp(...))` and `pa.duration(...)`, which ignored the unit and zone of the dtype.
- Fix a timestamp or duration built from a NumPy value past the year 2262, which raised `OverflowError`.
- Fix the type of a `MultiIndex` level with missing labels, which depended on the size of the level.
- Fix `loc` and `reindex` keys and fill values for `list` and `fixed_size_binary` labels, which took another item type; a `struct`, `map`, `fixed_size_list` or `decimal256` label now raises `TypeError`.
- Fix `quantile` and `median` of a dictionary column, which counted null dictionary entries as values.

## [0.0.14] - 2026-10-10

### Changed

- Make the 2048-bin DDSketch of `dftracer_genesis_gen_dist` and the duql percentile folds grow its store with the key range it sees instead of holding all 2048 bins (8 KB) from the start: on 60 runs of 2000 call paths with 8 counters the tool peaks at 0.72 GB instead of 1.7 GB, runs that needed a 4 GB budget fit in 2 GB, and creating a sketch is 4.7 times faster. The sketch serializes to the same bytes. The genesis state pool now counts each growth of a store, and the 128-bin sketch of the aggregation engine keeps its inline array.
- Make `dftracer_genesis_gen_dist` find a call's counter samples from where the previous call of its lane left each series, instead of a binary search over the whole series for every call and counter: 4 runs with 64 counter keys take 3.9 s instead of 6.2 s, with the same output.
- Make `dftracer_genesis_gen_dist` write each run as soon as it is done, through its worker's own producer of a parallel gzip writer, instead of holding every finished run in memory until the runs before it in discovery order were written. One slow run early in the order no longer stalls the output and grows memory with every later run, and the writer now takes an eighth of `--memory-budget` instead of a budget of its own. The output holds the same lines as before, but runs, and the members of one run, appear in the order they finish.
- Run more registry frame ops in morsels under a memory budget instead of over the whole input: a `column_op` of `cumsum`, `cum_prod`, `cummax` or `cummin` over an integer column, or `ffill`, `diff` or `shift` (0 to 1024 rows) over a numeric column, carries the running value or the last rows from one morsel to the next, and its result is that of the op over the whole column (nulls and integer wrap-around included; a float sum, `rolling_*` and the other whole-column ops still run whole); `with_column` of a column takes the matching rows of it per morsel; a frame `filter` by a mask column runs as `filter_mask`, `sort_by_multi_per_col` as `sort_by_multi`, `group_by_dynamic` as the lazy op, and a frame `join` as the lazy `join` (a frame operand had never matched its lazy twin).
- Join a spilled partition that one key fills block by block for `lookup` and `nest` too, instead of holding it whole. A lookup keeps per key only the first right row and whether the rows of the key differ, then probes the left partition once, with the same errors as the in-memory join. A nest packs the keys into groups of a block and joins one group per pass, with the lists in right order as in memory; one key whose list passes the budget still makes a list that passes it. The per-key state of a lookup and the key totals of a nest are held in memory.
- Make a `group_by` read its input in row slices sized from the state bytes per row it has seen (1024 rows until the first batch shows them), so a state that grows fast per row, such as sixteen dyn names over nearly unique keys, is checked against the budget before one morsel has outgrown it: 1M rows hold 13 MiB above the streaming baseline at an 8 MiB budget on Linux instead of 97 MiB.
- Join a spilled partition that one key fills block by block: its right side is read in blocks within the budget and the left partition is probed against each, with the unmatched left rows of a left, outer or anti join and the matched ones of a semi join emitted once at the end, and a split that leaves every row in one part goes to the blocks at once instead of rewriting the right side at each level. Each probe of a spilled join takes as many left rows as the output share allows. One key on both sides, 4 left rows against 500,000 right rows, holds 30 MiB above the streaming baseline at an 8 MiB budget instead of 239 MiB. The untimed-events route of the viewer streams the sorted matches and keeps only the requested page, caching that page instead of the text of every match, so its memory is bounded by the page size however many records are untimed.
- Make the lazy `asof` and `interval` stream under a memory budget instead of collecting both plans: `LazyFrame::asof` and `LazyFrame::interval` (C ABI `dftu_lazyframe_asof` and `dftu_lazyframe_interval`, lazy ops `dftu.lazy.asof` and `dftu.lazy.interval`) sort both sides by (by keys, time) with the spilling sort and merge them, holding the right rows around the current left time (`asof`) or the ranges open at the current point (`interval`), and leave in morsels of a quarter of the budget. Rows, order, names and types are those of the eager ops (checked against them over groups, ties, nulls and NaN, unsorted input, all three directions, tolerances, outer on and off, and empty sides). At an 8 MiB budget over 1M left rows and 125,000 right rows they hold 20 MiB (`asof`) and 34 MiB (`interval`) above the streaming baseline. A plan with no budget, or whose columns are only known after it runs, still collects both sides. The lazy `asof` and `interval` check column names, key types and name clashes when the plan is built if both schemas are known, and a negative tolerance throws there.
- Pass the plan's memory budget to a plugin node: `dftu_node_vt::open` and the C++ `open` of `plugins/plugin/node.h` take a `memory_budget` in bytes (never 0), so a node that holds state can size its spill threshold and its output frames, as a built-in op does.
- Read and write spilled morsels with reused buffers (no new string and no zero-fill per morsel), and compress each spilled morsel with zstd level 1 when the spill file is on a network file system, where the bytes written cost more than the compression: on data shaped like the benchmark's it shrinks 2.6 times at about 1.7 GB/s. On a local disk it stays off, because it made `unique` 55% and `join` 90% slower and cost 15 to 20 MiB more memory there. `DFTRACER_UTILS_SPILL_COMPRESS=on` or `off` overrides the choice.
- Make a spilled `sort_by`, `sort_by_multi` and `reverse` merge their runs with a heap over the run heads and gather each output batch once, comparing typed key arrays instead of calling the column ABI for every cell: a `sort_by` over 4M rows at a 16 MiB budget takes 1.0 s instead of 5.2 s (10.5 s to 2.5 s on Linux), and `reverse` 0.6 s instead of 0.9 s. A spilled sort now also orders int64 and uint64 keys exactly: the merge compared every key as a double, so keys that differ only below 2^53 (nanosecond timestamps, for example) could come out in the wrong order. `is_duplicated` and `is_unique` stay in memory up to half the budget again (1.6 s instead of 4.2 s for 4M distinct rows at a 1 GB budget, as before the previous change), and so do `unique` and `head_by`.
- Add the group-key transforms (`dirname`, `basename`, `bucket`) of a View aggregation to each morsel as the scan streams, instead of collecting the whole scan into one frame first: on 1.5M events at a 4 MiB budget the aggregation holds 66 MiB less above the same aggregation without a transform. `TraceViewer.rows(cls)` now streams its rows in chunks instead of collecting them first, and the duql reference lists the stages (`pivot`, `bucket ... fill`, partition aggregates, the `overlap` lookup) that read one collected frame.
- Name each spill directory `<prefix>_<host>_<pid>_<n>` and remove only the directories of dead processes of the same host, so a spill root on a shared file system keeps the directories of other nodes. A run file whose morsel size or length is not in the file, a spilled group-by part past 4 GiB, and a write that makes no progress are now errors; `DFTRACER_UTILS_SPILL_COMPRESS` is read without regard to case, and `on` in a build without zstd logs a warning.
- Make `group_by(...).cummax()` and `cummin()` order a NaN as the greatest value and group float keys by value (negative zero and zero are one group, every NaN is one group), as the window plan always did. The whole-column `Series.cummax()` skips a NaN and is unchanged; the two rules differ.
- Make `join`, `explode`, `unpivot`, `to_dummies`, `take` and `group_by_dynamic` hand on their output in morsels that fit a quarter of the memory budget, and let a cross join spool a right side larger than a quarter of the budget instead of holding it. `to_dummies` also spools a quarter of the budget instead of all of it and no longer builds a morsel as wide as its distinct values times the whole morsel; at an 8 MiB budget it holds 14 MiB above its baseline instead of 27 MiB. A registry frame op no longer writes its input to a spool before it reads it all back.
- Run a registry frame op that has a native lazy op of the same name (`unique`, `sort_by`, `group_by`, `join`, `topk` and others) as that op, so it follows the memory budget, and run a `column_op` whose op is elementwise one morsel at a time. A spilled `group_by` with dyn aggregates now merges and finalizes one spill part at a time under the column names of all parts, instead of holding every group in one state. A registry frame op maps the part of its input past a quarter of the budget from a spill file, a plan with an op that can expand its input (a join, an explode, a registry frame op, a `group_by_dynamic` with overlapping windows and others) no longer takes the whole-column path on a resident source, and a `topk` whose `k` rows, at the width of the first morsel, do not fit half of the budget is cut from the spilling sort. A resident frame larger than half of the automatic budget streams under it too. `group_by_dynamic` hands on each window once a time past its end has been seen and holds only the open windows: half a million sliding windows over 1M rows hold 6 MiB above the streaming baseline at an 8 MiB budget instead of 79 MiB. A time that goes back now raises `std::invalid_argument` (`ValueError` in Python) in the lazy and the eager op; before, such a row went into a wrong window or was dropped. A sort of an input that sent only rowless morsels, such as a group-by of no rows, now hands on its typed columns instead of no morsel.
- Run `cumsum`, `cummax`, `cummin`, `cumprod`, `cumcount`, `shift` (non-negative), `diff` and `ffill` of a group-by as one native plan step over numeric columns, instead of a window, a sort by row number and a projection. With no memory budget, or a small input whose groups fit a quarter of the budget, it is one hash pass in input order and no sort; otherwise the input is spooled, sorted by (keys, row), streamed through a pass that keeps one group's state, and sorted back by row, so memory stays near the budget whatever the number of groups. Results are those of the window plan (null handling, output types, overflow errors), checked against the window plan itself over every integer and float width with nulls, NaN, infinities and negative zero, with and without keys, and with no budget and a small one. A float key groups by value (negative zero and zero are one group, every NaN is one group), and NaN is the greatest value for `cummax` and `cummin`, as in the window kernels. A single numeric key is grouped on its 64-bit value with no key string. It is 12 to 26 times faster than the window plan on 2M rows and 20,000 groups (0.03 s against 0.44 s for `cumsum`, `cummax`, `shift`, `diff` and `ffill`, 0.016 s for `cumcount`, in memory, on one Mac; run `group_transform_bench` to measure it).
- Make the lazy window stream under a budget: a chunk of the sorted input may end inside a partition, so a partition, or an input with no partition columns, larger than the budget no longer has to fit in memory. This covers running sum, product, min, max and forward fill, `row_number`, `rank`, `dense_rank`, `lag`, `lead`, `delta` and `rate`, row frames and range frames of min, max, count, integer sum, quantile, distinct count and arg min and max, float sums and means of row frames, and `sessionize`; and, from per-partition figures collected while the sort reads its input, `ntile`, `percent_rank`, `cume_dist` and frames over a whole partition (count, min, max, integer sum). It therefore covers `cumsum`, `cummax`, `cummin`, `cumprod`, `cumcount`, `shift`, `diff`, `ffill`, `bfill`, `rolling_*`, `rank`, `head`, `tail` and `nth` of a group-by. Results are identical to the window over the whole input (checked for every function above, with one, many and no partitions). Running functions are given a seed row that holds their value so far, counts and ranks are shifted by the rows already emitted, and lag, lead, delta, rate and the frames are given the rows around the cut. Variance and standard deviation frames, frames from the partition start (count, integer sum, min, max, float sum, mean and variance over a row frame), float sums and means over a range frame, collect frames and `first_value`, `nth_value` and `last_value` stream the same way, from state carried across the cut that repeats the kernel's floating-point steps; `last_value`, the shift of a variance and a window with more partitions than the figures table holds (an eighth of the budget) take their figures from one pass over the sorted stream, which is spooled (a quarter of the budget in memory, the rest on disk) and read back in step. A single partition over a million rows at an 8 MiB budget now peaks at 28 MiB above the baseline instead of 174 MiB. Frames to the partition end start from the partition's figures and drop the rows behind them: count, sum and mean over a row or a range frame (the rows with a missing order value get a frame of their own, and its float sum is replayed in a second pass over the spool, so the bits are the kernel's), and min, max, variance and standard deviation over a row frame (the sorted spool is also read backwards once, for the best of the rows still ahead and for whether the rows left are all equal). The sum, mean, variance and standard deviation over a whole partition come from the figures (a variance in a second pass over the spool). A text min or max from the partition start carries its best value across the cut, also when its frame reads rows ahead. A window may mix range frames with row frames. Still held whole, one partition at a time: quantile, distinct count, arg min, arg max and collect frames from the partition start or to the partition end, min, max, variance and order-statistic frames over a range frame that ends at the partition end, float sums, means and variance over a range frame from the partition start, and running functions mixed with ranks or look-around or sharing a column; `nth_value` holds back `n - 1` rows.
- Sort by integer, Bool, float and string keys, with any number of keys, through one stable radix argsort per key (last key first) instead of a comparison sort over every key: `sort_by_multi` on 4M rows and two Int64 keys takes 0.85 s instead of 1.9 s in memory and 1.1 s instead of 1.9 s at a 16 MiB budget, and a string key is ranked once instead of compared byte by byte. A float key now has one valid order in the sort kernels: every NaN is one value above infinity and `-0.0` equals `0.0`, so ties keep input order (before, `sort_by_multi` over floats with NaN compared NaN equal to everything, which is no order). `unique` and the scalar compare keep their order.
- Bound the memory of a spilled sort: one that wrote more runs than it can read at once now merges groups of runs into longer ones first (the fan-in follows the budget and the run morsel size, runs are written in morsels of about 128 KiB), so its memory no longer grows with the input: a group-wise transform over 16M rows at a 16 MiB budget peaks at 96 MB, where the single-pass merge reached 543 MB.
- Plan the lazy `compare_agg` as a rename, an outer join, a sort and two `with_column` steps, so it spills with the join and the sort instead of collecting both plans: 4M-row inputs with 2.5M groups each peak at 88 MB at a 16 MiB budget instead of 1.2 GB. When both plans know their columns and types the names and types of `l_`, `r_`, `delta_` and `pct_` are in `schema()` and a key mismatch throws when the plan is built; otherwise both sides are spooled, their names and types are read off the spools, and the same plan runs over them. The right plan of a `join` now runs under the budget of the plan that joins it when it has none of its own.
- Make the lazy `pivot` spill: it spools the (index, on, value) cells, aggregates them with the spilling group-by, sorts by the index with the spilling sort and widens the sorted cells a bounded batch of index values at a time, so memory stays near the budget instead of holding the input and the whole output. On 4M rows with 2.5M index values and 64 `on` values at a 16 MiB budget the process peaks at 76 MB instead of 3.5 GB; the output (index values ascending, columns by ascending `on` value, nulls where a cell is absent) is the same as before.
- Make a spilled `group_by` about 3.4 times faster at a 16 MiB budget on 4M rows with 2.5M groups (1.75 s instead of 6.0 s, peak 56 MB; in memory it takes 1.0 s). A hash part is merged first and split again only when its merged state really exceeds the budget (it was split by a size estimate, which rewrote about 1 GB in 340,000 pieces of 3 KB), a split folds its blobs into one state before it writes, pieces are cut from the state without re-hashing their groups, and spill blobs write each field statistic as a bit mask plus its nonzero words (`agg_serialize(state, true)`); the blobs the rollup store keeps are unchanged.
- Write View exports, indexed exports and aggregate exports through `GzipLineWriter`, deleting their own write loops. The indexed export now compresses and parses members in parallel (each worker folds its members into its own bloom slice): exporting the 2M-event bench trace with an index takes 0.68 s instead of 3.1 s. View export keeps its unordered parallel writes for parallel file systems through the writer's unordered mode and per-worker producers, at the same speed (176 ms); the aggregate export gives the same output at the same speed. The writer holds at most the memory budget (a third of available memory by default) ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Write the Python export sink, the file compressor (`dftu.file.compress`), the rechunker and the plugin trace writer through `GzipLineWriter`, deleting their own compress and write loops. Their outputs decode to the same bytes; members now end at line ends after the member size (the file compressor cut at raw byte counts, the rechunker started members with a newline), compression runs in parallel, and a file without a final newline keeps its last bytes. The plugin host writer ABI is unchanged ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Write the output of `dftracer_split`, `dftracer_pgzip`, `dftracer_genesis_gen_dist` and the fake trace writer through `GzipLineWriter`, deleting their own write loops. Every file decodes to the same bytes as before; members now end at line ends after the member size, so `dftracer_genesis_gen_dist` no longer writes a whole run as one member (new `--member-size`, default the checkpoint size) and `dftracer_split` no longer leaves an empty last chunk file. `GzipLineWriter` gains a final tail without a newline at close, caller-named parts with a header and footer member each, and a report per completed part. On laghos `dftracer_split` takes 4.5 s instead of 5.5 s; `dftracer_pgzip` is unchanged at 0.24 s ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Build a trace's path catalog on demand: `View.columns`, `column_info`, `schema_tree`, Python `TraceViewer.columns` and a duql wildcard path on a trace without a catalog first scan the files that lack one, for the catalog only, instead of listing only the declared fields or refusing the wildcard. This costs one scan once (about 0.25 s for the 53 MB laghos trace and for the 200-counter trace); later calls read the catalog ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Make the first full scan of a trace without a path catalog capture the catalog while it flattens `args`, so it walks each record once instead of twice and interns each path once per worker. On the trace with 200 counter paths the first `sort ts | take 1000` takes 2.33 s instead of 2.80 s (2.13 s once the catalog exists) ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Make the first query on an unindexed trace build its member table at full parallelism: with nothing reading the bytes, the index pass no longer copies every member to its dispatcher, and its channels no longer make workers wait for the ones before them. The index pass for the 53 MB laghos trace (158 members) takes 89 ms instead of 225 ms, so the first collect takes about 350 ms instead of 490 ms (a later one about 225 ms), and 700 ms instead of 790 ms for the same trace in one gzip member ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Make a trace written as one gzip member (plain `gzip`, Python `gzip`) scan in parallel: the index build now splits a member larger than the checkpoint size into pieces at restart points (bit offset and 32 KiB inflate window, the zlib `zran` method), and each piece is its own scan and pruning unit, read with zlib-ng from its restart point while normal members keep libdeflate. On the 53 MB laghos trace in one member a later collect takes 0.30 s instead of 1.8 s and the first collect (index build included) 0.78 s instead of 2.7 s; multi-member traces are unchanged. Line-range reads start at a whole member or the first piece of a split one ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Make reading a trace written as one gzip member (plain `gzip`) linear in its size: the reader, the index build and the member line reader decoded the member again from its start after every 1 MiB they read. On the 53 MB laghos trace in one member the first collect (which builds the index) takes 2.7 s instead of 9.3 s and a later collect 1.8 s instead of 5.1 s; multi-member traces are unchanged ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Make `to_polars` read the native Arrow stream through polars' Arrow import (polars 1.3 or later; no pyarrow needed), make `to_pandas` build a string column from its Arrow array when pandas keeps strings in Arrow (pandas 3 with pyarrow), and make `to_list`, `to_numpy` and pandas string columns decode each dictionary value once instead of once per row. The 1.3M-row laghos genesis frame converts to pandas in 131 ms instead of 657 ms and to polars in 143 ms instead of 715 ms, and `to_list` of a dictionary string column takes 5.4 ms instead of 32 ms; dtypes and values are unchanged. Float16, decimal and dictionary columns keep the native polars conversion, which gives them a different dtype than Arrow does ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `unique`, `nunique` and `value_counts` of a non-float column, `is_in` of a string column and a frame `unique` key rows by value ids built in place (a dictionary once per entry) instead of copying the column flat and building a string per row. On the 1.3M-row laghos genesis frame `value_counts` of `metric` takes 1.7 ms instead of 168 ms, a frame `unique` over `run, metric` 5.5 ms instead of 136 ms, `unique` of `path` 1.3 ms instead of 40 ms and `is_in` 1.4 ms instead of 27 ms ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make column expressions (`with_column`, `filter`, duql `derive`, Python expressions) read their inputs in place instead of copying each one into a flat buffer first, and evaluate a collected (chunked) column chunk by chunk, keeping the result chunked. On the 1.3M-row laghos genesis frame a two-column arithmetic expression takes 1.9 ms instead of 5.4 ms, a string length 0.5 ms instead of 6.3 ms, and a lazy filter over the collected frame that keeps no rows 0.6 ms instead of 82 ms ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `collect` follow the memory budget: once the parts it holds pass the budget (auto by default, a third of available memory), each further part is written to a spill file and read back through a read-only memory map, so the result stays the same frame while the operating system decides which pages stay in memory. Collecting an 8x copy of the laghos genesis trace with a 256 MiB budget peaks at 0.9 GiB instead of 3.3 GiB and takes 2.5 s instead of 1.4 s; the scan's string table is held in memory and is not counted against the budget. The spill file is removed from its directory when it is created, so nothing is left behind ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `collect` of a streamed query return chunked columns (the morsels it read, kept as chunks) instead of copying every column into one buffer, which cuts its peak memory by a third to a half: collecting the 1.3M-row laghos genesis trace peaks at 766 MB instead of 1097 MB and an 8x copy of it at 3.3 GB instead of 6.8 GB, and takes 213 ms instead of 228 ms. Every operation gives the same result on a chunked column; filters and string tests run per chunk, and group-by, join and sort join only the columns they read. `Series.encoding` is 5 for a chunked column. In C++, `Series::data<T>()`, `values<T>()` and `offsets()` give null or empty for a chunked column, as for any non-flat one, so code that reads raw buffers of a collect result calls `materialize()` first; `dftu_series_data` and `dftu_series_offsets` return NULL for it and `dftu_series_materialize` joins it. Plugins receive joined columns. A DataFrame's Arrow stream gives one record batch per chunk without a copy when every column is chunked the same way into flat chunks ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `DataFrame.slice`, `head`, `tail`, `Series.slice` and the row ranges that lazy queries read from an in-memory frame share their columns' buffers instead of copying the rows, for numeric, boolean, string, binary, view, dictionary and selection columns (a list, map or struct column is still copied), and make column expressions slice their string inputs the same way. Slicing the 1.3M-row laghos genesis frame takes 10 ms instead of 66 ms. `Series.slice` and `dftu_series_slice` now take string, binary, view and dictionary columns, where they failed ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make a View scan build each batch's rows from the batch's events without copying them when the filter keeps every event, write validity bitmaps directly and hand numeric columns their buffers without a copy, which takes collecting the laghos genesis trace from 219 to 202 ms ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make a streamed collect build the columns of its final frame in parallel on its runtime instead of one after another, which takes collecting the 1.3M-record laghos genesis trace from 308 to 232 ms ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make a View scan decode records 2.7 times faster on string-heavy traces: the string table takes inserts from many workers without one global lock and never rehashes a string as it grows, a string value is parsed as a number only for a field whose type needs one, and each worker reuses the previous record's sizes and field lookups. Collecting the 1.3M-record laghos genesis trace takes 289 ms instead of 770 ms ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make a sort by one string key whose values repeat (at most a quarter as many distinct values as rows) rank the distinct values once and place rows in linear time, in any layout, and read string keys in place in every other sort; sorting the 1.3M-row laghos genesis counter frame by `metric` takes 39 ms instead of 481 ms ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `sort_by_multi` over one integer column that holds each row position once (such as a row index) place the rows directly instead of sorting, which takes the duql `window` stage from 382 to 324 ms on 1M events ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make the duql `group` fold look up a string key and a `count_distinct` string value without building a key string per row, which takes `group name { d = count_distinct(fname) }` from 93 to 56 ms on 1M events ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `View.from_file` and `View.from_files` use the default index beside the trace, as `View.from_directory` does, so they prune chunks, read the aggregation tier and cache lookups ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `filter`, `take`, `head`, `tail`, `slice`, `drop_nulls`, sort output and join payloads keep view, dictionary and selection columns instead of copying them flat, and make string predicates (`==`, `contains`, `starts_with`, `ends_with`, `matches`, `like`, `search`, `find`, `count`, `len_bytes`, `len_chars`), scalar compares and `in` lists run once per dictionary entry or in place on views ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make a View scan build each string column (`name`, `cat`, `fhash`, `hhash`, string and JSON args) as a dictionary over views when a batch has at most a quarter as many distinct values as rows and as a view column otherwise, pointing into the scan's string table instead of copying the bytes, and make `concat` of string columns in any layout give a view or dictionary column over the parts' buffers. Collecting the 1.3 M-row laghos genesis file peaks at 1.3 GB instead of 2.0 GB ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Change `to_arrow` of a View's string columns to give `string_view` arrays, or dictionary arrays of `string_view` values; `to_list`, `to_numpy`, `to_pandas` and `to_polars` give the same values as before ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `group_by` read a dictionary key once per distinct value per batch and a view key in place, without copying the key column ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Change the `dev` extra to require `pyarrow>=16`, the first release with view types ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Change the index to keep per-chunk evidence for every path whose evidence fits a byte cap, 5% of the file's compressed size and at least 8 MiB, instead of the 1,024 most frequent paths, and to drop evidence that cannot skip a chunk; `path_budget` is now an optional count ceiling, 0 by default.
  Existing indexes rebuild their zonemap, bloom and counts evidence once ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Size each chunk's bloom by its distinct values and record a path missing from a chunk without a bloom, so a test on the path's value skips that chunk ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Make `concat` keep dictionary columns as one dictionary column, and make the C++ plugin SDK and the JIT plugins read strings of dictionary and selection columns; a C plugin reads them with `dftu_series_string_at`, since `dftu_series_offsets` and `dftu_series_data` are null for such a column ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Change `dftracer_genesis_gen_dist` to write one record per run (`gtype` `run`, with the format `version`), per call path (`func`) and per call path and counter (`counter`), with no dftracer `ph`, `args` or envelope, and to store each distribution's DDSketch as base64 `sketch` beside its quantiles, so a file has a fixed set of JSON paths and distributions merge exactly.
  Old genesis files index as `dftracer` and must be written again ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change the built-in `genesis` record schema to read the new records by path, require `gtype` and `run` and store the `runs` row set, so `run -> runs.app` and `from runs` read run keys from the index ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Run a yes/no regex match on a value of 256 bytes or more on Vectorscan when its pattern has a `.*` or `.+` gap, such as `fname ~ "/scratch/.*\.h5$"`, which is 2 to 10 times faster on values of 1 to 4 KB ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Run the raw-line prefilter of a query on Vectorscan when a clause has 4 or more alternatives, such as `name in [...]`, which is 3 to 10 times faster on lines that do not match ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change a regex match that reaches the PCRE2 work limit to run again on Vectorscan, which gives the exact result where it gave unknown ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make a column expression over strings run as fast as the eager `Series.str` call: joining the parts of a chunked result copies each part's bytes whole instead of a row at a time (`concat_columns` of text, shared by every caller), so `with_columns(o=col("s").capitalize())` over 5 million short strings takes 0.0025 s, not 0.0875 s, and the peak memory of a string expression falls by 30 to 35 percent ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make the string predicates (`isalpha`, `isdigit`, `isalnum`, `isspace`, `islower`, `isupper`, `istitle`) stop at the first bad vector of each string when the mean length is 24 bytes or more, and keep the whole-buffer bit mask below that: over 100000 random strings of about 750 bytes they are 3 to 50 times faster than pandas (`isdigit` and `isspace` were level with it), and over strings that are all good they are no slower than before.
  `DFTRACER_UTILS_STRING_PREDICATE=bits` or `rows` forces one strategy ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `Series.where`, `Series.mask`, `DataFrame.where` and `DataFrame.mask` to take a null replacement by default, as pandas does.
  `DataFrame.where(cond)` and `mask(cond)` kept `0` where they changed a value; the series forms required the argument ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change a build over an index with a corrupt column family to fail with an error that names the index directory and says to delete it and build again.
  A corrupt aggregation tier is still cleared and built once more; when that does not cure the index, the error says so ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `group_by` over many groups to hold no array the size of the frame and to free each partition's state once its result is built ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make `group_by` give bit-identical results on every run and for every thread count: the chunked route folds into fixed lanes merged in lane order, the many-group route folds each group's rows in row order, and the packed route takes only aggregates whose bits do not depend on order.
  Before, a float sum, mean or std could differ in the last bits between two runs of the same call ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make the count, sum, min, max and mean cells of `group_by` hold only what the requested aggregates read, and reserve the per-group arrays from an estimate of the groups, so the many-group aggregation of 20 columns over 5 million rows and 200 thousand groups needs about 0.1 GB (sum, min, max) to 0.3 GB (with mean, std and count) above the frame, about what pandas needs ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make a variance or standard deviation in `group_by` keep its moments in three words of the packed group row, 32 bytes a column and group for a standard deviation alone and 56 with sum, min, max, mean and count, where a general state took 112, with the same bits, and stop a column batch after the first from joining key columns it drops ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make `group_by` over many groups write its aggregate and key columns straight into the output, at each group's final row, instead of building small columns for each of the 64 hash partitions and joining them: no per-partition columns are held at once and there is no concat or reorder copy, and the values, null masks, dtypes and group order are unchanged. Shapes it does not write (a temporal, decimal, binary or json key, a text, list or boolean aggregate column, order-dependent state) keep the old path. The column batches take 8 MB of cell state a pass instead of 32 MB, so at 200k groups a pass is one column; the environment variable `DFTRACER_UTILS_GROUPBY_STITCH` forces the old path for tests, and `agg_in_place_finalizes()` counts the group-bys that took the new one.
  Over 5M rows, 200k groups and 20 value columns the memory above the frame fell from 0.38 GB to 0.14 GB for sum, min and max and from 0.91 GB to 0.32 GB for sum, min, max, mean, std and count.
  Aggregates that keep moments over many columns run a few columns at a time.
  The sums of a many-group aggregation can differ in the last bits between runs, as they already could in the other many-group routes ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).

- Change `dftu_series_cut` to take a trailing `int32_t flags` (`DFTU_CUT_RIGHT`, `DFTU_CUT_INNER`; 0 keeps the old result), and the `dftu.series.cut` op to take it as a fourth operand.
  A caller of the function must pass the new argument; there is no old entry point ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `Series.rank` to leave a float `NaN` unranked, as it does a null: the row gets a null rank and is not counted by `rank(pct=True)`, where it took a rank like any value and moved the rank of every row after it ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `dftu_dataframe_join` and `dftu_lazyframe_join` to take a trailing `int32_t nulls_equal` (0 keeps the old rule), and the `dftu.frame.join` and `dftu.lazy.join` ops to take it as a seventh operand; `OwnedLazyFrame::join` takes `bool nulls_equal = false`.
  A caller of either function must pass the new argument; there is no old entry point ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `Series.replace` of a value its column type cannot hold (a number on a string column, a string on a numeric one) to leave the column unchanged, as pandas does, where it raised `TypeError`.
  A replacement the column cannot hold still raises ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `set_union` to give each value in full.
  A float prints as the shortest text that parses back to the same value, where it printed six decimals (`0.1234567891` became `0.123457`), and an empty string is kept, where it was dropped.
  A string value that contains the separator `\x1e` now fails with an error that names the separator and the group, where it read back as two values.
  A column of a type other than string, bool, integer, float or a list of those fails with an error that names the type.
  The trace View already printed floats this way; the dataframe engine now agrees ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `count` of a column inside an aggregation to count the group's non-null values, where it counted every row of the group.
  This covers `col("x").count()` in `group_by().agg` (default output name `count_x`) and the trace View's `F.x.count()`, which counts the rows where the field is present, as the View engine already ran a counted field.
  C++ and the C ABI gain `agg_count_valid` and `dftu_agg_count_valid` for the same aggregate.
  The group row count is unchanged: `count()` with no column, `F.any.count()` and the `"count"` spec.
  A mean rebuilt as `sum / count` of a column with nulls is now right; the workaround `col("x").is_not_null().sum()` is no longer needed.
  Two `F.x.count()` in one aggregation share the output name `count`, so give each a separate plan ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change a reduction the engine does not define to fail instead of returning 0: `sum` or `mean` of a string column, `sum` of a timestamp column, and a code other than sum, min or max passed to `dftu_series_reduce`.
  `dftu_series_reduce` returns a scalar tagged `DFTU_SCALAR_TAG_ERR` that carries a `dftu_error` naming the operation and the type, the C++ `Series` methods throw `DFTUtilsException`, and Python raises `TypeError`.
  Before, the call logged an error and returned 0 (the maximum, for a count or mean code).
  `dftu_scalar` gains the tag and its union a `err` member, so code that reads a scalar by tag handles the new tag ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change a duql string literal that holds a backslash before a quote or a doubled backslash to mean one character less.
  Any other backslash stays in the string, so regexes such as `"\d+\.h5"` read as before ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Remove the re-export of `F`, `Field`, `Expr` and `Value` from `dftracer.utils.duql`.
  Import them from `dftracer.utils` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change the engine `asof` tolerance (`DataFrame.asof`, `LazyFrame.asof`, `dftu_dataframe_asof` and the `dftu.frame.asof` op) to a double in the units of `on`.
  A fraction bounds a float time column, and integer times compare with its floor ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Remove the `DUQL_LOOKUP_MAX_ROWS` and `DUQL_LOOKUP_MAX_BYTES` caps from `in`, `not in` and sub-queries correlated by `==` keys.
  A top-level `k in (...)` in the leading `where` still filters the scan, and every other such term runs through the engine join, which spills to disk over the memory budget.
  Such a term runs after the scan, so the query cannot be exported with `sink_json`.
  `asof`, `overlap`, range-correlated sub-queries, arrows and uncorrelated scalar sub-queries keep the caps ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Remove the row and byte caps from the duql `lookup` stage, plain and `into`.
  A side that outgrows `DUQL_LOOKUP_MAX_ROWS` and `DUQL_LOOKUP_MAX_BYTES` is joined by the engine, spills to disk over the memory budget and is not cached ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Make a duql correlated sub-query that mixes `^.` with the sub-query's own fields on one side a compile error.
  It used to read both fields from the enclosing row ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Change `Series` and `DataFrame` pickles to the native frame format (`to_bytes`).
  Pickles of an earlier version do not load ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Change a list with mixed value types in `Series.from_list` to raise `ValueError` instead of a pyarrow error ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Change the duql lookup cache and the stored row sets of a source (the `from files` rows and the `file_path`, `host_name` and `rank` group keys) to a native frame format instead of Arrow IPC.
  Row sets stored by an earlier version read as stale and rebuild on the next index build.
  A cache entry in another format is recomputed ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Change a path-decoded schema to always index its duration, entity, lane and name fields, as it does for its time field ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change an index build to keep an array or object of more than 256 children as one JSON leaf.
  Records of huge arrays or maps add a bounded number of catalog paths and zone keys, and queries still read every element ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make duql and the DataFrame string kernels share one pattern engine.
  Literal patterns such as `like "abc%"`, `"%abc%"` and `"text" in x` run on a SIMD substring search.
  Other `like` patterns search their literal parts the same way.
  Regexes run on PCRE2, with its JIT where available, after a SIMD check for the literals every match needs.
  Case-sensitive `like` and regex filters also give the raw line pre-filter needles, so a View scan parses only the lines that hold them ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Limit the work of every regex match.
  A string that reaches the limit gives unknown in duql and null in a DataFrame kernel, instead of a hang or a crash ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make an `in` list over an args field prune chunks by their min and max, not only by bloom filters ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make the View schema come from the path catalog.
  The schema now lists a field that only some events of a name carry.
  Each column takes its type from every record, not from the first event of each name.
  A column can gain a wider type, such as `float64` where a later event holds a double ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make an `in` or `not in` list of 16 or more strings use a hash set.
  A filter with thousands of values now costs one lookup per event ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make views skip lines before they parse them when a line cannot hold the `==` or `in` values of the filter.
  On a 1M-event trace, a selective name filter runs in about half the time.
  `name` queries are 21 to 29 percent faster in `index_bench`.
  Filters without such values are unchanged.
  The reader uses the same test ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make the frame ops `window`, `gap_fill`, `asof` and `interval` native kernels that no longer convert to Arrow.
  They work in every build, with or without `DFTRACER_UTILS_ENABLE_ARROW`, and so do duql `session`, `window` and `lookup ... asof`.
  Results, C ABI entry points, op names and Python methods stay the same ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Move the C++ frame op types from `utilities::common::arrow` to `dataframe` in `dataframe/frame_ops.h`.
  The `WindowFunc` enumerators, such as `WindowFunc::RowNumber`, are now CamelCase ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Make the Python conversions work without pyarrow.
  This covers `Series.from_list`, `s[i]`, slices, `to_list`, `to_numpy`, `to_pandas()`, `to_polars()`, `DataFrame.to_dict`, `DataFrame.from_numpy` and `DataFrame.from_dict`.
  `from_arrow`, `to_arrow` and `to_pandas(arrow=True)` still use pyarrow ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Make `gap_fill` take an integer time column only.
  A floating time column was never reachable from `DataFrame`, the C ABI or Python ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Change the `sessionize` window function to measure the gap from the latest end of the session so far.
  A row with a null time now gets a null session.
  Before, it kept the current session number ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change the `dftu_window_spec` C struct and the C++ `WindowSpec` to keep the parameters that only some window functions read in one union.
  In C, the fields are `param.offset`, `param.frame`, `param.rate` and `param.session`.
  In C++, the type is `WindowParams`, with `window_spec`, `frame_spec`, `rate_spec` and `session_spec` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make times in duql and the View use the units of the record schema.
  This covers `time_range`, `bucket` widths and keys, `time_bucket_min`, `busy()` and `active()`.
  `call_tree` and `flamegraph` write `ts`, `dur`, `total` and `self` in the role units, as floats when a unit is not microseconds.
  `View::time_scale` on a path schema raises an error, so read the units from the schema fields ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a declared schema field convert values to its type.
  `"42"` and `42.0` become an `int`, number text becomes a `float` and any scalar becomes its JSON text for a `string`.
  A value that does not convert reads as null and is counted ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change a duql `let` without `from` to read `data`, as the main query does.
  Source row sets still read `all` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a column that a scan `select` dropped a compile error that names the columns left.
  Before, it was a column of nulls ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `phase` on a path schema raise an error ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change record schema detection to judge a schema on the records its `data` row set keeps.
  Metadata lines no longer match or miss a schema.
  Detection reads past leading metadata to 1000 records, up to 16 MiB of text ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make the dftracer schema require `ts` besides `ph` and `name`.
  Chrome trace events are dftracer, and a log with only `ph` and `name` is generic ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change schema choice when several schemas match.
  Equal required-field counts prefer a user schema over a built-in one.
  A schema whose fields are all optional is chosen when any declared path is present and no schema with required fields matches ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make schema paths resolve as queries read them, with flat dotted keys and array indexes ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `explain_file_schema` report `records`, the objects that no schema treats as metadata.
  It caches its result per file by path, size and modification time ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a View of many files take the schema of the files that have records.
  An empty file or a file with metadata only takes no vote.
  A View of such files only is generic, or dftracer when one file holds metadata ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `dftracer_server` pick its schema from every file instead of the first ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a View, `TraceViewer` and `dftracer_view` read the source `data` row set by default.
  dftracer metadata records (`ph` `M`) are no longer returned unless you ask for `all()` or `--all`.
  `phase("metadata")` still selects only metadata records ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Replace the recipe JSON key `include_metadata` with `all` (bool) ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change a bare field name to read `args.<name>` only when the source sets `def args_fallback = true`.
  The dftracer and genesis sources set it.
  For generic files, `x` no longer reads `args.x`, so write `args.x` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make the `rank`, `file_path`, `file_name` and `host_name` group keys read the `ranks`, `files` and `hosts` row sets ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `dftracer_view`, `dftracer_run`, `dftracer_index` and the plugin host write a gzip copy of a plain trace under `split/` and read it.
  Building an index for a plain file elsewhere now fails with an error that names the file.
  Before, it wrote an empty index ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make existing dftracer indexes rebuild on first use ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Rebuild indexes that were built before this release.
  The index catalog now lists empty arrays and objects, which `exists()` relies on ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change the stages after the scan to treat a missing field and a JSON `null` as the same null cell.
  `x is null` and `x is missing` are true for both, and `exists(x)` is true for neither.
  DataFrame masks follow the same rule.
  A leading `where` still tells them apart ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make an integer result of duql arithmetic outside int64 unknown, as in a column.
  `int(x)` gives an int64 ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `dftracer_view --save-recipe` refuse `--duql`.
  Write the filter into the recipe instead ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change regexes to use the duql dialect, the common subset of RE2, PCRE2 and Vectorscan.
  This applies in duql (`~`, `~*`, `!~`, `!~*`, `extract`) and in the DataFrame kernels `str_matches`, `str_search`, `str_extract` and `str_findall`.
  Backreferences, lookaround, atomic and possessive groups, recursion, callouts, `\C`, `\K` and `(*VERB)` are compile errors.
  A kernel returns NULL for them ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change `like` and `str_like` so that `%` matches newlines too and `_` matches one UTF-8 character instead of one byte.
  A `str_like` pattern with an inner `_` costs about 0.5 ns more per row ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change a duql `like` to have no escape character unless `escape` names one.
  Before, `\` was a literal character there ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change `str_like` so that a `\` before anything other than `%`, `_` or `\` makes the pattern invalid (NULL).
  Before, it was a literal.
  `str_like` keeps `\` as its escape character ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a string compared with an object or array unknown, so the filter drops the record.
  Write `json(x) == "..."` instead, which uses canonical JSON with no spaces and sorted keys.
  This includes fields that a record schema declares as `json` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change duql filters to use three-valued logic on every path.
  The paths are the JSON scan, the indexed reader, folds, the aggregation tier, plugins and DataFrame masks.
  A condition on a missing or null field, or across types, is unknown, and a filter keeps only true records.
  `x != 1`, `x not in [...]` and `not (x == 1)` no longer keep records without `x`.
  A field present as `null` no longer falls back to `args.x`.
  Integers and doubles compare exactly, without rounding to a double.
  A `DataFrame` mask on a missing column or a cell of another type gives null rows, which the mask drops.
  Before, a missing column threw an error.
  `Series` `&` and `|` use Kleene logic when either side has nulls, so `between(..., "neither")` is null at a null.
  See "Missing, null and unknown" in the duql reference ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Rename the filter language to duql on every surface.
  The old names are removed and have no aliases.
  In Python, rename the module `dftracer.utils.query` to `dftracer.utils.duql`.
  Rename `TraceViewer.query()` and the Dask `query()` to `duql()`.
  Rename `DFTUtilsQueryError` to `DFTUtilsDuqlError` and `Expr.to_query()` to `to_duql()`.
  Rename the `query=` argument of the dfanalyzer readers and `Indexer.explain(query)` to `duql`.
  In C++, rename the namespace `dftracer::utils::query` to `dftracer::utils::duql`.
  Rename the headers `dftracer/utils/query/` to `dftracer/utils/duql/` and the library `dftracer_utils_query` to `dftracer_utils_duql`.
  Rename `View::query()` to `View::duql()`.
  Rename `QueryError`, `QueryParseError` and `QueryErrc` to `DuqlError`, `DuqlParseError` and `DuqlErrc`, and the error code `QUERY` to `DUQL`.
  In the C ABI, rename `dftu_query` and `dftu_query_*` to `dftu_duql` and `dftu_duql_*`.
  Rename `DFTU_QCMP_*` to `DFTU_DUQL_CMP_*`, `DFTU_QMATCH_*` to `DFTU_DUQL_MATCH_*` and `DFTU_TOK_QUERY` to `DFTU_TOK_DUQL`.
  In the plugin ABI, rename `plugins/abi/query.h` to `plugins/abi/duql.h`.
  Rename `DFTU_SVC_QUERY` ("dftu.svc.query@1") to `DFTU_SVC_DUQL` ("dftu.svc.duql@1").
  Rename `query_compile` and `query_matches` to `duql_compile` and `duql_matches`, and the plugin field `plan_query` to `plan_duql`.
  Rename the plugin config key `"query"` (`--parg query=`) to `"duql"`.
  The plugin ABI fingerprint changes, so plugins built against the old headers fail to load and you must rebuild them.
  Rename the CLI option `--query` to `--duql` on `dftracer_view`, `dftracer_stats` and `dftracer_comparator`.
  `dftracer_info --query` keeps its name.
  Rename the server and web UI parameter `query` to `duql`.
  Rename the view recipe and comparator config key `"query"` to `"duql"`.
  `DataFrame.query`, `Indexer.query_file_*` and the query cache keep their names ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Reserve the words `null`, `is`, `between` and `escape` in queries.
  Write a field with such a name in backticks ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `-` always an operator, so `a-b` is a subtraction.
  A query that starts with a stage name, such as `sample == 1`, needs backticks around the field ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Remove the C++ functions `query::tokenize` and `query::parse_tokens` and the types `query::Token` and `query::TokenKind`.
  Use `duql::parse` instead ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Move rollups and materialized views to a query cache beside the index, in `.dftindex-cache/rollups` and `.dftindex-cache/views`.
  `DFTRACER_CACHE_MAX_BYTES` caps each store (default `2G`) and each store drops its least recently used entries first.
  A cached result also depends on the record schema, so a schema override does not reuse the result of another schema.
  Deleting `.dftindex-cache` changes no query result ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Stop reading rollups stored inside an index and old `.dftindex-views` folders.
  The next build clears the rollups inside an index.
  Delete `.dftindex-views` to free its space ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Store the aggregation tier as the `dftracer.agg` extension, with one manifest entry for each aggregated file.
  A changed `AggregationConfig` or a changed aggregated trace clears only the tier and aggregates every file again, instead of deleting the whole index.
  Members, the bloom tier, plugin extensions and rollups stay.
  Only an index in another format is rebuilt whole.
  Queries use the tier only when every file of the view has a current entry and read the traces otherwise.
  `IndexStatus::aggregation_needs_rebuild` now means the next build rebuilds the tier ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Rebuild aggregation tiers built before this release on the next aggregation build ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Replace `AggregationConfig::compute_hash` with `params_hash` (64 bits) ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Replace `IndexDatabase.write_agg_global_config` and `IndexDatabase.write_agg_file_markers` in Python with `write_agg_config(aggregation_config)`.
  Each file's entry comes with its SSTs ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `EventAggregator` take no config hash ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Rebuild plugins built before this release.
  They fail to load with an ABI version error because the plugin ABI fingerprint changed ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Change `dftracer_genesis_gen_dist` records to carry only the `run` id.
  `app`, `system`, `unique_input`, `nodes`, `ppn` and `papi_set` are on the run's `RUN` line alone.
  Read them as `run -> runs.<key>` instead of `args.<key>` and regenerate existing output to use the new layout ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `GET /api/viz/events` stop returning metadata records, which the viewer never used.
  A request whose filter rules out every chunk now answers in about 10 ms instead of 110 ms on a 1.4M-event trace ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make views and the reader drop lines before parsing them when a `==`, `<`, `<=`, `>` or `>=` filter on a number cannot hold for any value written after the field's key.
  On a 1.4M-event trace a viewer time window request goes from 115 ms to 98 ms ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `GET /api/viz/untimed` sort the records of a query once and serve every later page from the server's result cache.
  A later page takes about 1 ms instead of 100 ms ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make the viewer's density requests read the time before a zoomed-in window in one scan instead of two.
  Cold zoom-ins of a 1.4M-event trace are about 30 percent faster with the same result ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make an arrow filter that matches more than 4096 keys skip pruning.
  It still returns the same rows ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make an index build write the evidence of a file one chunk at a time.
  On a trace with 4000 args paths the peak memory of an unbounded build drops from about 1.5 GB to 885 MB ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Bound automatic evidence with a path budget.
  Besides the fixed fields and the named ones, the `path_budget` (default 1024) most frequent args paths of each file get a zone map and a bloom.
  The other paths can still be filtered on but never skip a chunk.
  `BloomOptions::auto_fields` and `ChunkIndexerConfig::auto_fields` become `path_budget`.
  Python `BloomConfig(auto=...)` becomes `BloomConfig(path_budget=...)`.
  `dftracer_index --no-auto-dimensions` becomes `--path-budget 0` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make each pruning extension record its own configuration hash.
  A changed bloom setting rebuilds only `bloom` and a changed value-count cap rebuilds only `counts` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make a View filter that uses only `ts` prune chunks by their time range instead of reading every chunk ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make a View filter on a file path or host name, such as `fhash -> files.path == "/data/a"`, skip the chunks the index rules out.
  Before, it read every chunk ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Change the index on-disk layout to a new format version (1).
  Existing indexes are rebuilt once on the next build.
  The aggregation, system-metrics and rollup data are unchanged ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `build` rebuild the bloom tier when its false positive rate, expected entries, auto-field settings or value-count cap change.
  Before, it compared only the indexed fields.
  Asking for fewer fields still does not rebuild.
  `Indexer::build` and the Python `Indexer` now rebuild an index from an older schema ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
  Before, only the reader and the server checked the version.
- Add a trailing `truncated` field to `dftu_indexer_report` and `dftu_indexer_file` in the C ABI ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Rename C++ `index::gzip::Indexer` to `index::gzip::CheckpointIndexer` and `IndexerFactory` to `CheckpointIndexerFactory`.
  They live in `index/gzip/checkpoint_indexer.h` and `checkpoint_indexer_factory.h` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make Python `Indexer.build()` and `ensure_indexed()` run on `Indexer` and raise when a trace cannot be read.
  Before, they left the trace in `needs_work`.
  `dftracer_event_count` fails the same way.
  Python `CheckpointIndexer.need_rebuild()` and `exists()` raise on an error instead of returning `True` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Change the index module to use `ankerl::unordered_dense` maps and sets instead of `std::unordered_map` and `std::unordered_set`.
  This includes the results of the `IndexDatabase` query calls, where string keys use `StringViewMap` and `StringViewSet`.
  Iteration order is now insertion order.
  Any later insert or erase invalidates a reference into one of them ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Move the indexing code into one module, `dftracer/utils/index/`, with a namespace for each layer.
  The layers are `index/store`, `index/gzip`, `index/extensions`, `index/schemas/dft`, `index/build`, `index/plan` and `index/cache`.
  `trace/indexing/indexing.h` is now `index/index.h`.
  Only headers that another public header or the documented build workflow needs stay installed under `include/dftracer/utils/index/`.
  The index classes drop the `Utility` suffix, so `ChunkIndexerUtility` is `build::ChunkIndexer`, `IndexBatchBuilderUtility` is `build::BatchBuilder`, `IndexResolverUtility` is `build::Resolver`, `ChunkPrunerUtility` is `plan::ChunkPruner`, `AggregatorUtility` is `schemas::dft::agg::Aggregator` and `DftracerTraceWriterUtility` is `schemas::dft::agg::DftTraceWriter`.
  No forwarding headers or namespace aliases remain ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make a duql duration beside a product or quotient of a timed field an error.
  Before, `where dur / 1000 > 0.5ms` compared `dur / 1000` with 500 and matched nothing ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make a missing or JSON `null` group key in View trace `group_by` its own group, shown as null.
  Before, it merged with `""` and showed as `""`.
  The same holds in counter export, the `ViewSession` join and rollups.
  Old rollups are recomputed because the rollup format changed ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a line longer than the read buffer an error instead of the silent end of the stream ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a View scan that cannot read a file's metadata, such as a plain file or a missing trace, raise an error with the cause.
  Before, it returned no rows ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Prune path-decoded files by zone map for equality and `in` filters on fields named `name`, `pid`, `ts` or another dftracer field.
  `exists()` on these fields now prunes by the catalog ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make plugins read path-decoded files with the file's own column names in `on_batch`, `transform`, `trace_read` and duql matches.
  Before, they got dftracer columns such as `name` and `args.x` that the records do not have ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make the window functions `running_sum`, `frame_sum` and `delta` exact for integer columns.
  Over an unsigned column, `running_sum` and `frame_sum` give `uint64`.
  A result outside its type is an error that names the function.
  Before, a `uint64` value at or above 2^63 or a sum outside `int64` wrapped ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Make integer `sum` in a group aggregation stay an integer and give null when the sum is outside the type.
  This holds for Int64 and Uint64, spilled partials included.
  Before, the sum wrapped ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `merge_shard_set` refuse shards that were aggregated with different configs.
  Before, it merged their rows ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `dftracer_view --time-range min,max` exclude `max` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Replace `IndexDatabase::resolve_name_to_hash` with `resolve_name_to_hashes`, which returns every hash for a name ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Change the C++ `WindowColumn` to read its column names through `value()`, `time()` and `end()`.
  Set them through `set_value`, `set_time` and `set_end` after `func`, and an empty name means no column ([cd9b4e3](https://github.com/llnl-asr/dftracer-utils/commit/cd9b4e3d6d2d)).
- Move the per-morsel name state of a C++ `Morsel` behind `dyn_state()` ([cd9b4e3](https://github.com/llnl-asr/dftracer-utils/commit/cd9b4e3d6d2d)).
- Store the index pruning evidence as the extension kinds `zonemap`, `bloom`, `counts` and `postings`, and move the other dftracer statistics to `dft.stats`.
  Chunk decisions do not change ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Change a group-by over many groups to aggregate each hash partition of the rows alone, so the state is one copy of the groups instead of one copy per thread.
  The partitioned driver now runs for any integer key and for a string key of any length, above 262,144 rows with at least 2,048 groups in a probe, where only a string key of at most 16 bytes took it.
  Measured on 20 nullable value columns with a string and a small integer key: 5,000,000 rows and 200,000 groups took 1.36 s and 7.10 GB above the process level, now 0.22 s and 0.38 GB; 1,000,000 rows and 200,000 groups took 0.61 s and 4.13 GB, now 0.08 s and 0.22 GB.
  The result, its values and its group order are unchanged.
  `benchmarks/groupby_analyzer_bench.py` measures time and peak memory in a fresh process per case and has a `--gate` mode ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `to_pandas`, `to_numpy` and `to_list` of integer, float, bool and string columns to convert in one native pass.
  `to_pandas(nullable=True)` of 20 numeric columns with nulls at 5,000,000 rows takes about 55 ms where it took 129 ms to 1.8 s, a bool column with nulls 2 ms, and the benchmark's 22-column frame 50 ns per row (0.25 s at 5,000,000 rows, 1.94 s before).
  `to_list` of 5,000,000 integers with nulls takes about 56 ms, near the 50 ms Python needs to build such a list.
  Rows with the same text share one `str` object, so a column of repeated names allocates once per distinct name.
  `to_pandas()` of a float column with nulls costs about 0.7 ms more per 5,000,000-row column than before; the nullable form is faster ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `materialize` of a dictionary or selection column to keep the nulls the view itself holds.
  A dictionary-encoded string column with a null read back as an empty string through every conversion, where the null stayed null before the dictionary was built ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Change `partial_arrow_view_groupby` in `dftracer.utils.dfanalyzer` to emit `{c}_m2`, `{c}_mean_hi` and `{c}_mean_lo` in place of `{c}_sumsq`, and `finalize_view_partials` to derive `std` from `m2`.
  A variance rebuilt from a sum of squares lost every digit when the mean was large next to the spread (durations near 1e9 with a spread of 3 gave a relative error of 1.0).
  Merge the partials of a view row with the new `merge_view_partials(df, full_cols, sum_cols, min_cols, max_cols, set_cols, flatten_fn)` in place of a `groupby().agg` dict; it merges the moments with the pairwise formula and the sum, min, max and set columns by their own rule, in the partials' column order. A caller that merged `{c}_sumsq` with a plain sum now fails with a `KeyError` naming the column ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Group the guides by task into seven sections that open from the guides page and collapse in the sidebar.
  Update the guides, tutorials and API reference to the API of this release ([98bba74](https://github.com/llnl-asr/dftracer-utils/commit/98bba745c6d5)).
- Version the plugin ABI, the index format and duql by hand in the new `VERSION` file (`abi: 0.0.1`, `index: 1`, `duql: 0.1`), in place of a hash of the ABI headers.
  A comment edit in an ABI header no longer rejects every plugin.
  Rebuild your plugins against this release, because the host loads only a plugin with the same ABI version ([c329c07](https://github.com/llnl-asr/dftracer-utils/commit/c329c07237e7)).
- Make a duql query declare its version as `duql 0.1`, or `duql 0` for the major version alone.
  A query runs when its major version equals the engine's and its minor version is not greater.
  A query that declares `duql 1` now fails, so write `duql 0.1` or drop the line ([c329c07](https://github.com/llnl-asr/dftracer-utils/commit/c329c07237e7)).
- Take the release version of a CMake build from the git tag, or from scikit-build when it builds the wheel, in place of a version written in `CMakeLists.txt` ([c329c07](https://github.com/llnl-asr/dftracer-utils/commit/c329c07237e7)).

### Added

- A provenance graph extractor and a `/api/prov/graph` endpoint in the viz
  server. It assembles entities and activities from dftracer provenance-mode
  records and attributes POSIX/STDIO I/O to activities, giving the files each
  one touched and the mount points holding them (`io`, `all_files` and
  `mounts` query parameters).
- A Provenance tab in the web viewer that draws the lineage graph with
  Cytoscape and filters by entity, file and storage.
- Add `append_fmt` and `append_json` to `GzipLineWriter` and its producers: a line built from a format with `{}` placeholders straight into the member buffer, compile-time checked (`append_json<"...">(args...)`, format and argument count checked when compiled) or parsed once at run time (`LineFormat::parse`, `JsonLineFormat::parse`). Arguments are type-checked at compile time in both forms; `append_json` JSON-escapes strings. Also `append_with` for producers that format into the buffer themselves, an unordered mode with per-worker `Producer`s, and a `memory_budget` option ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Add `GzipLineWriter` (`utilities/fileio/gzip_line_writer.h`) and its blocking adapter: appended whole lines become a multi-member gzip file, cut at line ends at or after the member size, compressed in parallel with bounded memory and written in line order, with each member's offsets and line numbers reported in order, optional part files and a per-member hook. A failed or abandoned writer removes its output. The writers of this library move to it in later changes ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Write a trace's path catalog during its first full scan: a collect or streamed query with no filter, time window or row limit on a trace indexed only by a query records every path it decodes and writes the catalog at the end, so `View.columns`, `schema_tree` and duql wildcard paths see every field without a `dftracer_index` build. It costs nothing measurable on the laghos trace and about 200 ms once on a trace with 200 counter paths ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Add wildcard path segments to duql: `*` in place of a key matches one segment, in `select`, `drop`, `unpivot` and as the argument of `any(...)`/`all(...)` in a comparison (`where any(args.counters.*.p50) > 92`). A pattern expands when the query is planned to every matching path of the index catalog, so pruning sees each one; a pattern with no match, or a trace whose index holds no catalog (build it with `dftracer_index`), is an error ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Add `DFTRACER_UTILS_SPILL_DIR`, the directory of every spill file (collect, sort, group-by, unique and join); unset, the writable node-local disk mount with the most free space is used, else the system temp directory. Point it at local disk on nodes where `/tmp` is held in memory ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Add `<`, `<=`, `>` and `>=` against a string scalar, by byte order, the order sort and column-to-column compares use; before, only `==` and `!=` worked ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Add the view encoding for string and binary columns (`Series.encoding` 4): 16 bytes per row, values of up to 12 bytes inline and longer ones in buffers the column keeps alive, so filter and take copy no string bytes. `dftu_series_new_string_view` builds one over caller buffers without a copy ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Read and write Arrow `string_view` and `binary_view` arrays with zero copy, in `Series.from_arrow`, `DataFrame.from_arrow` and `to_arrow`, including dictionaries with view values ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Add `dftu_series_string_at`, which reads one string of a flat, dictionary or selection column, and `dftu_series_buffer_bytes`, the bytes a column holds with its children ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Add `stats_share` to set the evidence cap, as `index.stats_share` in a record schema, `dftracer_index --stats-share`, `BloomConfig` and `BatchIndexer` in Python, `BloomOptions` in C++ and `bloom_stats_share` and `bloom_path_budget` in `dftu_indexer_options` in the C ABI ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Add `duql::Source` to the C++ builder and `Source` to the Python one, which build the row sets, macros and flags of a record schema's duql source, such as `Source().rowset("data", Pipe().where(c("ph") != "M")).flag("args_fallback", true)`; the built-in `dftracer` and `genesis` sources use it ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add hopping buckets to the duql `bucket` stage, such as `bucket 5s every 1s | agg { b = sum(size) }`, which put each record in every window that holds it, and `at` to align buckets to an origin, such as `bucket 1h at 30m`, with `every` and `at` in the Python and C++ builders ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql array index be a parameter or any expression, such as `xs[$n]` and `xs[i - 1]`, and a list literal stand anywhere an expression goes, such as `derive t = [cat, name]` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the duql array functions `index_of`, `sort`, `unique` and `join`, and the index form `c("xs")[c("i")]` to the Python and C++ builders ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the duql calendar functions `date_part(t, part)` and `format_time(t, fmt)`, in UTC, such as `group h = date_part(ts, "hour") { n = count() }`, and `now()`, the time the query compiles in the record's time unit, such as `where ts > now() - 1h` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `Series.dt_format` and the pandas `Series.dt.strftime` in Python, `Series::dt_format` in C++, `dftu_series_dt_format` and the expression builders `dftu_expr_date_part` and `dftu_expr_format_time` in the C ABI ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql expression after the scan take a column where it took only a literal: the needle of `starts_with`, `ends_with` and `contains`, `from` and `to` of `replace`, `start` and `length` of `substr`, the digits of `round` and the group of `extract`, such as `lookup runs on run | derive p = starts_with(fname, prefix)` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add column forms of these expressions to the dataframe expression layer in C++ and the C ABI, and let the Python column expressions `starts_with`, `ends_with`, `contains` and `replace_all` take an expression argument ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql `window` block run `count_if`, `count_distinct`, `collect`, `arg_max` and `arg_min`, over the whole partition or a frame, such as `window rank sort ts { n = count_distinct(fname) over 3 rows }` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `var`, `std` and `quantile` in a duql `window` block take an `over N rows` or `over d` frame; a framed `quantile` is exact ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the window frame functions `FRAME_VAR`, `FRAME_STD`, `FRAME_QUANTILE`, `FRAME_COUNT_DISTINCT`, `FRAME_ARG_MAX`, `FRAME_ARG_MIN` and `FRAME_COLLECT`, with a quantile level and an ordering column in the frame spec, in C++, the C ABI and the Python `frame_*` window specs ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add duql pipeline macros: a `def` whose body is a run of stages, such as `def io_rate(d) = where cat == "POSIX" | bucket d | agg { b = sum(size) };`, runs where a query names it as a stage, such as `from data | io_rate(1s) | sort b`, and `Pipe::define` and `Pipe::use` and their Python forms build them ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the duql `parse` stage, which adds a column for each named group of a regex, such as `parse name ~ "(?<op>[a-z]+)\d*_(?<fd>\d+)"`, and `Pipe::parse` and `Pipe.parse` to the builders ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the duql function `regex_replace(s, re, to)`, which replaces every match of a regex and takes `$1`, `${name}` and `$$` in the replacement, such as `regex_replace(path, "/+", "/")` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `Series.str_regex_replace`, `Series.str.regex_replace` and the expression `regex_replace` in Python, `Series::str_regex_replace` in C++ and `dftu_series_str_regex_replace` and `DFTU_STR_FN_REGEX_REPLACE` in the C ABI ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `fill forward` and `fill linear` to the duql `bucket` stage, such as `bucket 1s fill forward | group name { bw = mean(size) }`, which carry or interpolate each group's values into the empty buckets ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `bucket d fill from lo to hi` fill a fixed range, such as `bucket 1ms fill from 0 to 6ms` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `over N rows` and `over d` frames to `sum`, `mean`, `min`, `max` and `count` in a duql `window` block, such as `window pid sort ts { bw = mean(size) over 1s }`, and `Col.over_rows(n)` and `Col.over(width)` in the C++ builder and `.over(rows=n)` and `.over(width)` in the Python one ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the duql window functions `running_min`, `running_max`, `running_mean`, `ntile`, `nth`, `percent_rank`, `cume_dist` and `fill_forward`, and a default for `lag` and `lead` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add a frame mode to `dftu_window_spec` so a C ABI window can ask for a range frame, and a trailing `"rows"` or `"range"` element on the Python `frame_*` window specs ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `inner` and `anti` to the duql `lookup` stage, such as `lookup runs on run inner`, which keeps only the rows with a match ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql `lookup` read an inline side, such as `lookup (from data | where type == "run" | select run, app) on run` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add Vectorscan to the build, which CMake downloads with Ragel and Boost headers when the system lacks them ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `DFTRACER_UTILS_ENABLE_VECTORSCAN` to build without it ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql `group` or `agg` entry call an aggregate a loaded plugin registers, such as `group name { e = myplug.entropy(dur) }` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql call a function a loaded plugin registers, in a `derive` or `select` entry, such as `derive e = myplug.entropy(x, 8)` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the duql `call` stage, which runs a table function a loaded plugin registers, such as `| call myplug.head(3)` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql `group` or `agg` entry be an expression over aggregates, such as `group name { ms = sum(dur) / 1000, r = sum(size) / count() }` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the expression forms of the string methods `Series.str` already had: `capitalize`, `title`, `swapcase`, `casefold`, the predicates `isalnum`, `isalpha`, `isdecimal`, `isdigit`, `islower`, `isnumeric`, `isspace`, `istitle`, `isupper`, the maps `zfill`, `pad`, `pad_start`, `pad_end`, `ljust`, `rjust`, `center`, `removeprefix`, `removesuffix`, `repeat`, `slice_replace`, and `split`, `rsplit`, `partition`, `rpartition`, `extract`, `findall`, `match`, `join`, `cat`, `get`, `index`, `rfind`, `rindex`, with the same values, nulls and types as the eager call.
  `rsplit` scans from the left, as the eager `Series.str.rsplit` does, so a separator that overlaps itself splits as `split` does.
  `get_dummies` (a column per token) and `cat()` with no other column (an aggregate) raise `NotImplementedError` and name the eager form; `count(pat)` keeps the aggregate `count()`.
  `col("b").cast("string").capitalize()` gives `True` and `False` for a bool.
  New C++ `expr_str_fn`, C `dftu_expr_str_fn` and `StrMapOp::Capitalize`, `Title`, `Swapcase` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Make the string kernels scan the whole data buffer with SIMD (Highway, chosen at run time) and build their output without a string per row: the case maps, the character classes (`isalpha` ..), `split`, `partition`, `rfind`, `pad`, `zfill`, `center`, `repeat`, `removeprefix`, `removesuffix`, `slice`, `cat` and `join`.
  A case map of a LargeString column now gives a LargeString (as `lower` and `upper` did); a result past what int32 offsets reach returns an error where the old kernels wrapped.
  The environment variable `DFTRACER_UTILS_STRING_SCALAR` runs the byte-at-a-time reference for tests and benchmarks ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `DataFrame.eval` forms for `.fillna(x)`, `.where(cond, other)`, `.mask(cond, other)`, `.abs()`, `.clip(lower, upper)`, `.round(n)` and the `na=`, `case=` and `regex=` keywords of `.str.contains`.
  `where` and `mask` without `other` give null.
  A method with no engine form is named in the error ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `with_columns(z=None)`, which adds an all-null String column ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).

- Add `Series.cut(breaks, right=, outer=)`: `right=True` closes each interval on the right and `outer=False` gives null outside the interior intervals and numbers them from 0, so `cut(breaks, right=True, outer=False)` equals `pandas.cut(labels=False)`.
  The default is unchanged ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `fillna` for bool columns (a boolean or a number, true unless zero) and string columns (a string).
  `with_columns(flag=True)` and `with_columns(name="k")` now build their column natively, with no Python list ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add a SIMD path for the number to bool cast of int32, int64, float32 and float64 columns without nulls.
  Over 20 million values `astype("bool")` of an int64 column went from 45 ms to 2.5 ms, and of a float64 column from 57 ms to 6 ms; a column with nulls still takes the scalar loop ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the typed result of `set_union`: `col("x").set_union(typed=True)` returns a list column of the group's distinct non-null values in their own type (`string`, `bool`, `int64`, `uint64` or `float64`), ascending, with an empty list for a group of nulls and no limit on the bytes of a string.
  C++ `agg_set_union(value, out, typed)`, the plugin `agg::set_union(value, out, typed)` and the C ABI `dftu_agg_set_union(value, out, typed)` carry the same flag, and the lazy group-by schema reports the list type.
  The default text form, its order and its separator limit are unchanged; the trace View keeps only the text form.
  A caller of `dftu_agg_set_union` must pass the new `int32_t typed` argument ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `nulls_equal` to `merge` and `join` (`DataFrame`, `LazyFrame`, `pandas.merge`; C++ `DataFrame::join` and `LazyFrame::join`; the C ABI).
  A join does not match a null key with a null key (the SQL rule), and that stays the default; pandas does match them, so a pandas `merge` over keys with nulls gives more rows.
  With `nulls_equal` a null key cell matches another null key cell in the same key column and never a value, for the inner, left, right, outer, semi and anti kinds, on eager and lazy frames and on a join that spills.
  It is refused for cross, lookup and nest.
  A join with the flag is run by the host: it is not offered to a source's join pushdown, and the build keys do not narrow the left scan.
  Flag off, the join is as fast as before; flag on, a one-million-row left join takes about 3.5 ms where it took about 2 ms, since it uses the generic path ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `df[["a", "b"]] = other[["x", "y"]]` assign several columns at once from a frame, and `df[["p", "q"]] = [s1, s2]` from a list of Series.
  The value's columns pair with the targets by position (its own names are ignored, as in pandas), a target that does not exist is added, and a count or row mismatch raises `ValueError` before any column changes.
  `df.loc[mask, ["a", "b"]] = frame` writes the selected rows.
  Before, a frame raised `TypeError: cannot assign <DataFrame> to column 'a'` and a list of Series read the list as one column of values ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `Series.replace` and `DataFrame.replace` take lists, dicts and null: `replace([inf, -inf], pd.NA)`, `replace({1: 2, 2: 1})` (a swap), `replace([1, 4], [10, 40])`.
  A new value of `None` or `pd.NA` makes the value null and keeps the column type; a NaN makes it NaN; an old `None` or `pd.NA` matches the nulls and an old NaN the NaN values.
  A float into an integer column widens it, and a replacement the column cannot hold (a string into a numeric column) raises `TypeError` that names the type, and the column in the frame form.
  Before, `Series.replace` took two scalars and nothing else ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `DataFrame.eval(expr)`: formulas over the columns as text, such as `df.eval("m = a / b")` for a new frame or `df.eval("a / b")` for a Series.
  It lowers the text with the same code as the source tier of `apply` and never runs it as Python.
  Several lines run in order, each seeing the columns the lines before it made, and a last expression line returns its value.
  `&` and `|` mean `and` and `or` as in pandas eval, so `a > 1 & b < 2` is `(a > 1) and (b < 2)`; `~` negates a mask; `x.str.contains("a|b")` is a regex search and `x.isna()` is the null mask.
  It supports column names, number literals, `+ - * /` with a number on either side, `//` and `%` (integers stay integers), `**` with a constant exponent, unary `- +`, comparisons and chains, `and`, `or`, `not`, `x if c else y`, `in` and `not in` a list of constants, `is None`, `abs`, `min`, `max`, `int`, `float`, `round`, `len`, `math.sqrt`, `log`, `exp`, `floor`, `ceil`, and the string methods `lower`, `upper`, `strip`, `lstrip`, `rstrip`, `startswith`, `endswith`, `replace` and `contains`.
  An unknown column raises `KeyError`; anything else with no engine form, such as `@name` or attribute access, raises `TranspileError` that names it ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Import an empty list or a list of only `None`, with no type, as a `string` column of nulls in `DataFrame.from_dict`, the `DataFrame` constructor and `Series.from_list`.
  This is the type `DataFrame.from_pandas` already gives a column of `None`; cast it for another type.
  Before, they raised `ValueError: unsupported Arrow column` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `Series.where` and `Series.mask` take a null replacement (`None` or `pd.NA`): the rows it selects become null and the column keeps its type.
  Before, `where(cond, None)` raised `TypeError: other must be a Series or a number` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `Series.clip` take one bound, `clip(lower=0)` or `clip(upper=b)`; a null stays null.
  `clip()` with no bound raises `TypeError` that says to pass a bound, where a one-sided call raised `clip() needs both a lower and an upper bound` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `DataFrame.astype` and `DataFrame.cast` take one dtype for every column, `df.astype("float64")`.
  A column that cannot be cast raises `TypeError` that names the column and both types and returns no frame; a mapping still casts only the named columns ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let `with_columns` and `assign` take a Python scalar or `lit(value)` as a column: `df.with_columns(z=1)` adds a column of the frame's row count holding the value, and an empty column for a frame with no rows.
  Before, `z=1` raised `AttributeError` and `z=lit(1)` raised `ValueError: a constant columnar expression needs at least one column`.
  The value is the same in every row whatever the other columns hold: a null, a NaN or an infinity in another column does not change it, and the column has no nulls ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a `filter` expression compare a column with another column: `df.filter(col("a") >= col("b"))`, eager or lazy, with `==`, `!=`, `<`, `<=`, `>` and `>=`.
  A row where either side is null is left out, numeric columns of different types compare after promotion, and two columns that cannot compare fail with an error that names both types.
  Before, the expression raised `TypeError: comparison right side must be a scalar value`; the Series mask `df[df["a"] >= df["b"]]` was the only form.
  Such a comparison is not pushable to a trace scan, so `to_duql()` raises `TypeError` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `pct=True` to `Series.rank`, which divides each rank by the count of non-null values (a percentile rank in (0, 1]); `method="dense"` divides by the number of distinct values, as pandas does.
  `dftu_series_rank` and `Series::rank` gain the option as a `flags` argument (`DFTU_RANK_FLAG_DESCENDING` = 1, `DFTU_RANK_FLAG_PCT` = 2): a C caller passing 0 or 1 for `descending` is unchanged, and any other nonzero value now means something else ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `DataFrame.sort_index(axis=1)`, which returns the frame with its columns in ascending name order (descending with `ascending=False`); `axis` is keyword-only and `axis=0` is unchanged ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `DaskFrame` in `dftracer.utils.dask`, a partitioned `DataFrame` over Dask futures, or in memory when no client is given ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- `DaskFrame` gains `agg(exact=True)` (median, quantile, distinct count and set union in one call), `map_partitions(overlap_next=)` for forward-looking windows, a two-stage shuffle for large partition counts (`shuffle(stages=)`, chosen above 1,024 splits), a `join` that picks the shuffle for `right` and `outer`, and a `nulls_equal` pass-through that raises until the engine's `join` has the option.
  It runs `map_partitions` (with an `overlap` of rows from the previous partition so `rolling`, `diff` and `shift` are exact across seams), a tree `reduce`, `group_by().agg()` for `count`, `sum`, `min`, `max`, `sumsq`, `mean`, `var` and `std` from per-partition partials, `shuffle` by key, and `join` with a broadcast or a shuffle strategy.
  After a shuffle every key is in one partition, so an exact median, quantile, distinct count or set union per group needs no merge of partial states; an aggregate that does not combine is refused with an error that says to shuffle first.
  The in-memory mode gives results equal to the cluster mode.
  It is Python only: no C++, C ABI or operation matrix change ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `nullable=True` to `DataFrame.to_pandas` and `Series.to_pandas`, which gives pandas' own nullable dtypes for integer, float, bool and string columns (`Int8` to `Int64`, `UInt8` to `UInt64`, `Float32`, `Float64`, `boolean`, `string`).
  A null is `pd.NA` and a float NaN stays NaN, where the default turned an integer column with nulls into `float64` with NaN.
  It is built without pyarrow, the default is unchanged, and it is an error together with `arrow=True` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `index=[...]` to `DataFrame.to_pandas`, which moves the named columns into the pandas index in the order given (a MultiIndex for several names).
  An unknown name raises `KeyError` and a repeated one `ValueError`.
  The native frame still has no row index ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add casts from integer, float and bool columns to string and from integer and float columns to bool.
  A column expression can cast to text: `col(x).cast("string")` (it raised `KeyError: 'string'` before) gives the same digits and floats as `astype`, with a bool as `true` or `false`, the engine's spelling.
  `astype("string")` gives decimal digits for an integer, the shortest text that parses back for a float with a point or exponent added (`2.0`, `1e+21`), and `True` or `False` for a bool (`true` or `false` from the engine and the C++ and C APIs); a null stays null.
  `astype("bool")` gives false for zero and true for any other value; a float NaN and a null stay null.
  A column cast to its own type is returned as it is, and any other pair, such as string to bool, raises `TypeError` that names both types, where it raised `RuntimeError: dataframe kernel produced a null column`.
  `Series.astype` also accepts the Python types `str`, `int`, `float` and `bool` and NumPy scalar types and dtypes that name a supported type; any other argument raises `TypeError` that lists the accepted forms.
  `dftu_series_cast` still returns NULL for a refused pair ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql `group`, `agg`, `window` or `pivot` block entry leave out its name, such as `group name { count(), sum(dur) }`, which gives the columns `count` and `sum_dur`.
  Python `Pipe.agg` takes such aggregates as positional arguments ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add the duql `case { c => a, else => d }` block, the same as `case(c, a, d)`, and `case_` to the Python and C++ builders ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql `distinct` name its keys as `group` does, such as `distinct c = cat, dur // 10 as d` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql `pivot k in ["a" as x]` name a value's column, so later stages need no backticks.
  With several aggregates the column is `agg_x` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add duql `take a..b`, which keeps rows `a` to `b`, counted from 1 ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let a duql parameter hold a list that `x in $p` and `x not in $p` read, and let `x like $p` read a string parameter.
  `TraceViewer.duql` binds a Python list or tuple, and the C ABI and `dftracer_view --param` read a list such as `["read", "write"]` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add arithmetic with `+`, `-`, `*` and `/` over numbers, parameters and durations to the `time_range`, `bucket` and `session` bounds of duql, such as `time_range $t0 .. $t0 + 10s` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql `time_range lo ..` and `time_range .. hi` leave one side open ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql `bucket d as name` name the key ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql `sample $n seed $s` take parameters ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add duql `union name` and `union "file"` to read a row set, a `let` binding or a file ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Improve duql messages to print a parameter with its `$`, to name the argument count a function takes and to list every `as_time` unit ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add escapes `\\`, `\"`, `\'`, `\n`, `\t`, `\r` and `\uXXXX` to duql string literals, so any string can be written.
  The printers write double quotes with escapes ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let the web viewer filter on a name that holds a quote or a backslash ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add a duql builder in Python and C++.
  `dftracer.utils.duql` holds `source`, `rowset`, `Pipe`, `c`, `lit`, `param`, `duration`, `tup`, `sub` and `fn`, with one `Pipe` method per stage, `let`, `define`, `bind`, `text()` and the terminals `collect`, `count`, `first`, `stream`, `explain` and `on(viewer)`.
  C++ has `duql::Pipe`, `duql::Col` and the same factories in `duql/builder.h`, and `View::duql(const duql::Pipe&)`.
  A builder query parses to the same tree as the equal text ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql `lookup ... asof t within d` take a duration such as `5ms`, a fractional number or a parameter.
  A duration converts to the unit of the time or duration role of `t`, as in a comparison.
  Before, only a whole number in raw time units or a parameter parsed ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Let duql correlated sub-queries use range bounds.
  Besides `==` keys, a correlated `where` may compare one expression of the sub-query's row with the enclosing row by `<`, `<=`, `>`, `>=` or `between`, such as `derive m = (from data | where ts < ^.ts | agg { m = max(dur) })`.
  The sub-query ends in `agg` with `count`, `count_if`, `sum`, `min`, `max` or `mean`, or in a one-column `select`.
  Under `in`, it can also end in `select` or `group` without aggregates.
  The result equals running the sub-query per row ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Add duql correlated sub-queries that compare their own fields with the enclosing row in `where` terms `inner == ^.outer`, such as `where dur > (from data | where name == ^.name | agg { m = mean(dur) })`.
  The result equals running the sub-query per row, and an aggregate of no rows (`count()` 0) applies to a key without rows.
  `^.` in a range term, in a stage other than `where`, or after `take`, `sort` and similar stages is a compile error that points to `lookup ... asof` and `overlap` ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Run Python conversions of every column type natively in every build, with no pyarrow.
  `to_list`, `s[i]`, `to_numpy`, `to_pandas` and `to_polars` give `date`, `time`, `datetime` (zone-aware with `zoneinfo`), `timedelta`, `Decimal`, `float16`, fixed-size binary, fixed-size list and map values, or `datetime64`, `timedelta64` and object arrays.
  `Series.from_list` reads those Python types and takes a native `DType`.
  `Series.from_numpy` reads `datetime64`, `timedelta64`, `float16`, bool, text, bytes, object, strided and masked arrays.
  `from_pandas`, `from_polars` and `DataFrame.from_dict` read pandas and polars columns through NumPy, and only an Arrow-backed pandas column needs pyarrow.
  Lists and dicts in `Series.from_list`, and polars list and struct columns, import as list and struct columns ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Stop `astype`, `str.get`, `str.get_dummies`, `dt.isocalendar`, `compare`, `memory_usage` and `iter_rows` from calling `to_arrow` ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Make a build with `DFTRACER_UTILS_ENABLE_ARROW=OFF` read and write the lookup cache, the stored row sets and the aggregation tier.
  Arrow IPC remains for the Arrow exports ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Add a partitioned hash join on disk for a `LazyFrame` join whose right side outgrows the plan's memory budget, for every kind but `cross`.
  The rows and columns equal the in-memory join's, in no particular order.
  The spill format keeps a column's JSON flag, time unit and time zone and holds list, large list, fixed-size list, map and struct columns ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Let the trace server and viewer serve any JSON trace through its record schema.
  Timeline bounds, density, events, records without a time, the call tree, Analyze stats, histograms, the process tree and the column list read the time, duration and entity roles and the label field of a path schema, with times in microseconds.
  `/api/info` reports the schema and the field of each role.
  `/api/viz/proctree` gives each text entity a `label` and takes host and rank from the `hosts` and `ranks` row sets of the source.
  The lane, name and Analyze filters of the viewer name the fields of the schema ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let counter export (`sink_counters`) take the entity and lane group columns of a path schema as the counter `pid` and `tid`.
  A text value becomes a stable 31-bit id (`index::entity_id`) and stays in `args` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add the record schema roles `lane` (the thread within an entity, dftracer `tid`) and `name` (the event name).
  Entity, lane and name fields are `int` or `string`, and a text entity or lane becomes a stable 31-bit id (`index::entity_id`).
  `call_tree`, `flamegraph`, `containment` and the View group keys `pid`, `tid` and `name` read these roles of any schema.
  A dftracer trace read through a schema with the same roles gives the same call tree and flamegraph ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let the aggregation tier build for files of any record schema.
  It answers the group keys `name`, `pid` and `tid` of a path schema and aggregates of its duration and time fields, with the same result as the scan.
  It answers only when each role field is required, the name is a `string`, the others are `int`, times are in `us`, the source of the schema has no `data` row set, and the index shows each role in every record and never negative.
  Any other plan scans ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let the View group keys `fhash` and `hhash` group the records of a path schema on the fields of those names.
  `file_path`, `file_name`, `host_name` and `rank` relabel them through the `files` (`fhash`, `path`), `hosts` (`hhash`, `name`) and `ranks` (`pid`, `rank`) row sets of the source.
  A schema whose source defines no such row set raises an error that names the row set and the schema ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let a time role be a `string` field of ISO-8601 times such as `2024-01-02T03:04:05.123Z`, read as microseconds since the epoch ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `lines_invalid` and `values_unconverted` to `ExportStats`, the Python stats dict and the stats frame.
  `lines_invalid` counts the lines that do not parse.
  `values_unconverted` counts the declared-field values that do not convert to the type of the field ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `dftracer_view` print the skipped line count ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add the duration units `m`, `h` and `d` to duql ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `lookup s on k [== c], ... overlap [into m]`.
  Each row matches the rows of `s` with equal keys whose interval `[time, time + duration)` overlaps its own.
  Each match is an output row, in the row order of `s`, and a row with no match stays once with nulls.
  With `into m`, every row stays once with the list `m` of its matches ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `lookup s on k [== c], ... asof t [== c2] [backward | forward | nearest] [within n]`.
  Every row stays once, in order, with the columns of `s` (but its keys and its time column) from the row of `s` nearest in time among those with equal keys, as pandas `merge_asof` gives them.
  Among rows of `s` with equal times, `backward` and `nearest` take the last and `forward` takes the first.
  A null or missing key or time, or no candidate, gives nulls.
  `within n` drops a farther match.
  It does not combine with `into` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `session [k1, k2] gap d [max m] [as name]`.
  It gives the 1-based session of each row within its key, in time-role order.
  A session splits after more than `d` idle after the latest end (time plus duration) or more than `m` from the start of the session.
  A row without a time has a null session.
  Durations are in the time unit of the schema, so it works on any record schema ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make a duql pipeline scan only the fields its stages name when a later stage sets the output columns (`group`, `agg`, `select`, `pivot`, keyed `distinct`) and the index lists them all ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add JSON columns.
  A field whose records hold text in some and numbers or bools in others is a JSON column, and so is a declared `json` field.
  Rows and trace-plan group keys keep the type of each value, so `3` and `"3"` stay apart.
  JSON output writes the values as they are, `column_info()` reports `"json"` and Arrow carries it as the `arrow.json` extension.
  Python's `Series.is_json` names it and `to_list()` parses it.
  The C ABI adds `dftu_series_is_json` and `dftu_series_mark_json`, and C++ adds `Series::is_json`, `Series::as_json` and `DataType::json` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql sources.
  A record schema carries a `source` of named row sets (`name = pipeline;`) and macros, declared as the YAML or JSON key `source`, the C++ `static constexpr std::string_view SOURCE` or the Python class attribute `source`.
  `extends` merges the members of the parent by name.
  `from <row set>` reads one, `from data` (or no `from`) reads the `data` of the source and `from all` reads every record.
  The dftracer source declares `data` (every record but `ph` `M`), `files` (`fhash`, `path`), `hosts` (`hhash`, `name`), `strings` (`shash`, `value`) and `ranks` (`pid`, `rank`).
  Genesis adds `runs` (`run`, `app`, `system`, `unique_input`, `nodes`, `ppn`, `papi_set`, `method`, `sketch_accuracy`, `leaf`) ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add arrows that read a source row set, such as `fhash -> files.path`, `hhash -> hosts.name`, `exec_hash -> strings(shash).value` and `run -> runs.app`.
  Arrows work in filters, `select`, `derive` and `group`.
  A filter such as `where fhash -> files.path like "%/scratch/%"` is pushed down as `fhash in (keys of files)` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Store a row set that is a `where` and at most one `select` of record paths per file in the index extension `core.rowset`.
  Reading it decodes no trace and cells keep their JSON type.
  `explain_duql` shows `stored in the index` for these row sets.
  Other row sets run as lookup sides when the query executes ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add C++ `Indexer::rowset(name)` and Python `Indexer.rowset(name)`, which return the stored rows as a DataFrame ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql macros with `def name(a, b) = expr;` in a query, in a source or in `.duql` files on `$DFTRACER_DUQL_PATH`.
  `$DFTRACER_DUQL_PATH` is a colon-separated list of files or directories.
  Calls expand by position before planning, so a macro in a filter still pushes down.
  A query macro hides a source macro, which hides a path file macro.
  A cycle, a wrong number of arguments, a built-in function's name and a duplicate are compile errors ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `--duql-path PATH` (repeatable) to `dftracer_view`, `dftracer_stats` and `dftracer_comparator` to load more macro files ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `View::all()`, Python `TraceViewer.all()`, C ABI `dftu_view_all(const dftu_view*)` and `dftracer_view --all`.
  They read every record, metadata included, as rows that filters and aggregations see ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `GET /api/rowset?name=<row set>&key=<key column>&value=<value column>&keys=<k1,k2,...>`.
  It returns `{"names":{"<key>":"<value>"}}` and a key with no row is absent.
  The web UI reads host and file names through it, and a density group-by on a hash field resolves through the row sets ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql row sets and joins on a View with `let name = pipeline;`, `from`, semi-joins and anti-joins `k [not] in (from ...)` with tuple keys, arrows `k -> s.path`, `k -> s(id).path` and chains, scalar sub-queries, `lookup s on k [== c] [into m]` and `union (from ...)`.
  `from` takes `let` names, `all`, `data`, files, parameters and `from a, b`.
  Keys match by duql value.
  In a `where`, an arrow holds when any matching row makes it hold.
  Elsewhere, different values for one key are an error that names the row set and the key.
  Row sets run when the query executes, never in `duql()` or `explain` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Push a semi-join or an arrow comparison at the top of the leading duql `where` down as `k in {keys}` in the scan filter.
  Bloom and min/max pruning then skip chunks, and results are the same without it ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Cap lookup sides with `DUQL_LOOKUP_MAX_ROWS` (default 1,000,000) and `DUQL_LOOKUP_MAX_BYTES` (default 256 MiB).
  A side over a cap fails the query and never truncates it ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add a lookup cache at `.dftindex-cache/lookups`.
  It stays within `DFTRACER_CACHE_MAX_BYTES`, which the rollup store shares ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `JoinHow::Lookup` and `JoinHow::Nest` for DataFrame and LazyFrame joins, with C ABI `DFTU_JOIN_LOOKUP` and `DFTU_JOIN_NEST` and Python `how="lookup"` and `how="nest"`.
  Every left row appears once and keys compare by value, so `1 == 1.0` and `"1" != 1`.
  `lookup` adds the columns of the matching right row and fails when rows that share a key differ.
  `nest` adds a list of every match.
  The duql `lookup` stage uses them, so a side over the same files shares the scan ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `var`, `std`, `quantile` and `histogram` to the duql `window` block.
  They give the partition's value, the same as the aggregate in a `group` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add the duql aggregates `count_distinct(e)`, `collect(e)`, `arg_max(e, by)`, `arg_min(e, by)`, `sketch(e)`, `merge(s)` and `quantile(merge(s), q)`.
  `count_distinct` compares by value, so `1 == 1.0`.
  `collect` gives a list in input order and `arg_max` and `arg_min` take the first row on a tie.
  `sketch` and `merge` use DDSketches as base64 text, the form trace summaries store.
  A block with one of them runs as one streaming pass in input order that also folds the other aggregates of the block.
  `explain` prints `group fold over ...` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add the duql functions `slice(a, i[, j])`, `flatten(a)`, `keys(o)`, `values(o)`, `parse_json(s)` and `split(s, sep)`.
  They work in scan filters and in every stage after the scan ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `group k1, k2 { a = f(...), ... }` and `agg { ... }` on a View.
  Keys are fields or named expressions.
  Each block entry is one aggregate call whose arguments are expressions.
  The aggregates are `count()`, `count(e)`, `count_if(c)`, `sum`, `min`, `max`, `mean`, `var`, `std`, `first`, `last`, `quantile(e, q)` (within 1% relative error), `histogram(e)` and the occupancy aggregates `busy`, `concurrency`, `utilization` and `active`.
  Nulls are skipped and a null key is its own group.
  Rows come sorted by key with null keys last.
  `agg` over no rows gives one row ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Run a duql `group` right after the scan stages, with string or integer field keys and numeric field inputs, in the View's trace aggregation.
  This path uses the index, rollups and occupancy clipped to buckets.
  Any other `group` runs as computed columns and a LazyFrame `group_by`, with the same rows.
  `explain` prints `group (trace plan)` or `group (frame plan)`.
  Occupancy aggregates need the trace plan and otherwise fail and name the stage that prevents it ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add the duql stages `take n by k [sort s]`, `sample n [seed s]`, `sample p% [seed s]`, `time_range lo .. hi [overlap]`, `bucket d [fill]` and `call_tree`.
  `take n by k` gives the first `n` rows per key.
  `sample` gives the same rows for the same query, seed and files, with any number of workers.
  A leading `time_range` is the View's `time_range`.
  `bucket ... fill` stops at `DUQL_FILL_MAX_ROWS` rows (default 10000000) ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `LazyFrame::head_by(keys, n)`, which streams the first `n` rows of each key tuple in input order.
  It is also in `LazyOps`, C `dftu_lazyframe_head_by` and Python `LazyFrame.head_by(keys, n)` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `window [k1, k2] [sort s] { a = expr, ... }`.
  Each entry is an expression over the window functions `row_number`, `rank`, `dense_rank`, `lag`, `lead`, `running_sum` and `running_count`, and over `count`, `sum`, `min`, `max`, `mean`, `first` and `last` on the partition.
  Every row stays in input order.
  Partitions are the key tuple, ordered by `sort` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `expand p [as e] [with_index i] [keep_empty]`, which gives one row for each element of an array.
  Object elements become columns `e.<field>` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `pivot k [in [v1, v2]] { a = agg(...) }`, which turns the values of `k` into columns `a.<value>`.
  Without `in`, more than `DUQL_PIVOT_MAX_COLUMNS` values (default 1024) fail.
  No stage may follow `pivot` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql `unpivot a, b as key, value`, which gives one row for each listed field ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add the duql quantifiers `any(p, e)` and `all(p, e)` with `.`, `.name`, `.[0]` and `^.name`.
  They work in scan filters, in stages after the scan and in DataFrame and LazyFrame filters over List columns ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make fields that `expand` or a quantifier reads List columns after the scan.
  The element type comes from the index path catalog, such as `List<Struct>` for objects ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let `View::duql`, `dftu_view_duql`, `TraceViewer.duql` and `dftracer_view --duql` take the new stages ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add List and Struct column support to DataFrame concat ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql pipelines on a View with `where`, `select` (with `x = e` and `e as x`), `derive`, `drop`, `rename`, `distinct`, `sort` (`-key`, `nulls first`), `take` and `skip`.
  Parameters are `$name`, counts included.
  Leading `where` stages filter the scan and a leading field `select` is its projection.
  The other stages run on the scanned columns.
  A pipeline with stages after the scan reads rows in file order, then line order, with any number of workers.
  Workers still decode in parallel and `take n` stops the scan once the first rows are out ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add C++ `View::duql(text, params)` and `View::explain_duql`, C `dftu_view_duql` and `dftu_view_explain_duql`, Python `TraceViewer.duql(text, **params)` and `TraceViewer.explain_duql` and `dftracer_view --duql` with `--param name=value` and `--explain` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add durations such as `250ms` and `10us`, and the functions `as_time`, `to_seconds` and `bin`, to duql.
  They use the unit of the time and duration roles of the record schema ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Run duql expressions after the scan and in DataFrame masks on column kernels.
  New expression nodes give them the duql meaning.
  They are `expr_arith`, `expr_neg`, `expr_coalesce`, `expr_extreme`, `expr_concat`, `expr_round`, `expr_log`, `expr_pow`, `expr_str_substr`, `expr_convert`, `expr_list_len`, `expr_list_get`, `expr_list_sum`, `expr_list_contains`, `expr_str_pattern` and `expr_str_extract`, with their C ABI entries.
  They add string, bool and null literals and comparison of two columns.
  Arithmetic is checked, so overflow and a zero divisor give null, `//` floors and `%` takes the sign of the divisor ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let DataFrame masks take pattern conditions and ordered comparisons of string and bool columns ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add `like ... escape "c"` and the function `extract(s, regex[, group])` to duql ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add expressions to duql filters.
  They are arithmetic (`+ - * / // %`, where `/` gives a double and `//` floors), comparisons between fields, `between`, `is [not] null`, `is [not] missing`, `??`, `in` lists of expressions, negative indexes such as `tags[-1]` and the functions `exists`, `coalesce`, `if`, `case`, `abs`, `floor`, `ceil`, `round`, `min`, `max`, `log`, `exp`, `pow`, `len`, `concat`, `lower`, `upper`, `trim`, `starts_with`, `ends_with`, `contains`, `substr`, `replace`, `first`, `last`, `sum`, `json`, `type`, `int`, `float` and `string`.
  Every path (View, readers, folds and DataFrame masks) gives the same result.
  A condition with an expression is checked per record and never skips chunks, except `exists(path)`, which skips a file whose catalog lacks the path.
  `x == null` and `null` in an `in` list are compile errors ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add plugin index extensions through the new `DFTU_SVC_INDEX` service in `plugins/abi/index.h`.
  While the plugin set is loaded, index builds store the bytes its builder returns for each chunk and file.
  Queries skip the chunks it rules out for a filter leaf.
  Data of an extension that is not loaded, or of another version, prunes nothing ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `Indexer::manifest`, `explain`, `rebuild_extension` and `drop_extension` name plugin extensions ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `--plugin` to `dftracer_index` to load plugins for a build ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add C++ `trace::views::rows<T>(view)`, which decodes each selected record straight into a schema class `T` on the scan workers.
  It is about twice as fast as `collect()` followed by reading the same columns ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add Python `TraceViewer.rows(cls)`, which yields schema class instances.
  Schema classes take their fields as keywords ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add an overload of `ViewSession::fold` without a predicate that folds the selection of the base view ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add a built-in `genesis` record schema for `dftracer_genesis_gen_dist` output.
  Its source adds the row set `runs` over the `RUN` lines.
  Keys such as `run -> runs.app` and `run -> runs.papi_set` work in filters, `select`, `derive` and `group`.
  Numeric keys stay numbers, such as `run -> runs.nodes == 4` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add array membership filters such as `any(tags) == "gpu"`.
  The filter holds when any element of the array at `tags` does.
  It works with every field operator (`==`, `<`, `in`, `not in`, `like`, `~` and others) and inside `and`, `or` and `not`.
  The index skips chunks through the evidence it keeps for each array position, and the line pre-filter stays exact.
  C++ `Field("tags").any()`, the C ABI builders with the field `any(tags)` and Python `F.tags.any()` build it ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add user record schemas that declare the typed fields of a format.
  A field has a type (`bool`, `int`, `float`, `string` or `json`) and a path.
  A field can also have `optional`, a `time`, `duration` or `entity` role with a unit, and `always_index`.
  A schema can also set `extends`, `index.path_budget` and `source`.
  Declare a schema as a YAML or JSON spec, as a Python class (`class A(dftracer.utils.schemas.RecordSchema, id="a")` with annotated fields and `field(...)`) or as a C++ class (`index::Field<T, "path", options...>` members in `index/schema_class.h`).
  Specs load from `$DFTRACER_SCHEMA_PATH` and from `<index_dir>/schemas/` when an index is opened.
  You can also register them with Python `dftracer.utils.schemas`, C++ `index::register_schema` and `load_schemas`, or C `dftu_schema_register`, `dftu_schema_load`, `dftu_schema_list` and `dftu_schema_detect`.
  Detection considers every registered schema.
  The always-indexed fields and the path budget of a schema shape the index of its files.
  Editing a schema rebuilds those indexes.
  Fields read as their declared types.
  `json` fields read as canonical JSON text, and filters compare them with a string literal.
  `time_range`, `time_bucket`, the occupancy aggregates, `call_tree`, `flamegraph` and containment work on any schema that binds time and duration.
  They convert units to microseconds, and `time_range` prunes through the index of the time field.
  A viewer can read files as another schema with `TraceViewer(paths, record_schema=...)`, `View::record_schema`, `dftu_view_record_schema` or `dftracer_view --schema`.
  Opening an index whose file records a schema that is not registered is an error.
  The error names the id and where schemas load from ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `schemas.explain(path)` (C++ `explain_file_schema`, C `dftu_schema_explain`) to report the detection share of each schema for a file ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `TraceViewer.schema_tree()` (C++ `View::schema_tree`, C `dftu_view_schema_tree`) to list the paths the index holds with their types, counts and declared fields.
  It does not scan records ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add a "no time" tab to the trace viewer for records written with `ts` 0, such as CUDA activity, events and aggregated records.
  The status bar counts these records, and the tab pages through them, longest first.
  The timeline cannot place them.
  The tab reads `GET /api/viz/untimed` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Let views read JSON lines files of no trace format (the `generic` schema).
  Collect, filter, `select`, sorting, `group_by` on any path and every aggregate work on their records.
  Columns are named by exact path, such as `op` and `io.off`, and the schema comes from the path catalog.
  The View decodes only the paths a query reads.
  On a 1M-record trace, a full collect takes 1.2 times as long as the dftracer decoder and a grouped aggregate is as fast.
  Trace operations (`time_range`, `time_bucket`, occupancy, `call_tree` and `flamegraph`) raise an error on the `generic` schema, because it binds no time role.
  The dftracer-only group keys raise an error too.
  A View over files of different schemas raises an error ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Let `View::from_directory`, the `Indexer` and `dftracer_index --directory` find `.jsonl.gz` and `.ndjson.gz` files ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `dft.metadata`, an index extension that a build makes with the pruning tier.
  Per chunk, it holds the number of metadata (`ph="M"`) records and of context records among them, such as thread and process names, `PR` and `CM`.
  It also holds the distinct names and field paths of these records.
  Read it with `IndexDatabase::chunk_metadata`.
  An existing index gains it on its next build ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `agg_clip_occupancy` to bound the occupancy of an `AggState` by a window and time buckets before `agg_finalize` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add record schemas (`dftracer/utils/index/record_schema.h`) that detect the record format of each file from its first lines and record it with the file (`core.profile`, `IndexedFile::schema`).
  A `generic` file, which is any gzip of JSON lines, is indexed by exact path.
  Its path catalog and automatic zone maps, blooms and value counts cover top-level and nested fields.
  A filter such as `op == "read"` skips chunks.
  Set the schema with `IndexerOptions::schema`, `schema` in `dftu_indexer_options` and `dftu_indexer_file`, Python `Indexer(schema=...)` or `dftracer_index --schema` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `memory_budget` for index builds (`IndexerOptions::memory_budget`, `memory_budget` in `dftu_indexer_options`, Python `Indexer(memory_budget=...)` and `dftracer_index --memory-budget`).
  It has the meaning that `View::memory_budget` has.
  Under a budget, a build works on fewer large files at once.
  A file whose evidence outgrows its share spills finished chunks to sorted runs and commits them with the rest in one atomic ingest.
  The index holds the same data.
  On a 46 MB trace with 4000 args paths, a 256 MB budget keeps the build near 284 MB peak RSS ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add a path catalog (`core.catalog`) that lists, for every indexed file, each JSON path its data records hold.
  Paths are as written, such as `args.io.off` and `args.hosts.1`.
  Each path has a type (int, uint, double, bool, string or mixed) and a non-null record count.
  Read it with `IndexDatabase::catalog` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `Indexer::manifest` and `Indexer::explain`.
  `manifest` shows which extensions each indexed file has.
  `explain` shows, for a query, which chunks it reads and which chunks each pruning extension rules out on its own ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `rebuild_extension` and `drop_extension` to rewrite or remove one of `zonemap`, `bloom`, `counts`, `postings` or `dft.stats` without touching the others ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `IndexerOptions::extensions` to choose which pruning extensions a build makes ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add the manifest, explain, rebuild, drop and extension calls to the indexer C ABI and Python.
  `dftu_indexer_manifest` and `dftu_indexer_explain` return owned JSON strings that you free with `dftu_indexer_string_free`.
  Also add `dftu_indexer_rebuild_extension`, `dftu_indexer_drop_extension` and `extensions` in `dftu_indexer_options`.
  In Python, use `Indexer.manifest()`, `explain()`, `rebuild_extension()`, `drop_extension()` and `extensions=` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `dftracer_info --query detailed` print the extensions of each file ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Let the indexer and the reader handle a trace whose last gzip member was cut short, such as by a job killed while writing it.
  They index and read the trace up to its last complete line, and do not lose that member.
  The cut member is decoded with zlib-ng when libdeflate cannot, and only when the data ran out and is not corrupt.
  `Indexer` status and files, the indexer C ABI and the Python `IndexStatus` report such traces as truncated.
  `dftracer_validate` still reports a cut trace as invalid.
  `dftracer_genesis_gen_dist` still skips a run whose trace is cut ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `Indexer` (`dftracer/utils/index/indexer.h`), the public C++ entry point to build an index.
  Call `Indexer::open` over trace files and directories.
  Then call `status`, `build`, `rebuild` and `files`.
  `build` handles only files that miss a requested tier or changed since indexing.
  Each call has a blocking form and an async form that runs in the `CoroScope` of the caller.
  A build that cannot read a trace throws an error that names it ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add the indexer C ABI (`dftracer/utils/index/abi.h`).
  It has `dftu_indexer_open`, `dftu_indexer_status`, `dftu_indexer_build`, `dftu_indexer_rebuild`, `dftu_indexer_files` with a file-list handle, and `dftu_indexer_free`.
  The calls return `DFTU_RESULT` value-or-error results ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `dftracer_genesis_gen_dist` to turn genesis sweep traces (matrix and tioga layouts) into one `.pfw.gz`.
  The file has a `ph:4` `RUN` line per run and a `ph:3` record per call path.
  Each record holds `dur` and attributed `counters` distributions (min, max, sum, avg and p25 to p99).
  The tool skips incomplete or unreadable runs with a message and a non-zero exit status ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add `BasicDDSketch<BINS>` to let a caller pick the bin count.
  `DDSketch` stays the 128-bin sketch ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Let the Python `Series`, `DataFrame` and `LazyFrame` classes, `op_run` and the columnar expression engine work in a build with `DFTRACER_UTILS_ENABLE_ARROW=OFF`.
  Only the Arrow interop is compiled out.
  This covers `__arrow_c_array__`, `__arrow_c_stream__`, `to_ipc`, `_series_from_arrow`, `_dataframe_from_arrow`, `LazyFrame.stream` and the Arrow record-batch iterators.
  Their wrappers raise a `RuntimeError` that names the missing Arrow support.
  The default build is unchanged ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Add an optional end column and a maximum span to the `sessionize` window function.
  In Python, use `("sessionize", time_col, gap, out[, end_col[, span]])`.
  In C, use `dftu_window_spec.param.session` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let directory discovery list `.pfw`, `.jsonl` and `.ndjson` files, plain or gzip.
  This applies to `View::from_directory`, `Indexer`, `TraceIndex` (`dftracer_server`), the plugin host, the Python dask and dfanalyzer helpers and every CLI.
  Use `trace_file_patterns()` in C++ and `TRACE_FILE_PATTERNS` in the extension module.
  Recursive scans skip `schemas/` directories ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Make `dftracer_view -d` scan subdirectories, as `View::from_directory` does ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let record schema detection read the lines of JSON array traces (`[` and a trailing comma) ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add duql query syntax.
  Query strings are now parsed by the duql front end, the first stage of the duql query language.
  Filters keep their meaning.
  New syntax includes backtick-quoted keys (``a.`b.c`.d``), `#` comments, `$name` parameters bound through `duql::parse(text, params)` and an optional `duql 1` first line.
  Errors now name the line and column.
  Constructs that the engine does not evaluate yet, such as arithmetic, functions, pipelines and lookups, parse and fail with an error that names the stage that adds them.
  See the duql syntax reference ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Add flattened nested and array args to the default trace columns, such as `args.dur.p99` and `args.hosts.1`.
  Bool args read as 0/1 integers.
  `columns`, `schema` and `column_info` list every array element and every dotted arg name ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Let a short name such as `dur.p99` resolve to args in `select`, `group_by` and `call_tree` fields, as it does in `filter` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Add index features to records decoded by path.
  An indexed export (`sink_trace` with `build_index`, and row materialized views) decodes them by their schema and records it.
  A first query on an unindexed file builds its index in the same pass.
  A whole scan builds a missing pruning tier along the way ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Let `LazyFrame.stream` work in a build without Arrow.
  It yields native DataFrame chunks ([cd9b4e3](https://github.com/llnl-asr/dftracer-utils/commit/cd9b4e3d6d2d)).
- Make `jit_op.run_op_array` work without pyarrow ([cd9b4e3](https://github.com/llnl-asr/dftracer-utils/commit/cd9b4e3d6d2d)).
- Allow a negative duration such as `-1ms` in duql ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Add `PLUGIN_ABI_VERSION` to the Python extension module, the plugin ABI version this build accepts ([c329c07](https://github.com/llnl-asr/dftracer-utils/commit/c329c07237e7)).
- Add a "Copy for agent" item to the copy menu of each docs page.
  It copies a short prompt with the page title, the address of the page's Markdown and the address of `llms.txt`, for an agent that can fetch web pages ([98bba74](https://github.com/llnl-asr/dftracer-utils/commit/98bba745c6d5)).

### Removed

- Remove the Arrow sort-merge C++ functions `join`, `asof_join`, `interval_join`, `window` and `gap_fill` ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Remove `resolved.fpath`, `resolved.cwd`, `resolved.hostname`, `resolved.host`, `resolved.exec`, `resolved.cmd` and the `r.` short form.
  Write arrows such as `fhash -> files.path` instead ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Remove `IndexDatabase::write_agg_global_config`, `write_agg_file_markers` and `write_aggregation_tracker` from C++ ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove `open_with_merge_operator` and `open_read_only_with_merge_operator` from `EventAggregator` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove `resolved.<key>.<field>` names, the Python `resolved()` helper, the C++ builders `duql::resolved` and `dataframe::field::resolved`, and `GroupKey::resolved` and `DFTU_GROUP_KEY_RESOLVED`.
  A `resolved.` name now fails with an error that names the arrow to write.
  Use `fhash -> files.path` for `resolved.fhash.path`, `cwd -> files(fhash).path` for `resolved.cwd.path` and `hhash -> hosts.name` for `resolved.hhash.name`.
  Use `exec_hash -> strings(shash).value` for `resolved.exec_hash.value` and `run -> runs.app` for `resolved.run.app` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Remove the `dictionaries:` key of the record schema, `RecordSchema::dictionaries`, the `core.dict` index extension, the `IndexDatabase::dict_*` API and Python `Indexer.get_dictionary`.
  The `dictionaries:` key is now an unknown key error.
  Declare `source:` row sets instead, use `core.rowset` for `core.dict` and use `Indexer.rowset(name)` for `Indexer.get_dictionary(name, field)` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Remove `View::metadata(bool)`, `View::emit_all_metadata(bool)`, Python `TraceViewer.metadata(bool)`, `dftracer_view --no-metadata` and the re-emission of hash metadata and context records beside data events.
  Drop `.metadata(False)` and `--no-metadata`, because this is now the default.
  Use `.all()` for `.metadata(True)` and `emit_all_metadata`, or `--all` to emit every record ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Remove `GET /api/resolve`.
  Use `/api/rowset?name=files&key=fhash&value=path&keys=H` for `/api/resolve?type=file&hash=H` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Remove `dftracer_view --stream`.
  The flag had no effect, because matching events always stream to the output.
  Drop the flag from scripts ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Remove the `dft.hash` index extension (`IndexExtension::HASH`) and its API.
  This covers `IndexDatabase::HashType`, `query_hash_table`, `resolve_hash`, `lookup_hash`, `count_hash_entries`, `resolve_name_to_hashes`, Python `Indexer.get_hash_table` and `count_hash_entries` and the `proc` type of `/api/resolve`.
  Use the source row sets instead ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove `IndexDatabase::query_all_column_data_types` and the stored column records it read.
  `query_all_column_types` now answers from the path catalog ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove C++ `IndexExtension::INDEX` and the reads of its payloads.
  This covers `query_chunk_bloom_filters*`, `query_file_bloom_filter*`, `query_chunk_dimension_stats*`, `query_index_dimensions`, `query_time_bounds`, `query_merged_statistics_batch`, `file_has_name` and `query_name_chunk_postings`.
  Use `extension_paths`, `path_granules`, `path_file_value` and the postings reads ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove `BloomFilterCache`, its `View::from_files` argument, `ViewPlannerInput::with_bloom_cache` and `ChunkPrunerInput::cache`.
  The cache was written and never read ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove the `@auto` dimension marker.
  Auto fields are now part of the tier parameters ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove C++ `IndexBatchSink` and its `insert_*` methods.
  Use `IndexWrite` and `store::records` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove the C++ file capability bits in `index_file_entry_capability.h`.
  Use `IndexDatabase::extension_state` and `extension_current` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove C++ `has_bloom_data`, the root summaries (`rebuild_root_summaries`, `query_root_*`), the global name dictionary (`query_name_id`, `query_name_by_id`, `query_name_file_postings`) and the per-file category and name count records.
  Use `file_has_name` in place of the name dictionary ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Replace C++ `register_files` with `assign_file_ids`, which writes no record ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Replace the `SstArtifactRegistry` per-family accessors with `files(Family)` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Rename `SCHEMA_VERSION`, `schema_outdated` and `Freshness::SchemaOutdated` to `FORMAT_VERSION`, `format_outdated` and `Freshness::FormatOutdated` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove Python `IndexDatabase.register_files`, `IndexDatabase.rebuild_root_summaries` and the `rebuild_root_summaries` argument of `dftracer.utils.dask.distributed_index` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Change `IndexDatabase.find_stale_files` to report `format_outdated`.
  SST artifact dicts now use `<family>_sst` keys ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove `dftracer_index --rebuild-summaries` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove the C++ sub-chunk skipping API.
  This covers `index::plan::enumerate_work_items`, `index/plan/chunk_geometry.h`, `index/plan/sub_chunk_prune.h`, `ReadConfig::sub_event_counts` and `sub_keep`, `ChunkIndexerConfig::sub_chunk_events`, `ChunkStatistics::sub_zonemaps` and `ViewPlannerInput::with_cached_chunks`.
  No production path used them ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove the C ABI per-file gzip checkpoint API (`dftu_indexer_create`, `_build`, `_need_rebuild`, `_exists`, `_get_max_bytes`, `_get_num_lines`, `_destroy`), the C reader API (`dftu_reader_*`) and the C reader stream API (`dftu_reader_stream*`, `dftu_stream_config_t`).
  Build indexes with `dftu_indexer_*` and read events through the View C ABI in `dftracer/utils/trace/views/abi.h`.
  Raw byte-range and line-range reads are C++ only ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Stop installing the C++ index build headers `index/build/resolve_and_build.h`, `index/build/batch_builder.h`, `index/build/resolver.h`, `index/store/shard_manifest.h`, `index/store/index_batch_sink.h` and `index/schemas/dft/agg/aggregation_drain.h`.
  Use `Indexer` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Remove the previous plugin ABI.
  A plugin built against it does not load.
  Rebuild the plugin against `dftracer/utils/plugins/abi/plugin.h` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a), [60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
### Fixed

- Fix a stack overflow in builds that GCC compiles without sibling-call optimization (`-O0`, `-Og`, `-O1`, as in a Debug build): every awaited `CoroTask` or generator value that was ready at once added stack frames, so a spilling `join`, `asof` or `interval` crashed a worker thread after about 50,000 of them. An awaiter now runs the child on its own stack and continues without a new frame when the child is done.
- Fix the order of a sort of a float column that holds both NaN and nulls: a column with nulls was sorted with `<`, which is not an order once a NaN is among the values, so `sort_by`, `sort_by_multi`, `argsort` and the spilled sort returned the rows out of order. Such a column now sorts its values, then its NaN, then its nulls. `unique` of a float column with nulls now returns its NaN rows last, as it already did for a column without nulls.
- Order Date, Timestamp, Time, Duration, Binary, fixed-size binary, Decimal and Float16 keys correctly in a spilled sort: the merge read every key that was not an integer, float or string as 0.0, so a `sort_by` on a Timestamp or Date column under a small budget came out in the wrong order. Float keys in the merge now order as the sort kernels do (every NaN equal and above infinity), where NaN used to compare equal to every value.
- Raise an error when a spill run cannot be written (a full disk), when a run or part file is missing, or when it is cut short, in the run writer, the aggregate run writer and reader, and the group-by part files. Before, an unchecked stream write or a short read ended the run early and rows were lost without an error.
- Create the spill directory of a plugin state under `spill_dir()`, so it follows `DFTRACER_UTILS_SPILL_DIR` and avoids RAM-backed temp directories like every other spill, instead of the system temp directory.
- Name the input frame of a lazy frame op from its cursor when the plan has no static schema: `compare_agg` (and any `frame_op`) over a plan whose columns are only known after it runs failed with "the op returned no frame" because the collected frame had no column names.
- Free the overflow slot of the Arrow IPC writer buffer pool and release a pooled slot when a batch fails to encode: a batch written while every pooled slot was busy leaked its slot, and an encode error kept its pooled slot busy for good. `BufferPool::acquire` now returns a `Lease` that releases or frees the slot on every path out.


- Bound the memory of several lazy ops under a memory budget. A new test (`dataframe/test_op_peak_memory`) runs each op over 4M generated rows at a 16 MiB budget and reads its peak memory: `sort_by_multi` goes from 500 to 35 MiB (it spooled its input and then loaded all of it into one frame; it now uses the external merge sort of `sort_by`, which takes several keys), `reverse` from 498 to 35 MiB (a row index, an external sort and a drop of the index), `take` from 285 to 1 MiB (one pass that keeps only the wanted rows; an index past the end now raises), `group_by` from 239 to 44 MiB (the number of morsels accumulated at once now follows the budget, and `agg_approx_bytes` counts the group index and allocated capacity), `is_duplicated` and `is_unique` from 890 to about 65 MiB (past the budget they sort the rows by key on disk instead of keeping a count per distinct row), and `sort_by` from 86 to 40 MiB (runs are cut at a quarter of the budget). A spilled `group_by` now cuts its state into hash parts and merges each part in bulk, instead of merging sorted runs one group at a time: with 4M groups it takes 5.0 s instead of 14.0 s at a 16 MiB budget and 2.6 s instead of 11.5 s at 1 GB (its output then comes in part order, not key order). `unique`, `drop_duplicates` and `unique_by` go from 268 to 16 MiB and from 4.2 s to 1.2 s past the budget (`head_by` from 207 to 17 MiB, and it now spills too): the rest of the input is spooled once, only the row ids and keys are hash-partitioned to disk, and the spool is replayed with just the surviving rows, where each row was written three times and merged back before; below the budget they take the same time as before.

- Bound the memory of `dftracer_genesis_gen_dist` with the new `--memory-budget` (default a third of the available memory, cgroup aware). It was killed by the out-of-memory killer at 239 GB on a laghos sweep, because it read every call of a run into memory, copied them again to merge the files, and admitted runs by a size guessed from their compressed bytes (about 350 bytes of memory per call). It now keeps only a bounded part of each run in memory, spills the rest of the calls to a file and sorts them out of core, and gives each run at once an equal share of the budget. The output is identical to before for every input. On an 8M-call run in 16 files, peak memory is 1.2 GB instead of 1.65 GB with the default budget in the same 1.0 s, 348 MiB with `--memory-budget 256MB` in 1.1 s and 102 MiB with `--memory-budget 64MB` in 1.6 s. A run whose counter series or path records exceed their share is skipped with a message naming the share. The spill directory is now chosen automatically: `DFTRACER_UTILS_SPILL_DIR` when set, else the writable node-local disk mount with the most free space (never RAM-backed or network), else a per-user directory under `/var/tmp` or `~/.cache` on a local disk, else the system temp directory with a warning when that is RAM-backed. The lazy engine uses the same `spill_dir()`, which moved to the core library and reports its failure as an error value.

- Accept `query` wherever `duql` filters a view: `View::query` and `View::explain_query`, Python `TraceViewer.query`, `TraceViewer.explain_query` and `DaskTraceViewer.query`, and `--query` next to `--duql` in the CLI tools.
- Add `dftu_view_phase` to the trace view C ABI; `dftu_view_all` reads every record like `phase("any")`.
- Make `phase("any")` read every record, metadata included, and remove `View::all()`, Python `TraceViewer.all()` and `dftracer_view --all`: a view with no phase reads the record schema's `data` row set, `phase("any")` (`dftracer_view --phase any`) reads all records.
- Give every branch of a fused session the rows it returns alone when it reads metadata records (`phase("metadata")`, or a view from `all()`). A row collect next to another branch returned no metadata rows (for example `name == "EH"` next to `cat == "PROV"` returned 0 instead of 673), a metadata branch next to a default-phase view saw none, a group-by next to a row collect left the metadata records out of `all()`, and the raw lines of metadata records were dropped whenever an aggregation shared the scan.
- Print the shortest round-trip digits for a double or float in a build whose C++ library has no floating-point `std::to_chars` (a macOS wheel for a target before 13.3): such a build wrote `0.12345678910000001` for `0.1234567891` in every text output, from duql results to exports ([279aa01](https://github.com/llnl-asr/dftracer-utils/commit/279aa01fac91)).
- Sum rolling windows with Kahan compensation, as pandas does: a plain running sum drifted by the magnitude of the values it had added and removed, so `rolling(n).sum()` over a long series no longer rounded like a fresh sum of the window and differed from pandas in the last bits ([164f754](https://github.com/llnl-asr/dftracer-utils/commit/164f754bed63)).
- Free every frame of a scan its consumer stopped early (`take`, a dropped cursor): the producer parked on a full channel or on the byte budget held its frames and morsels until the process ended, and a runtime shut down while it was unwinding destroyed queued frames and leaked the ones still awaiting them. The cursor now closes its channel as it releases the budget, a run loop runs what the finished task left runnable, and an executor lets runnable work and file reads still in flight finish before its workers stop ([288d8fe](https://github.com/llnl-asr/dftracer-utils/commit/288d8fe24184)).
- Fix memory corruption under GCC 12: an object built as a temporary inside a `co_await` expression (a `PruneRequest`, `ChunkPrunerInput`, `CoverageSet`, a `std::string{}` or a braced options struct) was destroyed twice, which crashed View queries, index pruning and the trace reader (ten View tests segfaulted and nine index and reader tests aborted). Every such argument is now a named local. All 343 tests pass under GCC 12 (`make docker-test-gcc12`), which now runs as the invoking user, so the tests that make a file unreadable work. Frame quantile checks allow 16 ulp, because GCC fuses the interpolation into one multiply-add ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Build and test on GCC 12, the compiler floor, again: the Docker images install `ragel` for Vectorscan (building it from the shared source cache failed in the container), `DataType::fixed_size` is `constexpr` (GCC 12 rejects the non-`constexpr` call from `byte_width`), the number-to-bool cast kernel stores mask bits with `StoreMaskBits` on at most 64 lanes (SVE has no `BitsFromMask`), genesis discovery builds its scanner input before `co_await` (a braced list inside a `co_await` expression crashes GCC 12), and the struct size budgets count `std::string` by its size (32 bytes in libstdc++, 24 in libc++) ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Write 1-based `first_line_num` in the member table of an indexed export (it was 0-based), matching the member table a normal index build writes for the same file ([490f04e](https://github.com/llnl-asr/dftracer-utils/commit/490f04e4e668)).
- Return every column a scan decodes from every lazy step on a trace whose index has no path catalog. `sort`, `take`, `derive`, `distinct`, windows, `fill_null`, `with_row_index`, explode and the left side of a join kept only the declared fields (3 of 33 columns of a genesis trace, 7 of 408 of a dftracer trace with counters); a field the query named, such as `count` in `sort -count`, was dropped as well, and an expression on an undeclared field (`derive d = count * 2`) gave nulls. Undeclared fields now travel in one internal struct column through every step that keeps rows, are typed from each batch, and become named columns at collect after the declared ones. A join gives the right side's undeclared columns the join suffix when the left side has undeclared columns too; a plugin step refuses such a plan with an error naming it. Concatenating struct columns now matches fields by name, and concatenating int and float columns by position widens to float ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Fix duql `drop` and `rename`, `LazyFrame.drop`, `LazyFrame.rename` with a mapping and `TraceViewer` on a trace whose index has no path catalog (any index built by a query), which kept only the declared fields: `drop v.p50` on a genesis trace returned 3 columns instead of 32. Drop and rename now act on every column a scan returns, through the new `LazyFrame.drop`/`rename_columns` ops (`dftu_lazyframe_drop`, `dftu_lazyframe_rename_columns`), with no index build ([b022374](https://github.com/llnl-asr/dftracer-utils/commit/b022374a0413)).
- Fix `TraceViewer(...)` and `View.from_files`, which ended the Python process with an abort instead of raising when the trace's index could not be checked, such as an index built with a schema that is not registered ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix `dftracer_replay`, which aborted on a pipeline error such as a trace that is not JSON; it now reports the error and exits with code 1 ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix a selection over a dictionary column, or any column over a non-flat base other than a view, which made kernels that read it flat (such as `argsort`) fail with a null result ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix a View over a trace that changed after it was indexed, which could return the old content's rows: a rewrite kept the file's old blooms, statistics, row sets and aggregation rows, so a query for the new values could return no rows. A View now indexes a changed file again through the resolver when it is created ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix an index rebuild while reading a trace, which deleted the whole index directory, including the records of other trace directories that share it through `--index-dir` ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix string kernels that build more than 2 GiB of output (`gather`, `where`, string transforms, `regex_replace`, `extract`, list transforms, duql text functions, string group keys and aggregates), which wrapped their 32-bit offsets; a gather and `where` now give a large-offset column and the others fail with an error ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix a dictionary column whose dictionary holds a null value, whose rows read as valid in `null_mask`, `count` and `drop_nulls` ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix `Series::string_at`, which gave an empty string for a dictionary or selection column ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix the Arrow import of a sliced array, such as a pyarrow `slice()`, which read the rows and nulls from the start of the buffers ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix the Arrow export of a selection column with outer-fill rows, which wrote the index -1 ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix `to_ipc` of a dictionary column, which failed ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix `concat` of a JSON column that is not flat, which crashed ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix a string column over 2 GiB built with `Series::strings`, which wrapped its offsets; it now throws `std::length_error` ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix a query on a name a record holds at its top level, such as `id == 5`, which was pruned by the index evidence of an `args` key of the same name and could return no rows; a query on `args.<name>` now uses that evidence ([115efb1](https://github.com/llnl-asr/dftracer-utils/commit/115efb18b5c3)).
- Fix a duql `bucket` whose width is not a whole number of microseconds, such as `bucket 1500ns`, which ran on the trace plan with a cut width and gave wrong buckets; it now runs on the frame plan ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix a duql index into a column an earlier stage derived, such as `derive l = split(s, ",") | derive y = l[1]`, which read a missing record field and gave null ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix the partial view aggregation of `dfanalyzer` to return its columns in the order of `build_partial_meta`, so a Dask cluster run no longer rejects the partitions.
  `merge_view_partials` keeps the dtype of every partial column, including a column that is all null, and accepts a Dask frame ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `DaskFrame.reduce`, `group_by().agg()`, `shuffle`, `join` and `map_partitions` on a frame with no partitions, which raised a bare `IndexError`: each now raises a `ValueError` that names the operation and says the frame has no partitions ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix a build over a corrupt aggregation tier, which failed with `aggregation tier write: Corruption: Merge operator failed`: it now clears the tier and aggregates every file again, once, and logs a warning that names the index directory. A direct read of a corrupt tier fails with an error that names the directory and says to delete it and build again ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix a build that fell back to a full rebuild after failing to read the index, which kept the old aggregation tier rows and counted every event twice: it now clears the tier first ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix the Parquet round trip with pandas and Dask.
  `to_parquet` and `write_parquet` now write the pandas metadata block, so `pandas.read_parquet` restores `Int8` to `Int64`, `UInt8` to `UInt64`, `boolean` and `string` for every integer, bool and string column that holds a null; they read back as `float64` and `object` before.
  A column with no null reads as pandas reads it by default, and a float with nulls as `float64`.
  `concat` accepts `string` and `large_string` columns, alone or mixed (it failed with "column type 'large_string' is unsupported"), and so does the lazy concat; the result is `large_string` when any part is or when the bytes pass 32-bit offsets.
  The diagonal concat no longer turns a `string` / `large_string` mix into quoted JSON text.
  `from_parquet` drops Dask's `__null_dask_index__` column when the file's pandas metadata lists it as an index column; any other stored index stays a column.
  Unpivot of two `large_string` columns now concatenates them where it was refused ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix a number on the left of `-` or `/` in a column expression: `lit(100) - col("x")`, `1 / col("x")` and the `//` and `%` built from them failed with "expr: scalar - / column has no kernel".
  The native compiler now broadcasts the scalar and runs the column kernel, and `Expr` gains the reflected division (`1 / expr`), which raised `TypeError`.
  Rebuild the extension to get the compiler part ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `a ** b` in the source tier of `apply` and in `eval` crashing with "the truth value of a column expression is ambiguous" when the exponent is a column; it raises `TranspileError` that says the exponent must be a constant ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `corr`, `covar_pop`, `covar_samp`, `regr_slope`, `regr_intercept` and `regr_r2` (and so `Series.corr`, `Series.cov`, `DataFrame.corr` and `DataFrame.cov`), which lost their digits when the values sit far from zero next to their spread.
  The group-by kept the raw sums `sum x`, `sum y`, `sum x^2`, `sum y^2` and `sum xy` and subtracted them at the end; over one million pairs of mean 1e9 and 5e8 and spread 1, `Series.corr` gave 0.0 and `group_by().agg(covar_samp)` gave -671.09, where pandas gives a correlation of 0.447672 and the covariance is 0.500467.
  A new accumulator keeps the central co-moments about a running mean pair (Welford updates and Chan merges, the same design as `std` and `var`), so any partitioning of the rows merges to the one-pass value.
  `Series.corr` and `DataFrame.corr` now give NaN for a column with no spread, as pandas does; the group-by `corr` aggregate keeps its readout of 0 for no spread or fewer than two pairs.
  The partial-aggregate blob (spill files and distributed partials within one run) changes layout in its co-moment block; no stored index changes ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `DataFrame.replace` returning the frame unchanged, with no error, when the replacement was null, such as `df.replace(float("inf"), pd.NA)` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `std`, `var`, `skew` and `kurt`, which lost their digits when the mean is large next to the spread.
  The engine kept raw power sums and rebuilt the variance as `sum x^2 - (sum x)^2 / n`; over one million values of mean 1e9 and standard deviation 1 `Series.std()` gave 0.0 and `group_by().agg(std)` gave 152.38, where the value is 1.000672.
  The shared accumulator now keeps central moments about a running mean held as a shift plus a small remainder (Welford updates, Chan/Pebay merges, and a corrected two-pass in the vector kernels), so every engine (`Series`, `DataFrame`, `group_by`, the View aggregation and the aggregation tier) matches a two-pass computation to a relative 1e-9 at any offset.
  `rolling_std` was already accurate; `ewm_std` now runs on values shifted by the first valid one.
  `DaskFrame` combines `var` and `std` from per-partition counts, means and sums of squared deviations, taken about a per-group reference so they stay accurate at any offset.
  `sumsq` is rebuilt from the central moments, so it equals the sum of squares to about 1e-15 relative, where the raw sum of small integers was exact.
  The stored aggregation tier now keeps central moments and the rollup cache layout tags change. Stored formats change freely until the first release, so delete a development index built before this change; no code reads an old development format.
  A single value still gives NaN and a constant column 0.
  The serialized partial-aggregate blob gains one field and is written and read by the same version within a run ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix an index whose aggregation tier carried another version number, which was re-aggregated on top of its old rows and so counted every event twice. The whole tier is now cleared and aggregated again once.
  A stored aggregation manifest of another version now marks the whole tier stale: it is cleared and rebuilt ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix the aggregated-trace writer's `_std` and the comparator's Cohen's d, which read the stored second moment as a raw sum of squares; and the writer's parser, which did not skip the stored third and fourth moments ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `set_union` over a list column, which gave `0` for every group.
  It now gives the union of the elements of the lists in the group, as if the lists had been exploded first; a null list, an empty list and a null element add nothing ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `sum`, `mean`, `min` and `max` of a bool column, which returned 0.
  A bool column counts `True` as 1 (`sum` is the number of true values, `min` and `max` are 0 or 1), so `(x > 2).sum()` counts the matches and agrees with the group-by sum ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `min` and `max` of a string column, which returned 0.
  They give the bytewise smallest and largest string, and the empty string when no value is valid ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix the count of a profile or system row that carries its count in `dft_cnt`.
  `dftu_cnt` still wins when a row has both ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `min`, `max` and `sum` of `offset` in a grouped `TraceViewer` query that the aggregation tier answers, which came back null.
  A group with no `offset` stays null ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix a profile row at the first microsecond of an aggregation bucket landing in the bucket before, so the index and the standalone aggregator now agree.
  Indexes built before this change rebuild their aggregation on the next build ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix `asof` with direction `nearest` to take the last right row on an exact match among right rows with equal times, as pandas `merge_asof` does.
  Before, it took the first ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a diagonal concat of a column that is text in one part and a number or bool in another.
  It now gives a JSON column instead of turning the numbers into text ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix integers above the int64 range.
  They read exact as uint64, and wider ones read as their digit text, instead of dropping the line ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix doubles in group keys and text to print in shortest round-trip form, such as `2.5` instead of `2.500000` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix an expression whose value is a constant, such as `derive y = 1`.
  It is now a column of that value instead of an error ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix the time window so it skips a chunk whose start-time histogram has no event in the window, even when the chunk also holds events at `ts` 0 ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make an index build commit the data of a file together with a per-file manifest entry in one atomic write.
  Data without a current entry is never read, so an interrupted build leaves files unindexed instead of indexed but empty ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix `F("name") == 'a"b'` in the Python `F` filter builder, which matched nothing.
  The builder now writes `'a"b'`.
  A string that no duql literal can hold raises `ValueError` ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix a duql duration that took the unit of the first timed field it found in any expression.
  The unit of a column now follows the value it holds through `derive`, `select`, `rename`, `group` and `agg`.
  `coalesce`, `if`, `case`, `min`, `max`, `abs` and `??` keep the unit of their operands ([35d2d10](https://github.com/llnl-asr/dftracer-utils/commit/35d2d100dbb8)).
- Fix a crash in a spilled join with a text column when the right partition held no rows ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Fix two scans of one trace in a process that could fail on the index database lock ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Fix two scans of an unindexed trace that could build its index at once.
  Before, a failed check could remove the whole shared `.dftindex` root with every other file's index and cache.
  Index checks and builds of one root now run one at a time.
  The rebuild of one file replaces only the records of that file ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Fix the JSON flag of a group key over a JSON column, which `group_by` now keeps on any plan.
  A correlated sub-query no longer needs a plain field key to keep the value type ([a8eaba8](https://github.com/llnl-asr/dftracer-utils/commit/a8eaba8671a1)).
- Fix a row set column whose type only the data gives, such as a dftracer `args.value`, that read as null.
  This happened through an arrow (`pid -> ranks.rank`), a `derive` or a `where`.
  The column now takes its type from the rows of the row set ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix `from all` on a dftracer trace, which dropped the args of metadata records (`args.name`, `args.value`) from a `take` or collected frame ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a null group key on a path-decoded file when an aggregate computes a value, such as `group status { s = sum(bytes + 1) }` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix `len()` of an array inside an aggregate on a path-decoded file, which failed with a type error ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix zone map pruning that dropped matching chunks for a comparison with a non-integral literal, such as `x < 1.5` on an int field ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix zone maps of a path-decoded file that claimed a field named `ts` or `dur` was in every record.
  A filter could skip the check on records without it ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a raw export with `select` of nested or dotted paths that wrote empty objects ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix schema detection that dropped a last line without a trailing newline.
  A one-line file read as generic ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix schema detection that read no line at all when the first record passed 16 MiB ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix index builds for files whose indexes live in different folders, such as the `split/` copies that `dftracer_view` makes beside unsplit files.
  Before, every file went into the index of the first file.
  The others then read as one whole-file chunk and a first query lost rows at random.
  Each folder's files now build into their own index ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a line whose newline opens the next gzip member that was lost when the read of its range ended inside the line ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix the last line of a file with no final newline, which was not read.
  Both fixes apply to the View scan and the index build ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix duql `distinct` with no keys, which returned rows with no columns.
  It now keeps every column ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a crash when a View whose files share an index path that does not open reads its schema tree ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix duql `select name | group name { n = count() }`, which failed with "no column '__duql_agg_0'" ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix `dftracer_view --duql` so it writes the matched events, not a table, when the query reads `let`s or row sets only to filter the scan.
  An example is `fhash -> files.path like "/scratch/%"`.
  An arrow condition on the value of the row set alone runs as the key set it selects ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix the first-touch export pass, which did not honor `cancel_when` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix an array field that only a function reads, such as `len(xs)` in a `derive`, which read as null after the duql scan.
  It is now a List column ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix an object field that read as null after the duql scan.
  It is now its leaf columns ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a crash in duql `pivot` with an integer key column ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a LazyFrame join, or other multi-plan collect, over a schemaless View that could pair column names with the wrong columns.
  This happened when the records of a batch lacked a declared field.
  A missing field is now null ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a duql `agg { n = count() }` after a stage that leaves the scan, such as `sort`, which gave a null count ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a duql `select` that names one field twice, such as `select name, tag = name`, which gave an empty second column ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix after-scan duql stages over schemaless records that failed when a batch held only some of the fields.
  A missing field is now null in that batch ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix an indexed path such as `sizes[0]` that read null after the scan ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix `View::call_tree` so rows come in `pid`, `tid`, start order.
  The `parent_id` numbers no longer depend on the number of workers ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix the comparison of an integer column with a fraction or with a value outside the range of the column (`dftu_series_compare`, `expr_cmp`).
  Before, `x == 2.5` held for 2 ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix `LazyFrame::slice(offset, len)` with a `len` near `INT64_MAX`, which returned no rows ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix `eval_many` over more than 65,536 rows without a parallel backend, which failed ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a filter on a bool field such as `ok == true` that skipped chunks with matching records ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix aggregations with a bool filter that read `true` as the number 1 ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix the fast equality path of the reader, which read `args.<name>` for a top-level field present as `null` ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix a query tree printed back to text, such as in index pruning and caches, so a string literal that holds `"` stays parseable ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix `any(path)` filters on JSON records and on canonical JSON text of arrays and objects that read memory past its lifetime ([60b4b7e](https://github.com/llnl-asr/dftracer-utils/commit/60b4b7eda83a)).
- Fix an incremental aggregation build that shrank the stored time bounds of the aggregation tier to those of the files it added ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix an index build after a query answered from the aggregation tier that failed with "Cannot upgrade RocksDB instance ... from read-only to read-write".
  This happened in one process ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make distributed builds honor `AggregationConfig.group_by_file` on the workers.
  Before, the file stayed in every key ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fail with an IO error when an indexed trace export cannot open or write its output.
  This covers `sink_trace` with `build_index` and `dftracer_view -o`.
  Before, `dftracer_view -o /dev/null` hung forever and the library could abort ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix the server decoded-member cache, which evicted large members on almost every request.
  The cache now uses one total budget.
  On a 1.4M-event trace, a timeline window request drops from 98 ms to 22 ms ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix filters on `dur`, `pid` or `tid` that could skip chunks with matches when records also had an `args` key of the same name.
  The `dur` filter now also covers `args.dur` of records without a top-level `dur`.
  Rebuild indexes to pick up this fix ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix a server crash when a request matched nothing and sorted its rows.
  Such a result now has no rows ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix the trace viewer error "No indexed events with a valid time range" on traces whose clockless events, such as CUDA activity, have `ts` 0.
  The timeline now starts at the first start above 0.
  Those events keep `ts` 0 in queries and time filters.
  Rebuild indexes made before this change ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix `resolved.exec`, `resolved.cmd` and `resolved.cwd` filters that matched nothing or the wrong field.
  They now read `exec_hash`, `cmd_hash` and `cwd` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix `TraceReader` filters that dropped matching lines written with a space after the colon, such as the default output of Python `json.dumps` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix the Arrow reader so that an equality on a top-level field of a generic record, such as `op == "read"`, returns the matching rows.
  The reader now matches a bare field at the top level before `args` ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix misaligned pooled coroutine frames on targets such as Apple arm64.
  A directory scan could hit undefined behavior ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix a crash on a group-by or aggregate over a column that the scan does not produce.
  It now raises an error that names the column ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix `phase("metadata")` queries that lost records.
  For example, `phase("metadata").query('name == "thread_name"')` could return nothing ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix `TraceReader` queries so that they return matching metadata lines.
  An equality on a dotted path with a long value, such as `args.name == "..."`, now matches ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Keep every `thread_name`, `process_name`, `PR` and `CM` record in a pruned export from `sink_json` or `dftracer_view --output`.
  Before, a trace viewer showed unnamed threads ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make `time_range(begin, end)` keep exactly the data events that start in `[begin, end)`.
  Before, a collect or aggregation also returned other events of the chunks it read.
  Busy, concurrency, utilization and active take every event that overlaps the window, clipped to it.
  Utilization divides by `end - begin`.
  Other aggregates of the same query take the events that start in the window.
  Metadata records are not windowed ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make occupancy aggregates with `time_bucket` clip each event to every bucket it overlaps.
  Utilization divides by the bucket width.
  Before, a long event added all of its duration to the bucket where it started.
  The aggregation tier now buckets an event by its start, as the scan does, and not by its midpoint ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make a `resolved.*` filter, such as `resolved.fpath == "/x"`, match every event whose hash resolves to the name.
  Before, traces that hashed one name differently could lose events, and two builds of the same traces could differ ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix re-indexing a trace, which left old data behind.
  A re-index now replaces all data of the file ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix a capability bit that was lost when it was added in the same write that registered a file ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Make a View fail with an error that names the index when its `resolved.*` rewrite cannot read the hash tables.
  Before, it matched no event and gave no error ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).
- Fix queries with `NOT` that could skip a chunk with matching records.
  Such chunks are now read ([73b14b1](https://github.com/llnl-asr/dftracer-utils/commit/73b14b19747a)).

## [0.0.13] - 2026-09-30

### Changed

- Turn off precompiled headers by default (`DFTRACER_UTILS_ENABLE_PCH`).
  Pass `-DDFTRACER_UTILS_ENABLE_PCH=ON` to keep them in a local build.
- Make the separate builder API internal, so the server, `dftracer_view`, `dftracer_run`, the statistics tools and the C ABI run on the same `View`.
- Make the trace `View` (C++) and `TraceViewer` (Python) a `LazyFrame` over a trace scan.
  Generic ops such as filter, select, sort, head and join chain on it.
  The scan absorbs filters, projections, group keys and a trailing row window at plan time.
- Make the trace terminals `call_tree`, `flamegraph`, `containment`, `flamegraph_partial`, `aggregate_partial`, `sink_json`, `sink_trace` and `materialize` return lazy results.
  Use `collect_all` to run several of them over one shared scan.
  Python adds lazy `[]`, `LazyScalar` reductions and `LazyResult`.
- Rename the C++ `View` terminals to follow the `LazyFrame` names.
  `export_json`, `export_trace` and `export_counters` become `sink_json`, `sink_trace` and `sink_counters`.
  `merge_partials_to_table` becomes `merge_partials`, `limit` and `offset` become `head` and `slice`, `occ_cell` becomes `resolution` and `schema()` becomes `column_info()`.
- Change C++ `View::collect()` to return the `DataFrame` and `View::lazy()` to return the plan.
  Use `collect_all` or `TraceSession` for several outputs over one scan, and `View::branch` to attach caller folds.
- Change `DaskTraceViewer.occ_cell` to `resolution`.
  Its `offset` and `limit` now trim the merged result instead of each shard.
- Make the index cover every flat args field by default.
  Numbers use a per-chunk min and max, and strings use a per-chunk bloom filter up to 256 distinct values.
  A filter on any arg now prunes chunks.
  On a 2M-event trace the index is 1.2 MB, against 8.7 MB for the previous named defaults.
  An existing index rebuilds once.
  Pass `--no-auto-dimensions` to `dftracer_index` to opt out.
- Make the dataframe engine faster.
  At 10M rows on an Apple M4 Pro it is ahead of pandas on every benchmark row, ahead of polars on all but two rows and ahead of DuckDB on all but one row.
  Group-by, join, sort, filters, comparisons, string predicates, casts, gathers, rolling windows, `//`, `%`, `**`, the dictionary encoder and quantile are faster.
- Make `Series.rolling(...).mean()` and the other windows write their output in place and run a chunk per thread.
- Make a plan over a resident frame run whole-column for every op.
  It no longer streams through a spool or spills to disk.
- Make a shard set aggregate its shards concurrently, as many at once as the spill budget gives each at least 64 MB.
  Make `collect_all` split each plan's spill budget across the plans it runs together.
  Concurrent work stays within the budget.
- Apply `--select` to raw event queries as an SQL-style column projection.
- Change the comparator to compare all events by default, not only POSIX and STDIO events.
- Change the on-disk index to a sharded immutable index with a registry keyed by full path.
  The on-disk index format changes.

### Added

- Publish a `<tag>.postN.dev0` prerelease to PyPI on every merge into `develop`.
- Add a columnar `DataFrame`, `Series` and `LazyFrame` engine that works as a drop-in for pandas and polars.
  Use `import dftracer.utils.pandas as pd` or `import dftracer.utils.polars as pl` and most code runs unchanged on SIMD kernels.
- Add these pandas features.
  `loc`, `iloc`, `at`, `iat` and `set_index` with a named index column and copy-on-write assignment.
  `groupby` objects with the `agg` forms, column selection such as `groupby(k)["v"]` and a Series key.
  Group-wise `cumsum`, `shift`, `rank`, `head`, `nth`, `ffill`, `bfill`, `rolling`, `expanding`, `ewm`, `take`, `sample` and `resample`.
  `apply` and `map` compiled into the engine, with a warning when Python must run per row.
  The `str` and `dt` accessors, `tz_localize`, `tz_convert`, `merge`, `nlargest`, `value_counts`, `mode`, `compare`, `pivot_table` and `describe`.
- Add the polars spellings `select(Expr)`, `with_columns`, `over` and the `str` namespace.
- Let `Series` masks combine with `&`, `|` and `~`.
  `==` and `!=` return a mask, and a Series is unhashable as in pandas and polars.
- Add a hash join on `DataFrame`, `LazyFrame`, the C ABI and Python with `join` and `merge`.
  It supports inner, left, right, outer, semi, anti and cross joins.
  A plan's join sends its build keys to the scan, which prunes the chunks that cannot match.
- Add `explain()`, `schema()` and `output_schema()` to `LazyFrame` plans.
  They do not run the plan.
- Add `memory_budget` and `auto_spill` to bound the memory of every pipeline breaker in a plan.
- Let a plan use a source of your own (`Source` or `dftu_source_vt`) registered by name.
- Let a plugin add its own plan step with `dftu_node_register` or `LazyFrame.op`.
- Add a `frame_op` plan step for `unnest`, `partition_id`, `compare_agg`, `window`, `gap_fill`, `asof`, `interval`, `concat`, `union`, `pivot` and `to_dummies`.
- Add the aggregates `prod`, `cumprod`, exact group `median` and `quantile`, `unique(subset)`, a per-column `reduce` and a whole-frame `group_by()`.
  `first` and `last` are exact across a parallel merge.
- Let group keys have any type, including Binary and Float16.
  Null keys form their own group with `dropna=False`.
- Let a plugin transform the batch that every later plugin receives with `transform`.
  A plugin reports and releases what it holds against the memory budget with `bytes` and `reclaim`.
  The same budget measures a plugin node or slice under a plan.
- Add `Indexer(bloom=BloomConfig(fields=...))` in Python to name extra args fields to index.
- Add a counter timeline track, a per-counter pid and tid breakdown, bounded-density serving and active-time statistics to the web trace viewer.
  The track handles malformed values.
- Let rectangle selection in the viewer scope the analysis to a time range, lanes and rows.
  The viewer shows aggregated (`ph=3`) events with uniform extrapolation and labels them "aggregated" in tooltips.
- Let an event-map file remap the DLIO event category and name.
- Export `DaskTraceViewer` from the Python `dask` module.
- Add `TraceViewer` and `View` Python bindings that expose the query DSL and portable C-API glue.
- Add subsumption-based simplification, string-match operators and `resolved.*` virtual fields to the query DSL.
- Add materialized views with rollups and tier-served aggregation.
  Add a new `AggregationFold` and more aggregation operators.
- Add the occupancy aggregates `busy`, `concurrency`, `utilization` and `active`, which measure wall-clock busy time and parallelism.
  They do not double-count overlapping durations.
  They take no field and always work over `dur`.
  They work per group and time bucket and merge across files and ranks.
  They are available in the `View` and `TraceViewer` `agg`, the `dftracer_view --agg` CLI and the typed `AggOp` enum.
- Add multi-member split, merge and reorganize for intra-file parallelism.
- Let every `<bytes>` CLI flag accept a unit suffix such as `64MB`, `1.5GiB`, `512KB` and `8kb`.
  Units are 1024-based and `b` means bits.
  A bare number keeps the legacy unit of the flag.
- Let every `<s>` CLI flag accept a duration suffix such as `30s`, `5m` and `1.5h`.
  A bare number keeps the legacy unit of the flag.
- Let the byte and duration arguments of the Python API accept a number or a string.
- Add `dftracer_server --timeout` to bound the server uptime and then shut down gracefully.
  The flag accepts a humanized duration.
  The default `0` disables the limit.
- Add full type coverage to the public Python surface, including `Series`, `DataFrame`, the viewers, the jit DSL and a generic `TaskHandle`.

### Removed

- Remove the previous plugin ABI.
  A plugin built against it does not load.
  Rebuild it against `dftracer/utils/plugins/abi/plugin.h`.
  The `abi_version` is now a hash of the header, and a plugin built against another version is refused at load.
- Remove the C++ `AggregatedView`, the public constructor of `ViewSession`, `View::join` and `trace/views/result_batch.h` (`collect_batch`).
  Use `View` plans, `View::branch` and `LazyFrame::join` instead.
- Remove the Python `AggregatedTraceViewer` and `SessionView`.
  Use `TraceViewer`, which is now a `LazyFrame`.
- Remove the `name=` argument from `Runtime.submit()`.
  The task name now comes from the callable and its call-site source location.
- Remove the legacy per-line visitor scan path.
  The batch-native fold-fusion indexer replaces it.

### Fixed

- Fix memory detection on macOS.
  It now reads the free and inactive pages, where the automatic budget assumed 1 GB.
- Fix the version of prerelease Linux wheels, which showed `.post1.devN`.
  The wheel version now sees tags.
- Fix sketch quantiles (`pct` in a plan and `DDSketch`) that return `-inf` when a bucket holds more than 65535 values.
- Fix column-column arithmetic that drops nulls.
- Fix the gather of a Bool column, which read by byte instead of by bit.
- Fix `group_by` returning groups out of first-seen order after a parallel run.
- Fix a plugin node that answers asynchronously when the data is resident.
- Fix `df.groupby(series)` raising a `SystemError`.
- Fix a scan of an unindexed multi-member trace that reads the lines at each member boundary twice.
- Fix `dftracer_index --dimensions` doing nothing because the build dropped the index extra args fields.
- Fix the index build dropping nested fields.
- Fix merged chunk stats that order numeric min and max as text.
- Fix a float literal such as `pid == 1.0` that pruned matching chunks.
- Fix session containment branches that ignore `phase()`, so `phase(Events)` now drops aggregated records.
- Fix session aggregations with string-arg predicates or transformed keys that write rollups which later reads serve wrongly.
- Fix a blocking `get()` on a finished coroutine task that can miss its result.
- Fix `LazyFrame::collect()` on a temporary plan reading the freed plan.
- Make the export sink of a plan flush when the export ends.
- Fix two data races in libdeflate kernel choice and in the member decode cache of the reader.
- Make an expression that the column type cannot take raise an error.
  Such an expression, such as a string column compared with a number, used to give a null column that crashed a later `group_by`.
- Fix the indexer to recover a chunk when one bad line collapses the batch parse.
- Fix the indexer to close cached index handles before it removes a stale index.
- Fix the server viz summary to zero-fill simdjson padding.

## [0.0.12] - 2026-07-13

### Changed

- Make wheels smaller.

### Added

- Add an interactive web trace viewer that draws traces on a canvas.
  The viewer has timeline node grouping (#93), app-span events and a timelapse axis for multi-run traces.
  A new server visualization API feeds the viewer.
- Show histogram bounds in `dftracer_stats`.
- Let the indexer detect and rebuild stale indexes when the source trace changes.
  Read consumers and the server use the rebuilt index.

### Fixed

- Fix scatter-gather writes so they complete past the `IOV_MAX` limit.
- Fix wrong file counts in the comparator.
- Fix a deadlock in multi-process `dfanalyzer`.
- Fix a server run break with stale indexes and app-span complement.
- Make `dfanalyzer` distributed indexing skip files that are already indexed.

## [0.0.11] - 2026-07-05

### Changed

- Change the core runtime, I/O and single-op utilities to use the `Result<T>` error model.

### Added

- Add the `dftracer_validate` CLI tool.
- Add the `Result<T>` error model with `DFT_TRY`.
- Add typed Python exceptions that map from `ErrorCode`.
- Add a DLIO preset to the comparator.
- Add an `atexit` shutdown to the Python bindings.

### Fixed

- Fix the GIL ordering in the Python bindings.
- Fix an executor shutdown deadlock from a lost wakeup.
- Fix a segfault from races in the object pool.

## [0.0.10] - 2026-06-08

### Added

- Add distributed HLM filtering and time bucketing.

## [0.0.9] - 2026-06-07

This release changes only the build and CI.

## [0.0.8] - 2026-06-05

### Added

- Add portable-wheel support with the `DFTRACER_UTILS_LOCAL_PACKAGES` option.

### Fixed

- Fix `to_chars_double` on macOS with a portable fallback.
- Improve zstd handling.

## [0.0.7] - 2026-05-22

This release changes only the build and CI.

## [0.0.6] - 2026-05-21

Large feature release with the async core, indexing, aggregation, query and server capabilities.

### Changed

- Change utilities to use the query DSL.
- Store indexes in RocksDB instead of SQLite.
- Replace xxhash with FNV-1a for hashing.
- Make parsing, scanning, serialization, compression, zero-copy I/O and the aggregation pipeline faster.

### Added

- Add a query DSL that filters trace events while it reads raw bytes.
  The reader skips whole chunks at file level.
- Add an async HTTP server that exposes trace query APIs.
  Responses stream to the client.
- Add Arrow data interchange with nanoarrow.
  Data crosses the Python boundary without a copy.
- Add a Python `Runtime` with async `submit()` and `TaskHandle`.
  The `Runtime` accepts Python callables and drives the Indexer.
- Add streaming iterators and a `StreamingUtility` with Arrow output to Python.
- Add a Dask plugin.
- Add `dftracer_aggregator` with profile and system-event aggregation, custom metrics, offset tracking and time-bucket persistence.
- Add `dftracer_comparator` to compare trace metrics.
  It injects trace metadata into root SUMMARY rows.
- Add a bloom-filter multi-index and manifest (`.midx`) sidecars.
- Add a DFT view system with bloom filtering and predicate support.
- Add an `index_threshold` option that skips bloom and manifest data for small files.
- Add parallel statistics with DDSketch and log2 histograms.
- Add `dftracer replay` for provenance-based, semantic trace reorganization.
- Add a call-tree utility with MPI support.
- Add DLIO config generation.
- Add a C++20 coroutine core with async I/O backends (io_uring and kqueue), pipelines, a task system, heterogeneous `when_all` and `when_any` and channels.

### Fixed

- Fix memory leaks in `channel` and `when_all`, `when_all` await-ready races and channel lifetime management.
- Fix gzip inflater trailer and window-reset handling.
- Fix double counting when an index already exists.
- Fix type-safety, lifetime, concurrency and portability issues.
- Fix endianness and query fallback handling.

## [0.0.5] - 2025-10-21

### Fixed

- Fix wheels so they link their libraries correctly.
- Fix promise fulfillment and exception handling in pipeline executors.
- Make reading on from a gzip stream faster.

## [0.0.4] - 2025-10-20

### Fixed

- Fix a race condition from mutation of shared state.
- Make the source distribution include `cmake` and `tests` and exclude unneeded files.
- Fix CLI options in the docs.

## [0.0.3] - 2025-10-20

### Fixed

- Fix the versioning scheme and the link to the DFTracer GitHub repo.
- Exclude unneeded files from the source distribution.

## [0.0.2] - 2025-10-19

### Fixed

- Add `setup.py` to fix a Python versioning issue.
  Ship the scripts that Python publishing needs.

## [0.0.1] - 2025-10-19

Initial release.

### Added

- Add core trace tools `dftracer_index` (gzip and tar indexers), `dftracer_merge`, `dftracer_split` (with `--verify`), `dftracer_event_count`, `dftracer_info` and `pgzip`.
- Add a coroutine-driven task scheduler, executor and pipeline framework.
  The framework has progress callbacks and multiple-output support.
- Add gzip block-boundary-aware reading with prefix-based hashes and checkpointing.
- Add Python packaging and Sphinx documentation with a C++ API reference.

[Unreleased]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.14...HEAD
[0.0.14]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.13...v0.0.14
[0.0.13]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.12...v0.0.13
[0.0.12]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.11...v0.0.12
[0.0.11]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.10...v0.0.11
[0.0.10]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.9...v0.0.10
[0.0.9]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.8...v0.0.9
[0.0.8]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.7...v0.0.8
[0.0.7]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.6...v0.0.7
[0.0.6]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.5...v0.0.6
[0.0.5]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.4...v0.0.5
[0.0.4]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/llnl-asr/dftracer-utils/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/llnl-asr/dftracer-utils/releases/tag/v0.0.1
