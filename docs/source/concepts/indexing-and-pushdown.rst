:description: What the .dftindex store holds (checkpoints, zone-map statistics, bloom filters) and how a query prunes chunks before decompressing them.

Indexing and predicate pushdown
================================

What this explains: what the ``.dftindex`` store holds, and why a query can
skip most of a trace file without decompressing it.

The index is built once, queried many times
--------------------------------------------------

Indexing (``index/``) reads a ``.pfw.gz`` trace once and writes a
per-directory store (a ``.dftindex``) that later queries consult
instead of re-reading the trace.
It holds the **checkpoints** that mark where each compressed member of the gzip file starts.
So a chunk can be decompressed on its own.
It also holds four kinds of pruning evidence, each kept per chunk and per field (a JSON path):

- ``zonemap``: the field's minimum and maximum in the type of its values.
  The type is an integer, a double, or a string compared as unsigned bytes.
  It also keeps how many records carried the field, how many of its values were null or NaN, and whether each bound is exact.
  A NaN is never a bound.
  A bound that is not exact (an integer a double cannot hold) never rules out a value.
  It answers "could this chunk hold ``dur > 1000``" without reading an event.
  The ``ts`` zone also keeps a histogram of where the timestamps fall, and ``te`` (event end) gives each chunk's time span.
- ``bloom``: a bloom filter of the field's values, per chunk and for the
  whole file. A negative test is certain (no false negatives), so a chunk or
  file can be dropped on it; a positive one means "maybe".
  A value is hashed by its type.
  Every integer is an int64.
  A whole double is that integer (``42.0`` is ``42``, ``-0.0`` is ``0``).
  Every NaN is one value, and a string is its bytes, so ``"42"`` is not ``42``.
  A number literal is also probed as text on a path the catalog says may hold strings.
  Each stored filter and posting carries a hash version.
  One this build does not know is never used to prune.
- ``counts``: the field's values with their counts, up to a size cap. Over the
  cap the chunk keeps no counts and is never pruned on them.
- ``postings``: for ``name``, exactly which chunks hold each value.

A chunk the evidence does not cover, or a field nobody indexed, is always
read. The dftracer statistics that no pruning uses (duration sketches, per
name and category aggregates, file summaries) are kept separately for the
statistics tools.

Record schemas
--------------

A record schema names a record format through typed fields.
These are the JSON paths every record of it holds, the paths that play trace roles such as time and duration, and the type each field reads as.

Two are built in.
``dftracer`` requires ``ph`` and ``name`` and keeps the tuned dftracer event decoder.
``generic`` declares nothing: its records are decoded to every scalar leaf
by exact path, so any NDJSON can be indexed.
Other formats extend one of them in a spec file or a Python class, so a new format needs no decoder code.
Its records decode as its parent's do.
Each declared field is converted to its type.
The role fields give the time, duration and lane that trace operations read.

A declared type is a reading rule, not a check.
A value that does not convert reads as null.
The index keeps the file's observed types, which the schema tree shows next to the declared ones.
A ``json`` field keeps a whole object or array as canonical text for reading and exact comparison.
The index keeps evidence for the leaves below it, which is what a membership filter needs.
It does not keep evidence for the whole value, which a filter rarely compares.

Each file's schema is detected before it is indexed, from up to 1000 records at its start.
Metadata lines before them are read past, up to 16 MiB of text.
A schema judges the records its ``data`` row set keeps.
So dftracer metadata records, and genesis ``run`` records, neither match nor miss it.
A record matches when it holds every required field.
For a schema whose fields are all optional, a record matches when it holds any declared field.
Paths resolve as queries read them (a flat dotted key, an array index).

Of the schemas at least 90 percent of whose records match, one wins.
The one with the most required fields wins, then a user schema over a built-in, then the higher share.
When no schema reaches that 90 percent, ``generic`` wins.
dftracer requires ``ph``, ``name`` and ``ts``.
So Chrome trace events read as dftracer, while a log that only has ``ph`` and ``name`` is generic.
A file of metadata only is dftracer.

The choice is recorded with the file (``core.profile``), so a directory can mix formats.
Without an index, detection is cached per file by path, size and modification time.
A View of many files takes the schema of the files with records.
An empty file, or one of metadata only, takes no vote.
Asking for another schema rebuilds the file.

A generic file's index holds the path catalog and automatic zone maps,
blooms and value counts for its most frequent paths, top-level or nested
(``op``, ``io.off``, ``hosts.1``), up to the evidence cap. A filter on those
paths skips chunks the same way a filter on a dftracer args field does.

The path catalog
----------------

For every file the index records each JSON path its data records hold, as
written (``args.size``, ``args.io.off``, ``args.hosts.1``, a top-level
``type``), with its type and the number of records in which it is not null.
Types follow a small lattice: integers that fit in int64, larger unsigned
integers, doubles, booleans and strings; numbers widen to the wider number,
and any other mix is ``mixed``. The schema of a View comes from the catalog,
so it needs no scan and sees a field even when only a few records carry it.

The full index build writes the catalog.
So does the first query that reads every record of a file indexed only by a query.
Such a query is a collect or a streamed query with no filter, time window or row limit.
It records each path it decodes and writes the catalog when the scan covered the whole file.
A filtered or limited first query writes none; the next full scan does. A
scan of a schema that skips some record kinds (the genesis run records) is
filtered in this sense. ``columns()``, ``column_info()``, ``schema_tree()``
and a duql wildcard path need the catalog, so on a file without one they
first scan it once, for the catalog only.

A query on a file without a catalog still returns every column its scan decodes.

Each batch carries the fields the View does not declare in one internal column.
Every step that keeps rows moves this column with the rest of the row.
These steps are filter, sort, take, derive, distinct, window, fill_null and the left side of a join.
A collect turns the fields back into named columns after the declared ones, null where a batch lacked one.
Steps that build new columns (select, group-by, aggregation, pivot, a plugin node) keep only what they name.

A field the query names becomes a declared column, and its type is read from each batch.
So an expression on it gives the same result as with a catalog.
In a join, the right side's undeclared columns take the join suffix when the left side has undeclared columns too.
So one output column never mixes the two sides.
A plugin node sees only the declared columns: the undeclared ones are dropped
before it runs, so a query that needs one names it in a ``select`` first.

.. _index-evidence-cap:

The catalog also bounds automatic evidence.

Besides the fixed fields and the fields you name, each file's most frequent args paths get a zone map and a bloom.
They get them while their estimated evidence bytes fit ``stats_share`` (5% by default) of the file's compressed size, at least 8 MiB.
``path_budget`` is an optional count ceiling, 0 meaning none.
A path outside the cap can still be filtered on; it only cannot skip a chunk.
The cap bounds the evidence bytes of the index, not the memory of the build, which the memory budget still bounds.

Evidence of an args key prunes ``args.<k>`` queries.
A bare name that a record may hold at the top level reads no args evidence.
So ``id == 5`` on records with both a top-level ``id`` and an ``args.id`` is never pruned by ``args.id``.

A path whose min and max are the same in every chunk and that has no bloom is not kept, because it cannot skip a chunk.
A chunk where a kept path has no value is recorded as absent.
A test that needs a value (``==``, ``in``, a range, ``exists``) skips it.
``!=``, ``not in``, ``not exists`` and ``is null`` never do.

How the store is laid out
-------------------------

The data of one file belongs to extensions, each with a manifest entry per
file:

- ``core.members``: gzip member boundaries and file metadata, for random
  access.
- ``zonemap``, ``bloom``, ``counts``, ``postings``: the pruning extensions,
  chosen with ``IndexerOptions::extensions``.
- ``dft.stats``: chunk and file statistics, built with the pruning extensions.
- ``dft.metadata``: per chunk, the number of metadata records and of context
  records, which name threads and processes.
- ``core.rowset``: the rows of each row set of the record schema's source that
  the build evaluates, one native frame per row set. For dftracer these are
  ``files``, ``hosts``, ``strings`` and ``ranks``.

Each process, distributed workers included, writes its own data file in the
shared store. The aggregation and system-metrics families are written through
the same writes as merge operands. The batch builder and resolver behind
``Indexer`` are private (``src/dftracer/utils/trace/index/build/``) and not
installed.

The store has a few families chosen by how data is read (``registry``,
``members``, ``granule``, ``blob``, ``postings``), not one per kind of data.
Every key starts with the extension that owns it, the kind of record and the
file, so one file's data for one extension is contiguous and can be replaced
with one range delete. Every value carries a small header naming its type and
version; a value the code does not recognise is ignored rather than misread.

A **manifest** records, per file and extension, the code version and the
configuration the data was built with.

It is written in the same atomic write as the data and is the only commit point of a build.
Data without a current manifest entry is never used for pruning.
A changed configuration (such as a bloom false positive rate) makes that extension rebuild on the next ``build``.
Each extension has its own configuration hash and is checked on its own.
So an index may hold only some of the pruning extensions.
One that is absent or not current is not consulted, and the others still prune.
The whole store carries a format version.
An index written by another version is rebuilt, never read.


.. _index-aggregation-partials:

Aggregation partials
--------------------

The aggregation keeps one partial per chunk, category, name and host: counts,
sums, extremes, moments, quantile stores, per-argument statistics and the
distinct processes, threads and files of the chunk. A query merges the partials
it needs. A group-by on category, name, host, or on pid and tid when a chunk
holds one process and thread, is answered from the partials alone. Three cases
need the traces. A key the partials do not hold is one. A time window that cuts
a chunk is another. A filter on an event field is the third.

The partials build for files of any record schema. For a path schema they
answer the group keys ``name``, ``pid`` and ``tid`` (its name, entity and lane
roles) and aggregates of its duration and time fields. Each role field must be
required, the name a ``string``, the others ``int``, times in ``us``, and the
source must have no ``data`` row set. Any other query reads the traces.

.. _index-build-memory:

How an index build shares its memory
------------------------------------

A file starts only when the bytes it is expected to hold fit the budget beside
the files already running. So the number of files at once follows the budget,
not the worker count. Each worker also keeps at least 8 MiB of uncommitted
output, in half of the budget. A budget of 64 MB or less runs at most 4
workers.

Workers that have no file help the files that run: they parse pieces of a file
at the same time, as many as there are free workers and room for.

A file whose
evidence outgrows its share writes its finished chunks in runs to a staged
write of the index, which no reader sees until the rest of the file publishes
it. A run is never smaller than 4 MiB, so even a budget of 1 MiB writes a few
runs and not thousands. A file larger than the budget runs alone, with a quarter
of the budget left for its pieces. The index holds the same data whatever the
budget, the worker count or the order in which the pieces were parsed.

Predicate pushdown: prune before you decompress
------------------------------------------------------

A query does not scan a trace file end to end and then filter. Before any
chunk is decompressed, ``prune_file`` (``index/plan/prune.h``) decides which
chunks of one file *may* match, and every other chunk is skipped outright.
The View planner, the trace reader and a running scan's dynamic narrowing
all go through it.

Each kind of evidence is a **Condition** (``index/plan/condition.h``): the
file bloom, postings, counts, zonemap and chunk bloom. A Condition reads a
field's evidence only when the query has a leaf on that field.
It answers three questions about one leaf:
can the file match at all, which chunks may hold a matching event, and
which chunks hold only matching events.
Every gzip member of the file starts as a candidate, whether or not the index holds statistics for it.
One evaluator walks the query tree and combines the answers:

- at a leaf, the chunk sets of every Condition with evidence are
  intersected;
- ``AND`` intersects, ``OR`` unions;
- ``NOT p`` keeps every chunk except those where *every* event is proven to
  match ``p``;
- a pattern match (``like``, a regex) keeps every chunk.

When the View has a time range, ``prune_file`` then drops chunks whose
recorded time bounds lie wholly outside it.

The query and time evidence describe data events only.
So metadata (``ph=4``) records take their own path through ``dft.metadata``.
It counts each chunk's metadata records and its context records (thread and process names, ``PR``, ``CM``).

- A default View reads its source's ``data``, which for dftracer traces leaves the metadata records out.
- A scan of every record (``View::all()``) also reads every chunk that holds a metadata record.
- A ``phase("metadata")`` query judges metadata by the record names and fields ``dft.metadata`` keeps per chunk.
  So does a raw-line query, which matches metadata lines as well as events.
- ``name == "rename"`` reads no chunk for its FH records, since no metadata record has that name.
- ``name == "thread_name"`` reads the chunks that name threads.

Inside the chunks that survive, a raw pre-filter skips lines before they
are parsed.

The query's ``==`` and ``in`` leaves give byte needles.
A needle is the value itself (``"read"`` with its quotes, or an integer's digits).
So a line without the needle cannot match whatever its spacing or key order.
``and`` requires every leaf's needle and ``or`` any of them.

Only values a writer spells one way give needles:

- Strings of printable ASCII without ``"``, ``\`` or ``/``.
- Integers of three or more digits written plainly.

A line that holds a backslash is always kept.
JSON may spell any byte of a key or a string as an escape, so the needle bytes need not be in such a line.

A scan that returns metadata records keeps every line, since those bypass the filter.
A scan unit whose first 1024 lines mostly pass stops checking.
On the laghos trace this halves a selective name filter.

The rule behind all of this: **pruning never drops a chunk that holds a
matching event.** Every Condition answers with a superset of the true
matches, so an intersection is still a superset:

- **Bloom filters only prune, never confirm.**
  A negative bloom test is certain (no false negatives), so a chunk can be safely dropped on it.
  A positive test means "maybe," so the chunk is still decompressed.
  The predicate is then evaluated for real against the parsed events.
- **An all-match proof must cover every record.**
  ``NOT`` can only drop a chunk when the statistics saw every line of it.
  The chunk's line count must equal its event count, and every event must carry the field.
  A chunk with metadata records or events without the field is kept.
- **Missing evidence keeps the chunk.** A file without an index, a chunk
  without statistics or with corrupt time bounds is read in full.

This is the same principle a column-store's zone-maps and a Bloom-filtered LSM tree both rely on.
Cheap, sound negatives eliminate the expensive path (decompression and JSON parsing) for the overwhelming majority of chunks a query does not care about.
The expensive path only ever runs on chunks that survived every prune.

.. mermaid::

   graph LR
       Query["Query tree"] --> Eval["Evaluator<br/>(AND, OR, NOT)"]
       Conds["Conditions<br/>(postings, bloom, stats, histogram)"] --> Eval
       Eval --> Time["Time bounds<br/>(View time range)"]
       Time --> Candidates["Candidate chunks"]
       Candidates --> Scan["Fused scan<br/>(actual decompress + evaluate)"]

Row sets: querying by name without an index scan
------------------------------------------------

Trace events reference files, hosts, and executables by an interned hash
(``fhash``, ``hhash``, ``cwd``, ``exec_hash``, ``cmd_hash``), not by the
human-readable string.

Writing a predicate directly against the hash is unusable for a person.
Writing it against a live string comparison at scan time would mean decoding every candidate row before it can even be tested.

The dftracer record schema instead has a duql source that declares row sets over its metadata records.
These are ``files``, ``hosts``, ``strings`` and ``ranks``.
The ``genesis`` schema has its own ``runs``, built from its ``run`` records.

A row set that is a ``where`` plus a plain ``select`` is evaluated while the index is built.
It is stored per file as a native frame in ``core.rowset``, so reading it later decodes no trace.

An arrow such as ``fhash -> files.path like "%/scratch/%"`` at the top of the
leading ``where`` is a semi-join of the events with the row set.
Before the main scan the View reads the row set.
It reads it from the index, or runs it as a lookup side when the index holds no rows for it.
It keeps the keys whose value matches, and adds ``fhash in {keys}`` to the scan filter.
The pruner and the per-event evaluator downstream see an ordinary key-valued ``in`` list.
They need no special case for "this field is actually a name."
This is the same
key-set pushdown that any row set gets, so a user schema's row sets prune the
same way.

A key list longer than 4096 prunes nothing: probing that many values per
chunk costs more than the scan it could save. The per-event test of a long
``in`` list is a hash-set lookup, so a wide pattern costs about as much as a
scan without the index.

See also
--------

- :doc:`fused-scan` for what happens to the chunks that survive pruning.
- :doc:`architecture` for where indexing sits in the overall query path.
- :doc:`../guides/core/duql` for the predicate syntax itself.
- :doc:`../cpp_api/indexer` for the generated indexer API reference.
