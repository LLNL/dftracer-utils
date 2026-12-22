:description: The keys of a record schema spec, the field types and roles, and the equivalent Python class declaration.

Record schema
=============

A record schema is a YAML or JSON mapping or a Python class; both
resolve to the same definition. An unknown key or a value of the wrong
type is an error that names the source and the key. Specs load from
``.yaml``, ``.yml`` and ``.json`` files. To write one, see
:ref:`the indexing guide <describe-your-own-record-format>`.

Spec keys
---------

.. list-table::
   :header-rows: 1
   :widths: 26 18 56

   * - Key
     - Type
     - Meaning
   * - ``id``
     - string
     - Required. The schema id recorded with each file. ``dftracer`` and
       ``generic`` are built in and cannot be redefined.
   * - ``extends``
     - string
     - A registered schema to start from (default ``generic``). The new
       schema keeps its parent's decoder, fields and source.
   * - ``fields``
     - mapping
     - Field name to field settings (below). A field with the name of a
       parent field replaces it.
   * - ``index.stats_share``
     - fraction
     - Share of a file's compressed size, in (0, 1], that automatic evidence
       may use (default 0.05, at least 8 MiB); replaces the parent's and
       the build's value. Built-in schemas may set it too.
   * - ``index.path_budget``
     - count
     - Optional ceiling on how many other paths are indexed, most frequent
       first (default 0, no limit); replaces the parent's and the build's
       value. A negative count is an error.
   * - ``index.never_index``
     - list of paths
     - Paths to keep out of the index. The index build lists each path in
       the path catalog, but keeps no bloom, min and max or absence entries
       for it and interns none of its values. Queries still read the path
       from the trace. Added to the parent's list. A path that has a role or
       ``always_index``, a path that a stored row set of the source reads,
       and a schema that does not decode records by path are errors. The
       built-in ``genesis`` schema lists ``dur.sketch`` and ``v.sketch``.
   * - ``source``
     - string
     - duql text: the row sets (``name = pipeline``) and macros
       (``def name(a) = expr``) of the schema's source, separated by
       ``;``, and the flag ``def args_fallback = true``. A member with the
       name of a parent member replaces it; the others are kept. A source
       that does not compile rejects the spec. See
       :ref:`duql-sources`.

Field settings
--------------

.. list-table::
   :header-rows: 1
   :widths: 20 20 60

   * - Setting
     - Values
     - Meaning
   * - ``type``
     - ``bool``, ``int``, ``float``, ``string``, ``json``
     - Required. The type the field reads as. ``int`` keeps integers and
       whole numbers; ``float`` reads every number; ``string`` and ``bool``
       read only values of that JSON type; ``json`` reads any value, an
       object or array included, as canonical JSON text. Any other value
       reads as null. ``json`` needs a schema that decodes records by path
       (not one extending ``dftracer``).
   * - ``path``
     - string
     - The JSON path as the records write it (``meta.host``, ``tags.0``);
       the field name when absent.
   * - ``optional``
     - ``true``, ``false``
     - A required field (the default) is a detection path: a file is
       detected as the schema when at least 90 percent of its first 1000
       records hold every required path. A schema with no required field is
       used only when named.
   * - ``role``
     - ``time``, ``duration``, ``entity``, ``lane``, ``name``
     - The trace role the field plays.
       At most one field per role.

       - Time and duration fields are ``int`` or ``float``.
         A ``string`` time holds ISO-8601 text and reads as microseconds
         since the epoch.
         A time range reads the value the path reaches, as a query does, and
         a record whose value there is no time is out of the range.
         A time path that holds a backtick fails a time range, because no
         DUQL key can spell it.
       - Entity (the process, dftracer ``pid``), lane (the thread,
         ``tid``) and name fields are ``int`` or ``string``.
         A text entity or lane reads as a stable 31-bit id.
       - ``call_tree``, ``flamegraph`` and the group keys ``pid``,
         ``tid`` and ``name`` read these roles.
         The group key ``rank`` reads the entity role.
   * - ``unit``
     - ``ns``, ``us``, ``ms``, ``s``
     - The unit of a numeric time or duration field (``us`` when absent).
       Times a query writes or reads are in these units.
   * - ``always_index``
     - ``true``, ``false``
     - Index the field even past the evidence cap. The time, duration,
       entity, lane and name fields of a path-decoded schema are always
       indexed.

Classes
-------

Python declares a record schema as a class in ``dftracer.utils.schemas``.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Spec
     - Python (``dftracer.utils.schemas``)
   * - ``id``, ``extends``
     - ``class A(RecordSchema, id="a")``; subclass a schema class, such as
       ``DFTracer`` or ``Generic``, to extend it
   * - ``type``
     - annotation ``bool``, ``int``, ``float``, ``str``, ``Json``
   * - ``optional``
     - ``Optional[...]``
   * - ``path``
     - ``field(path=...)``; the attribute name when absent
   * - ``role``, ``unit``
     - ``field(role=..., unit=...)``
   * - ``always_index``
     - ``field(always_index=True)``
   * - ``source``
     - class attribute ``source = "..."``
   * - registration
     - when the class is defined
   * - reading records as objects
     - ``TraceViewer.rows(A)``; ``A(**fields)``, ``None`` for a field not
       given

Built-in schemas
----------------

Each built-in schema reads one kind of record:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Schema
     - What it reads and declares
   * - ``dftracer``
     - Reads DFTracer traces.
       Its source declares:

       - ``data`` (every record but the ``ph: 4`` metadata records)
       - the row sets ``files``, ``hosts``, ``strings`` and ``ranks``
       - ``args_fallback``
   * - ``genesis``
     - Is path-decoded.
       It does not extend ``dftracer``.
       It requires ``gtype`` and ``run``.
       It binds ``ts`` as time in microseconds.
       It declares ``data`` (every record but the ``run`` records) and the row set ``runs``.
   * - ``generic``
     - Has no fields and no source.
       ``data`` is every record.
       A bare name never reads ``args.<name>``.

The source text is in :ref:`duql-sources`.

A spec that adds a row set:

.. code-block:: yaml

   id: nginx
   fields:
     status: {type: int}
     request_time: {type: float, role: duration, unit: s}
   source: |
     slow = where request_time > 1;
     def failed(s) = s >= 500

Loading and identity
--------------------

One id has one definition per process: registering the same definition
again does nothing, and another definition is an error that names both
sources. Where schemas load from:

- ``DFTRACER_UTILS_SCHEMA_PATH``: files or directories, ``:``-separated, on first
  use.
- ``<index_dir>/schemas/``: when an index there is opened.
- Python ``dftracer.utils.schemas.register``/``load`` or a schema class, C
  ``dftu_schema_register``/``dftu_schema_load``.
