# SPDX-License-Identifier: MIT
"""Type stubs for dftracer_utils_ext module."""

import enum
import os
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Callable,
    Generic,
    Iterator,
    Literal,
    Mapping,
    Protocol,
    Sequence,
    TypedDict,
    Union,
    overload,
)

from typing_extensions import Buffer, Self, TypeAlias, TypeVar

from ._dataframe import DataFrame as PublicDataFrame
from ._expr import Agg as PublicAgg
from ._lazyframe import LazyFrame as PublicLazyFrame
from ._series import Series as PublicSeries
from .formats import Data, Input
from .index import AggregationConfig as PublicAggregationConfig
from .trace import TraceViewer as PublicTraceViewer

if TYPE_CHECKING:
    import numpy as np
    import numpy.typing as npt
    from pandas._libs.missing import NAType

_T = TypeVar("_T")

# The element types a column holds as Python values; a null is None. A list
# column holds lists of strings here, as str_split and str_findall give.
Scalar: TypeAlias = (
    bool
    | int
    | float
    | str
    | bytes
    | datetime
    | date
    | time
    | timedelta
    | Decimal
    | list[str | None]
)
T_co = TypeVar("T_co", covariant=True, bound=Scalar, default=Scalar)

# The file name patterns directory discovery lists as input traces: gzip files.
INPUT_FILE_PATTERNS: tuple[str, ...]

# An aggregate spec string (`op[:column[:out...]]`), or `(udaf_name, out, [column, ...])`.
_AggTuple = tuple[str, str, str, str, float, int, int]
_AggSpec = str | _AggTuple | tuple[str, str, list[str]]
# The plugin ABI version this extension accepts: (major << 16) | (minor << 8) | patch.
PLUGIN_ABI_VERSION: int
# The dftu.table format version "MAJOR.MINOR", from the VERSION file.
TABLE_FORMAT_VERSION: str
# The shard count of the aggregation key space, for callers that split it.
NUM_SHARDS: int

# A run() map result value: emitted bytes, a native frame or a lazy plan.
_RunResultValue = Union[bytes, "DataFrame", "LazyFrame"]

class IndexStatusDict(TypedDict):
    """The result of ``Indexer.status()``, ``ensure()``, ``build()`` and
    ``rebuild_extension()``."""

    total_files: int
    ready: list[str]
    needs_work: list[str]
    index_dir: str
    aggregation_interval_us: int
    truncated: list[str]

class DFTUtilsError(RuntimeError): ...
class DFTUtilsValueError(DFTUtilsError): ...
class DFTUtilsNotFoundError(DFTUtilsError): ...
class DFTUtilsIOError(DFTUtilsError): ...
class DFTUtilsParseError(DFTUtilsError): ...
class DFTUtilsCompressionError(DFTUtilsError): ...
class DFTUtilsDuqlError(DFTUtilsError): ...
class DFTUtilsReaderError(DFTUtilsError): ...
class DFTUtilsIndexerError(DFTUtilsError): ...
class DFTUtilsPipelineError(DFTUtilsError): ...
class DFTUtilsAggregationError(DFTUtilsError): ...

class _ArrowBatchCapsule:
    """Internal Arrow batch wrapper implementing __arrow_c_array__ protocol."""

    @property
    def num_rows(self) -> int: ...
    @property
    def num_columns(self) -> int: ...
    def __arrow_c_array__(self, requested_schema: object = None) -> tuple[object, object]: ...

class _ArrowBatchStream:
    """Zero-iteration Arrow stream backed by the C++ coroutine channel.

    Implements the Arrow C Data Interface stream protocol. Pass directly
    to ``pyarrow.RecordBatchReader.from_stream()`` or ``pyarrow.table()``.
    Single-use: consuming ``__arrow_c_stream__`` once exhausts the object.
    """

    def __arrow_c_stream__(self, requested_schema: object = None) -> object: ...

class Indexer:
    """Indexer with status/ensure/build pattern for tiered indexing.

    ``files`` follows the same rule as ``TraceViewer``: a path (``str`` or
    ``os.PathLike``) or a sequence of paths, each a file, a directory
    (scanned recursively) or a glob (``*``, ``?``, ``[...]``, ``**``); a
    repeated file counts once, a missing path with no wildcard raises
    ``DFTUtilsNotFoundError`` on the first ``status``, ``ensure`` or
    ``build``, a glob with no match adds no file and an empty sequence raises
    ``ValueError`` (``TraceViewer`` takes it as a view of no rows). A file that is not a trace raises ``DFTUtilsIOError`` when it is indexed
    (``ensure``, ``build``); ``status`` reads no content."""

    def __init__(
        self,
        files: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
        index_dir: str = "",
        require_checkpoint: bool = True,
        require_bloom: bool = True,
        build_bloom: bool = True,
        time_interval_ms: float = 1000.0,
        group_keys: list[str] | None = None,
        compute_percentiles: bool = True,
        group_by_file: bool = True,
        checkpoint_size: int = 32 * 1024 * 1024,
        parallelism: int = 0,
        runtime: Runtime | None = None,
        bloom_fields: Sequence[str] | None = None,
        false_positive_rate: float = 0.01,
        expected_entries: int = 1024,
        path_budget: int = 0,
        stats_share: float = 0.05,
        auto_max_distinct: int = 256,
        extensions: Sequence[str] | None = None,
        memory_budget: int = 0,
        schema: str | None = None,
        format: str | None = None,
        summaries: Mapping[str, Sequence[str]] | None = None,
    ) -> None:
        """Create an indexer for trace files.

        Args:
            files: One path, a directory scanned for trace files, or a list
                of paths.
            index_dir: Directory for `.dftindex` stores. If empty, uses
                directory-local paths.
            require_checkpoint: If True, build checkpoint index (tier 1).
            require_bloom: If True, build bloom filter data (tier 2).
            time_interval_ms: Time interval for the aggregation tier, which
                every build makes, in milliseconds.
            group_keys: Keys to group by for aggregation.
            compute_percentiles: If True, compute percentiles during aggregation.
            parallelism: Number of parallel indexers. 0 = auto.
            runtime: Runtime instance for thread pool control.
            bloom_fields: Args fields the bloom tier indexes by name; a file
                indexed without one is rebuilt.
            false_positive_rate: Bloom false-positive rate, in (0, 1).
            expected_entries: Expected distinct values per chunk.
            path_budget: Also index each file's other args paths, most
                frequent first, at most N of them while their evidence fits
                stats_share; 0 = no count limit.
            stats_share: The share of a file's compressed size its automatic
                evidence may use, in (0, 1], at least 8 MiB.
            auto_max_distinct: Per-chunk distinct cap for an auto string
                field's bloom.
            memory_budget: Bytes the build may hold at once; 0 is about a
                third of available memory.
            schema: A registered record schema id; None detects each file's.
            format: The reader of every file by name, "jsonl" or a registered
                file format; None picks one per file by content.
            extensions: Pruning extensions the bloom tier builds, from
                "zonemap", "bloom", "counts" and "postings"; None builds all.
            summaries: Per path, the summaries it is indexed with, from
                "zonemap", "bloom" and "counts", or a loaded index extension
                that takes the path, in place of the defaults; a path not
                listed keeps every one of `extensions`.
        """
        ...

    def status(self) -> IndexStatusDict:
        """Which files are indexed and which need work. Builds nothing. Reads
        the first line of each file to leave out tables listed with traces,
        and raises on one that claims dftu.table but is malformed.

        Returns:
            Dictionary with 'ready' and 'needs_work' file lists.
        """
        ...

    def build(self, force: bool = False) -> IndexStatusDict:
        """Build the missing index tiers; with ``force``, rebuild them all.

        Returns:
            Dictionary with the status after building.
        """
        ...

    def build_async(self, force: bool = False) -> TaskHandle[IndexStatusDict]:
        """Start :meth:`build` on the Runtime and return at once.

        The handle's ``get()`` returns the status ``build`` returns or raises
        the error ``build`` would.
        """
        ...

    def ensure(self) -> IndexStatusDict:
        """Build what is missing or stale; a no-op when the index is fresh.

        Returns:
            Dictionary with 'ready' and 'needs_work' file lists after indexing.
        """
        ...

    def manifest(self) -> str:
        """The manifest of every indexed file, as a JSON string."""
        ...

    def explain(self, duql: str) -> str:
        """Per file, the chunks the query reads, what each pruning
        extension rules out alone and the chunks each summary of each
        filtered path skips, as a JSON string."""
        ...

    def explain_text(self, duql: str) -> str:
        """As :meth:`explain`, as text: per file the chunks read and a line
        ``summary <path> <kind>: skipped K of N chunks`` for each summary."""
        ...

    def rebuild_extension(self, name: str) -> IndexStatusDict:
        """Rewrite one tier extension of every file; returns the status."""
        ...

    def drop_extension(self, name: str) -> IndexStatusDict:
        """Remove one tier extension from every file; returns the status."""
        ...

    def get_checkpoint_indexer(self, file_path: str) -> CheckpointIndexer:
        """Get a checkpoint indexer for a specific file.

        Args:
            file_path: Path to the trace file (.pfw/.pfw.gz).

        Returns:
            CheckpointIndexer instance for checkpoint-level operations.
        """
        ...

    def rowset(self, name: str) -> DataFrame:
        """The rows the index build stored for row set `name`.

        Raises:
            ValueError: If an index holds no rows for `name`.
        """
        ...

    def query_file_pids(self, path: str) -> set[int]:
        """Query PIDs observed in a specific file.

        Args:
            path: Path of the trace file, as given to the indexer.

        Returns:
            Set of PIDs (int) observed in the file, empty when the index
            holds no entry for the file.
        """
        ...

    def query_all_file_pids(self) -> dict[str, set[int]]:
        """Query the file-to-PIDs mapping of every indexed file of this
        indexer.

        Returns:
            Dict mapping trace path to set of PIDs observed in that file.
        """
        ...

    def query_file_info(self) -> dict[str, set[int]]:
        """Query every indexed file of this indexer with its PIDs in one call.
        Files of the index root that are not among its inputs are left out.

        Returns:
            Dict mapping trace path to set of PIDs observed in that file.
        """
        ...

class CheckpointIndexer:
    """Checkpoint indexer for single-file checkpoint-level operations."""

    def __init__(
        self,
        gz_path: str,
        index_dir: str | None = None,
        checkpoint_size: int = 1048576,
        force: bool = False,
        build_bloom: bool = False,
        runtime: Runtime | None = None,
    ) -> None:
        """Create a checkpoint indexer for a gzip file.

        Args:
            gz_path: Path to the gzip trace file.
            index_dir: Path to the `.dftindex` store. If None, uses the
                root-local `.dftindex` next to ``gz_path``.
            checkpoint_size: Checkpoint size in bytes for index building.
            force: If True, rebuild the index even if it exists.
            build_bloom: If True, build bloom filter data in the index.
            runtime: Runtime instance for thread pool control.
                If None, uses the default global Runtime.
        """
        ...

    def build(self) -> None:
        """Build the index."""
        ...

    def build_async(self) -> TaskHandle[None]:
        """Start :meth:`build` on the Runtime and return at once.

        The handle's ``get()`` returns ``None`` or raises the error ``build``
        would.
        """
        ...

    def need_rebuild(self) -> bool:
        """Check if index needs rebuilding."""
        ...

    def exists(self) -> bool:
        """Check if the `.dftindex` store exists."""
        ...

    def get_max_bytes(self) -> int:
        """Get maximum byte position."""
        ...

    def get_num_lines(self) -> int:
        """Get number of lines."""
        ...

    def close(self) -> None:
        """Release this Python wrapper's native indexer handle."""
        ...

    @property
    def gz_path(self) -> str:
        """Get gzip path."""
        ...

    @property
    def index_dir(self) -> str:
        """Get the `.dftindex` path."""
        ...

    @property
    def checkpoint_size(self) -> int:
        """Get checkpoint size."""
        ...

    @property
    def has_bloom(self) -> bool:
        """Whether bloom filter data exists in the `.dftindex` store."""
        ...

    def __enter__(self) -> CheckpointIndexer:
        """Enter the runtime context for the with statement."""
        ...

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Release this Python wrapper on context exit."""
        ...

def _close_task_callbacks() -> None:
    """Drop the done callbacks that have not started and wait for those
    running. Called at interpreter exit."""
    ...

class TaskHandle(Generic[_T]):
    """Handle to a native task that runs on the Runtime pool.

    Made by ``build_async`` and ``collect_async``; it cannot be constructed.
    Dropping it before the task ends is safe: the task finishes and its result
    is discarded.
    """

    def get(self) -> _T:
        """Block, with the GIL released, until the task ends. Return its result
        or raise its error. A second call returns the same result."""
        ...

    def wait(self) -> None:
        """Block until task completes. Raises on error."""
        ...

    def done(self) -> bool:
        """Return True if task has ended, without blocking."""
        ...

    def add_done_callback(self, fn: Callable[[TaskHandle[_T]], None]) -> None:
        """Call ``fn(handle)`` once when the task ends: on the calling thread
        if it has, otherwise on the pool worker that finished it, which takes
        the GIL for the call. A slow callback holds that worker. An exception
        of ``fn`` is reported as unraisable."""
        ...

    def cancel(self) -> None:
        """Ask the task to stop. ``get()`` then raises its cancelled error."""
        ...

    @property
    def name(self) -> str:
        """Task name."""
        ...

    @property
    def task_id(self) -> int:
        """Task identifier."""
        ...

class Runtime:
    """Lightweight coroutine runtime wrapping Executor + Watchdog.

    Note: For user-facing API, use dftracer.utils.runtime.Runtime (Python wrapper)
    which adds submit(), Python callable support, and error handling.
    """

    def __init__(self, threads: int = 0, io_threads: int = 0) -> None: ...
    def wait_all(self) -> None: ...
    def get_progress(self) -> dict[str, object]: ...
    def is_responsive(self) -> bool: ...
    def set_timeout(self, global_ms: int = 0) -> None: ...
    def set_default_task_timeout(self, ms: int = 0) -> None: ...
    @property
    def threads(self) -> int: ...
    @property
    def io_threads(self) -> int: ...
    def __enter__(self) -> Runtime: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

# A value of a TraceWriter args dict: a scalar, or a list or dict of them.
TraceArg: TypeAlias = (
    None
    | bool
    | int
    | float
    | str
    | list["TraceArg"]
    | tuple["TraceArg", ...]
    | dict[str, "TraceArg"]
)

class TraceWriter:
    """Writes DFTracer records, one JSON line each, to a gzip file of members of
    about ``member_size`` bytes, or to a plain file when ``compress`` is False.

    ``ph`` is written as its integer. A NaN is written as the string ``"NaN"``,
    and infinities as ``"Infinity"`` and ``"-Infinity"``. The first write error
    is kept and raised by ``close``. Not thread-safe: a call made while another
    thread is inside a write raises ``RuntimeError``.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        level: int = 6,
        threads: int = 0,
        member_size: int = 4194304,
        compress: bool = True,
    ) -> None: ...
    def write_event(
        self,
        name: str,
        cat: str,
        ts: int,
        dur: int,
        pid: int = 0,
        tid: int = 0,
        args: dict[str, TraceArg] | None = None,
    ) -> None:
        """Write one complete event (``ph`` 1)."""
        ...
    def write_counter(
        self,
        name: str,
        cat: str,
        ts: int,
        args: dict[str, TraceArg] | None = None,
        pid: int = 0,
        tid: int = 0,
    ) -> None:
        """Write one counter (``ph`` 2)."""
        ...
    def write_aggregated(
        self,
        name: str,
        cat: str,
        ts: int,
        args: dict[str, TraceArg] | None = None,
        pid: int = 0,
        tid: int = 0,
    ) -> None:
        """Write one aggregated row (``ph`` 3)."""
        ...
    def write_metadata(
        self,
        name: str,
        args: dict[str, TraceArg] | None = None,
        pid: int = 0,
        tid: int = 0,
    ) -> None:
        """Write one metadata record (``ph`` 4, ``ts`` 0)."""
        ...
    def write_raw(self, data: bytes | bytearray | memoryview | str) -> None:
        """Append whole lines as they are; ``data`` must end with a newline."""
        ...
    def close(self) -> None:
        """Finish the file and raise the first write error. Safe to call twice."""
        ...
    def discard(self) -> None:
        """Close the writer and remove its output."""
        ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

# The readers and writers of dftracer.utils.formats.json and .yaml.

class JsonKind(enum.Enum):
    """The kind of a ``json`` value."""

    OBJECT = 0
    ARRAY = 1
    STRING = 2
    INT = 3
    FLOAT = 4
    BOOL = 5
    NULL = 6

class JsonValue:
    """A parsed JSON value: a view with no copy that keeps its document or
    record batch alive. It never changes; ``mutable()`` gives an overlay of
    changes. A call of the wrong kind raises ``TypeError``."""

    @property
    def kind(self) -> JsonKind: ...
    @property
    def raw(self) -> str:
        """The text of the value. The root of a record, or of ``parse`` or ``read``,
        gives the exact source text (a record is its line without the newline, a
        document is the text without the white space around it), and a writer
        writes an unchanged root as those bytes. A value below the root is the
        compact JSON that its parsed form writes."""
        ...
    def __getitem__(self, key: str | int) -> JsonValue: ...
    def __contains__(self, key: str) -> bool: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[JsonValue]: ...
    def __bool__(self) -> bool: ...
    def get(self, key: str) -> JsonValue | None:
        """The member of an object, or ``None`` when it has none."""
        ...
    def items(self) -> Iterator[tuple[str, JsonValue]]: ...
    def as_int(self) -> int: ...
    def as_float(self) -> float: ...
    def as_bool(self) -> bool: ...
    def as_str(self) -> str:
        """The text of a string."""
        ...
    def to_python(self) -> Data:
        """The plain dict, list, str, int, float, bool or ``None`` under the value."""
        ...
    def mutable(self) -> JsonMutableValue:
        """An overlay of changes on this value; the value does not change."""
        ...

class JsonMutableValue:
    """The changes made to a value, kept apart from it. The parts left alone are
    written as they are."""

    def __getitem__(self, key: str | int) -> JsonMutableValue: ...
    def __setitem__(self, key: str | int, value: Input) -> None: ...
    def __delitem__(self, key: str | int) -> None: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[JsonMutableValue]: ...
    def __bool__(self) -> bool: ...
    def append(self, value: Input) -> None:
        """Add an element at the end of an array."""
        ...
    def get(self, key: str) -> JsonMutableValue | None: ...
    def items(self) -> Iterator[tuple[str, JsonMutableValue]]: ...
    def as_int(self) -> int: ...
    def as_float(self) -> float: ...
    def as_bool(self) -> bool: ...
    def as_str(self) -> str: ...
    def to_python(self) -> Data:
        """The plain data with the changes applied."""
        ...

class JsonRecordBatch:
    """The records of one batch of a file. A record keeps its whole batch alive,
    so keep only what you need."""

    def __len__(self) -> int: ...
    def __getitem__(self, index: int) -> JsonValue: ...
    def __iter__(self) -> Iterator[JsonValue]: ...

class JsonRecordIterator:
    """The record batches of a file, read as they are asked. A call made while
    another thread is inside ``next`` raises ``RuntimeError``."""

    def __iter__(self) -> Self: ...
    def __next__(self) -> JsonRecordBatch: ...
    def close(self) -> None:
        """Stop reading; the iterator then gives nothing."""
        ...

class JsonObjectBuilder:
    """A record or a member that is an object, built member by member. Use it in a
    ``with`` block; it ends the object on exit and drops the record when the block
    raised. A call while an inner builder is open raises ``RuntimeError``."""

    def member(self, key: str, value: Input) -> None: ...
    def object(self, key: str) -> JsonObjectBuilder: ...
    def array(self, key: str) -> JsonArrayBuilder: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

class JsonArrayBuilder:
    """A member or an element that is an array, built element by element."""

    def value(self, value: Input) -> None: ...
    def object(self) -> JsonObjectBuilder: ...
    def array(self) -> JsonArrayBuilder: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

class JsonWriter:
    """Writes records, one JSON line each, to a file of gzip members of about
    ``member_size`` bytes. ``compress=None`` picks gzip from a ``.gz`` suffix. A
    writer dropped without ``close()`` removes its output, as ``TraceWriter``
    does. Not thread-safe: a call made while another thread is inside a write
    raises ``RuntimeError``."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        compress: bool | None = None,
        level: int = 6,
        member_size: int = 4194304,
    ) -> None: ...
    def write(self, value: Input) -> None:
        """Write one record."""
        ...
    def record(self) -> JsonObjectBuilder:
        """Start one record that is built member by member."""
        ...
    def close(self) -> None:
        """Finish the file. Safe to call twice."""
        ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

def json_parse(text: str) -> JsonValue:
    """Parse one whole text."""
    ...

def json_loads(text: str) -> Data:
    """Parse one whole text to plain data."""
    ...

def json_read(path: str | os.PathLike[str]) -> JsonValue:
    """Parse one whole file, plain or gzip."""
    ...

def json_load(path: str | os.PathLike[str]) -> Data:
    """Parse one whole file to plain data."""
    ...

def json_read_records(
    path: str | os.PathLike[str], *, batch_bytes: int = 67108864
) -> JsonRecordIterator:
    """Stream the records of a file a batch at a time."""
    ...

class YamlKind(enum.Enum):
    """The kind of a ``yaml`` value."""

    OBJECT = 0
    ARRAY = 1
    SCALAR = 2
    NULL = 3

class YamlValue:
    """A parsed YAML value: a view with no copy that keeps its document or
    record batch alive. It never changes; ``mutable()`` gives an overlay of
    changes. A scalar is text, so ``as_*`` raises ``ValueError`` when the text does not parse as that type."""

    @property
    def kind(self) -> YamlKind: ...
    @property
    def raw(self) -> str:
        """The text of the value. The root of a record gives the exact source text of
        the record: an element of a block sequence from its ``-`` line, or a
        document of a ``---`` stream from its ``---`` line, without the final
        newline; the root of ``parse`` or ``read`` gives the whole text. A writer
        writes an unchanged record as those bytes when its layout is the one the
        record was read in. A value below the root is a scalar's text or the
        block YAML that its parsed form writes."""
        ...
    def __getitem__(self, key: str | int) -> YamlValue: ...
    def __contains__(self, key: str) -> bool: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[YamlValue]: ...
    def __bool__(self) -> bool: ...
    def get(self, key: str) -> YamlValue | None:
        """The member of an object, or ``None`` when it has none."""
        ...
    def items(self) -> Iterator[tuple[str, YamlValue]]: ...
    def as_int(self) -> int: ...
    def as_float(self) -> float: ...
    def as_bool(self) -> bool: ...
    def as_str(self) -> str:
        """The text of a scalar. A scalar is text: ``as_int``, ``as_float`` and ``as_bool`` raise ``ValueError`` when the text is not one."""
        ...
    def to_python(self) -> Data:
        """The plain dict, list, str, int, float, bool or ``None`` under the value."""
        ...
    def mutable(self) -> YamlMutableValue:
        """An overlay of changes on this value; the value does not change."""
        ...

class YamlMutableValue:
    """The changes made to a value, kept apart from it. The parts left alone are
    written as they are."""

    def __getitem__(self, key: str | int) -> YamlMutableValue: ...
    def __setitem__(self, key: str | int, value: Input) -> None: ...
    def __delitem__(self, key: str | int) -> None: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[YamlMutableValue]: ...
    def __bool__(self) -> bool: ...
    def append(self, value: Input) -> None:
        """Add an element at the end of an array."""
        ...
    def get(self, key: str) -> YamlMutableValue | None: ...
    def items(self) -> Iterator[tuple[str, YamlMutableValue]]: ...
    def as_int(self) -> int: ...
    def as_float(self) -> float: ...
    def as_bool(self) -> bool: ...
    def as_str(self) -> str: ...
    def to_python(self) -> Data:
        """The plain data with the changes applied."""
        ...

class YamlRecordBatch:
    """The records of one batch of a file. A record keeps its whole batch alive,
    so keep only what you need."""

    def __len__(self) -> int: ...
    def __getitem__(self, index: int) -> YamlValue: ...
    def __iter__(self) -> Iterator[YamlValue]: ...

class YamlRecordIterator:
    """The record batches of a file, read as they are asked. A call made while
    another thread is inside ``next`` raises ``RuntimeError``."""

    def __iter__(self) -> Self: ...
    def __next__(self) -> YamlRecordBatch: ...
    def close(self) -> None:
        """Stop reading; the iterator then gives nothing."""
        ...

class YamlObjectBuilder:
    """A record or a member that is an object, built member by member. Use it in a
    ``with`` block; it ends the object on exit and drops the record when the block
    raised. A call while an inner builder is open raises ``RuntimeError``."""

    def member(self, key: str, value: Input) -> None: ...
    def object(self, key: str) -> YamlObjectBuilder: ...
    def array(self, key: str) -> YamlArrayBuilder: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

class YamlArrayBuilder:
    """A member or an element that is an array, built element by element."""

    def value(self, value: Input) -> None: ...
    def object(self) -> YamlObjectBuilder: ...
    def array(self) -> YamlArrayBuilder: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

class YamlWriter:
    """Writes records to a YAML file, as the elements of one block sequence or as
    the documents of a ``---`` stream. ``compress=None`` picks gzip from a
    ``.gz`` suffix. A writer dropped without ``close()`` removes its output.
    Not thread-safe."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        records: Literal["sequence", "documents"] = "sequence",
        compress: bool | None = None,
        indent: int = 2,
    ) -> None: ...
    def write(self, value: Input) -> None:
        """Write one record."""
        ...
    def record(self) -> YamlObjectBuilder:
        """Start one record that is built member by member."""
        ...
    def close(self) -> None:
        """Finish the file. Safe to call twice."""
        ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

def yaml_parse(text: str) -> YamlValue:
    """Parse one whole text."""
    ...

def yaml_loads(text: str) -> Data:
    """Parse one whole text to plain data."""
    ...

def yaml_read(path: str | os.PathLike[str]) -> YamlValue:
    """Parse one whole file, plain or gzip."""
    ...

def yaml_load(path: str | os.PathLike[str]) -> Data:
    """Parse one whole file to plain data."""
    ...

def yaml_read_records(
    path: str | os.PathLike[str], *, batch_bytes: int = 67108864
) -> YamlRecordIterator:
    """Stream the records of a file a batch at a time."""
    ...

# One window spec, normalized: (func, value, offset, name, time, threshold,
# counter, frame_pre, frame_post, end, span, range_frame).
WindowTuple: TypeAlias = tuple[
    str, str | None, int, str, str | None, float, bool, int, int, str | None, float, bool
]

class _RuntimeHolder(Protocol):
    """An object that owns a native ``Runtime``, as ``dftracer.utils.runtime.Runtime`` does."""

    @property
    def _native(self) -> Runtime: ...

RuntimeArg: TypeAlias = Runtime | _RuntimeHolder | None

def get_default_runtime() -> Runtime: ...
def peek_default_runtime() -> Runtime | None: ...

_StoreBytes = bytes | bytearray | memoryview
_StorePath = Union[str, "os.PathLike[str]"]
_StoreScope = _StorePath | Sequence[_StorePath] | None

class StoreNamespace:
    """A namespace registered with :meth:`Store.namespace`."""

    @property
    def name(self) -> str: ...
    @property
    def format_version(self) -> int: ...
    @property
    def fold(self) -> int: ...
    @property
    def durable(self) -> bool: ...
    @property
    def shared(self) -> bool: ...

class StoreBatch:
    def put(self, key: _StoreBytes, value: _StoreBytes) -> None: ...
    def fold(self, key: _StoreBytes, value: _StoreBytes) -> None: ...
    def erase(self, key: _StoreBytes) -> None: ...
    def erase_range(self, begin: _StoreBytes, end: _StoreBytes | None = None) -> None: ...
    def commit(self) -> None: ...
    def discard(self) -> None: ...

class StoreCursor:
    def __iter__(self) -> StoreCursor: ...
    def __next__(self) -> tuple[bytes, bytes]: ...

class StoreSnapshot:
    def get(self, ns: StoreNamespace, scope: _StoreScope, key: _StoreBytes) -> bytes | None: ...
    def multi_get(
        self, ns: StoreNamespace, scope: _StoreScope, keys: Sequence[_StoreBytes]
    ) -> list[bytes | None]: ...
    def scan(
        self, ns: StoreNamespace, scope: _StoreScope, prefix: _StoreBytes = b""
    ) -> StoreCursor: ...
    def copy_info(
        self, ns: StoreNamespace, scope: _StoreScope
    ) -> tuple[int, int, int, list[tuple[int, int, int]]]: ...

class Store:
    def __init__(self, path: _StorePath) -> None: ...
    def namespace(
        self,
        name: str,
        format_version: int = 0,
        fold: int = 0,
        durable: bool = False,
        shared: bool = False,
    ) -> StoreNamespace: ...
    def batch(
        self,
        ns: StoreNamespace,
        scope: _StoreScope,
        params_hash: int = 0,
        sources: Sequence[tuple[int, int, int]] | None = None,
    ) -> StoreBatch: ...
    def flush(self) -> None: ...
    def refresh(self) -> None: ...
    def close(self) -> None: ...
    def drop(self, ns: StoreNamespace, scope: _StoreScope) -> None: ...
    def pack(
        self,
        small_file_bytes: int | None = None,
        dead_ratio: float | None = None,
        keep_seconds: int | None = None,
    ) -> tuple[int, int, int, int, int]: ...
    def snapshot(self) -> StoreSnapshot: ...

class Index:
    """Handle to a .dftindex index root.

    Used by the distributed indexer coordinator to check staleness and to
    record the aggregation of a distributed build.
    """

    def __init__(self, index_dir: str) -> None: ...
    def summaries(self, file: str) -> DataFrame:
        """One row per stored summary per chunk of the indexed trace `file`:
        columns ``path``, ``chunk``, ``summary``, ``bytes`` and
        ``hash_version`` (null for a summary that holds no hash)."""
        ...

    def find_stale_files(self, paths: list[str]) -> dict[str, list[str] | bool]:
        """Stat-only (mtime + size) staleness check of `paths` against the
        index. Returns a dict with keys `changed`, `added`, `removed`
        (lists of paths) and `stale` (bool)."""
        ...

    def write_agg_config(self, aggregation_config: PublicAggregationConfig) -> None:
        """Record the aggregation config a distributed build aggregated its
        files with (a ``dftracer.utils.index.AggregationConfig``). Each
        file's ``dftracer.agg`` entry comes with its data."""
        ...

def build_index_batch(
    files: list[str],
    index_dir: str,
    checkpoint_size: int = 33554432,
    force: bool = False,
    build_bloom: bool = True,
    bloom_dimensions: list[str] | None = None,
    parallelism: int = 0,
    runtime: RuntimeArg = None,
    aggregation_config: PublicAggregationConfig | bytes | None = None,
    progress: Callable[[int, int], None] | None = None,
    in_shard_run: bool = False,
) -> None:
    """Run the indexer pipeline on `files` into the index at `index_dir`,
    which this worker writes directly and numbers its own files in. Its
    aggregation folds are always created; `aggregation_config` customizes
    them and defaults to the standard config. Bytes are what
    :func:`_serving_aggregation_config` returned. With `in_shard_run`,
    `index_dir` is in a folder that :func:`_start_shard_run` made, and a build
    that ends after the removal of that folder fails."""
    ...

def _serving_aggregation_config(
    index_dir: str, aggregation_config: PublicAggregationConfig | bytes | None
) -> bytes:
    """The config that a build of the index root with ``aggregation_config``
    uses, for :func:`build_index_batch`: the one the root was built with when
    that one serves the request too, such as one with percentiles."""
    ...

def plan_lpt_partition(
    entries: list[tuple[str, int]], num_workers: int
) -> list[list[tuple[str, int]]]:
    """Greedy LPT bin-packing of (path, size) tuples into num_workers
    buckets, minimising the maximum per-worker total size."""
    ...

class StrAccessor:
    """The string methods of a Series, the base of ``Series.str``. The methods
    that are exactly one kernel come from api.def; ``dftracer.utils.Series``
    adds the rest."""
    def __new__(cls, series: PublicSeries[Scalar]) -> Self: ...
    @property
    def _s(self) -> PublicSeries[str]: ...
    # BEGIN GENERATED from api.def by scripts/gen_pyi.py
    def lower(self) -> PublicSeries[str]: ...
    def upper(self) -> PublicSeries[str]: ...
    def to_lowercase(self) -> PublicSeries[str]: ...
    def to_uppercase(self) -> PublicSeries[str]: ...
    def casefold(self) -> PublicSeries[str]: ...
    def strip(self) -> PublicSeries[str]: ...
    def strip_chars(self) -> PublicSeries[str]: ...
    def lstrip(self) -> PublicSeries[str]: ...
    def rstrip(self) -> PublicSeries[str]: ...
    def len(self) -> PublicSeries[int]: ...
    def len_chars(self) -> PublicSeries[int]: ...
    def len_bytes(self) -> PublicSeries[int]: ...
    def startswith(self, pat: str) -> PublicSeries[bool]: ...
    def starts_with(self, prefix: str) -> PublicSeries[bool]: ...
    def endswith(self, pat: str) -> PublicSeries[bool]: ...
    def ends_with(self, suffix: str) -> PublicSeries[bool]: ...
    def fullmatch(self, pat: str) -> PublicSeries[bool]: ...
    def find(self, sub: str) -> PublicSeries[int]: ...
    def count(self, pat: str) -> PublicSeries[int]: ...
    def rfind(self, sub: str) -> PublicSeries[int]: ...
    def removeprefix(self, prefix: str) -> PublicSeries[str]: ...
    def removesuffix(self, suffix: str) -> PublicSeries[str]: ...
    def zfill(self, width: int) -> PublicSeries[str]: ...
    def join(self, sep: str) -> PublicSeries[str]: ...
    def count_matches(self, pat: str) -> PublicSeries[int]: ...
    def strip_chars_start(self) -> PublicSeries[str]: ...
    def strip_chars_end(self) -> PublicSeries[str]: ...
    def strip_prefix(self, prefix: str) -> PublicSeries[str]: ...
    def strip_suffix(self, suffix: str) -> PublicSeries[str]: ...
    # END GENERATED

class DtAccessor:
    """The temporal methods of a Series, the base of ``Series.dt``;
    ``dftracer.utils.Series`` adds the methods."""
    def __new__(cls, series: PublicSeries[Scalar]) -> Self: ...
    @property
    def _s(self) -> PublicSeries[Scalar]: ...
    # BEGIN GENERATED from api.def by scripts/gen_pyi.py
    # END GENERATED

class ListAccessor:
    """The list methods of a Series, the base of ``Series.list``. The methods
    that are exactly one kernel come from api.def; ``dftracer.utils.Series``
    adds the rest."""
    def __new__(cls, series: PublicSeries[Scalar]) -> Self: ...
    @property
    def _s(self) -> PublicSeries[Scalar]: ...
    # BEGIN GENERATED from api.def by scripts/gen_pyi.py
    def len(self) -> PublicSeries[int]: ...
    def get(self, index: int) -> PublicSeries[Scalar]: ...
    # END GENERATED

class Rolling:
    """The trailing window of ``window`` rows that ``Series.rolling(window)``
    returns: each method reduces every window to a Float64 Series named like
    the Series. A row whose window is short, or holds a null, is null.
    Built by ``Series.rolling`` only."""
    @property
    def _s(self) -> PublicSeries[Scalar]: ...
    def sum(self) -> PublicSeries[float]:
        """Float64 Series of per-window sums."""
        ...
    def mean(self) -> PublicSeries[float]:
        """Float64 Series of per-window means."""
        ...
    def min(self) -> PublicSeries[float]:
        """Float64 Series of per-window minima."""
        ...
    def max(self) -> PublicSeries[float]:
        """Float64 Series of per-window maxima."""
        ...
    def var(self) -> PublicSeries[float]:
        """Float64 Series of per-window sample variance."""
        ...
    def std(self) -> PublicSeries[float]:
        """Float64 Series of per-window sample std."""
        ...
    def median(self) -> PublicSeries[float]:
        """Float64 Series of per-window median."""
        ...
    def quantile(self, q: float) -> PublicSeries[float]:
        """Float64 Series of the per-window quantile ``q``."""
        ...

class Ewm:
    """The exponentially weighted window that ``Series.ewm(alpha)`` returns:
    ``mean`` and ``std`` give a Float64 Series named like the Series. Built by
    ``Series.ewm`` only."""
    @property
    def _s(self) -> PublicSeries[Scalar]: ...
    def mean(self) -> PublicSeries[float]:
        """Float64 Series of the exponentially weighted mean."""
        ...
    def std(self) -> PublicSeries[float]:
        """Float64 Series of the exponentially weighted sample std."""
        ...

class Series(Generic[T_co]):
    """A native vec column (our SIMD columnar format), the base of the public
    ``dftracer.utils.Series``. ``T_co`` is the element type, covariant, so a
    ``Series[bool]`` is a ``Series[int]``. Kernel methods return new Series;
    Arrow crosses only via ``__arrow_c_array__``."""
    def __len__(self) -> int: ...
    # The buffer protocol (PEP 688), so ``memoryview(series)`` and numpy take it.
    def __buffer__(self, flags: int, /) -> memoryview: ...
    @property
    def type(self) -> int: ...
    @property
    def length(self) -> int: ...
    @property
    def null_count(self) -> int: ...
    @property
    def encoding(self) -> int: ...
    @property
    def time_unit(self) -> int: ...
    @property
    def timezone(self) -> str: ...
    @property
    def is_json(self) -> bool: ...
    @property
    def name(self) -> str | None: ...
    @name.setter
    def name(self, value: str | None) -> None: ...
    @property
    def nbytes(self) -> int: ...
    def rename(self, name: str | None) -> Self: ...
    @overload
    def __add__(self: Series[str], other: str | Series[str]) -> PublicSeries[str]: ...
    @overload
    def __add__(self: Series[int], other: int | Series[int]) -> PublicSeries[int]: ...
    @overload
    def __add__(self: Series[float], other: float | Series[float]) -> PublicSeries[float]: ...
    @overload
    def __add__(self, other: Series[Scalar] | int | float) -> PublicSeries[Scalar]: ...
    @overload
    def __radd__(self: Series[str], other: str) -> PublicSeries[str]: ...
    @overload
    def __radd__(self: Series[int], other: int) -> PublicSeries[int]: ...
    @overload
    def __radd__(self: Series[float], other: float) -> PublicSeries[float]: ...
    @overload
    def __radd__(self, other: int | float) -> PublicSeries[Scalar]: ...
    @overload
    def __sub__(self: Series[int], other: int | Series[int]) -> PublicSeries[int]: ...
    @overload
    def __sub__(self: Series[float], other: float | Series[float]) -> PublicSeries[float]: ...
    @overload
    def __sub__(self, other: Series[Scalar] | int | float) -> PublicSeries[Scalar]: ...
    @overload
    def __rsub__(self: Series[int], other: int) -> PublicSeries[int]: ...
    @overload
    def __rsub__(self: Series[float], other: float) -> PublicSeries[float]: ...
    @overload
    def __rsub__(self, other: int | float) -> PublicSeries[Scalar]: ...
    @overload
    def __mul__(self: Series[int], other: int | Series[int]) -> PublicSeries[int]: ...
    @overload
    def __mul__(self: Series[float], other: float | Series[float]) -> PublicSeries[float]: ...
    @overload
    def __mul__(self, other: Series[Scalar] | int | float) -> PublicSeries[Scalar]: ...
    @overload
    def __rmul__(self: Series[int], other: int) -> PublicSeries[int]: ...
    @overload
    def __rmul__(self: Series[float], other: float) -> PublicSeries[float]: ...
    @overload
    def __rmul__(self, other: int | float) -> PublicSeries[Scalar]: ...
    def __truediv__(self, other: Series[Scalar] | int | float) -> PublicSeries[float]: ...
    def __floordiv__(self, other: Series[Scalar] | int | float) -> PublicSeries[Scalar]: ...
    def __rfloordiv__(self, other: int | float) -> PublicSeries[Scalar]: ...
    def __mod__(self, other: Series[Scalar] | int | float) -> PublicSeries[Scalar]: ...
    def __rmod__(self, other: int | float) -> PublicSeries[Scalar]: ...
    def __pow__(self, other: Series[Scalar] | int | float) -> PublicSeries[Scalar]: ...
    def __rpow__(self, other: int | float) -> PublicSeries[Scalar]: ...
    def __eq__(self, other: object) -> PublicSeries[bool]: ...
    def __ne__(self, other: object) -> PublicSeries[bool]: ...
    def __lt__(self, other: Series[Scalar] | int | float | str) -> PublicSeries[bool]: ...
    def __le__(self, other: Series[Scalar] | int | float | str) -> PublicSeries[bool]: ...
    def __gt__(self, other: Series[Scalar] | int | float | str) -> PublicSeries[bool]: ...
    def __ge__(self, other: Series[Scalar] | int | float | str) -> PublicSeries[bool]: ...
    # BEGIN GENERATED from api.def by scripts/gen_pyi.py
    def forward_fill(self) -> Self: ...
    def backward_fill(self) -> Self: ...
    def abs(self) -> Self: ...
    def round(self) -> Self: ...
    def cum_sum(self) -> Self: ...
    def cum_max(self) -> Self: ...
    def cum_min(self) -> Self: ...
    def cum_prod(self) -> Self: ...
    def cum_count(self) -> PublicSeries[int]: ...
    def rolling_var(self, window: int) -> PublicSeries[float]: ...
    def rolling_std(self, window: int) -> PublicSeries[float]: ...
    def rolling_median(self, window: int) -> PublicSeries[float]: ...
    def ceil(self) -> Self: ...
    def floor(self) -> Self: ...
    def trunc(self) -> Self: ...
    def sign(self) -> Self: ...
    def negate(self) -> Self: ...
    def diff(self) -> Self: ...
    def pct_change(self) -> PublicSeries[float]: ...
    def sqrt(self) -> PublicSeries[float]: ...
    def exp(self) -> PublicSeries[float]: ...
    def log(self) -> PublicSeries[float]: ...
    def log1p(self) -> PublicSeries[float]: ...
    def expm1(self) -> PublicSeries[float]: ...
    def sin(self) -> PublicSeries[float]: ...
    def cos(self) -> PublicSeries[float]: ...
    def tan(self) -> PublicSeries[float]: ...
    def cot(self) -> PublicSeries[float]: ...
    def arcsin(self) -> PublicSeries[float]: ...
    def arccos(self) -> PublicSeries[float]: ...
    def arctan(self) -> PublicSeries[float]: ...
    def sinh(self) -> PublicSeries[float]: ...
    def cosh(self) -> PublicSeries[float]: ...
    def tanh(self) -> PublicSeries[float]: ...
    def arcsinh(self) -> PublicSeries[float]: ...
    def arccosh(self) -> PublicSeries[float]: ...
    def arctanh(self) -> PublicSeries[float]: ...
    def cbrt(self) -> PublicSeries[float]: ...
    def log10(self) -> PublicSeries[float]: ...
    def erf(self) -> PublicSeries[float]: ...
    def erfc(self) -> PublicSeries[float]: ...
    def bitwise_count_ones(self) -> PublicSeries[int]: ...
    def bitwise_count_zeros(self) -> PublicSeries[int]: ...
    def bitwise_leading_ones(self) -> PublicSeries[int]: ...
    def bitwise_leading_zeros(self) -> PublicSeries[int]: ...
    def bitwise_trailing_ones(self) -> PublicSeries[int]: ...
    def bitwise_trailing_zeros(self) -> PublicSeries[int]: ...
    def bitwise_and(self) -> T_co | None: ...
    def bitwise_or(self) -> T_co | None: ...
    def bitwise_xor(self) -> T_co | None: ...
    def is_null(self) -> PublicSeries[bool]: ...
    def is_not_null(self) -> PublicSeries[bool]: ...
    def is_nan(self) -> PublicSeries[bool]: ...
    def is_finite(self) -> PublicSeries[bool]: ...
    def is_infinite(self) -> PublicSeries[bool]: ...
    def is_unique(self) -> PublicSeries[bool]: ...
    def is_duplicated(self) -> PublicSeries[bool]: ...
    def isna(self) -> PublicSeries[bool]: ...
    def notna(self) -> PublicSeries[bool]: ...
    def drop_nulls(self) -> Self: ...
    def drop_nans(self) -> Self: ...
    def reverse(self) -> Self: ...
    def interpolate(self) -> PublicSeries[float]: ...
    def fill_null(self, value: bool | int | float | str) -> Self: ...
    def fill_nan(self, value: int | float | None) -> Self: ...
    def clip(self, lower: int | float, upper: int | float) -> Self: ...
    def is_between(self, lower: int | float, upper: int | float) -> PublicSeries[bool]: ...
    def logical_not(self) -> PublicSeries[bool]: ...
    def str_strip(self) -> PublicSeries[str]: ...
    def str_lstrip(self) -> PublicSeries[str]: ...
    def str_rstrip(self) -> PublicSeries[str]: ...
    def list_len(self) -> PublicSeries[int]: ...
    def to_lowercase(self) -> PublicSeries[str]: ...
    def to_uppercase(self) -> PublicSeries[str]: ...
    def str_len_bytes(self) -> PublicSeries[int]: ...
    def str_len_chars(self) -> PublicSeries[int]: ...
    def fnv1a(self) -> PublicSeries[int]: ...
    def hex64_parse(self) -> PublicSeries[int]: ...
    def hex64_format(self) -> PublicSeries[str]: ...
    def count(self) -> int: ...
    def arg_min(self) -> int: ...
    def arg_max(self) -> int: ...
    def n_unique(self) -> int: ...
    def skew(self) -> float: ...
    def kurtosis(self) -> float: ...
    def skew_unbiased(self) -> float: ...
    def kurt_unbiased(self) -> float: ...
    @overload
    def product(self: Series[int]) -> int: ...
    @overload
    def product(self: Series[float]) -> float: ...
    @overload
    def product(self: Series[Scalar]) -> int | float: ...
    def mode(self) -> T_co | None: ...
    def dt_date(self) -> PublicSeries[Scalar]: ...
    def dt_time(self) -> PublicSeries[Scalar]: ...
    # END GENERATED
    def add(self, other: PublicSeries[Scalar]) -> PublicSeries[Scalar]: ...
    def sub(self, other: PublicSeries[Scalar]) -> PublicSeries[Scalar]: ...
    def mul(self, other: PublicSeries[Scalar]) -> PublicSeries[Scalar]: ...
    def div(self, other: PublicSeries[Scalar]) -> PublicSeries[Scalar]: ...
    def add_scalar(self, v: int | float) -> PublicSeries[Scalar]: ...
    def sub_scalar(self, v: int | float) -> PublicSeries[Scalar]: ...
    def mul_scalar(self, v: int | float) -> PublicSeries[Scalar]: ...
    def div_scalar(self, v: int | float) -> PublicSeries[Scalar]: ...
    def floordiv(
        self, other: PublicSeries[Scalar] | int | float, reverse: bool = False
    ) -> PublicSeries[Scalar]: ...
    def mod(
        self, other: PublicSeries[Scalar] | int | float, reverse: bool = False
    ) -> PublicSeries[Scalar]: ...
    def pow(
        self, other: PublicSeries[Scalar] | int | float, reverse: bool = False
    ) -> PublicSeries[Scalar]: ...
    def _cast(self, type_id: int) -> PublicSeries[Scalar]: ...
    def prim(self, op: int) -> PublicSeries[int]: ...
    def compare(self, op: int, scalar: int | float | str) -> PublicSeries[bool]: ...
    def logical(self, op: int, other: PublicSeries[Scalar]) -> PublicSeries[bool]: ...
    def __arrow_c_array__(
        self, requested_schema: object | None = None
    ) -> tuple[object, object]: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...
    def quantile(
        self,
        q: float = 0.5,
        interpolation: Literal["linear", "nearest", "lower", "higher", "midpoint"] = "linear",
    ) -> float | None:
        """The exact ``q`` quantile of the valid values, None when there is
        none; ``interpolation`` picks the result between two ranks. A NaN value
        ranks above every number. ``q`` outside [0, 1] or NaN raises
        ``ValueError``."""
        ...
    def median(self) -> float | None: ...
    def variance(self, sample: bool = True) -> float | None: ...
    def stddev(self, sample: bool = True) -> float | None: ...
    def value_counts(self) -> DataFrame: ...
    def rank(
        self,
        method: Literal["average", "min", "max", "dense", "ordinal", "first"] = "average",
        descending: bool = False,
        pct: bool = False,
    ) -> PublicSeries[float]: ...
    @overload
    def rolling(self, window: int) -> Rolling: ...
    @overload
    def rolling(self, window: int, op: Literal["sum", "mean", "min", "max"]) -> PublicSeries[float]:
        """A trailing window of ``window`` rows. Without ``op`` it is a
        :class:`Rolling` with ``sum mean min max var std median quantile``, the
        pandas ``s.rolling(n).mean()`` spelling; with ``op`` it is the reduced
        Series. ``window`` is checked here, not when a method is called."""
        ...
    def rolling_sum(self, window: int) -> PublicSeries[float]: ...
    def rolling_mean(self, window: int) -> PublicSeries[float]: ...
    def rolling_min(self, window: int) -> PublicSeries[float]: ...
    def rolling_max(self, window: int) -> PublicSeries[float]: ...
    def ewm(
        self,
        alpha: float | None = None,
        *,
        span: float | None = None,
        com: float | None = None,
        halflife: float | None = None,
    ) -> Ewm:
        """Exponentially weighted window with ``mean`` and ``std``. Pass exactly
        one of ``alpha``, ``span``, ``com`` or ``halflife`` (the pandas
        spellings of the smoothing factor); a bad value is a ValueError."""
        ...
    def rolling_quantile(self, window: int, q: float) -> PublicSeries[float]: ...
    def ewm_mean(self, alpha: float) -> PublicSeries[float]: ...
    def ewm_std(self, alpha: float) -> PublicSeries[float]: ...
    def cut(self, breaks: PublicSeries[Scalar], flags: int = 0) -> PublicSeries[int]: ...
    def qcut(self, q: int) -> PublicSeries[int]: ...
    def duplicated(self, keep: Literal["first", "last"] | bool = "first") -> PublicSeries[bool]: ...
    def unique(self, maintain_order: bool = False) -> Self: ...
    @overload
    def search_sorted(self, element: int | float, side: str = "left") -> int: ...
    @overload
    def search_sorted(
        self, element: PublicSeries | Sequence[int | float], side: str = "left"
    ) -> PublicSeries[int]: ...
    def dot(self, other: PublicSeries[Scalar]) -> int | float: ...
    @overload
    def sum(self: Series[int]) -> int:
        """Sum of the valid values; a bool column counts True as 1. Raises
        TypeError for a column type with no sum (string, most temporal)."""
        ...

    @overload
    def sum(self: Series[float]) -> float: ...
    @overload
    def sum(self: Series[Scalar]) -> int | float: ...
    @overload
    def min(self: Series[int]) -> int | None:
        """Smallest valid value, None when no value is valid (a bool column
        gives 0 or 1, a string column the bytewise smallest string). Raises
        TypeError for a type with no order here."""
        ...

    @overload
    def min(self: Series[float]) -> float | None: ...
    @overload
    def min(self: Series[str]) -> str | None: ...
    @overload
    def min(self: Series[Scalar]) -> int | float | str | None: ...
    @overload
    def max(self: Series[int]) -> int | None:
        """Largest valid value, with the same column types as ``min``; None
        when no value is valid."""
        ...

    @overload
    def max(self: Series[float]) -> float | None: ...
    @overload
    def max(self: Series[str]) -> str | None: ...
    @overload
    def max(self: Series[Scalar]) -> int | float | str | None: ...
    def mean(self) -> float | None:
        """Mean of the valid values, None when no value is valid; a bool
        column gives the fraction of True. Raises TypeError for a column type
        with no sum."""
        ...
    def all(self) -> bool: ...
    def any(self) -> bool: ...
    def take(self, indices: Sequence[int] | PublicSeries[Scalar]) -> Self: ...
    def where(self, mask: PublicSeries[Scalar], other: PublicSeries[Scalar]) -> Self: ...
    def filter(self, predicate: PublicSeries[Scalar]) -> Self: ...
    def _arg_true(self) -> PublicSeries[int]: ...
    def _arg_topk(self, k: int, largest: bool) -> PublicSeries[int]: ...
    def argsort(self, descending: bool = False, nulls_last: bool = True) -> PublicSeries[int]: ...
    def arg_sort(self, descending: bool = False, nulls_last: bool = False) -> PublicSeries[int]: ...
    def dictionary_encode(self) -> Self: ...
    def materialize(self) -> Self: ...
    def _str_into(self, out: npt.NDArray[np.generic], na: NAType | None = None) -> None: ...
    def _np_parts(
        self, nullable: bool = False, na: NAType | None = None
    ) -> tuple[bytearray, bytearray | None, str]: ...
    def _to_pylist(self) -> list[T_co | None]: ...
    def _dictionary_parts(self) -> tuple[PublicSeries[int], PublicSeries[T_co]]:
        """The Int32 codes and the values column of a dictionary-encoded column,
        sharing its buffers; TypeError for another encoding."""
        ...
    def _values_buffer(self) -> memoryview:
        """A read-only memoryview over the values of a flat numeric column,
        nulls allowed (the values under a null are unspecified), with no copy;
        BufferError for another encoding or type."""
        ...
    @property
    def _decimal(self) -> tuple[int, int]:
        """(precision, scale) of a Decimal column; (0, 0) for another type."""
        ...
    @property
    def _fixed_size(self) -> int:
        """Width of a FixedSizeBinary column or items per row of a
        FixedSizeList; 0 for another type."""
        ...
    def _plain_text(self) -> PublicSeries[T_co]:
        """The column with each view string column made flat; the rest shared."""
        ...
    def _joined_dictionary(self) -> PublicSeries[T_co] | None:
        """A chunked column of dictionary chunks joined into one column (its
        codes copied), a dictionary where the values allow one; None for any
        other column."""
        ...
    def _nulls_like(self, n: int, /) -> PublicSeries[T_co]:
        """``n`` null rows of this column's full type."""
        ...
    def _null_bytes(self) -> bytearray | None:
        """A byte per row, 1 where the row is null (a null code or a null
        dictionary value), or None when there are no nulls."""
        ...
    def _physical(self) -> PublicSeries[int]: ...
    def to_bytes(self) -> bytes: ...
    def item(self, i: int) -> T_co | None: ...
    def _item_unlabelled(self, i: int) -> T_co | None: ...
    def share(self) -> Self: ...
    def index_names(self) -> list[str]: ...
    def _index_level(self, i: int, /) -> PublicSeries: ...
    def _replace(self, other: Self, /) -> None: ...
    def _with_index(self, names: Sequence[str], levels: Sequence[PublicSeries], /) -> Self: ...
    def _locate(self, keys: Sequence[PublicSeries], /) -> tuple[list[int], list[int]]: ...
    def _locate_range(
        self, start: Sequence[PublicSeries], stop: Sequence[PublicSeries], /
    ) -> tuple[int, int]: ...
    def _reindex(
        self,
        keys: Sequence[PublicSeries],
        method: int,
        limit: int,
        tolerance: float,
        fill: PublicSeries | None,
        nanos: int | None = None,
        /,
    ) -> Self: ...
    def _align(self, other: PublicSeries, how: int, /) -> tuple[Self, Self]: ...
    def slice(self, offset: int, length: int) -> Self: ...
    def is_null_at(self, i: int) -> bool: ...
    def num_children(self) -> int: ...
    def child(self, i: int) -> PublicSeries[Scalar]: ...
    def is_sorted(self, descending: bool = False) -> bool: ...
    def is_in(self, values: PublicSeries[Scalar]) -> PublicSeries[bool]: ...
    def sort(self, descending: bool = False, nulls_last: bool = False) -> Self: ...
    def head(self, n: int = 5) -> Self: ...
    def tail(self, n: int = 5) -> Self: ...
    def shift(self, n: int) -> Self: ...
    def top_k(self, k: int) -> Self: ...
    def bottom_k(self, k: int) -> Self: ...
    def sample(self, n: int, seed: int = 0) -> Self: ...
    def str_eq(self, rhs: str) -> PublicSeries[bool]: ...
    def str_contains(self, needle: str) -> PublicSeries[bool]: ...
    def str_starts_with(self, prefix: str) -> PublicSeries[bool]: ...
    def str_ends_with(self, suffix: str) -> PublicSeries[bool]: ...
    def str_matches(self, pattern: str) -> PublicSeries[bool]: ...
    def str_search(self, pattern: str) -> PublicSeries[bool]: ...
    def str_like(self, pattern: str) -> PublicSeries[bool]: ...
    def str_find(self, needle: str) -> PublicSeries[int]: ...
    def str_replace(self, pat: str, repl: str) -> PublicSeries[str]: ...
    def str_replace_all(self, pat: str, repl: str) -> PublicSeries[str]: ...
    def str_slice(self, start: int, length: int = -1) -> PublicSeries[str]: ...
    def str_slice_stop(self, start: int, stop: int) -> PublicSeries[str]: ...
    def str_pad_start(self, width: int, fill: str = " ") -> PublicSeries[str]: ...
    def str_pad_end(self, width: int, fill: str = " ") -> PublicSeries[str]: ...
    def str_zfill(self, width: int) -> PublicSeries[str]: ...
    def str_split(
        self, sep: str, n: int = 0, from_right: bool = False
    ) -> PublicSeries[list[str | None]]: ...
    def str_extract(self, pattern: str, group: int = 1) -> PublicSeries[str]: ...
    def str_regex_replace(self, pattern: str, to: str) -> PublicSeries[str]: ...
    def list_get(self, index: int) -> PublicSeries[Scalar]: ...
    def list_join(self, sep: str) -> PublicSeries[str]: ...
    def str_case(self, code: int) -> PublicSeries[str]: ...
    def str_is(self, code: int) -> PublicSeries[bool]: ...
    def str_count(self, pat: str) -> PublicSeries[int]: ...
    def str_rfind(self, needle: str) -> PublicSeries[int]: ...
    def str_remove_prefix(self, prefix: str) -> PublicSeries[str]: ...
    def str_remove_suffix(self, suffix: str) -> PublicSeries[str]: ...
    def str_repeat(self, n: int) -> PublicSeries[str]: ...
    def str_center(self, width: int, fill: str = " ") -> PublicSeries[str]: ...
    def str_cat(self, other: PublicSeries[Scalar]) -> PublicSeries[str]: ...
    def str_findall(self, pattern: str) -> PublicSeries[list[str | None]]: ...
    def str_partition(
        self, sep: str, from_right: bool = False
    ) -> PublicSeries[list[str | None]]: ...
    def str_normalize(self, form: int) -> PublicSeries[str]: ...
    def str_translate(
        self, from_: PublicSeries[Scalar], to: PublicSeries[Scalar]
    ) -> PublicSeries[str]: ...
    def str_wrap(self, width: int, flags: int) -> PublicSeries[str]: ...
    def dt_part(self, code: int, unit: int = 2) -> PublicSeries[int]: ...
    def dt_format(self, fmt: str, unit: int = 2) -> PublicSeries[str]: ...
    def dt_round(self, every: int, mode: int) -> Self: ...
    def dt_as_unit(self, unit: int, mode: int = 0) -> Self: ...
    def with_timezone(self, tz: str) -> Self: ...
    def dt_tz_localize(
        self, tz: str, ambiguous: int = 0, nonexistent: int = 0, shift: int = 0
    ) -> Self: ...

class LazyFrame:
    """A native deferred query over a vec batch. Builder methods record ops and
    return a new LazyFrame; collect() runs the pipeline. filter/with_column
    take a columnar post-order AST (a list of tuples), not an Expr; the wrapper
    serializes an Expr into it."""

    def filter(self, ast: list[tuple[object, ...]]) -> Self: ...
    def with_column(self, name: str, ast: list[tuple[object, ...]]) -> Self: ...
    def select(self, names: list[str]) -> Self: ...
    def rename(self, names: list[str]) -> Self: ...
    def drop(self, names: list[str]) -> Self: ...
    def rename_columns(self, from_: list[str], to: list[str]) -> Self: ...
    def slice(self, offset: int, length: int) -> Self: ...
    def head(self, n: int) -> Self: ...
    def tail(self, n: int) -> Self: ...
    def drop_nulls(self) -> Self: ...
    def fill_null(self, value: int | float) -> Self: ...
    def drop_nans(self) -> Self: ...
    def fill_nan(self, value: int | float | None) -> Self: ...
    def with_row_index(self, name: str) -> Self: ...
    def null_count(self) -> Self: ...
    def reduce(self, agg: str) -> Self: ...
    def _reduce_specs(
        self, agg: str, keys: str | Sequence[str] | None = None
    ) -> list[_AggTuple]: ...
    def _group_transform(
        self,
        keys: str | Sequence[str],
        kind: str,
        n: int = 0,
        method: str = "average",
        ascending: bool = True,
    ) -> Self: ...
    def explode(self, column: str) -> Self: ...
    def unnest(self, column: str, keep_empty: bool = False) -> Self: ...
    def compare_agg(self, variant: PublicLazyFrame, n_key: int) -> Self: ...
    def window(
        self,
        partition_by: list[str],
        order_by: list[str],
        specs: list[WindowTuple],
    ) -> Self: ...
    def _column_op(
        self,
        column: str,
        op: str,
        column2: str | None = ...,
        a: object = ...,
        b: object = ...,
        text: str | None = ...,
    ) -> Self: ...
    def gap_fill(
        self,
        partition_by: list[str],
        time: str,
        bucket: int,
        values: list[str],
        mode: str,
        start: int | None = ...,
        end: int | None = ...,
    ) -> Self: ...
    def asof(
        self,
        other: PublicLazyFrame,
        on: str,
        by: list[str],
        direction: str,
        tolerance: float | None = ...,
    ) -> Self: ...
    def interval(
        self,
        other: PublicLazyFrame,
        point: str,
        lo: str,
        hi: str,
        by: list[str],
        outer: bool,
    ) -> Self: ...
    def unpivot(self, id_vars: list[str], value_vars: list[str]) -> Self: ...
    def melt(self, id_vars: list[str], value_vars: list[str]) -> Self: ...
    def topk(self, name: str, k: int, largest: bool = True) -> Self: ...
    def group_by(self, key: str | Sequence[str], aggs: Sequence[_AggSpec]) -> Self: ...
    def sort_by(self, name: str, descending: bool = False, nulls_last: bool = True) -> Self: ...
    def unique(self, subset: str | Sequence[str] | None = None) -> Self: ...
    def take(self, indices: Sequence[int]) -> Self: ...
    def filter_mask(self, mask: PublicSeries) -> Self: ...
    def _replace(self, other: Self, /) -> None: ...
    def share(self) -> Self: ...
    def index_names(self) -> list[str]: ...
    def with_index(self, names: Sequence[str], /) -> Self: ...
    def reverse(self) -> Self: ...
    def sort_by_multi(
        self,
        names: Sequence[str],
        descending: bool | Sequence[bool] = False,
        nulls_last: bool | Sequence[bool] = True,
    ) -> Self: ...
    def join(
        self,
        other: PublicLazyFrame,
        on: str | Sequence[str] | None = None,
        how: str = "inner",
        left_on: str | Sequence[str] | None = None,
        right_on: str | Sequence[str] | None = None,
        suffix: str = "_right",
        nulls_equal: bool = False,
    ) -> Self: ...
    def concat(self, *others: PublicLazyFrame) -> Self: ...
    def drop_duplicates(self, subset: str | Sequence[str] | None = None) -> Self: ...
    def sample(self, n: int, seed: int = 0) -> Self: ...
    def head_by(self, keys: str | Sequence[str], n: int) -> Self: ...
    def is_duplicated(self) -> Self: ...
    def is_unique(self) -> Self: ...
    def group_by_dynamic(
        self,
        time_col: str,
        every: int,
        period: int | None = ...,
        aggs: Sequence[_AggSpec] | None = ...,
        origin: int = ...,
        origin_min: bool = ...,
    ) -> Self: ...
    def pivot(self, index: str, on: str, values: str, agg: str = "first") -> Self: ...
    def to_dummies(self, column: str) -> Self: ...
    def describe(self) -> Self: ...
    def memory_budget(self, nbytes: int) -> Self: ...
    def _reads_within(self, outer: PublicLazyFrame, /) -> PublicLazyFrame: ...
    def auto_spill(self) -> Self: ...
    def schema(self) -> list[str]:
        """Output column names without running, or [] when data-dependent."""
        ...
    def has_undeclared_columns(self) -> bool:
        """Whether the plan can return columns its schema does not list."""
        ...
    def holds_packed_columns(self) -> bool:
        """Whether some columns of the plan are named by the data it reads
        (a pivot, to_dummies or describe, alone or joined or concatenated)."""
        ...
    def holds_untyped_columns(self) -> bool:
        """Whether the plan lists a column whose type only the data it reads
        settles (a step listed the columns of a pivot, to_dummies or describe
        without their types)."""
        ...
    def _index_unless_waiting(self) -> list[str] | tuple[()] | None:
        """``index_names()`` (the empty tuple for none), or None when some
        columns of the plan are named by the data it reads."""
        ...
    def _drop_duplicates(self, subset: str | Sequence[str] | None = None) -> Self | None:
        """``drop_duplicates(subset)``, or None when some columns of the plan
        are named by the data it reads."""
        ...
    def _to_front(self, names: Sequence[str]) -> Self:
        """The plan with the columns ``names`` first, in that order, and every
        other column after them in its order, the columns a scan returns beyond
        its schema among them."""
        ...
    def _defer(
        self, label: str, build: Callable[[Self], Self], names: list[str] | None = None
    ) -> Self:
        """The plan followed by an op that runs on the frame its input collects
        to: when the plan runs, ``build`` gets a plan over that frame and
        returns the plan of the op. ``names`` are its output columns when they
        are known before it runs."""
        ...
    def _defer_frame(
        self,
        label: str,
        step: Callable[[PublicDataFrame], PublicDataFrame],
        names: list[str] | None = None,
    ) -> Self:
        """The plan followed by an op that runs on the frame its input collects
        to: when the plan runs, ``step`` gets that frame, with its index, and
        returns the frame the plan goes on from. ``names`` are its output
        columns when they are known before it runs; ``step`` gives exactly
        those."""
        ...
    def output_schema(self) -> list[tuple[str, int, int, str]]:
        """``[(name, dtype id, time unit, timezone)]`` without running; the
        unit (0 s, 1 ms, 2 us, 3 ns) and the zone are those of a Timestamp,
        Time or Duration column. A type the plan cannot know statically is 0
        (unknown)."""
        ...
    def explain(
        self, analyze: bool = False, batch_size: int = 0, runtime: RuntimeArg = None
    ) -> str:
        """The optimized plan, one step per line, with what each plugin source,
        file format and node says about it. ``analyze=True`` runs the plan, drops
        the rows and adds the rows and time of each stage, the filters the source
        really took and the counters the plugins added."""
        ...
    def collect(self, batch_size: int = 0, runtime: RuntimeArg = None) -> PublicDataFrame: ...
    def _sink_plugin(
        self,
        name: str,
        options: Mapping[str, str] | None = None,
        batch_size: int = 0,
        runtime: RuntimeArg = None,
    ) -> tuple[int, int]:
        """Write the pipeline's rows to the sink a plugin registered as ``name``;
        returns ``(rows, batches)``."""
        ...
    def __arrow_c_stream__(
        self, requested_schema: object = None, runtime: RuntimeArg = None
    ) -> object: ...
    def collect_async(
        self, batch_size: int = 0, runtime: RuntimeArg = None
    ) -> TaskHandle[PublicDataFrame]:
        """Start :meth:`collect` on the Runtime and return at once."""
        ...
    def stream(self, batch_size: int = 0, runtime: RuntimeArg = None) -> Iterator[PublicDataFrame]:
        """The rows as DataFrame chunks of about ``batch_size`` rows (0 is
        auto). The run starts at once and stops when the iterator is dropped."""
        ...

class DataFrame:
    """A native vec batch: named vec columns (our SIMD columnar format). Column
    access and filtering stay in vec; Arrow/pandas/polars are produced only on an
    explicit to_arrow()/to_pandas()/to_polars(), zero-copy via the Arrow C
    interface (pa.table(batch) also works through __arrow_c_stream__)."""

    @property
    def num_rows(self) -> int: ...
    @property
    def num_columns(self) -> int: ...
    @property
    def column_names(self) -> list[str]: ...
    def keys(self) -> list[str]: ...
    def _replace(self, other: Self, /) -> None: ...
    def share(self) -> Self: ...
    def index_names(self) -> list[str]: ...
    def _locate(self, keys: Sequence[PublicSeries], /) -> tuple[list[int], list[int]]: ...
    def _locate_range(
        self, start: Sequence[PublicSeries], stop: Sequence[PublicSeries], /
    ) -> tuple[int, int]: ...
    def _reindex(
        self,
        keys: Sequence[PublicSeries],
        method: int,
        limit: int,
        tolerance: float,
        fill: PublicSeries | None,
        nanos: int | None = None,
        /,
    ) -> Self: ...
    def _align_rows(
        self, other: Self, how: int, fill: PublicSeries | None, /
    ) -> tuple[Self, Self]: ...
    def with_index(self, names: Sequence[str], /) -> Self: ...
    @overload
    def __getitem__(self, key: str, /) -> PublicSeries: ...
    @overload
    def __getitem__(self, key: Sequence[str] | PublicSeries, /) -> Self: ...
    def __contains__(self, name: str) -> bool: ...
    def filter(self, mask: PublicSeries) -> Self: ...
    def select(self, *names: str) -> Self: ...
    def rename(self, mapping: dict[str, str]) -> Self: ...
    def with_column(self, name: str, col: PublicSeries) -> Self: ...
    def take(self, indices: Sequence[int] | PublicSeries[Scalar]) -> Self: ...
    def column_index(self, name: str) -> int: ...
    def head(self, n: int) -> Self: ...
    def tail(self, n: int) -> Self: ...
    def reverse(self) -> Self: ...
    def drop_nulls(self) -> Self: ...
    def fill_null(self, value: bool | int | float | str) -> Self: ...
    def drop_nans(self) -> Self: ...
    def fill_nan(self, value: int | float | None) -> Self: ...
    def unique(self, subset: str | Sequence[str] | None = None) -> Self: ...
    def drop_duplicates(self, subset: str | Sequence[str] | None = None) -> Self: ...
    def _unique_rows(self, subset: str | Sequence[str] | None = None) -> PublicSeries[int]: ...
    def _filter_positions(self, mask: PublicSeries) -> tuple[Self, PublicSeries[int]]: ...
    def lazy(self) -> PublicLazyFrame: ...
    def sort_by_multi(
        self,
        names: list[str],
        descending: bool | Sequence[bool] = False,
        nulls_last: bool | Sequence[bool] = True,
    ) -> Self: ...
    def sample(self, n: int, seed: int = 0) -> Self: ...
    def with_row_index(self, name: str) -> Self: ...
    def describe(self) -> Self: ...
    def null_count(self) -> Self: ...
    def reduce(self, agg: str) -> Self: ...
    def _reduce_specs(
        self, agg: str, keys: str | Sequence[str] | None = None
    ) -> list[_AggTuple]: ...
    def _group_transform(
        self,
        keys: str | Sequence[str],
        kind: str,
        n: int = 0,
        method: str = "average",
        ascending: bool = True,
    ) -> Self: ...
    def is_duplicated(self) -> PublicSeries: ...
    def is_unique(self) -> PublicSeries: ...
    def slice(self, offset: int, length: int) -> Self: ...
    def sort_by(self, name: str, descending: bool = False, nulls_last: bool = True) -> Self: ...
    def topk(self, name: str, k: int, largest: bool = True) -> Self: ...
    def concat(
        self, *others: PublicDataFrame, how: Literal["vertical", "diagonal"] = ...
    ) -> Self: ...
    def unpivot(self, id_vars: str | list[str], value_vars: str | list[str]) -> Self: ...
    def melt(self, id_vars: str | list[str], value_vars: str | list[str]) -> Self: ...
    def explode(self, column: str) -> Self: ...
    def unnest(self, column: str, keep_empty: bool = False) -> Self: ...
    def window(
        self,
        partition_by: list[str],
        order_by: list[str],
        specs: list[WindowTuple],
    ) -> Self: ...
    def gap_fill(
        self,
        partition_by: list[str],
        time: str,
        bucket: int,
        values: list[str],
        mode: str,
        start: int | None = ...,
        end: int | None = ...,
    ) -> Self: ...
    def asof(
        self,
        other: PublicDataFrame,
        on: str,
        by: list[str],
        direction: str,
        tolerance: float | None = ...,
    ) -> Self: ...
    def interval(
        self,
        other: PublicDataFrame,
        point: str,
        lo: str,
        hi: str,
        by: list[str],
        outer: bool,
    ) -> Self: ...
    def to_dummies(self, column: str) -> Self: ...
    def pivot(
        self,
        index: str,
        columns: str,
        values: str,
        agg: Literal[
            "first", "last", "sum", "min", "max", "mean", "count", "var", "std", "skew", "kurt"
        ] = "first",
    ) -> Self: ...
    def group_by_dynamic(
        self,
        time_col: str,
        every: int,
        period: int | None = None,
        aggs: Sequence[_AggSpec] | None = None,
        origin: int | Literal["min"] | None = None,
    ) -> Self: ...
    def query(
        self,
        dsl: str | None = None,
        *,
        group_by: str | None = None,
        aggs: list[str] | None = None,
        select: list[str] | None = None,
        order_by: str | None = None,
        descending: bool = False,
        limit: int | None = None,
    ) -> Self: ...
    # The native varargs form is leading plain key names followed by either legacy
    # specs (inline) or nothing (two-step .agg()); the key count is runtime-only.
    def group_by(self, *args: str | PublicAgg | _AggTuple | tuple[str, str, list[str]]) -> Self: ...
    def _group_agg_expr(self, key: str | Sequence[str], specs: list[tuple[object, ...]]) -> Self:
        """`specs` are `(op, ast, out[, param[, by_ast[, (udaf_name, [arg_ast, ...])]]])`."""
        ...
    def join(
        self,
        other: PublicDataFrame,
        on: str | Sequence[str] | None = None,
        how: str = "inner",
        left_on: str | Sequence[str] | None = None,
        right_on: str | Sequence[str] | None = None,
        suffix: str = "_right",
        nulls_equal: bool = False,
    ) -> Self: ...
    def compare_agg(self, variant: PublicDataFrame, n_key: int) -> Self: ...
    def partition_id(self, keys: str | list[str], n_parts: int) -> PublicSeries: ...
    def hash_partition(self, keys: str | list[str], n_parts: int) -> list[PublicDataFrame]: ...
    def __arrow_c_array__(self, requested_schema: object = None) -> tuple[object, object]: ...
    def __arrow_c_stream__(self, requested_schema: object = None) -> object: ...
    def to_ipc(self) -> bytes: ...
    def to_bytes(self) -> bytes: ...

def _series_from_arrow(array: object) -> PublicSeries:
    """Import a pyarrow array into a native vec column."""
    ...

def _tz_set_search_path(paths: str) -> None:
    """The directories, separated by ``:``, searched first for time zone files."""
    ...

def _series_nulls(type_id: int, n: int) -> PublicSeries:
    """A native column of ``n`` nulls of ``type_id``."""
    ...

def _group_distinct(
    keys: Sequence[PublicSeries], value: PublicSeries
) -> tuple[list[PublicSeries], PublicSeries] | None:
    """Each group's keys, as a group-by gives them, and its count of distinct
    non-null values, the groups in the order of their first rows; None when the
    value or a key does not fit."""

def _number_rows(keys: Sequence[PublicSeries], sorted: bool) -> tuple[PublicSeries, PublicSeries]:
    """The number of each row of the key columns (a null equals a null) and the
    first row of each number: by first appearance, or by ascending value, nulls
    first, with ``sorted``."""
    ...

def _unstack_positions(
    rows: PublicSeries, cols: PublicSeries, row_count: int, col_count: int
) -> PublicSeries:
    """The row that fills each cell of an unstack, column by column, ``-1`` for a
    cell no row fills; ``ValueError`` when two rows fill one cell."""
    ...

def _unstack_columns(
    values: PublicSeries, positions: PublicSeries, row_count: int
) -> list[PublicSeries]:
    """The columns of an unstack: ``values`` at the positions of each column, a
    null where a cell has no row."""
    ...

def _series_from_list(values: Sequence[object], type_id: int = ...) -> PublicSeries:
    """A native column from a list of bool, int, float, str, bytes, datetime,
    date, time, timedelta or Decimal (None is null), typed ``type_id`` when
    given; TypeError for an unknown value, ValueError for mixed or too wide
    ones."""
    ...

def _series_from_dictionary(codes: PublicSeries[int], values: PublicSeries) -> PublicSeries:
    """A dictionary column over the flat Int32 ``codes`` (buffer shared; a null
    or negative code is a null row) and ``values`` (shared); TypeError for
    other codes, ValueError for a code past the values."""
    ...

def _series_from_numpy(array: object, mask: object = ...) -> PublicSeries:
    """Import a 1-D C-contiguous numeric, float16 or bool numpy array into a
    native vec column (buffer protocol; numbers borrow the memory, no pyarrow);
    ``mask`` is a bool array, true where null."""
    ...

def _ewm_alpha(
    alpha: float | None = None,
    *,
    span: float | None = None,
    com: float | None = None,
    halflife: float | None = None,
) -> float:
    """The smoothing factor of the one parameter given; ValueError for none or
    several, or a value out of range."""
    ...

def _series_list_of(values: PublicSeries, ends: PublicSeries[int]) -> PublicSeries:
    """A List column whose row i is ``values[ends[i - 1]:ends[i]]`` (the first
    row starts at 0); ``ends`` is a non-decreasing Int64 column."""
    ...

def _series_retype(
    series: PublicSeries,
    type_id: int,
    unit: int = ...,
    timezone: str = ...,
    precision: int = ...,
    scale: int = ...,
    width: int = ...,
) -> PublicSeries:
    """The same buffers read as another type of the same width (a timestamp,
    duration, date, decimal or fixed-size binary over integers)."""
    ...

def _series_from_bytes(data: bytes) -> PublicSeries:
    """The column ``PublicSeries.to_bytes`` wrote (the native frame format)."""
    ...

def _dataframe_from_bytes(data: bytes) -> PublicDataFrame:
    """The frame ``DataFrame.to_bytes`` wrote (the native frame format)."""
    ...

class _FrameBuffer:
    """One read-only column buffer of a pickled DataFrame, lent with no copy."""

    def __buffer__(self, flags: int, /) -> memoryview: ...

def _dataframe_to_buffers(frame: PublicDataFrame, /) -> tuple[bytes, list[_FrameBuffer]]:
    """The frame as a header and its column buffers, with no copy of the columns."""
    ...

def _dataframe_from_buffers(header: Buffer, buffers: Sequence[Buffer], /) -> PublicDataFrame:
    """The frame ``_dataframe_to_buffers`` wrote; its columns read ``buffers`` in place
    and keep them alive. Raises ``ValueError`` for another version or a bad buffer."""
    ...

def _dataframe_from_arrow(table: object, rechunk: bool = ...) -> PublicDataFrame:
    """Import a pyarrow Table's columns into a native vec batch."""
    ...

def _dataframe_from_columns(
    names: Sequence[str], series: Sequence[PublicSeries]
) -> PublicDataFrame:
    """A native vec batch of the named native columns (no Arrow)."""
    ...

def _sink_output(
    plan: PublicLazyFrame,
    path: str,
    kind: str,
    mode: str,
    compress: bool,
    level: int,
    member_size: int,
    part_size: int,
    partition_by: Sequence[str],
    max_open_files: int,
    max_partitions: int,
    build_index: bool,
    header_args: str | None,
    raw_columns: Sequence[str],
    known_rows: int,
    runtime: RuntimeArg = None,
) -> tuple[str, int, list[str]]:
    """Run ``plan`` into ``path`` as ``kind`` ("events" or "records"): stage,
    write, rename into place and index. Returns the root, the row count and the
    written files. ``header_args`` is the args object of a records header
    without its row count; ``known_rows`` is the row count when it is known
    before the run, else -1."""
    ...

def _table_read_counters(reset: bool) -> dict[str, int]:
    """What the table reads of this process did: chunks read and skipped by an
    index, and files read indexed, streamed or whole; ``reset`` zeroes them."""
    ...

def collect_all(
    plans: Sequence[PublicLazyFrame], runtime: RuntimeArg = None
) -> list[PublicDataFrame]:
    """One DataFrame per plan, in order; plans over the same trace base share
    one scan."""
    ...

def merge_flamegraph_partials(partials: Sequence[bytes]) -> PublicDataFrame:
    """Merge serialized flamegraph partials (the ``partial`` column of a
    TraceViewer.flamegraph_partial plan) into the node DataFrame. No scan."""
    ...

def duql_canonical(text: str, /) -> str: ...
def duql_load_path(path: str, /) -> None:
    """Load the macros of a ``.duql`` file or of a directory of them."""

def plugin_results(plugins: Plugins) -> dict[str, object]:
    """``{name: result}`` of the last run of ``plugins``, as a
    TraceViewer.plugins plan left them."""
    ...

def tables_among_traces(paths: Sequence[str]) -> list[bool]:
    """True for each dftu.table file of ``paths`` when ``paths`` also holds
    a file that is not a table, else all False: a folder may hold traces and
    the tables written next to them, and a read of it reads the traces. Reads
    the first line of each file, in parallel. A first line that claims
    dftu.table but is malformed raises."""
    ...

def scan_files(
    directory: str,
    patterns: list[str] | None = None,
    recursive: bool = False,
    runtime: RuntimeArg = None,
) -> list[tuple[str, int]]:
    """Parallel directory scan returning (path, size) tuples for regular
    files whose name matches one of the patterns: ``*`` is any run of
    characters and ``?`` is one character. A pattern that starts with ``.`` is
    a suffix, as ``*`` plus the pattern. No patterns lists every file."""
    ...

def index_root(index_dir: str) -> str:
    """The ``.dftindex`` directory that an ``index_dir`` argument names."""
    ...

def close_index_root(index_dir: str) -> None:
    """Close the store writer that this process holds for the index root, so
    another process can merge it with :func:`consolidate_shard_set`. Raises when
    the store cannot close. A later build of the root opens a new writer."""
    ...

def write_shard_set(index_dir: str, shard_dirs: Sequence[str]) -> None:
    """Catalog ``shard_dirs`` as the shards of the index root, in the root's
    ``shards.json``. A shard under the root is stored relative to it. Raises when
    the manifest names the shards of a build whose merge did not end."""
    ...

def consolidate_shard_set(index_dir: str, shard_dirs: Sequence[str] | None = None) -> int:
    """Merge the shards the root's ``shards.json`` names into the root's own
    store by moving their data files, then remove the manifest and the store of
    each shard. A shard replaces what the root held for the same trace file.
    Each process that built a shard must have closed it with
    :func:`close_index_root`. Returns the number of trace files the shards
    indexed. A failed merge keeps the manifest and the shards for a retry.

    The folder of a shard goes only when nothing but empty folders and lock files
    of the index are left in it, so a trace or a stored view stays there.

    With ``shard_dirs``, finish the merge of a manifest that is there, then
    catalog and merge these shards, all under one lock. A shard named twice
    counts once. An empty list only finishes a merge, and gives 0 when there is
    none. It also removes the folders of dead builds."""
    ...

def discard_shard_set(index_dir: str) -> None:
    """Remove the root's ``shards.json`` and the shards it names without a
    merge, such as the shards of a merge that failed. No set is no error."""
    ...

def discard_shard_run(index_dir: str, run_dir: str, writers_ended: bool = False) -> None:
    """Remove ``run_dir``, the folder below the root's ``shards`` folder that
    holds the shards of one build, with all that is in it. It stays when
    ``shards.json`` names a shard in it, since a later call merges that one, and
    when a process holds its lock. It also stays on a file system that may hide a
    lock from another node, unless ``writers_ended`` says that no process can
    write there any more. No folder is no error."""
    ...

def _start_shard_run(index_dir: str) -> tuple[str, int]:
    """Remove the folders of dead builds below the root's ``shards`` folder and
    make one for a new build. Returns the folder and the descriptor of its lock.
    While a process holds the lock, no other build removes the folder. The
    caller closes the descriptor with ``os.close``."""
    ...

def _hold_shard_run(run_dir: str) -> int:
    """Take the lock of a folder that :func:`_start_shard_run` made, for a task
    that builds a shard in it. Returns the descriptor, which the caller closes
    with ``os.close``. Raises when the folder is gone."""
    ...

def set_log_level(
    level: Literal["trace", "debug", "info", "warn", "warning", "error", "off", "none"],
) -> None:
    """Set the C++ logger level (trace|debug|info|warn|error|off)."""
    ...

class _LiveTraceViewer:
    """Trace files that may still be growing."""

    def __init__(
        self,
        files: Sequence[str],
        index_dir: str | None = ...,
    ) -> None: ...
    def snapshot(self) -> TraceViewer:
        """Index what was written since the last call; a TraceViewer of every whole member."""
        ...
    def new_rows(self) -> TraceViewer | None:
        """As snapshot; a TraceViewer of the rows no earlier call returned, or None."""
        ...
    def status(self) -> list[tuple[str, str, int, int, int]]:
        """(path, state, verified_bytes, skipped_bytes, hole_bytes) per file."""
        ...

class TraceViewer:
    """A trace scan and the plan over it. Builders return a new TraceViewer;
    lazy() is the plan as a LazyFrame, and the plan-returning terminals give
    a LazyFrame that runs on collect()."""

    def __init__(
        self,
        files: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
        index_dir: str | None = ...,
        format: str | None = ...,
    ) -> None:
        """``files`` is a path (``str`` or ``os.PathLike``) or a sequence of
        paths, each a file, a directory (scanned recursively for traces) or a
        glob (``*``, ``?``, ``[...]``, ``**``). A repeated file counts once.
        A missing path with no wildcard or a file that is not a trace raises a
        ``DFTUtilsError`` when the plan runs (``collect()``), since nothing is
        read before that. An empty sequence, an empty directory and a glob
        with no match are views of no rows."""
        ...
    def lazy(self) -> PublicLazyFrame:
        """The plan as a LazyFrame."""
        ...
    def _schema_lazy(self) -> PublicLazyFrame:
        """The plan over a new scan source, whose schema reads the index now."""
        ...
    def with_lazy(self, plan: PublicLazyFrame) -> Self:
        """This scan with ``plan`` (a LazyFrame over it) as its plan."""
        ...
    @staticmethod
    def _name_scan_columns(
        plan: PublicLazyFrame,
        names: Sequence[str],
        held_only: bool = False,
        only_missing: bool = False,
        /,
    ) -> PublicLazyFrame | None:
        """``plan`` with its trace scan naming the columns ``names``, or None
        when the scan cannot: ``plan`` holds more than filters, or every file
        it reads has an index that lists its columns. With ``held_only`` the
        files' catalogs are built where missing and only the names they list
        are named; None when they list none. With ``only_missing`` only the
        names that the schema of ``plan`` lacks are named; None when it lacks
        none."""
        ...
    def _collect_counted(
        self, runtime: RuntimeArg = None
    ) -> tuple[PublicDataFrame, dict[str, int]]:
        """The plan's rows and the counts of its scans (``events_scanned``,
        ``chunks_scanned``, ``chunks_skipped``). Runs now."""
        ...
    def filter(self, dsl: object) -> Self:
        """Keep events matching a duql predicate (``str(dsl)``)."""
        ...
    def duql(
        self,
        text: str,
        params: Mapping[str, bool | int | float | str | Sequence[bool | int | float | str]],
    ) -> Self:
        """The duql pipeline ``text`` over this view, ``params`` bound. A query
        with an ``explain`` prefix returns a one-column ``plan`` view."""
        ...
    def explain_duql(
        self,
        text: str,
        params: Mapping[str, bool | int | float | str | Sequence[bool | int | float | str]],
    ) -> str:
        """The plan duql() builds, one step per line."""
        ...
    def select(self, names: Sequence[str]) -> Self:
        """Fields the scan reads (raw events), or a projection of the plan. A
        name without the ``args.`` prefix that is not an envelope field
        (``dur.p99``) reads ``args.<name>``, as in filter."""
        ...
    def phase(
        self, phase: Literal["events", "counters", "aggregated", "metadata", "any"]
    ) -> Self: ...
    def time_range(self, begin: float, end: float, /) -> Self:
        """Keep events starting in [begin, end); occupancy clips to it."""
        ...
    def time_bucket(
        self, interval_us: int, normalize_to: int | Literal["min"] | None = None
    ) -> Self: ...
    def resolution(self, cell_us: int, /) -> Self:
        """Grid in microseconds the occupancy aggregates snap to; 0 is exact."""
        ...
    def time_scale(self, ns_ratio: float, /) -> Self: ...
    def time_unit(self, unit: Literal["ns", "us", "ms", "sec", "s"], /) -> Self: ...
    def group_by(self, *keys: str) -> Self: ...
    def agg(self, *specs: str) -> Self: ...
    def agg_numeric_args(self, *reductions: str) -> Self: ...
    def record_schema(self, id: str, /) -> Self: ...
    def rollup_root(self, path: str, /) -> Self: ...
    def views_root(self, path: str, /) -> Self: ...
    def memory_budget(self, nbytes: int, /) -> Self: ...
    def columns(self) -> list[str]:
        """Columns discoverable from the index, nested args as dotted paths
        with one per array element (``hosts.1``). No trace scan."""
        ...
    def schema_tree(self) -> str: ...
    def column_info(self) -> dict[str, str]:
        """Index columns mapped to their type ("int64"/"float64"/"string").
        No trace scan."""
        ...
    def time_metric(self) -> str:
        """The trace's own time unit ("us"/"ns"/"ms"/"sec")."""
        ...
    def aggregates(self) -> bool:
        """True when the plan absorbs into an aggregating scan."""
        ...
    def filters_events(self) -> bool:
        """True while a filter still selects raw events. Reads no index."""
        ...
    def is_table(self) -> bool:
        """True when the files are dftu.table files."""
        ...
    def table_files(self) -> tuple[list[str], list[str]]:
        """The header args (JSON text) and the path of each table file, in read order."""
        ...
    def call_tree(
        self,
        partition: Sequence[str] | None = ...,
        ts: str = ...,
        dur: str = ...,
        name: str = ...,
    ) -> PublicLazyFrame:
        """Plan of the events plus containment level/parent_id per lane."""
        ...
    def flamegraph(
        self,
        partition: Sequence[str] | None = ...,
        ts: str = ...,
        dur: str = ...,
        name: str = ...,
        group: Sequence[str] | None = ...,
    ) -> PublicLazyFrame:
        """Plan of the folded flamegraph node frame."""
        ...
    def containment(
        self,
        partition: Sequence[str] | None = ...,
        ts: str = ...,
        dur: str = ...,
        name: str = ...,
        group: Sequence[str] | None = ...,
    ) -> tuple[PublicLazyFrame, PublicLazyFrame]:
        """(call_tree plan, flamegraph plan) sharing one buffered fold."""
        ...
    def flamegraph_partial(
        self,
        partition: Sequence[str] | None = ...,
        ts: str = ...,
        dur: str = ...,
        name: str = ...,
        group: Sequence[str] | None = ...,
    ) -> PublicLazyFrame:
        """Plan of a one-row frame whose ``partial`` column holds the
        serialized flamegraph partial."""
        ...
    def aggregate_partial(self) -> PublicLazyFrame:
        """Plan of a one-row frame whose ``partial`` column holds the
        serialized aggregation partial."""
        ...
    def _index_records(
        self,
        shard_begin: int = 0,
        shard_end: int = 0,
        progress: Callable[[int, int], None] | None = None,
        runtime: RuntimeArg = None,
        split_producer_aggregates: bool = False,
    ) -> tuple[PublicDataFrame, PublicDataFrame, PublicDataFrame, bool, PublicDataFrame | None]:
        """Regular, profile and counter frames, producer presence and optional producer frame."""
        ...
    def materialize(
        self,
        checkpoint_size: int = 0,
        part_size: int = 0,
        progress: Callable[[int, int], None] | None = None,
        runtime: RuntimeArg = None,
    ) -> dict[str, object]:
        """Persist this query as a materialized view. Runs now; returns the
        scan stats."""
        ...
    def merge_partials(self, partials: Sequence[bytes], /) -> PublicDataFrame:
        """Merge aggregate partials with this aggregation. No scan."""
        ...
    def materialize_partials(self, partials: Sequence[bytes], runtime: RuntimeArg = None) -> None:
        """Write the rollup from partials."""
        ...
    def reconstruct_if_cached(self) -> PublicDataFrame | None:
        """The rollup as a DataFrame, or None on a miss."""
        ...
    def mv_source(self) -> list[str]:
        """Materialized-view files that would serve this query, or []."""
        ...
    def saved_records(self) -> Self:
        """This viewer over the records that ``materialize()`` saves for it:
        whole ones, with the metadata records unless the record schema leaves
        out others too."""
        ...
    def materialize_dir(self) -> str:
        """Create and return the shared materialized-view directory."""
        ...
    def _saved_view(self) -> Literal["none", "other", "match"]:
        """What a save left in the directory of ``materialize()``: no complete
        view, one that a read of this viewer does not take, or one that it
        takes."""
        ...
    def _trace_files(self) -> list[str]:
        """The paths of the files that this viewer reads."""
        ...
    def register_materialized(self, dir: str, /) -> None:
        """Write the materialized-view manifest at ``dir``."""
        ...
    def compare(self, other: PublicTraceViewer, /) -> PublicLazyFrame:
        """Plan comparing this aggregation against ``other``'s events."""
        ...
    def plugins(self, host: Plugins, /) -> PublicLazyFrame:
        """Plan folding a Plugins set over the scan; plugin_results(host)
        reads the results after the collect."""
        ...

class PluginRecord(TypedDict):
    """One plugin's entry in :meth:`Plugins.describe`."""

    path: str
    abi_version: int
    has_plan_duql: bool
    has_fold: bool
    provides: list[str]
    consumes: list[str]
    ops: list[str]
    udfs: list[str]
    udafs: list[str]
    states: list[str]
    providers: list[str]
    nodes: list[str]
    index_extensions: list[str]
    file_formats: list[str]
    sinks: list[str]
    reads: list[str]
    config_keys: list[str]

class Plugins:
    """A fixed, built set of compiled DFTracer plugins."""

    def __init__(
        self,
        specs: list[tuple[str, str | None]],
        result_names: dict[str, str] | None = ...,
        runtime: RuntimeArg = ...,
    ) -> None:
        """Build every ``(path, config_json_or_None)`` spec now; raises
        ImportError on a load/symbol/ABI/capability failure."""
        ...
    def describe(self) -> list[PluginRecord]:
        """One plain dict per loaded plugin, in registration order: ``path``,
        ``abi_version``, ``has_plan_duql``, ``has_fold``, and the names it
        registered per kind (``ops``, ``udfs``, ``udafs``, ``states``,
        ``providers``, ``nodes``, ``index_extensions``, ``file_formats``,
        ``sinks``), plus ``provides``, ``consumes``, ``reads`` and
        ``config_keys``. Static: nothing is scanned.
        """
        ...
    def run(
        self,
        traces: str | list[str],
        index_dir: str | None = ...,
        auto_index: bool = ...,
    ) -> tuple[dict[str, _RunResultValue], dict[str, int]]:
        """Fold every plugin in the set over one fused scan; returns
        ``({name: bytes | DataFrame | LazyFrame}, {events_scanned, events_matched})``.
        """
        ...

def get_log_level() -> str:
    """Return the current C++ logger level as a string."""
    ...

def set_log_color(mode: str) -> None:
    """Set the logger color mode (auto|always|never)."""
    ...

@overload
def _hash_value(x: None, /) -> int: ...
@overload
def _hash_value(x: bool, /) -> int: ...
@overload
def _hash_value(x: int, /) -> int: ...
@overload
def _hash_value(x: float, /) -> int: ...
@overload
def _hash_value(x: str, /) -> int: ...
@overload
def _hash_value(x: bytes, /) -> int:
    """The canonical typed hash of a scalar, as the index hashes it."""
    ...

class TierWorkDict(TypedDict):
    """Counts of the bloom tier state index builds made in the process."""

    bloom_levels: int
    counts_maps: int
    charge_peak: int
    build_intern_bytes: int
    agg_table_bytes: int

def _tier_work() -> TierWorkDict:
    """The bloom tier state index builds made so far in the process: bloom
    filter levels opened and value count maps started. Then the most bytes
    one file's build charged at once and the most its string table and its
    aggregation table with its id caches grew by, over the builds that had a
    memory budget."""
    ...

def _schema_register(text: str, source: str = ..., /) -> str:
    """Register a YAML or JSON record schema spec; returns its id."""

def _schema_load(path: str, /) -> str:
    """Register every spec at a file or directory; returns the registered
    schemas as JSON."""

def _schema_list() -> str:
    """The registered schemas as JSON."""

def _schema_detect(path: str, /) -> str:
    """The schema detected for a trace."""

def _schema_explain(path: str, /) -> str:
    """Every schema's detection share for a trace and the chosen one, as
    JSON."""
    ...

def vec_eval(ast: list[tuple[object, ...]], columns: list[PublicSeries]) -> PublicSeries:
    """Compile a post-order columnar expression AST (type inference + CSE) and
    run it over `columns` as one fused chunked evaluation."""
    ...

class _UdfHandle:
    """A registered scalar UDF held for expressions that call it. Opaque."""

def udf_lookup(name: str, /) -> _UdfHandle:
    """The registered scalar UDF `name`; it stays callable, and its plugin
    library loaded, while a handle or an expression made from it lives. Raises
    `LookupError` for an unknown name."""
    ...

def udf_names() -> list[str]:
    """The names of the registered scalar UDFs."""
    ...

def udf_register_library(path: str, /) -> None:
    """Load the shared library `path` that a jit scalar UDF compiled to and
    register the UDF it exports. The library stays loaded while the UDF or a plan
    that holds it lives. Raises `OSError` for a library that cannot load and
    `ValueError` for a name that is taken."""
    ...

def udf_register_batch(
    name: str, fn: Callable[..., object], arg_count: int, returns: str, volatile: bool, /
) -> None:
    """Register `fn` as the per-batch Python UDF `name`: one call per batch on
    the Python lane thread, with read-only numpy views of the argument columns,
    giving the dtype named by `returns`. Raises `ValueError` for a name that is
    taken."""
    ...

def udf_unregister(name: str, /) -> bool:
    """Remove `name` from the UDF registry; a plan that holds the UDF keeps it.
    False when `name` is not registered."""
    ...

def udf_lane_stats() -> dict[str, int]:
    """The Python lane's `threads_started`, `threads_alive`, `batches` run and
    `users` (registered batch UDFs)."""
    ...

def udf_lane_shutdown() -> None:
    """Stop the Python lane for the rest of the process; queued and later
    batches fail as cancelled."""
    ...

def udf_lane_close_at_exit() -> None:
    """udf_lane_shutdown for the exit handler. A thread other than this one
    whose batch it cancels gets a bare SystemExit, which ends a daemon thread
    without a traceback."""
    ...

class _UdafHandle:
    """A registered user-defined aggregate held for aggregates that call it.
    Opaque."""

def udaf_lookup(name: str, /) -> tuple[_UdafHandle, int, int, int]:
    """The registered UDAF `name` as `(handle, min_args, max_args, flags)`; it
    stays callable, and its plugin library loaded, while the handle lives.
    Raises `LookupError` for an unknown name."""
    ...

def udaf_names() -> list[str]:
    """The names of the registered UDAFs."""
    ...

def _agg_spec(spec: str, /) -> tuple[str, str | None, str, str | None, float, int, int]:
    """The fields `(op, column, out, by, param, interp, form)` of a string
    aggregate spec as the group-by reads them; `by` is None for an op that
    reads no second column. Raises `ValueError` for a bad spec."""
    ...

def vec_eval_many(
    asts: list[list[tuple[object, ...]]], columns: list[PublicSeries]
) -> list[PublicSeries]:
    """Compile several `asts` into one CSE'd program over a shared `columns`
    list and evaluate in one pass."""
    ...

def jit_run_op(so_path: str, in_bytes: bytes, out_size: int) -> bytes:
    """Run a compiled jit_op ``.so`` (exposing ``dftracer_build_op``) over
    ``in_bytes`` on a standalone compose host, returning ``out_size`` bytes.

    No plugin and no scan are involved; drives the op's ``dftu_op`` graph on a
    fresh runtime and blocks until it completes.
    """
    ...

def op_list() -> list[str]:
    """The names of every registered dataframe op."""
    ...

def op_info(name: str) -> dict[str, object]:
    """``{name, kind, arity, signature}`` for a registered op."""
    ...

def op_run(name: str, *args: object) -> PublicSeries | int | float:
    """Run a registered op by name: columns are ``PublicSeries``, other operands
    follow the op's signature. Returns a ``PublicSeries`` or a Python scalar."""
    ...

def _api_rows() -> tuple[tuple[str, str, str, str, str, str, bool, tuple[str, ...], str, str], ...]:
    """The rows of api.def: (class, name, op, args, result, name_rule, on_expr,
    keywords, error text, doc)."""
    ...

def _bind_types(
    *,
    Series: type[Series[Scalar]] | None = None,
    DataFrame: type[DataFrame] | None = None,
    LazyFrame: type[LazyFrame] | None = None,
    TraceViewer: type[TraceViewer] | None = None,
) -> None:
    """Make the native factories build these Python subclasses of the native
    types, so a native method returns the public class."""
    ...

def scan_file(path: str, index_dir: str = "", format: str = "", /) -> PublicLazyFrame:
    """A deferred scan over `path`, read by the reader that claims it (a plugin
    file format or the built-in trace reader) or by the one `format` names.
    `index_dir` is the index directory that lets the scan skip chunks; empty
    means the index beside the file. collect() returns the error of a file no
    format claims.
    """
    ...

def _load_plugin(path: str, /) -> None:
    """Load the plugin at `path` into the process, or join it if loaded."""
    ...

def _unload_plugin(path: str, /) -> None:
    """End one _load_plugin of `path`; an error while a scan through one of its
    formats is open."""
    ...

def _memory_budget_advice(
    required_bytes: int, available_bytes: int = ...
) -> tuple[bool, int, int, int, int, str]:
    """(fits, required_bytes, peak_bytes, available_bytes, suggested_nodes,
    warning); `dftracer.utils.runtime.memory_budget_advice` wraps it."""
    ...

def _worker_share(workers: int, pin: bool = ..., /) -> tuple[int, int, int]:
    """(threads, io_threads, memory_budget) of one of `workers` processes that split
    this host. `pin` divides the budget the process had before any pinned call."""
    ...

def _apply_worker_share(threads: int, io_threads: int, memory_budget: int, /) -> None:
    """Set the memory budget and, when the process runtime exists, its thread counts."""
    ...

def _process_memory_budget() -> int:
    """The memory budget in effect, in bytes."""
    ...

def _group_by_spills() -> int:
    """How many group-bys of this process wrote their states to disk."""
    ...

def _set_fatal_fd(fd: int, /) -> None:
    """Write the text of a native abort to `fd` in place of stderr."""
    ...
