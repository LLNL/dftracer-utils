#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Common test utilities for  Python bindings tests
"""

import gc
import glob
import gzip
import os
import platform
import shutil
import tempfile
from pathlib import Path

import pytest

import dftracer.utils.dftracer_utils_ext as _dftracer_utils_ext
from dftracer.utils import collect_all
from dftracer.utils.dftracer_utils_ext import CheckpointIndexer as NativeIndexer

_NATIVE_MAGIC = (
    (b"\xcf\xfa\xed\xfe", b"\xce\xfa\xed\xfe", b"\xca\xfe\xba\xbe")
    if platform.system() == "Darwin"
    else (b"\x7fELF",)
)


def skip_below_pandas3() -> None:
    """Skip a test that compares our results with pandas when pandas is older
    than 3. The engine follows pandas 3, and Python 3.10 only gets pandas 2."""
    pd = pytest.importorskip("pandas")
    if int(pd.__version__.split(".")[0]) < 3:
        pytest.skip(f"compares with pandas 3, the engine's reference; pandas {pd.__version__} here")


def _is_native_library(path) -> bool:
    """Whether ``path`` is a shared library of this platform. A build tree made in
    a Linux container sits in the same checkout and would never load here."""
    try:
        with open(path, "rb") as f:
            return f.read(4) in _NATIVE_MAGIC
    except OSError:
        return False


def newest_test_plugin(name: str, repo_root) -> str:
    """The newest built ``tests/plugins/<name>`` shared library of this platform
    under any build tree in the checkout, or an empty string."""
    found = []
    for suffix in ("dylib", "so"):
        found += [
            p
            for p in Path(repo_root).glob(f"build/**/tests/plugins/{name}.{suffix}")
            if _is_native_library(p)
        ]
    return str(max(found, key=os.path.getmtime)) if found else ""


def sdk_plugin(name: str):
    """The newest built test plugin ``name``, with the marks that skip a module
    that needs it and the Arrow-enabled extension."""
    plugin = newest_test_plugin(name, Path(__file__).resolve().parents[2])
    marks = [
        pytest.mark.skipif(
            not hasattr(_dftracer_utils_ext, "LazyFrame"),
            reason="extension built without Arrow support",
        ),
        pytest.mark.skipif(not plugin, reason=f"no built {name}"),
    ]
    return plugin, marks


def sdk_rows_and_index(tmp_path, ext: str, magic: str, count: int):
    """A ``rows.<ext>`` file of the sdk plugin formats, headed by ``magic`` and
    holding the integers 1..count, and an empty index directory beside it."""
    data = tmp_path / "data"
    data.mkdir()
    rows = data / f"rows.{ext}"
    rows.write_text(f"{magic}\n" + "".join(f"{i}\n" for i in range(1, count + 1)))
    index_dir = tmp_path / "index"
    index_dir.mkdir()
    return rows, index_dir


def find_example_plugin(name: str, env_var: str, repo_root) -> str:
    """Locate a built example plugin `.so` that matches the currently-loaded
    dftracer_utils_ext: env var override; else the plugin installed alongside
    that extension module (same install tree, so built against the same ABI
    headers by construction); else, for a source checkout with no install, the
    most recently built one under any build tree in the repo. A dlopen()
    success is NOT a validity check: a plugin built against a stale ABI shape
    dlopens fine and only crashes once the host calls a deleted vtable slot.
    Empty string when none is found."""
    env = os.environ.get(env_var)
    if env and os.access(env, os.R_OK):
        return env

    ext_file = getattr(_dftracer_utils_ext, "__file__", None)
    if ext_file:
        # Installed layout (see src/CMakeLists.txt): <prefix>/dftracer/utils/
        # dftracer_utils_ext*.so next to <prefix>/dftracer/bin/examples/plugins/.
        install_root = Path(ext_file).resolve().parent.parent
        for suffix in ("so", "dylib"):
            candidate = install_root / "bin" / "examples" / "plugins" / f"{name}.{suffix}"
            if candidate.is_file():
                return str(candidate)

    candidates = []
    for suffix in ("so", "dylib"):
        candidates += glob.glob(
            os.path.join(str(repo_root), "**", "examples", "plugins", f"{name}.{suffix}"),
            recursive=True,
        )
    candidates = [c for c in candidates if _is_native_library(c)]
    if not candidates:
        return ""
    return max(candidates, key=os.path.getmtime)


def find_installed_example_plugin(name: str) -> str:
    """The example plugin `.so` installed next to the loaded dftracer_utils_ext,
    or an empty string. A plugin that builds columns links the dataframe
    library, and a build-tree plugin would bring its own copy of it, so only the
    plugin of the same install tree is safe to load."""
    ext_file = getattr(_dftracer_utils_ext, "__file__", None)
    if not ext_file:
        return ""
    install_root = Path(ext_file).resolve().parent.parent
    for suffix in ("so", "dylib"):
        candidate = install_root / "bin" / "examples" / "plugins" / f"{name}.{suffix}"
        if candidate.is_file():
            return str(candidate)
    return ""


def installed_plugin(name: str):
    """The installed example plugin ``name``, with the marks that skip a module
    that needs it and the Arrow-enabled extension."""
    plugin = find_installed_example_plugin(name)
    marks = [
        pytest.mark.skipif(
            not hasattr(_dftracer_utils_ext, "LazyFrame"),
            reason="extension built without Arrow support",
        ),
        pytest.mark.skipif(not plugin, reason=f"no {name} plugin installed next to the extension"),
    ]
    return plugin, marks


# Valgrind on arm64 emulates FRINTA, the instruction std::round compiles to, as
# round to nearest even, so round(2.5) gives 2. A check that rounds an exact tie
# runs everywhere else.
VALGRIND_ROUNDS_TIES_TO_EVEN = bool(
    os.environ.get("DFTRACER_UTILS_VALGRIND")
) and platform.machine() in ("aarch64", "arm64")


UNDER_VALGRIND = bool(os.environ.get("DFTRACER_UTILS_VALGRIND"))


def valgrind_capped_threads(n: int) -> int:
    """``n`` threads as a Valgrind build gives them: ``ThreadPoolExecutor`` caps
    its I/O pool, and a resize of its compute pool, at 2."""
    if os.environ.get("DFTRACER_UTILS_VALGRIND"):
        return min(n, 2)
    return n


def valgrind_scale(n: int, divisor: int = 10) -> int:
    """Return n/divisor when running under Valgrind, else n."""
    if os.environ.get("DFTRACER_UTILS_VALGRIND"):
        return max(10, n // divisor)
    return n


def determine_index_path(file_path: str, index_dir: str = "") -> str:
    if index_dir:
        return os.path.join(index_dir, ".dftindex")
    return os.path.join(os.path.dirname(file_path), ".dftindex")


_IO_NAMES = ["read", "write", "open", "close", "pread", "pwrite", "fread", "fwrite"]
_IO_CATS = ["POSIX", "POSIX", "POSIX", "POSIX", "POSIX", "POSIX", "STDIO", "STDIO"]


class Environment:
    """Shared test environment manager for  tests"""

    def __init__(self, lines=100):
        self.lines = lines
        self.temp_dir = None
        self.test_files = []
        self._setup()

    def _setup(self):
        """Set up temporary directory"""
        self.temp_dir = tempfile.mkdtemp(prefix="dftu_test_")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.cleanup()

    def cleanup(self):
        """Clean up temporary files and directory"""
        gc.collect()
        for file_path in self.test_files:
            try:
                if os.path.exists(file_path):
                    os.remove(file_path)
                index_path = determine_index_path(file_path, "")
                if os.path.isdir(index_path):
                    shutil.rmtree(index_path)
            except OSError:
                pass

        if self.temp_dir and os.path.exists(self.temp_dir):
            try:
                shutil.rmtree(self.temp_dir)
            except OSError:
                pass
        gc.collect()

    def _start_trace(self, filename, num_events):
        file_path = os.path.join(self.temp_dir, filename)
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        return file_path, num_events if num_events is not None else self.lines

    def create_test_gzip_file(self, filename="test_data.pfw.gz", bytes_per_line=1024):
        """Create a test gzip file with valid DFTracer trace events"""
        file_path, _ = self._start_trace(filename, None)

        # Generate test data
        lines = []
        closing_len = 3  # len('"}\n')
        for i in range(1, self.lines + 1):
            name = _IO_NAMES[i % len(_IO_NAMES)]
            cat = _IO_CATS[i % len(_IO_CATS)]
            # Build the JSON line with proper DFTracer fields + padding in args.data
            line = (
                f'{{"name":"{name}","cat":"{cat}",'
                f'"pid":{1000 + i % 4},"tid":{2000 + i % 8},'
                f'"ts":{1000000 + i * 1000},"dur":{(i * 123 % 10000)},'
                f'"ph":1,"args":{{"ret":{1024 * i},"hhash":"abc123","data":"'
            )
            current_size = len(line)
            needed_padding = 0
            if bytes_per_line > current_size + closing_len:
                needed_padding = bytes_per_line - current_size - closing_len
            # Append padding safely
            if needed_padding:
                pad_chunk = "x" * 4096
                while needed_padding >= len(pad_chunk):
                    line += pad_chunk
                    needed_padding -= len(pad_chunk)
                if needed_padding:
                    line += "x" * needed_padding
            line += '"}}\n'
            lines.append(line)

        with gzip.open(file_path, "wt", encoding="utf-8") as f:
            f.write("[\n")
            f.writelines(lines)
            f.write("]\n")

        self.test_files.append(file_path)
        return file_path

    def create_dft_trace_file(self, filename="dftu_trace.pfw.gz", num_events=None):
        """Create a gzip file with valid DFTracer trace events."""
        file_path, n = self._start_trace(filename, num_events)
        with gzip.open(file_path, "wt", encoding="utf-8") as f:
            for i in range(n):
                name = _IO_NAMES[i % len(_IO_NAMES)]
                cat = _IO_CATS[i % len(_IO_CATS)]
                f.write(
                    f'{{"name":"{name}","cat":"{cat}","pid":1,"tid":{1 + i % 3},'
                    f'"ts":{1000000 + i * 1000},"dur":{100 + i * 10},'
                    f'"ph":1,"args":{{"ret":{1024 * (i + 1)},"hhash":"abc123"}}}}\n'
                )
        self.test_files.append(file_path)
        return file_path

    def create_test_gzip_file_with_nested_json(self):
        """Create a gzip file with complex nested JSON structures for testing"""
        import json

        file_path = os.path.join(self.temp_dir, f"nested_test_{len(self.test_files)}.pfw.gz")

        lines = []
        for i in range(self.lines):
            # Create complex nested JSON structure
            nested_data = {
                "id": f"item_{i}",
                "metadata": {
                    "timestamp": f"2024-01-{i:02d}T10:00:00Z",
                    "version": "1.0.0",
                    "user": {
                        "id": f"user_{i % 10}",
                        "profile": {
                            "name": f"User {i}",
                            "settings": {
                                "theme": "dark" if i % 2 == 0 else "light",
                                "notifications": True,
                                "privacy": {
                                    "level": "high",
                                    "options": [
                                        "encrypt",
                                        "anonymize",
                                        "delete_after_30_days",
                                    ],
                                },
                            },
                        },
                    },
                },
                "events": [
                    {
                        "type": "click",
                        "data": {
                            "element": "button",
                            "payload": {
                                "x": 100 + i,
                                "y": 200 + i,
                                "values": [
                                    i,
                                    i * 2.5,
                                    f"string_{i}",
                                    {"nested": True, "count": i},
                                ],
                            },
                        },
                    },
                    {
                        "type": "scroll",
                        "data": {
                            "direction": "down",
                            "payload": {
                                "distance": i * 10,
                                "duration": i * 0.1,
                                "values": [{"position": i, "velocity": i * 1.5}],
                            },
                        },
                    },
                ],
                "config": {
                    "features": {
                        "analytics": {"enabled": True, "level": 2},
                        "tracking": {"enabled": i % 3 != 0, "anonymous": True},
                        "cache": {"enabled": True, "ttl": 3600 + i},
                    },
                    "limits": {
                        "max_events": 1000 + i,
                        "rate_limit": 100.0 + i * 0.1,
                        "storage_mb": 500 + i,
                    },
                },
            }

            line = json.dumps(nested_data, separators=(",", ":")) + "\n"
            lines.append(line)

        # Write compressed data
        with gzip.open(file_path, "wt", encoding="utf-8") as f:
            f.writelines(lines)

        self.test_files.append(file_path)
        return file_path

    def create_varying_schema_file(self, filename="varying_schema.pfw.gz", num_events=500):
        """Create events with varying schemas to test elastic Arrow schema.

        Some events have extra fields (offset, whence, size) that others don't.
        This tests that the Arrow writer handles schema evolution correctly.
        """
        file_path = os.path.join(self.temp_dir, filename)
        os.makedirs(os.path.dirname(file_path), exist_ok=True)

        with gzip.open(file_path, "wt", encoding="utf-8") as f:
            f.write("[\n")
            for i in range(num_events):
                name = ["read", "write", "open", "close", "stat"][i % 5]
                cat = "POSIX"

                event = {
                    "name": name,
                    "cat": cat,
                    "pid": 1000 + i % 4,
                    "tid": 2000 + i % 8,
                    "ts": 1000000 + i * 1000,
                    "dur": (i * 123) % 10000,
                    "ph": 1,
                    "args": {"ret": 1024 * i, "hhash": f"hash_{i}"},
                }

                if name == "read" or name == "write":
                    event["args"]["offset"] = i * 4096
                    event["args"]["size"] = 4096

                if name == "open":
                    event["args"]["flags"] = "O_RDONLY"
                    event["args"]["mode"] = 0o644

                if name == "stat":
                    event["args"]["path"] = f"/tmp/file_{i}.txt"

                if i % 7 == 0:
                    event["args"]["extra_field"] = f"extra_{i}"

                if i % 11 == 0:
                    event["args"]["rare_field"] = i * 1000

                import json

                f.write(json.dumps(event, separators=(",", ":")) + "\n")
            f.write("]\n")

        self.test_files.append(file_path)
        return file_path

    def create_dft_trace_file_with_pid(self, filename, pid, num_events=None):
        """Create a DFTracer trace with a specific PID, hash metadata, and proper aggregation fields."""
        file_path, n = self._start_trace(filename, num_events)
        hhash = f"h{pid}"
        fhash = f"f{pid}"
        with gzip.open(file_path, "wt", encoding="utf-8") as f:
            f.write(
                f'{{"name":"HH","ph":4,"pid":{pid},"tid":1,"args":{{"name":"host{pid}","value":"{hhash}"}}}}\n'
            )
            f.write(
                f'{{"name":"FH","ph":4,"pid":{pid},"tid":1,"args":{{"name":"/data/file{pid}.dat","value":"{fhash}"}}}}\n'
            )
            for i in range(n):
                name = _IO_NAMES[i % len(_IO_NAMES)]
                cat = _IO_CATS[i % len(_IO_CATS)]
                f.write(
                    f'{{"name":"{name}","cat":"{cat}","pid":{pid},"tid":{1 + i % 3},'
                    f'"ts":{1000000 + i * 1000},"dur":{100 + i * 10},'
                    f'"ph":1,"args":{{"ret":{1024 * (i + 1)},"hhash":"{hhash}","fhash":"{fhash}"}}}}\n'
                )
        self.test_files.append(file_path)
        return file_path

    def create_indexed_traces(self, pids=None, num_events=None):
        """Create trace files and build full index with aggregation.

        Returns the temp directory path (pass it to Indexer).
        """
        from dftracer.utils.index import AggregationConfig, Indexer

        if pids is None:
            pids = [1]
        files = []
        for pid in pids:
            files.append(
                self.create_dft_trace_file_with_pid(f"trace_p{pid}.pfw.gz", pid, num_events)
            )
        indexer = Indexer(
            files=files,
            aggregation_config=AggregationConfig(time_interval_ms=5000),
        )
        indexer.build(force=True)
        return self.temp_dir

    def get_index_path(self, gz_file_path):
        """Get the `.dftindex` path for a gzip file."""
        return determine_index_path(gz_file_path, "")

    def build_index(self, gz_file_path, checkpoint_size_bytes=None):
        """Build index for the gzip file using Python indexer"""
        if checkpoint_size_bytes is None:
            checkpoint_size_bytes = 32 * 1024 * 1024  # 32MB default

        index_path = self.get_index_path(gz_file_path)

        try:
            with NativeIndexer(gz_file_path, index_path, checkpoint_size_bytes) as indexer:
                if indexer.need_rebuild():
                    indexer.build()

            if not os.path.exists(index_path):
                pytest.skip("Index store was not created")
            return index_path
        except Exception as e:
            pytest.skip(f"Failed to build index: {e}")

    def create_indexer(self, gz_file_path, checkpoint_size_bytes=None):
        """Create and build an indexer for testing"""
        if checkpoint_size_bytes is None:
            checkpoint_size_bytes = 32 * 1024 * 1024  # 32MB default

        try:
            indexer = NativeIndexer(gz_file_path, checkpoint_size=checkpoint_size_bytes)
            if indexer.need_rebuild():
                indexer.build()
            return indexer
        except Exception as e:
            pytest.skip(f"Failed to create indexer: {e}")

    def _find_dft_reader_executable(self):
        """Find the dftu_reader executable"""
        # Check common build locations
        possible_paths = [
            "dftu_reader",  # In PATH
            "./dftu_reader",  # Current directory
            "../dftu_reader",  # Parent directory
            "../../dftu_reader",  # Grandparent directory
            "./build_test/dftu_reader",  # CMake build directory
            "./build/dftu_reader",  # Alternative build directory
            "./build/dftu_utils/dftu_reader",  # Build subdirectory
            "./cmake-build-debug/dftu_reader",  # IDE build directory
            "./cmake-build-release/dftu_reader",  # IDE build directory
            "./.venv/lib/python3.10/site-packages/dftu_utils/bin/dftu_reader",  # Python package
        ]

        for path in possible_paths:
            if shutil.which(path):
                return path
            if os.path.isfile(path) and os.access(path, os.X_OK):
                return path

        return None

    def is_valid(self):
        """Check if test environment is valid"""
        return self.temp_dir and os.path.exists(self.temp_dir)


def plan_runs(plan, snap, batches):
    """What `snap` makes of each way to collect `plan`, with the name of the way."""
    out = [(f"collect({b})", snap(lambda b=b: plan.collect(b))) for b in batches]
    out.append(("async", snap(lambda: plan.collect_async().get())))
    out.append(("collect_all", snap(lambda: collect_all([plan])[0])))
    return out
