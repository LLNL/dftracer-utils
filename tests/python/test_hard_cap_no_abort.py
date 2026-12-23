# SPDX-License-Identifier: MIT
"""Under a tight hard memory limit a run ends with its result or a MemoryError.

Each case runs in a process of its own with DFTRACER_UTILS_MEM_HARD_LIMIT set.
A block the engine cannot refuse, such as the chunk list of a lazy collect or
the 16-byte views of a text column read from Arrow, must not end the process.
"""

import os
import subprocess
import sys

import pytest

_STREAM = """
import numpy as np
from dftracer.utils import DataFrame
rng = np.random.default_rng(7)
n = 999_423
f = DataFrame({"k": rng.integers(0, 10000, n, dtype=np.int64), "v": rng.random(n)})
try:
    r = f.lazy().group_by("k", "sum:v", "mean:v").collect(4096)
    print("OK", len(r))
except MemoryError as e:
    print("MemoryError", e)
"""

_ARROW_TEXT = """
import numpy as np
import pyarrow as pa
from dftracer.utils import DataFrame
n, g = 1_200_000, 17_000
keys = [f"k{i:012d}" for i in range(g)]
t = pa.table({"k": pa.array([keys[i % g] for i in range(n)], type=pa.string()),
              "iv": pa.array(np.ones(n, dtype=np.int64))})
try:
    r = DataFrame.from_arrow(t).group_by("k", "sum:iv")
    print("OK", len(r))
except MemoryError as e:
    print("MemoryError", e)
"""

# The keys as views: a route's probe of the first rows must be admitted before
# it folds them.
_ARROW_VIEW = _ARROW_TEXT.replace("type=pa.string()", "type=pa.string_view()")


@pytest.mark.parametrize(
    "script,mib",
    [
        (_STREAM, 32),
        (_STREAM, 34),
        (_ARROW_TEXT, 16),
        (_ARROW_TEXT, 24),
        (_ARROW_VIEW, 4),
    ],
    ids=["stream-32", "stream-34", "arrow-text-16", "arrow-text-24", "arrow-view-4"],
)
@pytest.mark.parametrize("threads", ["1", "8"])
def test_a_tight_hard_cap_gives_a_result_or_memory_error(script, mib, threads):
    pytest.importorskip("pyarrow")
    env = dict(
        os.environ,
        DFTRACER_UTILS_MEM_HARD_LIMIT=str(mib << 20),
        DFTRACER_UTILS_THREADS=threads,
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", script],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    assert "out of memory allocating" not in done.stderr
    last = done.stdout.strip().splitlines()[-1]
    assert last.startswith(("OK", "MemoryError")), last


# Long values in the first rows, which a route's probe of those rows would
# copy if it folded them: integer keys with first and last, and text keys,
# flat or as views, with distinct and set_union.
_LONG_VALUES = """
import hashlib
import pyarrow as pa
from dftracer.utils import DataFrame
n, g = 300_000, 20_000
{keys}
v = [("x" * {length} + str(i)) if i < {long_rows} else "y" for i in range(n)]
t = pa.table({{"k": k, "v": pa.array(v, type=pa.string())}})
try:
    r = DataFrame.from_arrow(t).group_by("k", {specs}).to_pandas()
    print("OK", len(r), hashlib.sha1(r.to_csv().encode()).hexdigest())
except MemoryError as e:
    print("MemoryError", e)
"""
_INT_KEYS = "k = pa.array([i * 7919 % 1_000_003 for i in range(n)], type=pa.int64())"
_TEXT_KEYS = 'k = pa.array([f"k{{i % g:012d}}" for i in range(n)], type=pa.{kind}())'
_PROBE_SHAPES = {
    "int-first-last": _LONG_VALUES.format(
        keys=_INT_KEYS, length=65536, long_rows=512, specs='"first:v", "last:v"'
    ),
    "text-set-union": _LONG_VALUES.format(
        keys=_TEXT_KEYS.format(kind="string"),
        length=65536,
        long_rows=512,
        specs='"distinct:v", "set_union:v"',
    ),
    "view-set-union": _LONG_VALUES.format(
        keys=_TEXT_KEYS.format(kind="string_view"),
        length=1024,
        long_rows=16384,
        specs='"distinct:v", "set_union:v"',
    ),
}

# A keyed variance, skew or kurtosis whose first rows show few keys and whose
# later rows are all new keys, so the groups grow late.
_LATE_GROUPS = """
import hashlib
import numpy as np
from dftracer.utils import DataFrame
n = 2_000_000
rng = np.random.default_rng(3)
k = rng.integers(-(1 << 62), 1 << 62, n, dtype=np.int64)
k[:16384] = np.arange(16384, dtype=np.int64) % 8192
v = rng.random(n)
try:
    r = DataFrame({"k": k, "v": v}).group_by("k", "var:v", "std:v", "skew:v", "kurt:v")
    out = r.to_pandas()
    cells = np.round(out.iloc[:, 1:].to_numpy(dtype=np.float64), 6)
    print("OK", len(out), hashlib.sha1(cells.tobytes()).hexdigest())
except MemoryError as e:
    print("MemoryError", e)
"""


def _run(script, mib, threads):
    env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
    if mib:
        env["DFTRACER_UTILS_MEM_HARD_LIMIT"] = str(mib << 20)
    else:
        env.pop("DFTRACER_UTILS_MEM_HARD_LIMIT", None)
    done = subprocess.run(
        [sys.executable, "-I", "-c", script],
        capture_output=True,
        text=True,
        timeout=900,
        env=env,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    assert "out of memory allocating" not in done.stderr
    return done.stdout.strip().splitlines()[-1]


_FREE: dict[str, str] = {}


def _free(name, script):
    if name not in _FREE:
        _FREE[name] = _run(script, 0, "8")
        assert _FREE[name].startswith("OK"), _FREE[name]
    return _FREE[name]


@pytest.mark.parametrize("mib", [4, 16, 32, 48, 64])
@pytest.mark.parametrize("threads", ["1", "8"])
@pytest.mark.parametrize("shape", sorted(_PROBE_SHAPES))
def test_a_route_probe_of_long_values_gives_the_result_or_memory_error(shape, threads, mib):
    pytest.importorskip("pyarrow")
    script = _PROBE_SHAPES[shape]
    last = _run(script, mib, threads)
    assert last == _free(shape, script) or last.startswith("MemoryError"), last


@pytest.mark.parametrize("mib", [576, 640, 704])
@pytest.mark.parametrize("threads", ["1", "8"])
def test_groups_that_grow_late_give_the_result_or_memory_error(threads, mib):
    last = _run(_LATE_GROUPS, mib, threads)
    assert last == _free("late", _LATE_GROUPS) or last.startswith("MemoryError"), last
