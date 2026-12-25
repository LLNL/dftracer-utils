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
import pandas as pd
import pyarrow as pa
from dftracer.utils import DataFrame
from dftracer.utils import dftracer_utils_ext as ext
n, g = 300_000, 20_000
{keys}
v = [("x" * {length} + str(i)) if i < {long_rows} else "y" for i in range(n)]
t = pa.table({{"k": k, "v": pa.array(v, type=pa.string())}})
try:
    r = DataFrame.from_arrow(t).group_by("k", {specs}).to_pandas()
    if ext._group_by_spills():
        r = r.set_index("k").loc[pd.unique(t["k"].to_pandas())].reset_index()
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
# A result that went through disk is put in the order of the first rows, which
# a result in memory has to have by itself.
_LATE_GROUPS = """
import hashlib
import numpy as np
import pandas as pd
from dftracer.utils import DataFrame
from dftracer.utils import dftracer_utils_ext as ext
n = 2_000_000
rng = np.random.default_rng(3)
k = rng.integers(-(1 << 62), 1 << 62, n, dtype=np.int64)
k[:16384] = np.arange(16384, dtype=np.int64) % 8192
v = rng.random(n)
try:
    r = DataFrame({"k": k, "v": v}).group_by("k", "var:v", "std:v", "skew:v", "kurt:v")
    out = r.to_pandas()
    if ext._group_by_spills():
        out = out.set_index("k").loc[pd.unique(k)].reset_index()
    cells = np.round(out.iloc[:, 1:].to_numpy(dtype=np.float64), 6)
    print("OK", len(out), hashlib.sha1(cells.tobytes()).hexdigest())
except MemoryError as e:
    print("MemoryError", e)
"""


def _cap_like_12(cap, workers):
    """The cap that leaves data the room `cap` leaves it with 12 processors."""

    def room(cap, processors):
        # The heaps the engine expects, of the processors or of the workers.
        heaps = max(processors + 2, workers + 3)
        return cap - min(max(cap // 8, heaps * (320 << 10)), 64 << 20)

    want = room(cap, 12)
    here = os.cpu_count() or 1
    # Each step leaves at most an eighth of the distance.
    for _ in range(16):
        cap += want - room(cap, here)
    return cap


def _run(script, mib, threads, **more):
    env = dict(os.environ, DFTRACER_UTILS_THREADS=threads, **more)
    if mib:
        env["DFTRACER_UTILS_MEM_HARD_LIMIT"] = str(_cap_like_12(int(mib * (1 << 20)), int(threads)))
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


_LAZY_GROUPS = """
import hashlib
import numpy as np
from dftracer.utils import DataFrame
rng = np.random.default_rng(1)
r = np.arange({rows})
try:
    out = DataFrame({{{columns}}}).lazy().group_by("k", {aggs}).collect(8192)
    rows = sorted(zip(*(out[c].tolist() for c in ("k", "s", "z"))))
    print("OK", len(rows), hashlib.md5(repr(rows).encode()).hexdigest())
except MemoryError as e:
    print("MemoryError", str(e)[:80])
"""
_SPREAD = '"k": (r * 7919 + r // 5) % 60_000, "x": (r * 31 % 1001 - 500).astype(float)'
_LAZY_SHAPES = {
    "numbers": _LAZY_GROUPS.format(
        rows=200_000, columns=_SPREAD, aggs='"sum:x:s", "quantile:x:z::0.5"'
    ),
    "texts": _LAZY_GROUPS.format(
        rows=200_000,
        columns=_SPREAD + ', "t": [f"a text of row {i}" for i in r]',
        aggs='"sum:x:s", "first:t:z"',
    ),
    # Merges from disk may change the last digits of the std, so no check reads
    # it.
    "text_keys": _LAZY_GROUPS.format(
        rows=400_000,
        columns='"k": [f"some-longer-key-{i:07d}" for i in rng.integers(0, 100_000, len(r))], '
        '"a": rng.integers(0, 9, len(r)).astype(float), "b": rng.integers(0, 9, len(r))',
        aggs='"sum:a:s", "std:a:d", "max:b:m", "first:b:z", "count"',
    ),
}


# The groups do not fit under the cap, so they go to disk.
@pytest.mark.parametrize("threads", ["1", "8"])
@pytest.mark.parametrize(
    ("shape", "mib"),
    [
        ("numbers", 18),
        ("numbers", 24),
        ("texts", 32),
        ("texts", 40),
        ("text_keys", 34),
        ("text_keys", 42),
        ("text_keys", 48),
    ],
)
def test_a_lazy_group_by_past_the_hard_cap_gives_the_answer(shape, mib, threads):
    script = _LAZY_SHAPES[shape]
    assert _run(script, mib, threads) == _free(shape, script)


# An eager group-by: the rows without their order, the types and how many
# group-bys of the process went to disk.
_EAGER_GROUPS = """
import hashlib
import numpy as np
from dftracer.utils import DataFrame, col
from dftracer.utils import dftracer_utils_ext as ext
rng = np.random.default_rng(1)
r = np.arange({rows})
try:
    frame = DataFrame({{{columns}}})
    out = {call}
    names = list(out.column_names)
    rows = sorted(zip(*(out[c].to_list() for c in names)), key=repr)
    digest = hashlib.md5(repr(rows).encode()).hexdigest()
    print("OK", len(rows), digest, [str(out[c].dtype) for c in names], ext._group_by_spills())
except MemoryError as e:
    print("MemoryError", str(e)[:80])
"""
_EAGER_TEXTS = _SPREAD + ', "i": r % 13, "t": [f"a text of row {i}" for i in r]'
# Each shape with the least cap, in MiB, that must give the answer.
_EAGER_SHAPES = {
    "numbers": (
        24,
        _EAGER_GROUPS.format(
            rows=200_000,
            columns=_SPREAD,
            call='frame.group_by("k", "sum:x:s", "mean:x:m", "quantile:x:z::0.5")',
        ),
    ),
    "texts": (
        32,
        _EAGER_GROUPS.format(
            rows=200_000,
            columns=_EAGER_TEXTS,
            call='frame.group_by("k", "sum:x:s", "first:t:z", "last:t:y")',
        ),
    ),
    "text_keys": (
        48,
        _EAGER_GROUPS.format(
            rows=400_000,
            columns='"k": [f"some-longer-key-{i:07d}" for i in rng.integers(0, 100_000, len(r))], '
            '"a": rng.integers(0, 9, len(r)).astype(float), "b": rng.integers(0, 9, len(r))',
            call='frame.group_by("k", "sum:a:s", "max:b:m", "first:b:z", "count")',
        ),
    ),
    "two_keys": (
        32,
        _EAGER_GROUPS.format(
            rows=200_000,
            columns=_EAGER_TEXTS,
            call='frame.group_by("k", "i", "sum:x:s", "min:x:m", "count")',
        ),
    ),
    "sorted": (
        24,
        _EAGER_GROUPS.format(
            rows=200_000, columns=_SPREAD, call='frame.group_by("k").agg("sum:x:s", "mean:x:m")'
        ),
    ),
    "expressions": (
        32,
        _EAGER_GROUPS.format(
            rows=200_000,
            columns=_EAGER_TEXTS,
            call='frame.group_by("k").agg((col("x") * 2).sum().alias("s"), '
            '(col("x") + col("i")).max().alias("m"), col("t").first().alias("z"))',
        ),
    ),
    "sets": (
        32,
        _EAGER_GROUPS.format(
            rows=200_000, columns=_EAGER_TEXTS, call='frame.group_by("k", "set_union:t:u")'
        ),
    ),
    # Cells that take several times their bytes once they leave the fold.
    "many_sums": (
        24,
        _EAGER_GROUPS.format(
            rows=600_000,
            columns='"k": (r * 7919 + r // 5) % 150_000, '
            '**{f"v{i}": (r * (31 + i) % 1001).astype(float) for i in range(12)}',
            call='frame.group_by("k", *(f"sum:v{i}:s{i}" for i in range(12)))',
        ),
    ),
}


# In memory each of these needs over 64 MiB.
@pytest.mark.parametrize("threads", ["1", "8"])
@pytest.mark.parametrize(
    ("shape", "mib"),
    [(shape, mib) for shape in sorted(_EAGER_SHAPES) for mib in (20, 24, 32, 48, 64)],
)
def test_an_eager_group_by_past_the_hard_cap_gives_the_answer(shape, mib, threads):
    least, script = _EAGER_SHAPES[shape]
    free, unspilled = _free(shape + " eager", script).rsplit(" ", 1)
    assert unspilled == "0"
    last = _run(script, mib, threads)
    if mib < least and last.startswith("MemoryError"):
        return
    got, spills = last.rsplit(" ", 1)
    assert got == free
    if shape != "sorted" or mib < 64:
        assert spills == "1"


# Each row is a piece of the result, so the lists that join them are large.
_MANY_PIECES = """
import numpy as np
from dftracer.utils import DataFrame, col
frame = DataFrame({f"c{i}": np.arange(60_000) for i in range(8)})
try:
    out = frame.lazy().filter(col("c0") >= 0).collect(1)
    print("OK", len(out), int(out["c7"].sum()))
except MemoryError as e:
    print("MemoryError", str(e)[:80])
"""


@pytest.mark.parametrize("threads", ["1", "8"])
@pytest.mark.parametrize("mib", [160, 200, 240, 320])
def test_the_join_of_many_pieces_gives_the_answer_or_memory_error(mib, threads):
    last = _run(_MANY_PIECES, mib, threads)
    assert last == _free("many_pieces", _MANY_PIECES) or (
        mib < 320 and last.startswith("MemoryError")
    ), last


# A column made of Python values, which the engine copies.
_IMPORT = """
import datetime, decimal
import numpy as np
from dftracer.utils import DataFrame
n = 200_000
r = range(n)
values = {values}
try:
    column = DataFrame({{"x": values}})["x"]
    print("OK", len(column), column.dtype, column.null_count)
except MemoryError as e:
    print("MemoryError", str(e)[:80])
"""
_IMPORT_VALUES = {
    "text": '[f"a longer text of row {i:09d}" for i in r]',
    "bytes": '[b"a longer text of row %09d" % i for i in r]',
    # Past what the engine keeps back on a machine with many processors.
    "long_text": '["a text of many letters" * 4] * 3 * n',
    "object": 'np.array([f"a longer text of row {i:09d}" for i in r], dtype=object)',
    "ints": "[i * 1_000_003 for i in r]",
    "floats": "[None if i % 7 == 0 else i / 7 for i in r]",
    "decimals": "[decimal.Decimal(i) / 8 for i in r]",
    "dates": "[datetime.date.fromordinal(700_000 + i % 9999) for i in r]",
    "nulls": "[None] * n",
    "lists": "[[i, i + 1] for i in r]",
    "structs": '[{"a": i, "b": str(i)} for i in r]',
}


@pytest.mark.parametrize(
    ("values", "mib"),
    [
        (v, m)
        for v in sorted(_IMPORT_VALUES)
        for m in ((64, 96) if v == "long_text" else (6, 8, 10, 14))
    ],
)
def test_an_import_of_values_gives_the_column_or_memory_error(values, mib):
    script = _IMPORT.format(values=_IMPORT_VALUES[values])
    last = _run(script, mib, "1")
    assert last == _free("import " + values, script) or last.startswith("MemoryError"), last


# A cast after the build, and the kinds whose build holds more than one copy.
_FROM_LIST = """
import decimal
from dftracer.utils import Series
n = {rows}
r = range(n)
values = {values}
try:
    column = Series.from_list(values{dtype})
    print("OK", len(column), column.dtype, column.null_count, column[n - 1])
except MemoryError as e:
    print("MemoryError", str(e)[:80])
"""
_FLOATS = "[None if i % 7 == 0 else i / 7 for i in r]"
_FROM_LIST_KINDS = {
    "bools": ("[None if i % 7 == 0 else i % 3 == 0 for i in r]", ""),
    "null_ints": ("[None] * n", ", 'int64'"),
    "int32": ("list(r)", ", 'int32'"),
    "float16": (_FLOATS, ", 'float16'"),
    "bool_of_floats": (_FLOATS, ", 'bool'"),
    "int8_of_bools": ("[i % 3 == 0 for i in r]", ", 'int8'"),
    "text_of_ints": ("list(r)", ", 'string'"),
    "text_of_floats": (_FLOATS, ", 'string'"),
    "text_of_bools": ("[i % 3 == 0 for i in r]", ", 'string'"),
    "ints_of_text": ("[str(i) for i in r]", ", 'int32'"),
    "text_of_bytes": ("[b'%d' % i for i in r]", ", 'string'"),
    "float_of_decimals": ("[decimal.Decimal(i) / 8 for i in r]", ", 'float64'"),
}


def _from_list(kind, rows):
    values, dtype = _FROM_LIST_KINDS[kind]
    return _FROM_LIST.format(values=values, dtype=dtype, rows=rows)


@pytest.mark.parametrize("kind", sorted(_FROM_LIST_KINDS))
def test_a_typed_list_under_any_cap_gives_the_column_or_memory_error(kind):
    script = _from_list(kind, 200_000)
    want = _free("from_list " + kind, script)
    for mib in (5, 6, 8, 10, 14, 20, 28, 40):
        last = _run(script, mib, "1")
        assert last == want or (mib < 40 and last.startswith("MemoryError")), (mib, last)


# Each build holds about two thirds of what its cap leaves to data.
@pytest.mark.parametrize(
    ("values", "dtype", "rows", "mib"),
    [
        ("[None] * n", "", 5_000_000, 64),
        ("[i % 3 == 0 for i in r]", "", 5_000_000, 10),
        ("list(r)", ", 'int32'", 1_000_000, 32),
        ("[[i, i + 1] for i in r]", "", 400_000, 32),
        ('[{"a": i} for i in r]', "", 400_000, 18),
        ('[""] * n', ", 'binary'", 4_000_000, 40),
    ],
    ids=["nulls", "bools", "int32", "lists", "structs", "bytes_of_text"],
)
def test_a_list_whose_build_fits_under_the_cap_is_imported(values, dtype, rows, mib):
    script = _FROM_LIST.format(values=values, dtype=dtype, rows=rows)
    assert _run(script, mib, "1") == _free("fits " + values + dtype, script)


def test_the_system_heap_takes_no_more_than_the_values_of_a_list():
    # The values and their copy take 104 MiB of the 112 that data may have.
    script = _FROM_LIST.format(values="[1] * n", dtype="", rows=6_800_000)
    last = _run(script, 128, "1", DFTRACER_UTILS_MEMORY_BACKEND="system")
    assert last.startswith("OK")


_NO_CAST = """
from dftracer.utils import Series
values = [""] * 4_000_000
try:
    Series.from_list(values, "date32")
except (MemoryError, TypeError) as e:
    print(type(e).__name__, str(e)[:80])
"""


def test_a_cast_that_does_not_exist_is_a_type_error_under_a_cap():
    last = _run(_NO_CAST, 40, "1")
    assert last == _run(_NO_CAST, 0, "1")
    assert last.startswith("TypeError")


# The frame leaves the plan that reads it little more than the engine keeps back.
_BESIDE_A_FRAME = """
from dftracer.utils import DataFrame, col
n = 400_000
try:
    frame = DataFrame({"k": [f"some-longer-key-{i:07d}" for i in range(n)]})
    found = frame.lazy().filter(col("k") == "some-longer-key-0000007").collect()
    print("OK", found["k"].to_list())
except MemoryError as e:
    print("MemoryError", str(e)[:80])
"""


@pytest.mark.parametrize("threads", ["1", "8"])
def test_a_lazy_plan_beside_a_large_frame_gives_the_answer_or_memory_error(threads):
    want = _free("beside", _BESIDE_A_FRAME)
    for mib in (16, 16.4, 16.6, 16.8, 17, 17.4, 40):
        last = _run(_BESIDE_A_FRAME, mib, threads)
        assert last == want or (mib < 40 and last.startswith("MemoryError")), (mib, last)
