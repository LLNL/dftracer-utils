# SPDX-License-Identifier: MIT
"""A plan finds the type of a column op from the op's name, not by running it.

A column op that a user or a plugin registered is never run to learn its type:
its column is typed when the plan runs. A built-in op has its type from a rule
that costs the same for any argument and any row count, and a type check never
logs. A frame of no row, after a column op that works row by row, keeps its
columns and their types in every way a plan runs.

==========================  ==========================================================
what                        test
==========================  ==========================================================
a user op is not run        test_a_user_op_is_not_run_to_type_its_column
a user op that lifts        test_a_user_op_that_gives_no_column_over_no_row_keeps_its_own_type
cost of an argument         test_the_type_of_a_column_op_costs_the_same_for_any_argument
no log at build             test_a_type_check_logs_nothing
no row after a column op    test_no_row_after_a_column_op_gives_what_the_eager_frame_gives
no row after a binary op    test_no_row_after_a_binary_op_gives_what_the_eager_frame_gives
no row, an all-null column  test_head_zero_after_a_column_op_keeps_every_column_of_a_frame_with_a_null_column
a zone that is not there    test_a_time_zone_that_does_not_exist_gives_no_timestamp_in_that_zone
zone names are not kept     test_a_type_check_of_a_time_zone_that_does_not_exist_keeps_no_memory
a zone that is there        test_a_time_zone_that_exists_is_typed_as_the_eager_frame_types_it
==========================  ==========================================================

The no-row tests read each plan at batch 0, 1 and 4096, with collect_async,
collect_all and stream; the stream is read with its columns and types.
"""

import ctypes
import os
import time
from pathlib import Path

import pytest

import dftracer.utils.dftracer_utils_ext as _ext_module
from dftracer.utils import DataFrame, col, collect_all

from .test_column_op_types import (
    BINARY,
    COLUMN_OPS,
    OVER_OPEN,
    VALUES,
    _eager,
    _frame,
    _open,
    _pair,
)
from .test_empty_keyless import _typed_runs
from .test_owned_arguments import _agree, _snap_frame

_INT64 = 5
_FLOAT64 = 11


def _library():
    root = Path(_ext_module.__file__).resolve().parent.parent / "lib"
    found = [
        p
        for p in sorted(root.glob("libdftracer_utils_dataframe*"))
        if p.suffix in (".dylib", ".so")
    ]
    if not found:
        pytest.skip("no dataframe library next to the extension")
    return ctypes.CDLL(str(found[0]))


class _Desc(ctypes.Structure):
    _fields_ = [("name", ctypes.c_char_p), ("sig", ctypes.c_int64), ("fn", ctypes.c_void_p)]


_FN = ctypes.CFUNCTYPE(ctypes.c_void_p, ctypes.c_void_p)


def _bind(lib, name, ret, *args):
    fn = getattr(lib, name)
    fn.argtypes = args
    fn.restype = ret
    return fn


class _Registered:
    """A user op over one column: `body(rows, handle)` gives its result handle."""

    def __init__(self, name, body):
        self.lib = _library()
        self.name = name
        self.calls = []
        length = _bind(self.lib, "dftu_series_length", ctypes.c_int64, ctypes.c_void_p)
        find = _bind(self.lib, "dftu_op_find", ctypes.POINTER(_Desc), ctypes.c_char_p)

        @_FN
        def run(handle):
            rows = length(handle)
            self.calls.append(rows)
            return body(self.lib, rows, handle)

        self._run = run
        sig = find(b"dftu.series.negate").contents.sig
        self._desc = _Desc(name.encode(), sig, ctypes.cast(run, ctypes.c_void_p))
        register = _bind(self.lib, "dftu_op_register", ctypes.c_int, ctypes.POINTER(_Desc))
        assert register(ctypes.byref(self._desc)) == 0
        self._unregister = _bind(self.lib, "dftu_op_unregister", ctypes.c_int, ctypes.c_char_p)

    def close(self):
        assert self._unregister(self.name.encode()) == 0


@pytest.fixture
def counting_op():
    def share_it(lib, rows, handle):
        return _bind(lib, "dftu_series_share", ctypes.c_void_p, ctypes.c_void_p)(handle)

    op = _Registered("review.counting_op", share_it)
    yield op
    op.close()


@pytest.fixture
def lifting_op():
    def lift(lib, rows, handle):
        if rows == 0:
            return None
        return _bind(lib, "dftu_series_cast", ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int32)(
            handle, _FLOAT64
        )

    op = _Registered("review.lifting_op", lift)
    yield op
    op.close()


def test_a_user_op_is_not_run_to_type_its_column(counting_op):
    plan = DataFrame({"x": [1, 2, 3]}).lazy()._column_op("x", counting_op.name)
    again = plan._column_op("x", "dftu.series.abs")
    for step in (plan, again):
        assert step.columns == ["x"]
        step.schema  # noqa: B018
        step.dtypes  # noqa: B018
        step.output_schema()
    assert counting_op.calls == []
    reads = {
        "collect(0)": lambda: plan.collect(0),
        "collect(1)": lambda: plan.collect(1),
        "collect(4096)": lambda: plan.collect(4096),
        "async": lambda: plan.collect_async().get(),
        "collect_all": lambda: collect_all([plan])[0],
        "stream(1)": lambda: list(plan.stream(1)),
        "stream(4096)": lambda: list(plan.stream(4096)),
    }
    for how, read in reads.items():
        counting_op.calls.clear()
        read()
        assert counting_op.calls == [3], (how, counting_op.calls)


def test_a_user_op_that_gives_no_column_over_no_row_keeps_its_own_type(lifting_op):
    """The op turns Int64 into Float64 and gives nothing over no row: the plan
    does not call it Int64 before it runs."""
    frame = DataFrame({"x": [1, 2, 3]})
    plan = frame.lazy()._column_op("x", lifting_op.name)
    assert plan.output_schema()[0][1] != _INT64
    assert lifting_op.calls == []
    for batch in (0, 1, 4096):
        got = plan.collect(batch)
        assert [str(t) for t in got.dtypes] == ["DType.FLOAT64"] or got.dtypes[0].value == _FLOAT64
        assert got.to_dicts() == [{"x": 1.0}, {"x": 2.0}, {"x": 3.0}]


def _build_seconds(make):
    best = float("inf")
    for _ in range(9):
        start = time.perf_counter()
        plan = make()
        plan.output_schema()
        best = min(best, time.perf_counter() - start)
    return best


@pytest.mark.serial
@pytest.mark.skipif(
    bool(os.environ.get("DFTRACER_UTILS_VALGRIND")), reason="timings under Valgrind say nothing"
)
def test_the_type_of_a_column_op_costs_the_same_for_any_argument():
    """Building a plan, and reading its types, costs the same for a pattern of
    one word and for one of 250, for 16 bins and for a million."""
    base = DataFrame({"x": ["a"]}).lazy()
    ints = DataFrame({"x": [1, 2, 3]}).lazy()

    def extract(words):
        pattern = "(" + "|".join(f"item{i:03d}" for i in range(words)) + ")"
        return lambda: base.with_column("m", col("x").str.extract(pattern, 1))

    def bins(count):
        return lambda: ints._column_op("x", "dftu.series.qcut", a=count)

    for small, big in ((extract(1), extract(250)), (bins(16), bins(1_000_000))):
        low = _build_seconds(small)
        high = _build_seconds(big)
        assert high <= 5 * low + 0.0005, (low, high)


def test_a_type_check_logs_nothing(capfd):
    """A column op that refuses its type, or a pattern that does not parse, is
    typed without a log line; the error comes when the plan runs, from the op."""
    texts = DataFrame({"x": ["a", "b"]}).lazy()
    capfd.readouterr()
    plans = {
        "rolling_mean over text": texts.with_column("m", col("x").rolling_mean(2)),
        "an invalid pattern": texts.with_column("m", col("x").str.extract("(", 1)),
    }
    for plan in plans.values():
        plan.columns  # noqa: B018
        plan.dtypes  # noqa: B018
        plan.output_schema()
    assert capfd.readouterr().err == ""
    for name, plan in plans.items():
        with pytest.raises(Exception) as raised:  # noqa: PT011
            plan.collect(1)
        assert raised.value.args, name
    assert capfd.readouterr().err.count("ERROR") <= len(plans)


@pytest.mark.parametrize("name", _open(COLUMN_OPS, OVER_OPEN))
def test_no_row_after_a_column_op_gives_what_the_eager_frame_gives(name):
    make = COLUMN_OPS[name]
    for kind in VALUES:
        eager = _eager(kind, make)
        if eager is None:
            continue
        want = _snap_frame(lambda eager=eager: eager.head(0))
        plan = _frame(kind).lazy().with_column("m", make(col("x"))).head(0)
        for how, got in _typed_runs(plan):
            assert _agree(got, want), (kind, how, got, want)


NULL_FRAMES = {
    "text": lambda: DataFrame({"i": [3, 0, 2], "n": [None, None, None]}),
    "text and float": lambda: DataFrame(
        {"i": [3, 0, 2], "n": [None, None, None], "f": [1.5, 2.5, 3.5]}
    ),
    "cast int": lambda: DataFrame({"i": [3, 0, 2], "n": [None, None, None]}).cast({"n": "int64"}),
    "some null": lambda: DataFrame({"i": [3, 0, 2], "n": ["a", None, None]}),
    "no null": lambda: DataFrame({"i": [3, 0, 2], "f": [1.5, 2.5, 3.5]}),
}
NULL_STEPS = {
    "floordiv": lambda: col("i") // 2,
    "mod": lambda: col("i") % 2,
    "cumsum": lambda: col("i").cum_sum(),
    "shift": lambda: col("i").shift(1),
    "add": lambda: col("i") + 1,
}


@pytest.mark.parametrize("step", sorted(NULL_STEPS))
@pytest.mark.parametrize("frame", sorted(NULL_FRAMES))
def test_head_zero_after_a_column_op_keeps_every_column_of_a_frame_with_a_null_column(frame, step):
    want = _snap_frame(lambda: NULL_FRAMES[frame]().with_column("z", NULL_STEPS[step]()).head(0))
    assert want[0] == "ok", want
    plan = NULL_FRAMES[frame]().lazy().with_column("z", NULL_STEPS[step]()).head(0)
    for how, got in _typed_runs(plan):
        assert got[0] == "ok", (how, got)
        assert _agree(got, want), (how, got, want)


@pytest.mark.parametrize("name", sorted(BINARY))
def test_no_row_after_a_binary_op_gives_what_the_eager_frame_gives(name):
    for left in VALUES:
        for right in VALUES:
            frame = _pair(left, right)
            try:
                eager = frame.with_column("m", BINARY[name](col("x"), col("y")))
            except Exception:  # noqa: BLE001
                continue
            want = _snap_frame(lambda eager=eager: eager.head(0))
            plan = frame.lazy().with_column("m", BINARY[name](col("x"), col("y"))).head(0)
            for how, got in _typed_runs(plan):
                assert _agree(got, want), (left, right, how, got, want)


ZONE_STEPS = ("dftu.series.with_timezone", "dftu.series.tz_localize")
BAD_ZONES = ["No/SuchZone", "x" * 300, "../etc/passwd", "a//b", "Z" * 64]


def _zone_frame():
    import datetime

    return DataFrame({"t": [datetime.datetime(2024, 1, d) for d in (1, 2, 3)]})


def _zone_plan(op, zone):
    return _zone_frame().lazy()._column_op("t", op, text=zone)


@pytest.mark.parametrize("op", ZONE_STEPS)
@pytest.mark.parametrize("zone", BAD_ZONES)
def test_a_time_zone_that_does_not_exist_gives_no_timestamp_in_that_zone(op, zone):
    """The type check of a zone that the op refuses names no zone, and a plan
    over no row never gives a Timestamp in it."""
    plan = _zone_plan(op, zone)
    assert [f[3] for f in plan.output_schema()] == [""]
    for batch in (0, 1, 4096):
        with pytest.raises(Exception):  # noqa: B017, PT011
            plan.collect(batch)
        try:
            got = plan.head(0).collect(batch)
        except Exception:  # noqa: BLE001
            continue
        assert all(f[3] == "" for f in got.lazy().output_schema()), batch


@pytest.mark.serial
def test_a_type_check_of_a_time_zone_that_does_not_exist_keeps_no_memory():
    """40 names of a megabyte each, read by a type check, are not kept: the
    table of zone names holds only a zone that exists."""
    import subprocess
    import sys

    code = (
        "import datetime, resource, sys\n"
        "from dftracer.utils import DataFrame\n"
        "d = DataFrame({'t': [datetime.datetime(2024, 1, 1)]})\n"
        "def peak(): return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss\n"
        "base = peak()\n"
        "for i in range(40):\n"
        "    p = d.lazy()._column_op('t', 'dftu.series.with_timezone', text=f'{i:02}' + 'X' * 1000000)\n"
        "    p.output_schema()\n"
        "scale = 1 if sys.platform == 'darwin' else 1024\n"
        "print((peak() - base) * scale)\n"
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
    )
    grown = int(done.stdout.strip().splitlines()[-1])
    assert grown < 20_000_000, grown


ZONE_EXPRS = {
    "replace_time_zone": lambda e, zone: e.dt.replace_time_zone(zone),
    "tz_localize": lambda e, zone: e.dt.tz_localize(zone),
    "convert_time_zone": lambda e, zone: e.dt.convert_time_zone(zone),
    "tz_convert": lambda e, zone: e.dt.tz_convert(zone),
}


@pytest.mark.parametrize("op", sorted(ZONE_EXPRS))
@pytest.mark.parametrize("zone", ["UTC", "+05:30", "Etc/GMT+5"])
def test_a_time_zone_that_exists_is_typed_as_the_eager_frame_types_it(op, zone):
    make = ZONE_EXPRS[op]
    try:
        eager = _zone_frame().with_column("u", make(col("t"), zone))
    except Exception:  # noqa: BLE001
        pytest.skip("the eager frame refuses this zone")
    want = _snap_frame(lambda: eager.head(0))
    plan = _zone_frame().lazy().with_column("u", make(col("t"), zone))
    assert plan.output_schema()[-1] == eager.lazy().output_schema()[-1]
    for how, got in _typed_runs(plan.head(0)):
        assert _agree(got, want), (how, got, want)
