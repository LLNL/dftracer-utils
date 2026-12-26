# SPDX-License-Identifier: MIT
"""A stream whose iterator is dropped or cancelled stops its plan soon, whatever
the plan waits for then, and leaves no task behind."""

import subprocess
import sys
import threading
import time

import pytest

np = pytest.importorskip("numpy")

import dftracer.utils as dft  # noqa: E402
from dftracer.utils import DataFrame, col  # noqa: E402
from dftracer.utils import dftracer_utils_ext as _ext  # noqa: E402

from .common import valgrind_scale  # noqa: E402

BATCH = 64
BATCHES = 4000
REPEATS = valgrind_scale(200, 5)
LIMIT_S = 60


class _Source:
    """A plan that counts the batches it reads. A run stops before batch
    ``hold_at`` until ``go`` is set, so a drop always comes before its end."""

    def __init__(self, hold_at):
        self.read = 0
        self.go = threading.Event()

        @dft.udf(batch=True, returns=np.int64)
        def counted(x):
            self.read += 1
            if self.read >= hold_at:
                self.go.wait(LIMIT_S)
            return x

        frame = DataFrame({"x": np.arange(BATCH * BATCHES, dtype=np.int64)})
        self.plan = frame.lazy().with_columns(r=counted(col("x")))

    def rewind(self):
        self.read = 0
        self.go.clear()


def _wait_until(reached, what):
    end = time.monotonic() + LIMIT_S
    while not reached():
        assert time.monotonic() < end, what
        time.sleep(0.0005)


def _wait_idle():
    runtime = dft.runtime.get_default_runtime()

    def idle():
        progress = runtime.get_progress()
        return progress["running"] == 0 and progress["queued"] == 0

    _wait_until(idle, "a task of a dropped stream still runs")


@pytest.fixture(autouse=True)
def _scope():
    with dft.udf.scope():
        yield


@pytest.mark.parametrize("pulls", [0, 1, 20])
def test_a_stream_dropped_early_does_not_read_the_rest(pulls):
    source = _Source(hold_at=pulls + 10)
    for _ in range(REPEATS):
        source.rewind()
        stream = source.plan.stream(BATCH)
        for _ in range(pulls):
            next(stream)
        del stream
        source.go.set()
        _wait_idle()
        assert source.read < BATCHES // 2


def test_a_cancelled_stream_ends_and_does_not_read_the_rest():
    source = _Source(hold_at=10)
    for _ in range(REPEATS):
        source.rewind()
        stream = _ext.LazyFrame.stream(source.plan, BATCH)
        next(stream)
        stream.cancel()
        source.go.set()
        assert len(list(stream)) < BATCHES // 2
        _wait_idle()
        assert source.read < BATCHES // 2


@pytest.mark.parametrize(
    "step",
    [
        lambda plan: plan.filter(col("r") < 0),
        lambda plan: plan.sort_by("r"),
        lambda plan: plan.group_by("r").agg({"x": "sum"}),
        lambda plan: plan.tail(5),
    ],
    ids=["filter", "sort", "group_by", "tail"],
)
def test_a_dropped_stream_that_yields_nothing_yet_stops(step):
    source = _Source(hold_at=10)
    plan = step(source.plan)
    for _ in range(REPEATS):
        source.rewind()
        stream = plan.stream(BATCH)
        _wait_until(lambda: source.read >= 10, "the plan never ran")
        del stream
        source.go.set()
        _wait_idle()
        assert source.read < BATCHES // 2


def test_a_drop_wakes_a_plan_that_waits_for_room():
    frame = DataFrame({"x": np.arange(BATCH * 200, dtype=np.int64)})
    # Room for one batch, so the plan waits after each.
    plan = frame.lazy().memory_budget(1)
    for repeat in range(REPEATS):
        stream = plan.stream(BATCH)
        for _ in range(repeat % 3):
            next(stream)
        del stream
        _wait_idle()


_EXIT = """
import ctypes, sys, threading, time
import numpy as np
from dftracer.utils import DataFrame
case = sys.argv[1]
plan = DataFrame({"x": np.arange(64 * 200)}).lazy().memory_budget(1)
stream = plan.stream(64)
next(stream)
if case == "kept":
    ctypes.pythonapi.Py_IncRef(ctypes.py_object(stream))
if case == "thread":
    def read(it):
        for _ in it:
            time.sleep(60)
    threading.Thread(target=read, args=(stream,), daemon=True).start()
    del stream
time.sleep(0.05)
print("done")
"""


@pytest.mark.parametrize("case", ["open", "kept", "thread"])
def test_the_process_exits_with_a_stream_left_open(case):
    """`kept` is never freed, and `thread` is still in use by a daemon thread."""
    try:
        done = subprocess.run(
            [sys.executable, "-c", _EXIT, case],
            capture_output=True,
            text=True,
            timeout=LIMIT_S,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        pytest.fail(f"the process did not exit: {case}: {exc.stdout!r}")
    assert done.returncode == 0, (done.returncode, done.stderr[-1500:])
    assert done.stdout.strip() == "done"
