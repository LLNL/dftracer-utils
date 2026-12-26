# SPDX-License-Identifier: MIT
"""A native task still running at interpreter exit lets go of Python objects."""

import gzip
import subprocess
import sys

import pytest

np = pytest.importorskip("numpy")

# atexit runs the last registered function first, so open_gate runs after the
# exit hooks of the library, just before the interpreter finalizes. Until then
# the task waits in native code: the open of a FIFO ends when a writer opens it.
# The scan of the empty FIFO can then fail. The task drops its objects either way.
_PRELUDE = """
import atexit
import gzip
import os
import sys
import time

path = sys.argv[1]

def open_gate():
    print("done" if handle.done() else "running", flush=True)
    # A task that takes the GIL to drop its objects cannot have it from here on,
    # and the interpreter finalizes while the task waits for it.
    sys.setswitchinterval(1000)
    # Open to the end: a reader that wakes up after its writer left waits again.
    gate = os.open(path, os.O_WRONLY)
    os.replace(path + ".whole", path)
    end = time.monotonic() + 5
    while not handle.done() and time.monotonic() < end:
        pass
    end = time.monotonic() + 0.2
    while time.monotonic() < end:
        pass

atexit.register(open_gate)
import numpy as np
from dftracer.utils import DataFrame, col, scan_file, udf

with gzip.open(path, "wt") as f:
    f.write('{"k":1,"b":2}\\n')

def start(plan):
    # The plan reads the types of the file now and its rows in the task.
    plan = plan.join(scan_file(path, format="jsonl"), on="k", how="inner")
    os.rename(path, path + ".whole")
    os.mkfifo(path)
    return plan.collect_async()
"""

_NUMPY_FRAMES = """
def frames():
    left = DataFrame({"k": np.arange(1000), "l": np.arange(1000)})
    right = DataFrame({"k": np.arange(1000), "r": np.arange(1000)})
    return left.lazy().join(right.lazy(), on="k", how="inner").sort("l")

handle = start(frames())
"""

_BATCH_UDF = """
def with_udf():
    @udf(batch=True, returns=np.float64)
    def twice(x):
        return x * 2.0

    frame = DataFrame.from_dict({"k": list(range(1000))})
    plan = frame.lazy().with_columns(r=twice(col("k")))
    twice.close()
    return plan

handle = start(with_udf())
"""


@pytest.mark.parametrize("threads", ["1", "4"])
@pytest.mark.parametrize("script", [_NUMPY_FRAMES, _BATCH_UDF], ids=["numpy", "batch_udf"])
def test_exit_with_a_running_task_that_drops_python_objects(script, threads, tmp_path, monkeypatch):
    monkeypatch.setenv("DFTRACER_UTILS_THREADS", threads)
    r = subprocess.run(
        [sys.executable, "-I", "-c", _PRELUDE + script, str(tmp_path / "gate.pfw.gz")],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode == 0, r.stderr
    assert r.stdout.split() == ["running"], r.stdout


# As in _PRELUDE, the probe is registered before the exit hooks of the library.
_INDEX_BUILD = """
import atexit, sys, threading, time
from concurrent.futures import Future
handle, reached = Future(), threading.Event()


def probe():
    if not handle.done():
        print("running", flush=True)
    else:
        print("failed" if handle.exception() else "done", flush=True)


atexit.register(probe)
import dftracer.utils.dftracer_utils_ext as ext

index_dir, calls, pause, *traces = sys.argv[1:]
seen = 0


def progress(done, total):
    global seen
    seen += 1
    if seen == int(calls):
        reached.set()
    time.sleep(float(pause))


def build():
    try:
        handle.set_result(ext.build_index_batch(traces, index_dir, progress=progress))
    except BaseException as e:
        handle.set_exception(e)


threading.Thread(target=build, daemon=True).start()
assert reached.wait(30)
"""


@pytest.mark.parametrize("threads", ["1", "4"])
@pytest.mark.parametrize("pause", ["0", "0.02"], ids=["busy", "in_the_callback"])
def test_exit_with_a_running_index_build_that_reports_progress(
    pause, threads, tmp_path, monkeypatch
):
    monkeypatch.setenv("DFTRACER_UTILS_THREADS", threads)
    event = (
        '{"id":%d,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":%d,"dur":5,"ph":"X","args":{}}\n'
    )
    text = "[\n" + "".join(event % (i, i * 10) for i in range(2_000)) + "]\n"
    traces = [tmp_path / f"t{i}.pfw.gz" for i in range(24)]
    for trace in traces:
        trace.write_bytes(gzip.compress(text.encode()))
    seen = []
    # The number of calls moves the moment of the exit in the build.
    for calls in (1, 5, 16):
        r = subprocess.run(
            [sys.executable, "-I", "-c", _INDEX_BUILD]
            + [str(tmp_path / f"index{calls}"), str(calls), pause, *map(str, traces)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert r.returncode == 0, r.stderr
        seen += r.stdout.split()
    assert "failed" not in seen, seen
    assert "running" in seen, seen


_SUB_INTERPRETER = """
import os
import numpy as np
try:
    import _interpreters as interpreters
except ImportError:
    import _xxsubinterpreters as interpreters
from dftracer.utils import DataFrame, col, udf

interpreters.destroy(interpreters.create())

@udf(batch=True, returns=np.float64)
def twice(x):
    return x * 2.0

rows = 20_000
for _ in range(20):
    left = DataFrame({"k": np.arange(rows) % 1000, "l": np.arange(rows)})
    right = DataFrame({"k": np.arange(rows) % 5000, "r": np.arange(rows)})
    plan = left.lazy().join(right.lazy(), on="k", how="inner").with_columns(t=twice(col("l")))
    del left, right
    handle = plan.collect_async()
    del plan
    assert len(handle.get()) == 80_000
print("ok")
"""


def test_a_sub_interpreter_does_not_hide_that_a_worker_has_no_gil():
    # PyGILState_Check() always says yes once a sub-interpreter was made.
    r = subprocess.run(
        [sys.executable, "-I", "-c", _SUB_INTERPRETER],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert r.returncode == 0, r.stderr
    assert r.stdout.split() == ["ok"]


_FORK_DURING_CALLBACK = """
import os
import sys
import threading
import time
from dftracer.utils import DataFrame

entered = threading.Event()
go = threading.Event()

def build(plan):
    entered.set()
    go.wait(60)
    return plan

stream = DataFrame({"a": [1, 2]}).lazy()._later("wait", build).stream()
assert entered.wait(60)
child = os.fork()
if child == 0:
    sys.exit(0)
end = time.monotonic() + 60
while True:
    pid, status = os.waitpid(child, os.WNOHANG)
    if pid:
        break
    if time.monotonic() > end:
        os.kill(child, 9)
        os.waitpid(child, 0)
        go.set()
        sys.exit("the child hangs at its exit")
    time.sleep(0.01)
go.set()
print(os.waitstatus_to_exitcode(status), sum(len(chunk) for chunk in stream))
"""


def test_a_child_forked_while_a_callback_runs_exits():
    done = subprocess.run(
        [sys.executable, "-c", _FORK_DURING_CALLBACK], capture_output=True, text=True, timeout=120
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == ["0", "2"]
