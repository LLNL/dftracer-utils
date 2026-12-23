# SPDX-License-Identifier: MIT
"""A native task still running at interpreter exit lets go of Python objects."""

import subprocess
import sys

import pytest

np = pytest.importorskip("numpy")

# atexit runs the last registered function first, so this one runs after the
# exit hooks of the library, just before the interpreter finalizes.
_PRELUDE = """
import atexit
atexit.register(lambda: print("done" if handle.done() else "running", flush=True))
import sys
import numpy as np
from dftracer.utils import DataFrame, col, udf
rows = int(sys.argv[1])
"""

_NUMPY_FRAMES = """
def start():
    left = DataFrame({"k": np.arange(rows) % 1000, "l": np.arange(rows)})
    right = DataFrame({"k": np.arange(rows) % 5000, "r": np.arange(rows)})
    return left.lazy().join(right.lazy(), on="k", how="inner").sort("l").collect_async()

handle = start()
"""

_BATCH_UDF = """
def start():
    @udf(batch=True, returns=np.float64)
    def twice(x):
        return x * 2.0

    frame = DataFrame.from_dict({"x": [float(i) for i in range(rows)]})
    plan = frame.lazy().with_columns(r=twice(col("x"))).sort("x")
    twice.close()
    return plan.collect_async()

handle = start()
"""


@pytest.mark.parametrize("threads", ["1", "4"])
@pytest.mark.parametrize("script", [_NUMPY_FRAMES, _BATCH_UDF], ids=["numpy", "batch_udf"])
def test_exit_with_a_running_task_that_drops_python_objects(script, threads, monkeypatch):
    monkeypatch.setenv("DFTRACER_UTILS_THREADS", threads)
    seen = []
    # The size moves the moment at which the task drops them.
    for rows in (20_000, 60_000, 200_000):
        r = subprocess.run(
            [sys.executable, "-I", "-c", _PRELUDE + script, str(rows)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert r.returncode == 0, r.stderr
        seen += r.stdout.split()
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
