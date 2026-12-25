# SPDX-License-Identifier: MIT
"""A group-by over a frame filter's views runs under a cap that refuses their flat copy.

Each case runs in a process of its own with DFTRACER_UTILS_MEM_HARD_LIMIT set. The
frame has one value column under many names, so its flat copy is much larger than
the frame.
"""

import os
import subprocess
import sys

import pytest

_WIDE = """
import numpy as np
from dftracer.utils import DataFrame, col
n, wide = 600_000, 60
try:
    base = DataFrame({"k": np.arange(n) % 50, "v": np.arange(n, dtype=np.float64) % 1009})
    v = base["v"] + 0.0
    f = DataFrame({"k": base["k"] + 0, **{f"v{i}": v for i in range(wide)}})
    f = f.filter(col("k") != 7)
    r = f.group_by("k", *[f"sum:v{i}" for i in range(wide)])
except MemoryError as e:
    print("MemoryError", e)
else:
    k = np.arange(n) % 50
    x = np.arange(n, dtype=np.float64) % 1009
    want = [float(x[k == g].sum()) for g in range(50) if g != 7]
    assert r["k"].to_list() == [g for g in range(50) if g != 7]
    assert all(r[f"sum_v{i}"].to_list() == want for i in range(wide))
    print("OK")
"""


def _run(mib, threads):
    env = dict(
        os.environ,
        DFTRACER_UTILS_MEM_HARD_LIMIT=str(mib << 20),
        DFTRACER_UTILS_THREADS=threads,
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", _WIDE],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout.strip().splitlines()[-1]


@pytest.mark.parametrize("threads", ["1", "8"])
def test_views_group_under_a_cap_smaller_than_their_flat_copy(threads):
    # The flat copy is 60 columns of 588,000 rows: 269 MiB.
    assert _run(200, threads) == "OK"


@pytest.mark.parametrize("threads", ["1", "8"])
@pytest.mark.parametrize("mib", [32, 48, 64, 96])
def test_a_tight_cap_gives_a_result_or_memory_error(mib, threads):
    assert _run(mib, threads).startswith(("OK", "MemoryError"))
