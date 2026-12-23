# SPDX-License-Identifier: MIT
"""A Float32 mean is finite where the mean of its cells is.

Two Float32 cells of 3e38 add up past the largest Float32, so the Float32 sum is
inf, but their mean, 3e38, fits. The mean is taken from the sum before it is
rounded to Float32, for every route; a Float32 sum that fits keeps its pandas
value, the Float32 sum over the Float32 count.
"""

import os
import subprocess
import sys

import numpy as np
import pytest

from dftracer.utils import DataFrame
from dftracer.utils._enums import DType

BIG = 3e38


def _routes(f):
    plan = f.lazy().group_by("k", "sum:v", "mean:v")
    return {
        "eager": lambda: f.group_by("k", "sum:v", "mean:v"),
        "keyless": lambda: f.group_by(None, "sum:v", "mean:v"),
        "collect(0)": lambda: plan.collect(0),
        "collect(1)": lambda: plan.collect(1),
        "collect(4096)": lambda: plan.collect(4096),
        "stream": lambda: list(plan.stream(4096))[0],
    }


@pytest.mark.parametrize("rows", [2, 200_000])
def test_a_mean_that_fits_is_finite_where_the_float32_sum_overflows(rows):
    v = np.full(rows, BIG, dtype=np.float32)
    f = DataFrame({"k": np.zeros(rows, dtype=np.int64), "v": v})
    for how, run in _routes(f).items():
        out = run()
        assert out["mean_v"].dtype == DType.FLOAT32, how
        assert out["mean_v"].to_list() == [float(np.float32(BIG))], how


def test_a_series_mean_is_finite_where_the_float32_sum_overflows():
    f = DataFrame({"v": np.array([BIG, BIG], dtype=np.float32)})
    assert f["v"].mean() == float(np.float32(BIG))


def test_a_float32_mean_that_fits_keeps_the_float32_sum_over_the_count():
    v = np.array([1.5, 2.5, 4.0], dtype=np.float32)
    want = float(np.float32(8.0) / np.float32(3))
    f = DataFrame({"k": np.zeros(3, dtype=np.int64), "v": v})
    for how, run in _routes(f).items():
        assert run()["mean_v"].to_list() == [want], how
    assert f["v"].mean() == want


_CAP_SCRIPT = """
import numpy as np
from dftracer.utils import DataFrame
n = 4_000_000
big = np.full(n, 3e38, dtype=np.float32)
nan = np.ones(n, dtype=np.float32)
nan[0] = np.nan
print(repr(DataFrame({"v": big})["v"].mean()))
print(repr(DataFrame({"v": nan})["v"].mean()))
"""


def test_a_series_mean_of_float32_cells_needs_no_column_under_a_hard_cap():
    # The sum of 4M Float32 cells that overflows Float32 is redone in doubles
    # cell by cell: a copy of the column as Float64 (32 MB) does not fit under
    # this cap beside the column.
    env = dict(os.environ, DFTRACER_UTILS_MEM_HARD_LIMIT=str(32 << 20))
    done = subprocess.run(
        [sys.executable, "-I", "-c", _CAP_SCRIPT],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    finite, nan = done.stdout.strip().splitlines()[-2:]
    assert float(finite) == float(np.float32(BIG))
    assert nan == "nan"
