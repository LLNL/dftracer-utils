# SPDX-License-Identifier: MIT
"""A window of group_by_dynamic gives the float sum the eager group-by gives, on every route.

A window folds its rows into one state, chunk by chunk when the plan streams, and a
chunk's partial sum can pass the largest double where the sum of the rows does not:
1e308 twice, then -1e308 twice. The window then holds what its cells add up to, and a
window whose cells add up past the largest double holds inf, whatever the chunk size.
"""

import numpy as np
import pytest

from dftracer.utils import DataFrame

M = 1e308
INF = float("inf")
EVERY = 5000
TOLERANCE = 1e-12 * 4 * M


def _frame():
    t = np.arange(2 * EVERY, dtype=np.int64)
    v = np.zeros(2 * EVERY, dtype=np.float64)
    # Window 0 sums to 5e-324 through partials that pass the max; window 1 to 2e308.
    v[0:5] = [M, M, -M, -M, 5e-324]
    v[EVERY : EVERY + 2] = [M, M]
    return DataFrame({"t": t, "v": v})


def _rows(out):
    rows = out if isinstance(out, list) else out.to_dicts()
    return {row["t"]: (row["sum_v"], row["mean_v"]) for row in rows}


def _routes(f):
    aggs = ["sum:v", "mean:v"]
    plan = f.lazy().group_by_dynamic("t", every=EVERY, aggs=aggs)
    return {
        "eager": lambda: f.group_by_dynamic("t", every=EVERY, aggs=aggs),
        "collect(0)": lambda: plan.collect(0),
        "collect(1)": lambda: plan.collect(1),
        "collect(4096)": lambda: plan.collect(4096),
        "stream(4096)": lambda: [row for frame in plan.stream(4096) for row in frame.to_dicts()],
    }


@pytest.mark.parametrize(
    "route", ["eager", "collect(0)", "collect(1)", "collect(4096)", "stream(4096)"]
)
def test_a_window_sums_its_cells_and_overflows_only_where_they_do(route):
    got = _rows(_routes(_frame())[route]())
    cancelled_sum, cancelled_mean = got[0]
    assert abs(cancelled_sum) <= TOLERANCE
    assert abs(cancelled_mean) <= TOLERANCE / EVERY
    overflowed_sum, overflowed_mean = got[EVERY]
    assert overflowed_sum == INF
    assert overflowed_mean == pytest.approx(2 * (M / EVERY), rel=1e-9)
