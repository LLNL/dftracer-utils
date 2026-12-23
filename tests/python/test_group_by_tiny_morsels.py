# SPDX-License-Identifier: MIT
"""A lazy group-by over a stream of tiny morsels gives what a stream of big ones gives.

A batch of a few rows folds straight into the state, with no partial state and no
merge. The groups come in the order of their first row, and the order-bound
aggregates (first, last) and the null counts are the ones of the eager group-by;
a float sum or mean is within 1e-12 of the sum of the magnitudes.
"""

import numpy as np
import pyarrow as pa
import pytest

from dftracer.utils import DataFrame

ROWS = 5000
EXACT = [
    "count",
    "sum:a",
    "min:a",
    "max:a",
    "first:a",
    "last:a",
    "first:c",
    "last:c",
    "count_valid:c",
]


def _frame(keys: int, text: bool) -> DataFrame:
    rng = np.random.default_rng(keys)
    k = rng.integers(0, keys, ROWS)
    if text:
        k = np.array([f"key{x:03d}" for x in k])
    c = pa.array([None if i % 7 == 0 else int(i % 101) for i in range(ROWS)], type=pa.int64())
    return DataFrame.from_arrow(
        pa.table(
            {
                "k": k,
                "a": rng.integers(-(10**9), 10**9, ROWS),
                "b": rng.standard_normal(ROWS) * 10.0 ** rng.integers(-6, 7, ROWS),
                "c": c,
            }
        )
    )


@pytest.mark.parametrize("text", [False, True])
@pytest.mark.parametrize("keys", [1, 3, 40, 900])
def test_tiny_morsels_give_the_groups_of_big_ones(keys: int, text: bool) -> None:
    f = _frame(keys, text)
    specs = [*EXACT, "sum:b", "mean:b"]
    want = f.group_by(["k"], *specs).to_pandas()
    plan = f.lazy().group_by(["k"], *specs)
    scale = np.abs(
        f.to_pandas().groupby("k", sort=False)["b"].apply(lambda s: float(np.abs(s).sum()))
    )
    for batch in (1, 2, 3, 5, 50, 4096):
        got = plan.collect(batch).to_pandas()
        assert got["k"].tolist() == want["k"].tolist(), batch
        for name in EXACT:
            col = name.replace(":", "_")
            assert got[col].fillna(-1).tolist() == want[col].fillna(-1).tolist(), (batch, name)
        for col in ("sum_b", "mean_b"):
            limit = 1e-12 * scale.to_numpy()
            assert np.all(np.abs(got[col].to_numpy() - want[col].to_numpy()) <= limit), (batch, col)
