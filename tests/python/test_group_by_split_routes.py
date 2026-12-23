# SPDX-License-Identifier: MIT
"""A group-by that folds some of its specs by the ids of the groups and gives
the rest to the row-by-row drivers returns what each spec returns on its own.

The frame is past the row count where the ids route runs (131072 rows), and its
specs mix float sums and means, which the ids route folds, with integer sums,
counts and extremes, which the drivers fold.
"""

import numpy as np
import pytest

pytest.importorskip("pandas")

from dftracer.utils import DataFrame, collect_all  # noqa: E402

ROWS = 300_000
SPECS = [
    "sum:f1",
    "sum:i1",
    "mean:f2",
    "sum:i2",
    "count_valid:f1",
    "min:f2",
    "max:i1",
    "mean:i1",
]


@pytest.fixture(scope="module")
def frame():
    rng = np.random.default_rng(3)
    keys = np.array([f"proc#{i}" for i in range(50)])
    f1 = rng.random(ROWS) * 100
    f2 = rng.random(ROWS)
    i2 = rng.integers(0, 1000, ROWS)
    return DataFrame(
        {
            "s": keys[rng.integers(0, 50, ROWS)],
            "t": rng.integers(0, 10, ROWS),
            "f1": [None if m else v for v, m in zip(f1, rng.random(ROWS) < 0.05)],
            "f2": f2,
            "i1": rng.integers(1, 1000, ROWS),
            "i2": [None if m else int(v) for v, m in zip(i2, rng.random(ROWS) < 0.05)],
        }
    )


def _columns(out):
    return {name: out[name].to_numpy() for name in out.columns}


def _same(got, want):
    assert list(got) == list(want)
    for name in want:
        a, b = np.asarray(got[name]), np.asarray(want[name])
        if a.dtype.kind in "fc" or b.dtype.kind in "fc":
            assert np.allclose(a.astype(float), b.astype(float), rtol=1e-9, equal_nan=True), name
        else:
            assert a.tolist() == b.tolist(), name


def test_mixed_specs_equal_each_spec_alone(frame):
    plan = frame.lazy()
    whole = _columns(plan.group_by(["s", "t"], *SPECS).collect())
    assert len(whole["s"]) == 500
    for spec in SPECS:
        alone = _columns(plan.group_by(["s", "t"], spec).collect())
        _same({name: whole[name] for name in alone}, alone)


PANDAS_OP = {"sum": "sum", "mean": "mean", "count_valid": "count", "min": "min", "max": "max"}


def test_mixed_specs_equal_pandas(frame):
    want = (
        frame.to_pandas()
        .groupby(["s", "t"], sort=False)
        .agg(
            **{
                spec.replace(":", "_"): (spec.split(":")[1], PANDAS_OP[spec.split(":")[0]])
                for spec in SPECS
            }
        )
    )
    got = frame.lazy().group_by(["s", "t"], *SPECS).collect().to_pandas()
    assert got["s"].tolist() == [k[0] for k in want.index]
    assert got["t"].tolist() == [k[1] for k in want.index]
    for name in want.columns:
        assert np.allclose(
            got[name].to_numpy(float), want[name].to_numpy(float), rtol=1e-9, equal_nan=True
        ), name


@pytest.mark.parametrize("batch", [0, 65536])
def test_every_way_to_read_gives_the_same_groups(frame, batch):
    plan = frame.lazy().group_by(["s", "t"], *SPECS)
    want = _columns(plan.collect(0))
    _same(_columns(plan.collect(batch)), want)
    _same(_columns(collect_all([plan])[0]), want)
    _same(_columns(plan.collect_async().get()), want)
