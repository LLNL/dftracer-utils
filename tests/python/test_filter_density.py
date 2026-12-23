# SPDX-License-Identifier: MIT
"""A filter returns the rows its mask keeps whether the mask keeps few, half or
most of the rows of the part of the frame a task reads.

The mask keeps 90, 50 and 5 percent in turn over equal parts of the frame, so
the tasks of a large frame take different routes. Every column type that a
filter copies by its bits is in the frame, with and without nulls.
"""

import numpy as np
import pytest

from dftracer.utils import DataFrame, col, collect_all

CUTS = (90, 50, 5)


def _frame(rows):
    rng = np.random.default_rng(11)
    part = -(-rows // len(CUTS))
    cut = np.repeat(np.array(CUTS), part)[:rows]
    pick = rng.integers(0, 100, rows)
    nulls = rng.random(rows) < 0.1
    data = {
        "pick": pick,
        "cut": cut,
        "i64": rng.integers(-(10**12), 10**12, rows),
        "f64": rng.random(rows),
        "i32": rng.integers(-(10**6), 10**6, rows).astype(np.int32),
        "f32": rng.random(rows).astype(np.float32),
        "text": [f"row {i}" for i in range(rows)] if rows <= 10_000 else ["x"] * rows,
        "maybe": [None if m else int(v) for v, m in zip(pick, nulls)],
    }
    return DataFrame(data), data, pick < cut


def _read(frame):
    return {
        name: (frame[name].to_list() if name in ("maybe", "text") else frame[name].to_numpy())
        for name in frame.columns
    }


def _want(data, keep):
    out = {}
    for name, values in data.items():
        if isinstance(values, list):
            out[name] = [v for v, k in zip(values, keep) if k]
        else:
            out[name] = np.asarray(values)[keep]
    return out


def _same(got, want):
    assert list(got) == list(want)
    for name, expected in want.items():
        value = got[name]
        if isinstance(expected, list):
            assert value == expected, name
        else:
            assert value.dtype == expected.dtype, name
            assert np.array_equal(value, expected), name


def _stream(plan, batch):
    parts = [_read(frame) for frame in plan.stream(batch)]
    out = {}
    for name in parts[0]:
        pieces = [p[name] for p in parts]
        out[name] = (
            [v for piece in pieces for v in piece]
            if isinstance(pieces[0], list)
            else np.concatenate(pieces)
        )
    return out


@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_a_filter_of_a_small_frame_keeps_what_the_mask_keeps(batch):
    frame, data, keep = _frame(6000)
    want = _want(data, keep)
    plan = frame.lazy().filter(col("pick") < col("cut"))
    _same(_read(frame.filter(col("pick") < col("cut"))), want)
    _same(_read(plan.collect(batch)), want)


def test_a_filter_of_a_small_frame_is_the_same_by_each_way_to_read_it():
    frame, data, keep = _frame(6000)
    want = _want(data, keep)
    plan = frame.lazy().filter(col("pick") < col("cut"))
    _same(_read(plan.collect_async().get()), want)
    _same(_read(collect_all([plan])[0]), want)
    for batch in (1, 4096):
        _same(_stream(plan, batch), want)


@pytest.mark.parametrize("rows", [300_000, 600_001])
def test_a_filter_of_a_large_frame_keeps_what_the_mask_keeps(rows):
    frame, data, keep = _frame(rows)
    want = _want(data, keep)
    plan = frame.lazy().filter(col("pick") < col("cut"))
    _same(_read(frame.filter(col("pick") < col("cut"))), want)
    _same(_read(plan.collect(0)), want)
    _same(_read(plan.collect(4096)), want)
    _same(_read(plan.collect_async().get()), want)
    _same(_read(collect_all([plan])[0]), want)
    _same(_stream(plan, 4096), want)


def test_a_filter_with_a_column_step_after_it_keeps_what_the_mask_keeps():
    frame, data, keep = _frame(600_001)
    plan = frame.lazy().filter(col("pick") < col("cut")).with_column("twice", col("f64") * 2)
    got = plan.collect(0)
    assert np.array_equal(got["twice"].to_numpy(), data["f64"][keep] * 2)
    assert np.array_equal(got["i64"].to_numpy(), data["i64"][keep])
