# SPDX-License-Identifier: MIT
"""A reduce with no keys over whole flat columns (sum, mean, var, std, min,
max) gives what the one-group fold gives, for nulls, NaN, -0.0, integer sums
past Int64 and columns with fewer than two values."""

import math
import random
import struct

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 200_000
BIG = (1 << 62) + 12345
OPS = ["sum", "mean", "var", "std", "min", "max", "count_valid"]


def _columns() -> dict:
    rng = random.Random(9)
    f = [rng.gauss(0.0, 1e3) for _ in range(ROWS)]
    fn = [
        None if r % 31 == 4 else math.nan if r % 37 == 5 else -0.0 if r % 41 == 6 else x
        for r, x in enumerate(f)
    ]
    return {
        "f": (f, pa.float64()),
        "fn": (fn, pa.float64()),
        "fz": ([-0.0] * ROWS, pa.float64()),
        "i": ([rng.randrange(-(10**6), 10**6) for _ in range(ROWS)], pa.int64()),
        "inull": ([None if r % 43 == 8 else r - ROWS // 2 for r in range(ROWS)], pa.int64()),
        "ibig": ([BIG if r % 3 == 0 else 1 for r in range(ROWS)], pa.int64()),
        "imin": ([-(1 << 63)] + [1] * (ROWS - 1), pa.int64()),
        "one": ([None] * (ROWS - 1) + [2.5], pa.float64()),
        "none": ([None] * ROWS, pa.float64()),
        "nan": ([math.nan] * ROWS, pa.float64()),
        "nan0": ([math.nan] + [float(r % 7) for r in range(1, ROWS)], pa.float64()),
    }


@pytest.fixture(scope="module")
def frame():
    cols = _columns()
    arrays = {k: pa.array(v, t) for k, (v, t) in cols.items()}
    arrays["g"] = [0] * ROWS
    table = pa.table(arrays)
    return DataFrame.from_arrow(table)


def _same(got, want, signed_zero=True) -> bool:
    if got is None or want is None:
        return got is want
    if isinstance(want, float) and math.isnan(want):
        return math.isnan(got)
    if want == 0 and isinstance(want, float) and signed_zero:
        return got == 0 and math.copysign(1, got) == math.copysign(1, want)
    return math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9)


@pytest.mark.parametrize("name", list(_columns()))
def test_keyless_matches_one_group(frame, name):
    specs = [f"{op}:{name}" for op in OPS]
    got = frame.lazy().group_by([], *specs).collect().to_arrow().to_pydict()
    want = frame.lazy().group_by(["g"], *specs).collect().to_arrow().to_pydict()
    for op in OPS:
        out = f"{op}_{name}"
        # A keyless sum keeps numpy's -0.0 (Series.sum); a group sum adds to
        # 0.0 as pandas groupby does, so only the sign of a zero sum differs.
        signed = op not in ("sum", "mean")
        assert _same(got[out][0], want[out][0], signed), (out, got[out][0], want[out][0])


def test_lazy_reductions_match_eager(frame):
    lazy = frame.lazy().select("f").std().collect().to_arrow().to_pydict()["f"][0]
    assert math.isclose(lazy, frame["f"].std(), rel_tol=1e-12)
    total = frame.lazy().select("i").sum().collect().to_arrow().to_pydict()["i"][0]
    assert total == frame["i"].sum()


@pytest.mark.parametrize("kind", ["int", "text", "large_text", "nulls"])
def test_keyless_distinct_matches_one_group(kind):
    rng = random.Random(11)
    n = ROWS
    if kind == "int":
        vals = pa.array([rng.randrange(-500, 500) for _ in range(n)], pa.int64())
    elif kind == "nulls":
        vals = pa.array([None if r % 5 == 0 else r % 300 for r in range(n)], pa.int64())
    else:
        t = pa.large_string() if kind == "large_text" else pa.string()
        vals = pa.array([f"name_{rng.randrange(700)}" for _ in range(n)], t)
    f = DataFrame.from_arrow(pa.table({"x": vals, "g": [0] * n}))
    got = f.lazy().group_by([], "distinct:x").collect().to_arrow().to_pydict()
    want = f.lazy().group_by(["g"], "distinct:x").collect().to_arrow().to_pydict()
    exact = len({x for x in vals.to_pylist() if x is not None})
    assert got["distinct_x"][0] == want["distinct_x"][0] == exact


def test_keyless_distinct_past_the_sketch_stays_the_sketch():
    f = DataFrame.from_arrow(pa.table({"x": pa.array(range(ROWS), pa.int64()), "g": [0] * ROWS}))
    got = f.lazy().group_by([], "distinct:x").collect().to_arrow().to_pydict()
    want = f.lazy().group_by(["g"], "distinct:x").collect().to_arrow().to_pydict()
    assert got["distinct_x"][0] == want["distinct_x"][0]


@pytest.mark.parametrize(
    "vals",
    [
        pa.array([bytes([r % 251, r % 7]) for r in range(ROWS)], pa.binary()),
        pa.array([bytes([r % 13]) * 3 for r in range(ROWS)], pa.large_binary()),
        pa.array([(1 << 63) + r % 300 for r in range(ROWS)], pa.uint64()),
        pa.array([], pa.int64()),
    ],
    ids=["binary", "large_binary", "uint64", "empty"],
)
def test_keyless_distinct_other_types(vals):
    n = len(vals)
    f = DataFrame.from_arrow(pa.table({"x": vals, "g": pa.array([0] * n, pa.int64())}))
    got = f.lazy().group_by([], "distinct:x").collect().to_arrow().to_pydict()
    exact = len(set(vals.to_pylist()))
    assert got["distinct_x"][0] == exact
    if n:
        want = f.lazy().group_by(["g"], "distinct:x").collect().to_arrow().to_pydict()
        assert want["distinct_x"][0] == exact


def test_a_fold_only_spec_leaves_the_others_on_the_kernels():
    vals = [1e16] + [1.0] * 1000 + [-1e16]
    f = DataFrame.from_arrow(pa.table({"x": vals, "g": [0] * len(vals)}))
    alone = f.lazy().group_by([], "sum:x", "mean:x").collect().to_arrow().to_pydict()
    mixed = f.lazy().group_by([], "sum:x", "first:x", "mean:x").collect().to_arrow().to_pydict()
    assert list(mixed) == ["sum_x", "first_x", "mean_x"]
    assert mixed["sum_x"] == alone["sum_x"]
    assert mixed["mean_x"] == alone["mean_x"]
    assert mixed["first_x"] == [1e16]


@pytest.mark.parametrize("level", ["2", "-0.5", "nan"])
@pytest.mark.parametrize("keys", [[], ["g"]], ids=["keyless", "keyed"])
def test_keyless_quantile_refuses_a_bad_level(keys, level):
    f = DataFrame.from_arrow(pa.table({"x": [1, 2, 3], "g": [0, 0, 0]}))
    with pytest.raises(Exception):
        f.lazy().group_by(keys, f"quantile:x:q::{level}").collect()


def test_keyless_distinct_past_the_sketch_next_to_a_kernel_spec():
    f = DataFrame.from_arrow(pa.table({"x": pa.array(range(ROWS), pa.int64()), "g": [0] * ROWS}))
    for specs in (["sum:x", "distinct:x"], ["sum:x", "first:x", "distinct:x"]):
        got = f.lazy().group_by([], *specs).collect().to_arrow().to_pydict()
        want = f.lazy().group_by(["g"], *specs).collect().to_arrow().to_pydict()
        assert list(got) == [s.replace(":", "_") for s in specs]
        assert got == {k: want[k] for k in got}
        assert got["sum_x"] == [ROWS * (ROWS - 1) // 2]


POS_NAN = 0x7FF8000000000001
NEG_NAN = 0xFFF8000000000000


def _bits(x) -> int:
    return struct.unpack("<Q", struct.pack("<d", x))[0]


def _float(b: int) -> float:
    return struct.unpack("<d", struct.pack("<Q", b))[0]


@pytest.mark.parametrize("nulls", [False, True], ids=["flat", "nulls"])
@pytest.mark.parametrize("flip", [False, True], ids=["pos_first", "neg_first"])
@pytest.mark.parametrize("rows", [2, 37, 5000])
def test_keyless_and_series_min_max_keep_the_zero_and_nan_rule(rows, flip, nulls):
    # Min keeps -0.0, max keeps +0.0, and all NaN gives the NaN with the
    # smallest bits, in any row order, on every keyless path and Series.
    first, second = (-0.0, 0.0) if flip else (0.0, -0.0)
    z = [first if r % 2 == 0 else second for r in range(rows)]
    nan_first, nan_second = (NEG_NAN, POS_NAN) if flip else (POS_NAN, NEG_NAN)
    w = [_float(nan_first if r % 2 == 0 else nan_second) for r in range(rows)]
    if nulls:
        z.insert(rows // 2, None)
        w.insert(rows // 2, None)
    f = DataFrame.from_arrow(
        pa.table({"z": pa.array(z, pa.float64()), "w": pa.array(w, pa.float64())})
    )
    specs = ("min:z", "max:z", "min:w", "max:w")
    outs = [f.group_by([], *specs).to_arrow().to_pydict()]
    outs += [f.lazy().group_by([], *specs).collect(b).to_arrow().to_pydict() for b in (0, 1, 4096)]
    for got in outs:
        assert _bits(got["min_z"][0]) == _bits(-0.0), got
        assert _bits(got["max_z"][0]) == _bits(0.0), got
        assert _bits(got["min_w"][0]) == POS_NAN, got
        assert _bits(got["max_w"][0]) == POS_NAN, got
    assert _bits(f["z"].min()) == _bits(-0.0)
    assert _bits(f["z"].max()) == _bits(0.0)
    assert _bits(f["w"].min()) == POS_NAN
    assert _bits(f["w"].max()) == POS_NAN
