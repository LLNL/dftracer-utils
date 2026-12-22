# SPDX-License-Identifier: MIT
"""Count, sum, mean, min and max over few groups of a long frame (the
group-by drivers, which fold rows by key) give what a plain fold gives, for
every key shape, with null keys, null and NaN values, -0.0 and integer sums
past Int64. A float sum has the same bits for any thread count."""

import json
import math
import os
import random
import subprocess
import sys

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame  # noqa: E402

ROWS = 200_000  # past the rows of one morsel
BIG = (1 << 62) + 12345

SPECS = ["count", "count_valid:{v}", "sum:{v}", "mean:{v}", "min:{v}", "max:{v}"]


def _table(seed: int = 5) -> pa.Table:
    rng = random.Random(seed)
    names = [f"call_{i:03d}" for i in range(40)]
    longs = [f"a_rather_long_function_name_{i}" for i in range(30)]
    cols: dict = {
        k: [] for k in ("name", "long", "small", "wide", "bucket", "nk", "f", "fn", "i", "ib")
    }
    for r in range(ROWS):
        cols["name"].append(rng.choice(names))
        cols["long"].append(rng.choice(longs))
        cols["small"].append(rng.randrange(-20, 30))
        cols["wide"].append(rng.choice([7, 1 << 39, -(1 << 41), 5_000_000_000]))
        cols["bucket"].append(r // 1000 * 1_000_000)
        cols["nk"].append(None if r % 53 == 7 else rng.randrange(9))
        f = rng.gauss(0.0, 1e3)
        cols["f"].append(f)
        # Group 0 of "small" (-20) gets no number in fn: nulls and NaN only.
        small = cols["small"][-1]
        if small == -20:
            cols["fn"].append(None if r % 2 else math.nan)
        elif r % 31 == 4:
            cols["fn"].append(None)
        elif r % 37 == 5:
            cols["fn"].append(math.nan)
        elif r % 41 == 6:
            cols["fn"].append(-0.0)
        else:
            cols["fn"].append(f)
        cols["i"].append(None if r % 43 == 8 else rng.randrange(-(10**6), 10**6))
        # Key "wide" == 7 sums past Int64; the others stay inside it.
        cols["ib"].append(BIG if cols["wide"][-1] == 7 else rng.randrange(-5, 5))
    types = {"small": pa.int64(), "wide": pa.int64(), "bucket": pa.int64()}
    return pa.table(
        {
            c: pa.array(v, types.get(c, pa.int64() if c in ("nk", "i", "ib") else None))
            for c, v in cols.items()
        }
    )


@pytest.fixture(scope="module")
def data():
    table = _table()
    return table.to_pydict(), DataFrame.from_arrow(table)


def _fold(cols: dict, keys: list, v: str, dropna: bool = True) -> dict:
    out: dict = {}
    for r in range(ROWS):
        k = tuple(cols[c][r] for c in keys)
        if dropna and None in k:
            continue
        g = out.setdefault(k, {"count": 0, "n": 0, "sum": 0, "lo": None, "hi": None})
        g["count"] += 1
        x = cols[v][r]
        if x is None:
            continue
        g["n"] += 1
        g["sum"] += x
        if g["lo"] is None or (isinstance(x, float) and math.isnan(g["lo"])) or x < g["lo"]:
            g["lo"] = x
        if g["hi"] is None or (isinstance(x, float) and math.isnan(g["hi"])) or x > g["hi"]:
            g["hi"] = x
    return out


def _same_float(got, want) -> bool:
    if want is None or got is None:
        return got is want
    if math.isnan(want):
        return math.isnan(got)
    return math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-6)


def _check(cols: dict, frame: DataFrame, keys: list, v: str) -> None:
    specs = [s.format(v=v) for s in SPECS]
    got = frame.lazy().group_by(keys, *specs).collect().to_arrow().to_pydict()
    want = _fold(cols, keys, v)
    assert len(got[keys[0]]) == len(want)
    is_float = v.startswith("f")
    for row in range(len(want)):
        k = tuple(got[c][row] for c in keys)
        w = want[k]
        assert got["count"][row] == w["count"]
        assert got[f"count_valid_{v}"][row] == w["n"]
        s = got[f"sum_{v}"][row]
        if is_float:
            assert _same_float(s, w["sum"] if w["n"] else 0.0), (k, s, w)
        else:
            fits = -(1 << 63) <= w["sum"] < (1 << 63)
            assert s == (w["sum"] if fits else None), (k, s, w)
        mean = got[f"mean_{v}"][row]
        assert _same_float(mean, w["sum"] / w["n"] if w["n"] else None), (k, mean, w)
        for name, cell in (("min", "lo"), ("max", "hi")):
            g = got[f"{name}_{v}"][row]
            if is_float:
                assert _same_float(g, w[cell]), (k, name, g, w)
            else:
                assert g == w[cell], (k, name, g, w)


KEYS = [
    ["name"],
    ["long"],
    ["small"],
    ["wide"],
    ["bucket"],
    ["nk"],
    ["name", "small"],
    ["nk", "name"],
]


@pytest.mark.parametrize("keys", KEYS, ids=lambda k: "+".join(k))
@pytest.mark.parametrize("v", ["f", "fn", "i"])
def test_matches_a_plain_fold(data, keys, v):
    cols, frame = data
    _check(cols, frame, keys, v)


def test_an_integer_sum_past_int64_is_null(data):
    cols, frame = data
    _check(cols, frame, ["wide"], "ib")


def test_a_group_sum_of_negative_zeros_is_positive_zero(data):
    # pandas adds a group's rows to 0.0, so -0.0 rows sum to +0.0.
    _, frame = data
    table = pa.table({"k": pa.array([r % 3 for r in range(ROWS)], pa.int64()), "x": [-0.0] * ROWS})
    got = DataFrame.from_arrow(table).lazy().group_by(["k"], "sum:x", "min:x").collect().to_arrow()
    for s in got["sum_x"].to_pylist():
        assert s == 0.0 and math.copysign(1.0, s) > 0
    for m in got["min_x"].to_pylist():
        assert m == 0.0 and math.copysign(1.0, m) < 0


def test_pandas_names_go_the_same_way(data):
    cols, frame = data
    got = frame.groupby("small")["i"].agg(["count", "sum", "mean", "min", "max"])
    want = _fold(cols, ["small"], "i")
    table = got.reset_index().to_arrow().to_pydict()
    for row, k in enumerate(table["small"]):
        w = want[(k,)]
        assert table["count"][row] == w["n"]
        assert table["sum"][row] == w["sum"]
        assert table["min"][row] == w["lo"] and table["max"][row] == w["hi"]


def test_a_null_key_is_its_own_group(data):
    cols, frame = data
    got = frame.groupby("nk", dropna=False)["i"].agg(["count", "sum", "max"])
    want = _fold(cols, ["nk"], "i", dropna=False)
    table = got.reset_index().to_arrow().to_pydict()
    assert len(table["nk"]) == len(want) == 10
    for row, k in enumerate(table["nk"]):
        w = want[(k,)]
        assert table["count"][row] == w["n"]
        assert table["sum"][row] == w["sum"]
        assert table["max"][row] == w["hi"]


_SUMS = """
import json, sys
import pyarrow as pa
from dftracer.utils import DataFrame
sys.path.insert(0, {here!r})
from test_group_lanes_by_ids import _table
f = DataFrame.from_arrow(_table())
out = f.lazy().group_by(["name", "small"], "sum:f", "mean:fn").collect().to_arrow().to_pydict()
print(json.dumps([float.hex(x) for x in out["sum_f"]] + [repr(x) for x in out["mean_fn"]]))
"""


def test_float_sums_have_the_same_bits_for_any_thread_count():
    here = os.path.dirname(os.path.abspath(__file__))
    runs = []
    for threads in ("1", "4"):
        env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
        done = subprocess.run(
            [sys.executable, "-c", _SUMS.format(here=here)],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        runs.append(json.loads(done.stdout.strip().splitlines()[-1]))
    assert runs[0] == runs[1]


def test_flat_text_keys_match_a_plain_fold(data):
    # large_string stays flat text; the short last key sits at the end of the
    # byte buffer, where a whole-word load would read past it.
    cols, _ = data
    # Keys of 0 to 16 bytes, so each masked word load runs.
    width = {f"call_{i:03d}": i % 17 for i in range(40)}
    names = [f"{width[n]:x}{'x' * width[n]}"[: width[n]] for n in cols["name"]]
    names[-1] = "z"
    table = pa.table(
        {
            "name": pa.array(names, pa.large_string()),
            "i": pa.array(cols["i"], pa.int64()),
        }
    )
    got = (
        DataFrame.from_arrow(table)
        .lazy()
        .group_by(["name"], "count", "sum:i")
        .collect()
        .to_arrow()
        .to_pydict()
    )
    want = _fold({"name": names, "i": cols["i"]}, ["name"], "i")
    assert len(got["name"]) == len(want)
    for row, k in enumerate(got["name"]):
        assert got["count"][row] == want[(k,)]["count"]
        assert got["sum_i"][row] == want[(k,)]["sum"]
