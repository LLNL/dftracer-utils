# SPDX-License-Identifier: MIT
"""One rule for a float sum and mean, on every route.

The sum of a float group is the exact sum of its cells, rounded to a double where
that is finite and inf where the exact sum passes the largest double; the mean is
the exact mean rounded, finite where that is. A cell as small as 5e-324 stays in
the sum after cells of 1e308 that cancel. An inf or a NaN cell stays inf or NaN.
The rule holds for the eager group-by, a collected plan of every batch size, a
stream, ``collect_async``, ``collect_all``, a plan that filters first (by a
column compare and by a mask), a computed value, a plan that spills, and a
process under a hard memory cap.

========================  =========================================================
what                      test
========================  =========================================================
every route               test_a_float_sum_and_mean_follow_one_rule_on_every_route
a filter in the fold      test_a_filtered_single_sum_or_mean_follows_the_rule
no key                    test_a_float_sum_and_mean_with_no_key_follow_the_rule
a hard cap                test_a_hard_cap_keeps_the_rule_on_every_route
a cap with no room        test_a_cap_with_no_room_for_the_parts_fails_cleanly
a tiny cell               test_a_tiny_cell_stays_in_a_sum_after_cells_that_cancel
========================  =========================================================
"""

import math
import os
import subprocess
import sys
from fractions import Fraction

import numpy as np
import pytest

from dftracer.utils import DataFrame, col, collect_all

INF = float("inf")
M = 1e308

CASES = {
    "four_up_down": [M, M, -M, -M],
    "down_up_up_down": [-M, M, M, -M],
    "tiny_after": [M, M, -M, -M, 5e-324],
    "tiny_310": [M, M, -M, -M, 1e-310],
    "two_up": [M, M],
    "four_up": [M] * 4,
    "tiny_mid": [-M, M, M, -M, 1e-310],
    "three_up_down": [M, M, M, -M],
    "neg_overflow": [-M, -M, -M, M],
    "up_up_down": [M, M, -M],
    "down_up_up": [-M, M, M],
    "up_down_up": [M, -M, M],
    "five_up_down": [M, M, M, -M, -M],
    "up_up_down_five": [M, M, -M, 5.0],
    "near_max": [1.7e308, 1.7e308, -1.6e308, 1e300],
}

# (rows, rows between the cells): the cells sit in one batch, or far apart.
SHAPES = [(None, 1), (12288, 1), (12288, 2500), (131079, 20000)]
BIG_CASES = {"four_up_down", "tiny_after", "three_up_down", "up_up_down", "near_max"}


def _exact(values, mean):
    total = sum(Fraction(v) for v in values)
    if mean:
        total /= len(values)
    try:
        return float(total)
    except OverflowError:
        return INF if total > 0 else -INF


def _padded(values, n, spread):
    out = np.zeros(n)
    out[np.arange(len(values)) * spread] = values
    return out


def _frame(values, n, spread):
    """A group 0 of `n` rows with `values` in it, and a group 1 of ten small rows."""
    n = len(values) if n is None else n
    v = np.append(_padded(values, n, spread), np.arange(1.0, 11.0))
    k = np.append(np.zeros(n, dtype=np.int64), np.ones(10, dtype=np.int64))
    return DataFrame({"k": k, "v": v, "x": np.ones(n + 10)})


def _stream(plan, batch):
    rows = [row for frame in plan.stream(batch) for row in frame.to_dicts()]
    return DataFrame({name: [row[name] for row in rows] for name in rows[0]})


def _routes(f, spec):
    plan = f.lazy().group_by("k", *spec)
    kept = f.lazy().filter((col("x") > 0.5) & (col("x") < 5.0)).group_by("k", *spec)
    value = col("v") + 0.0
    return {
        "eager": lambda: f.group_by("k", *spec),
        "collect(0)": lambda: plan.collect(0),
        "collect(1)": lambda: plan.collect(1),
        "collect(4096)": lambda: plan.collect(4096),
        "kept": lambda: kept.collect(0),
        "kept(4096)": lambda: kept.collect(4096),
        "async": lambda: plan.collect_async(4096).get(),
        "collect_all": lambda: collect_all([plan])[0],
        "spill": lambda: plan.memory_budget(65536).collect(4096),
        "stream(1)": lambda: _stream(plan, 1),
        "stream(4096)": lambda: _stream(plan, 4096),
        "computed": lambda: f.group_by("k").agg(
            value.sum().alias("sum_v"), value.mean().alias("mean_v")
        ),
    }


def _same(got, want):
    if want != want:
        return got != got
    if math.isinf(want) or got != got or math.isinf(got):
        return got == want
    return got == want or abs(got - want) <= 1e-9 * abs(want)


def _differences(values, n, spread):
    f = _frame(values, n, spread)
    group = _padded(values, len(values) if n is None else n, spread)
    want = (_exact(group, False), _exact(group, True))
    bad = []
    for how, run in _routes(f, ("sum:v", "mean:v")).items():
        rows = {row["k"]: row for row in run().to_dicts()}
        row, other = rows[0], rows[1]
        if not (_same(other["sum_v"], 55.0) and _same(other["mean_v"], 5.5)):
            bad.append((how, "the other group", other["sum_v"], other["mean_v"]))
        if not (_same(row["sum_v"], want[0]) and _same(row["mean_v"], want[1])):
            bad.append((how, row["sum_v"], row["mean_v"], "want", want))
    return bad


def _shapes():
    for name in CASES:
        for n, spread in SHAPES:
            if n is not None and n > 100000 and name not in BIG_CASES:
                continue
            yield pytest.param(name, n, spread, id=f"{name}-{n}-{spread}")


@pytest.mark.parametrize(("name", "n", "spread"), list(_shapes()))
def test_a_float_sum_and_mean_follow_one_rule_on_every_route(name, n, spread):
    assert _differences(CASES[name], n, spread) == []


@pytest.mark.parametrize("spec", ["sum:v", "mean:v"])
@pytest.mark.parametrize("name", ["four_up_down", "tiny_after", "two_up", "four_up", "up_up_down"])
@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_a_filtered_single_sum_or_mean_follows_the_rule(name, spec, batch):
    values = CASES[name]
    f = _frame(values, 12288, 2500)
    group = _padded(values, 12288, 2500)
    mean = spec.startswith("mean")
    got = f.lazy().filter(col("x") > 0.5).group_by("k", spec).collect(batch).to_dicts()
    row = {r["k"]: r for r in got}[0]
    assert _same(row[spec.replace(":", "_")], _exact(group, mean))


@pytest.mark.parametrize("n", [12288, 131079])
@pytest.mark.parametrize(
    "name", ["four_up_down", "tiny_after", "four_up", "up_up_down", "near_max"]
)
def test_a_float_sum_and_mean_with_no_key_follow_the_rule(name, n):
    values = CASES[name]
    spread = 2500 if n < 100000 else 20000
    group = _padded(values, n, spread)
    f = DataFrame({"v": group})
    want = (_exact(group, False), _exact(group, True))
    plan = f.lazy().group_by(None, "sum:v", "mean:v")
    runs = {
        "eager": f.group_by(None, "sum:v", "mean:v"),
        "collect(0)": plan.collect(0),
        "collect(64)": plan.collect(64),
        "collect(4096)": plan.collect(4096),
        "spill": plan.memory_budget(65536).collect(4096),
    }
    if n < 100000:
        runs["collect(1)"] = plan.collect(1)
    for how, out in runs.items():
        row = out.to_dicts()[0]
        assert _same(row["sum_v"], want[0]) and _same(row["mean_v"], want[1]), (how, row, want)


def test_a_tiny_cell_stays_in_a_sum_after_cells_that_cancel():
    v = np.array([M, M, -M, -M, 5e-324])
    f = DataFrame({"k": np.zeros(5, dtype=np.int64), "v": v})
    assert f.group_by("k", "sum:v").to_dicts()[0]["sum_v"] == 5e-324
    assert f.group_by(None, "sum:v").to_dicts()[0]["sum_v"] == 5e-324
    for batch in (0, 1, 2, 4096):
        out = f.lazy().group_by("k", "sum:v").collect(batch)
        assert out.to_dicts()[0]["sum_v"] == 5e-324, batch
    value = col("v") + 0.0
    assert f.group_by("k").agg(value.sum().alias("s")).to_dicts()[0]["s"] == 5e-324


_CAP_SCRIPT = """
import sys
sys.path.insert(0, {here!r})
from test_group_float_sum_routes import CASES, _differences
bad = []
for name in ("four_up_down", "tiny_after", "three_up_down", "up_up_down", "near_max", "four_up"):
    for n, spread in ((12288, 2500), (131079, 20000)):
        bad.extend((name, n, spread, d) for d in _differences(CASES[name], n, spread))
print("differences", len(bad))
for b in bad[:5]:
    print(b)
"""


def _run_under_cap(script, cap):
    env = dict(os.environ, DFTRACER_UTILS_MEM_HARD_LIMIT=str(cap))
    return subprocess.run(
        [sys.executable, "-I", "-c", script],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
    )


def test_a_hard_cap_keeps_the_rule_on_every_route():
    here = os.path.dirname(os.path.abspath(__file__))
    done = _run_under_cap(_CAP_SCRIPT.format(here=here), 256 << 20)
    assert done.returncode == 0, done.stderr[-2000:]
    assert done.stdout.strip().splitlines()[0] == "differences 0", done.stdout[-2000:]


_TIGHT_SCRIPT = """
import numpy as np
from dftracer.utils import DataFrame
n = 6000000
v = np.zeros(n)
v[:4] = [1e308, 1e308, -1e308, -1e308]
f = DataFrame({"v": v})
try:
    row = f.group_by(None, "sum:v", "mean:v").to_dicts()[0]
    print("result", row["sum_v"], row["mean_v"])
except MemoryError as e:
    print("memory", e)
"""


def test_a_cap_with_no_room_for_the_parts_fails_cleanly():
    # The two parts of a column of 6M floats do not fit with the column under
    # 64 MiB: the group-by gives the exact sum or a MemoryError, never an abort.
    done = _run_under_cap(_TIGHT_SCRIPT, 64 << 20)
    assert done.returncode == 0, done.stderr[-2000:]
    line = done.stdout.strip().splitlines()[-1]
    assert line == "result 0.0 0.0" or line.startswith("memory group by: no memory"), line
