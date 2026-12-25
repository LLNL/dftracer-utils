# SPDX-License-Identifier: MIT
"""A join of very many matches, or of very many right rows, stays in its memory.

Each case runs in a process of its own, so the peak of the engine's heap is
that of the join alone and a hard memory limit holds for it only.
"""

import os
import subprocess
import sys

import pytest

_JOIN = """
import numpy as np
from dftracer.utils import DataFrame
# The engine reads NumPy memory in place, so the inputs take none of the cap.
left = DataFrame({{"k": np.zeros({left}, np.int64), "l": np.arange({left})}})
right = DataFrame({{"k": np.zeros({right}, np.int64), "r": np.arange({right})}})
plan = left.lazy()
if {budget}:
    plan = plan.memory_budget({budget})
plan = plan.join(right.lazy(), on="k", how="{how}")
rows = widest = total = 0
try:
    for part in plan.stream(4096):
        rows += len(part)
        widest = max(widest, len(part))
        total += int(part["r"].sum() or 0)
    print("OK", rows, widest, total)
except MemoryError as e:
    print("MemoryError", e)
"""

_RIGHT_ROWS = """
import os
import numpy as np
from dftracer.utils import DataFrame
rows, budget, how, kind = {rows}, {budget}, "{how}", "{kind}"
# A join that spills, for its budget or for a hard cap, gives its rows by part.
spills = 0 < budget < 32 << 20 or "DFTRACER_UTILS_MEM_HARD_LIMIT" in os.environ
ids = np.arange(rows)
right = DataFrame({{"k": ids.astype(np.float64) if kind == "float" else ids, "r": ids}})
if kind == "text":
    right = right.with_column("t", right["r"].cast("string"))
keys = {keys}
left = np.array(keys, right["k"].to_numpy().dtype)
plan = DataFrame({{"k": left, "l": np.arange(len(keys))}}).lazy()
if budget:
    plan = plan.memory_budget(budget)
plan = plan.join(right.lazy(), on="k", how=how, suffix="s")
count = widest = 0
seen = []
lists = {{}}
good = True
try:
    for part in plan.stream(1 << 20):
        count += len(part)
        widest = max(widest, len(part))
        if how == "nest":
            lists.update(zip(part["k"].to_list(), part["s"].to_list()))
            continue
        r = part["r"].to_numpy()
        there = ~np.isnan(r.astype(np.float64))
        seen.append(r[there].astype(np.int64))
        good &= bool((part["k"].to_numpy()[there] == seen[-1]).all())
        if kind == "text":
            good &= bool((part["t"].cast("int64").to_numpy()[there] == seen[-1]).all())
    if how == "nest":
        last = rows - 1
        good = lists == {{0: [{{"k": 0, "r": 0}}], last: [{{"k": last, "r": last}}], rows: []}}
    else:
        seen = np.concatenate(seen)
        # The rows with a match come first, in left order.
        want = np.array([k for k in keys if 0 <= k < rows], np.int64)
        if how in ("outer", "right"):
            want = np.concatenate([want, np.delete(ids, want)])
        if spills:
            seen.sort()
            want.sort()
        good &= np.array_equal(seen, want)
    print("OK", count, widest, good, flush=True)
except MemoryError as e:
    print("MemoryError", e, flush=True)
# Only the join is under test, not the stop of the runtime after it.
os._exit(0)
"""

# The first and the last right row match, and the last left row does not.
_SOME_KEYS = "[0, rows - 1, rows]"

_FLUSH_PEAK = """
import os, resource, sys
import numpy as np
from dftracer.utils import DataFrame
def peak():
    kib = 1024 if sys.platform != "darwin" else 1
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * kib
rows, budget = {rows}, {budget}
ids = np.arange(rows)
left = DataFrame({{"k": ids[:1], "l": ids[:1]}})
plan = left.lazy().memory_budget(budget)
parts = iter(plan.join(DataFrame({{"k": ids, "r": ids}}).lazy(), on="k", how="outer").stream(1 << 20))
count = len(next(parts))
before = peak()
count += sum(len(part) for part in parts)
print(count, peak() - before, flush=True)
os._exit(0)
"""

_TRACE_CROSS = """
import gzip, json, sys
from dftracer.utils import DataFrame
import dftracer.utils as dftu
path = sys.argv[1]
with gzip.open(path, "wt") as out:
    for i in range({right}):
        rec = {{"gtype": "func", "run": "ab", "ts": i, "v": {{"p50": i}}, "count": i % 7}}
        out.write(json.dumps(rec) + "\\n")
right = dftu.trace.TraceViewer(path, record_schema="genesis").duql('gtype == "func"').lazy()
assert right.has_undeclared_columns()
left = DataFrame({{"l": list(range({left}))}}).lazy()
def rows(budget):
    plan = left.memory_budget(budget) if budget else left
    frame = plan.join(right, how="cross").collect(1000)
    return list(frame.columns), frame.to_dicts()
try:
    cut = rows({budget})
    print("OK", len(cut[1]), cut == rows(1 << 60))
except MemoryError as e:
    print("MemoryError", e)
"""


def _run(script, *args, mib=0, threads="4"):
    env = dict(os.environ, DFTRACER_UTILS_THREADS=threads)
    env.pop("DFTRACER_UTILS_MEM_HARD_LIMIT", None)
    if mib:
        env["DFTRACER_UTILS_MEM_HARD_LIMIT"] = str(mib << 20)
    done = subprocess.run(
        [sys.executable, "-I", "-c", script, *map(str, args)],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout.strip().splitlines()[-1]


@pytest.mark.parametrize("how", ["inner", "left", "outer"])
def test_a_budget_cuts_the_matches_of_one_key(how):
    left, right, budget = 8, 100_000, 4 << 20
    out = _run(_JOIN.format(left=left, right=right, budget=budget, how=how)).split()
    assert out[0] == "OK"
    assert int(out[1]) == left * right
    assert int(out[3]) == left * (right * (right - 1) // 2)
    # A row is three 8-byte cells, and a morsel takes a quarter of the budget.
    assert int(out[2]) * 24 <= budget // 4


@pytest.mark.parametrize("threads", ["1", "8"])
def test_a_join_past_a_hard_cap_streams_within_it(threads):
    # The 4 million joined rows take 96 MB.
    left, right = 8, 500_000
    script = _JOIN.format(left=left, right=right, budget=16 << 20, how="inner")
    out = _run(script, mib=64, threads=threads).split()
    assert out[0] == "OK", " ".join(out)
    assert int(out[1]) == left * right


@pytest.mark.parametrize("mib", [4, 8, 12, 16, 20, 24, 32])
@pytest.mark.parametrize("budget", [0, 4 << 20])
def test_a_tight_hard_cap_gives_the_rows_or_a_memory_error(mib, budget):
    left, right = 8, 500_000
    out = _run(_JOIN.format(left=left, right=right, budget=budget, how="inner"), mib=mib)
    assert out.startswith("MemoryError") or out.split()[1] == str(left * right), out


@pytest.mark.parametrize("budget", [16 << 10, 1 << 20])
def test_a_cross_join_with_undeclared_columns_gives_the_same_rows_under_a_budget(tmp_path, budget):
    script = _TRACE_CROSS.format(left=5, right=2000, budget=budget)
    assert _run(script, tmp_path / "g.ndjson.gz") == "OK 10000 True"


@pytest.mark.parametrize("kind", ["int", "text"])
@pytest.mark.parametrize("budget", [0, 4 << 20])
@pytest.mark.parametrize("how", ["outer", "right"])
def test_right_rows_with_no_match_leave_in_the_room_there_is(how, budget, kind):
    rows = 500_000
    want = f"OK {rows + (how == 'outer')}"
    script = _RIGHT_ROWS.format(rows=rows, budget=budget, how=how, kind=kind, keys=_SOME_KEYS)
    # The text input alone takes up to 30 MiB.
    for mib in (8, 12, 16, 20, 24, 28, 32, 40, 48, 64, 256)[6 * (kind == "text") :]:
        out = _run(script, mib=mib)
        assert out.startswith("MemoryError") or (out.startswith(want) and out.endswith("True")), (
            mib,
            out,
        )
    assert out.startswith("OK"), out


@pytest.mark.parametrize(
    ("how", "kind", "rows", "caps"),
    [
        ("lookup", "int", 1_000_000, (8, 16, 24, 28, 32, 36, 40, 64, 256)),
        ("lookup", "int", 4_000_000, (170, 180, 190, 200, 512)),
        ("lookup", "float", 500_000, (8, 16, 24, 32, 40, 48, 64, 96, 256)),
        ("nest", "float", 500_000, (8, 16, 24, 32, 40, 48, 64, 96, 256)),
    ],
)
def test_the_index_of_a_lookup_or_a_nest_asks_for_its_room(how, kind, rows, caps):
    script = _RIGHT_ROWS.format(rows=rows, budget=0, how=how, kind=kind, keys=_SOME_KEYS)
    for mib in caps:
        out = _run(script, mib=mib)
        done = out.startswith("OK 3 ") and out.endswith("True")
        assert done or out.startswith("MemoryError"), (mib, out)
    assert out.startswith("OK"), out


@pytest.mark.parametrize("budget", [32 << 20, 1 << 20])
@pytest.mark.parametrize("how", ["outer", "right"])
def test_a_budget_cuts_the_right_rows_with_no_match(how, budget):
    # The first budget holds the right side, and the second one spills it.
    rows = 500_000
    out = _run(
        _RIGHT_ROWS.format(rows=rows, budget=budget, how=how, kind="int", keys=_SOME_KEYS)
    ).split()
    assert out[0] == "OK" and out[3] == "True", " ".join(out)
    assert int(out[2]) * 24 <= budget // 4


@pytest.mark.parametrize("how", ["outer", "right"])
def test_right_rows_with_no_match_follow_the_left_rows_in_order(how):
    out = _run(_RIGHT_ROWS.format(rows=500_000, budget=0, how=how, kind="text", keys=_SOME_KEYS))
    assert out == f"OK {500_000 + (how == 'outer')} 499998 True"


@pytest.mark.parametrize("keys", ["[]", "[-1, -2]"])
@pytest.mark.parametrize("how", ["outer", "right"])
def test_right_rows_leave_when_none_has_a_match(how, keys):
    rows = 500_000
    count = rows + (2 if how == "outer" and keys != "[]" else 0)
    for budget in (0, 32 << 20, 1 << 20):
        script = _RIGHT_ROWS.format(rows=rows, budget=budget, how=how, kind="int", keys=keys)
        out = _run(script).split()
        assert out[:2] == ["OK", str(count)] and out[3] == "True", (budget, out)
        assert not budget or int(out[2]) * 24 <= budget // 4, (budget, out)
    script = _RIGHT_ROWS.format(rows=rows, budget=0, how=how, kind="int", keys=keys)
    for mib in (8, 16, 24, 32, 64):
        out = _run(script, mib=mib)
        done = out.startswith(f"OK {count} ") and out.endswith("True")
        assert done or out.startswith("MemoryError"), (mib, out)
    assert out.startswith("OK"), out


@pytest.mark.serial
@pytest.mark.skipif(sys.platform == "win32", reason="peak memory is read with resource")
def test_the_right_rows_with_no_match_take_no_more_than_the_budget():
    # All of them at once take 160 MB, and the right side fits the budget.
    rows, budget = 4_000_000, 64 << 20
    count, grown = map(int, _run(_FLUSH_PEAK.format(rows=rows, budget=budget)).split())
    assert count == rows
    assert grown < budget
