# SPDX-License-Identifier: MIT
"""A group-by on each side of a route's cut gives a plain fold's groups.

The cuts: groups that leave the lanes fewer than the pool's threads, a prefix
of a few thousand keys with one hot key before a long tail of new keys (the
by-key driver), text keys of 13 to 16 bytes in every layout (the packed
driver), a compare filter that a group sum reads next (the fold over kept
rows) and blocks of rows that each start with keys of their own (the lanes'
group count joined over every chunk), and a float sum over many dense groups
(the blocked fold's ranges). Each runs over every key type the route takes, eager and collected at
batch sizes 0, 1 and 4096 (64 in place of 1 for the blocked fold), on the
default pool and on 1, 2 and 8 threads. A minimum of -0.0 and +0.0 is -0.0 and a maximum +0.0 on every route, and the
minimum and maximum of NaNs alone is the NaN with the smallest bits.
"""

from __future__ import annotations

import math
import os
import subprocess
import sys
from decimal import Decimal
from functools import lru_cache

import numpy as np
import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, col  # noqa: E402
from dftracer.utils import dftracer_utils_ext as ext  # noqa: E402

SPECS = ("count", "sum:iv", "mean:iv", "min:v", "max:v")
ZERO_SPECS = ("min:z", "max:z")
NAN_SPECS = ("min:w", "max:w")
# Two NaNs that differ in the sign and the payload.
NANS = np.array([0x7FF8000000000001, 0xFFF8000000000000], dtype=np.uint64).view(np.float64)
MODES = ("eager", "collect(0)", "collect(1)", "collect(4096)")

# Key types and the most distinct keys each holds here.
INTS = {
    "int8": (pa.int8(), 200),
    "int16": (pa.int16(), 30000),
    "int32": (pa.int32(), None),
    "int64": (pa.int64(), None),
    "uint8": (pa.uint8(), 250),
    "uint16": (pa.uint16(), 60000),
    "uint32": (pa.uint32(), None),
    "uint64": (pa.uint64(), None),
}
TEXT = ("short", "long", "view", "binary", "binary_view", "dictionary")
OTHER = ("nullable", "decimal")
ALL = (*INTS, *TEXT, *OTHER)
# Not from .common: a child of this file imports it by its own name.
UNDER_VALGRIND = bool(os.environ.get("DFTRACER_UTILS_VALGRIND"))
# The plain builds run every case.
FEW_CASES = UNDER_VALGRIND or bool(os.environ.get("DFTRACER_UTILS_COVERAGE"))
if FEW_CASES:
    MODES, ALL = ("eager", "collect(4096)"), ("int64", "nullable", "long")


def _keys(kind: str, ids: np.ndarray) -> pa.Array:
    """The keys of group ids `ids` as `kind`, one distinct key a distinct id."""
    if kind in INTS:
        typ, _ = INTS[kind]
        base = 0 if kind.startswith("uint") else -100
        return pa.array(ids + base, typ)
    if kind == "nullable":
        return pa.array([None if i % 997 == 0 else int(i) for i in ids.tolist()], pa.int64())
    if kind == "decimal":
        return pa.array([Decimal(int(i) - 5000) / 100 for i in ids.tolist()], pa.decimal128(18, 2))
    if kind == "long":
        return pa.array([f"longkey_{i:012d}" for i in ids.tolist()], pa.string())
    if kind == "dictionary":
        uniq = np.unique(ids)
        at = np.searchsorted(uniq, ids)
        return pa.DictionaryArray.from_arrays(
            pa.array(at, pa.int32()), pa.array([f"k{i:07d}" for i in uniq.tolist()])
        )
    text = [f"k{i:07d}" for i in ids.tolist()]
    if kind == "short":
        return pa.array(text, pa.string())
    if kind == "view":
        return pa.array(text, pa.string_view())
    raw = [t.encode() for t in text]
    return pa.array(raw, pa.binary() if kind == "binary" else pa.binary_view())


def _cap(kind: str, groups: int) -> int:
    most = INTS[kind][1] if kind in INTS else None
    return groups if most is None else min(groups, most)


def _frame(keys: pa.Array, n: int, seed: int) -> tuple[DataFrame, pa.Table]:
    rng = np.random.default_rng(seed)
    table = pa.table(
        {
            "k": keys,
            "iv": pa.array(rng.integers(-1000, 1000, n), pa.int64()),
            "v": pa.array(rng.random(n)),
            "x": pa.array(rng.random(n)),
            # -0.0 on odd rows, +0.0 on even ones.
            "z": pa.array(np.where(np.arange(n) % 2 == 1, -0.0, 0.0)),
            # Only NaNs, the two patterns in runs of seven rows.
            "w": pa.array(NANS[np.arange(n) // 7 % 2]),
        }
    )
    return DataFrame.from_arrow(table), table


def _want(table: pa.Table, keep: np.ndarray | None = None) -> dict:
    """Each key's count, integer sum, minimum and maximum of v, in row order.

    A null key is left out, as the group-by leaves it out by default.
    """
    keys = table.column("k").to_pylist()
    iv = table.column("iv").to_numpy()
    v = table.column("v").to_numpy()
    out: dict = {}
    for r, k in enumerate(keys):
        if k is None or (keep is not None and not keep[r]):
            continue
        g = out.get(k)
        if g is None:
            out[k] = [1, int(iv[r]), float(v[r]), float(v[r])]
        else:
            g[0] += 1
            g[1] += int(iv[r])
            g[2] = min(g[2], float(v[r]))
            g[3] = max(g[3], float(v[r]))
    return out


def _want_zeros(table: pa.Table, keep: np.ndarray | None = None) -> dict:
    """Each key's minimum and maximum of z by its sign bits, in row order."""
    keys = table.column("k").to_pylist()
    neg = np.signbit(table.column("z").to_numpy())
    out: dict = {}
    for r, k in enumerate(keys):
        if k is None or (keep is not None and not keep[r]):
            continue
        lo, hi = out.get(k, (False, True))
        out[k] = (lo or bool(neg[r]), hi and bool(neg[r]))
    return out


def _want_nans(table: pa.Table, keep: np.ndarray | None = None) -> dict:
    """Each key's smallest NaN bits in w, in row order."""
    keys = table.column("k").to_pylist()
    bits = table.column("w").to_numpy().view(np.uint64)
    out: dict = {}
    for r, k in enumerate(keys):
        if k is None or (keep is not None and not keep[r]):
            continue
        b = int(bits[r])
        out[k] = min(out.get(k, b), b)
    return out


def _check_nans(got: dict, want: dict) -> None:
    assert list(got["k"]) == list(want)
    lo = np.asarray(got["min_w"], dtype=np.float64).view(np.uint64)
    hi = np.asarray(got["max_w"], dtype=np.float64).view(np.uint64)
    for row, k in enumerate(got["k"]):
        assert int(lo[row]) == want[k], k
        assert int(hi[row]) == want[k], k


def _check_zeros(got: dict, want: dict) -> None:
    assert list(got["k"]) == list(want)
    for row, k in enumerate(got["k"]):
        lo, hi = want[k]
        assert np.signbit(got["min_z"][row]) == lo, k
        assert np.signbit(got["max_z"][row]) == hi, k


def _run(frame: DataFrame, mode: str, specs=SPECS, where=None):
    lazy = frame.lazy()
    if where is not None:
        lazy = lazy.filter(where)
    if mode == "eager":
        src = frame if where is None else lazy.collect(0)
        return src.group_by("k", *specs).to_arrow().to_pydict()
    batch = int(mode[len("collect(") : -1])
    return lazy.group_by("k", *specs).collect(batch).to_arrow().to_pydict()


def _check(got: dict, want: dict) -> None:
    assert len(got["k"]) == len(want)
    # The groups come in first-seen order.
    assert list(got["k"]) == list(want)
    for row, k in enumerate(got["k"]):
        count, total, lo, hi = want[k]
        assert got["count"][row] == count, k
        assert got["sum_iv"][row] == total, k
        assert math.isclose(got["mean_iv"][row], total / count, rel_tol=1e-12, abs_tol=1e-12), k
        assert got["min_v"][row] == lo, k
        assert got["max_v"][row] == hi, k


def _lane_cut_ids(kind: str) -> np.ndarray:
    # 300,000 rows over 7,500 groups leave 32 rows a group for one lane.
    n = 300_000
    groups = _cap(kind, 7500)
    return np.random.default_rng(3).integers(0, groups, n)


def _hot_prefix_ids(kind: str) -> np.ndarray:
    # A prefix of 16,384 rows with 3,000 keys, one of them on a tenth of the
    # rows, then a tail of new keys.
    n = 400_000
    prefix = 16_384
    rng = np.random.default_rng(4)
    head = rng.integers(1, _cap(kind, 3000), prefix)
    head[rng.random(prefix) < 0.1] = 0
    tail = rng.integers(0, _cap(kind, 60_000), n - prefix)
    return np.concatenate([head, tail])


def _filter_ids(kind: str) -> np.ndarray:
    return np.random.default_rng(9).integers(0, _cap(kind, 1000), 300_000)


def _block_ids(kind: str) -> np.ndarray:
    # 16 hot keys, and each block of 65,536 rows starts with 1,200 keys of its
    # own that a sample of the frame misses. Spread apart, so the lanes hash
    # them and do not number them by range.
    block, blocks, hot, rare = 65_536, 8, 16, 1200
    rows = np.arange(block * blocks)
    at = rows % block
    ids = np.where(at < rare, hot + rows // block * rare + at, rows % hot)
    if kind in INTS and INTS[kind][1] is not None:
        return ids % _cap(kind, hot + blocks * rare)
    return ids * 100_003


IDS = {
    "lanes": _lane_cut_ids,
    "prefix": _hot_prefix_ids,
    "filter": _filter_ids,
    "blocks": _block_ids,
}


# Each test of one case runs after the other, so one case is held at a time:
# all of them together hold over a gigabyte in each process.
@lru_cache(maxsize=1)
def _case(route: str, kind: str) -> tuple[DataFrame, pa.Table, dict, dict, dict]:
    ids = IDS[route](kind)
    frame, table = _frame(_keys(kind, ids), len(ids), len(route))
    keep = table.column("x").to_numpy() > 0.5 if route == "filter" else None
    return frame, table, _want(table, keep), _want_zeros(table, keep), _want_nans(table, keep)


@lru_cache(maxsize=1)
def _text_case(layout: str, width: int) -> tuple[DataFrame, dict, dict, dict]:
    # More rows than sixteen morsels and many groups: the packed driver's
    # shape, with keys on each side of its 16-byte bound.
    n = 17 * 65536 + 7
    ids = np.random.default_rng(7).integers(0, 17_000, n)
    text = [f"k{i:0{width - 1}d}" for i in ids.tolist()]
    typ = {"string": pa.string(), "view": pa.string_view()}.get(layout)
    if typ is None:
        text = [t.encode() for t in text]
        typ = pa.binary() if layout == "binary" else pa.binary_view()
    frame, table = _frame(pa.array(text, typ), n, 8)
    return frame, _want(table), _want_zeros(table), _want_nans(table)


WIDTHS = (12, 13, 16, 17)
LAYOUTS = ("string", "view", "binary", "binary_view")
if FEW_CASES:
    WIDTHS, LAYOUTS = (16, 17), ("string",)


def _check_route(route: str, kind: str, mode: str) -> None:
    """One route over one key type and mode: its values, zeros and NaNs."""
    where = col("x") > 0.5 if route == "filter" else None
    if route == "text":
        layout, width = kind.split(":")
        frame, want, zeros, nans = _text_case(layout, int(width))
    else:
        frame, _, want, zeros, nans = _case(route, kind)
    _check(_run(frame, mode, where=where), want)
    _check_zeros(_run(frame, mode, ZERO_SPECS, where=where), zeros)
    _check_nans(_run(frame, mode, NAN_SPECS, where=where), nans)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", ALL)
def test_groups_past_the_lane_cut_match_a_plain_fold(kind, mode):
    _check_route("lanes", kind, mode)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", ALL)
def test_a_hot_prefix_before_a_tail_of_new_keys_matches_a_plain_fold(kind, mode):
    _check_route("prefix", kind, mode)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("width", WIDTHS)
@pytest.mark.parametrize("layout", LAYOUTS)
def test_text_keys_at_the_packed_bound_match_a_plain_fold(layout, width, mode):
    _check_route("text", f"{layout}:{width}", mode)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", ALL)
def test_a_compare_filter_into_a_group_sum_matches_a_plain_fold(kind, mode):
    _check_route("filter", kind, mode)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", ALL)
def test_keys_new_in_each_block_match_a_plain_fold(kind, mode):
    _check_route("blocks", kind, mode)


@lru_cache(maxsize=1)
def _blocked_case(kind: str) -> tuple[DataFrame, list, np.ndarray, np.ndarray]:
    # Groups too many for the chunked sums, each on two rows: the blocked
    # fold, which splits the groups into ranges, under a float sum and mean.
    groups = _cap(kind, 1_500_000)
    ids = np.random.default_rng(12).permutation(np.tile(np.arange(groups), 2))
    n = len(ids)
    frame, table = _frame(_keys(kind, ids), n, 12)
    v = table.column("v").to_numpy()
    kept = ids % 997 != 0 if kind == "nullable" else np.ones(n, dtype=bool)
    seen, first = np.unique(ids[kept], return_index=True)
    order = seen[np.argsort(first)]
    sums = np.bincount(ids[kept], weights=v[kept], minlength=int(ids.max()) + 1)[order]
    counts = np.bincount(ids[kept], minlength=int(ids.max()) + 1)[order]
    return frame, _keys(kind, order).to_pylist(), counts, sums


def _check_blocked(kind: str, mode: str) -> None:
    frame, keys, counts, sums = _blocked_case(kind)
    spills = ext._group_by_spills()
    got = _run(frame, mode, ("sum:v", "mean:v"))
    # A plan that spills gives its groups in part order. It spills when little
    # memory is free.
    if got["k"] != keys and ext._group_by_spills() != spills:
        at = {k: i for i, k in enumerate(keys)}
        assert len(got["k"]) == len(keys)
        assert set(got["k"]) == set(keys)
        rows = [at[k] for k in got["k"]]
        counts, sums = counts[rows], sums[rows]
    else:
        assert got["k"] == keys
    assert np.allclose(got["sum_v"], sums, rtol=1e-9, atol=0)
    assert np.allclose(got["mean_v"], sums / counts, rtol=1e-9, atol=0)


# The key types the blocked fold takes: integers, nulls among them.
BLOCKED = ("int64",) if FEW_CASES else (*INTS, "nullable")
# A batch of one row gives a frame per group, which is gigabytes for these.
BLOCKED_MODES = ("eager",) if FEW_CASES else ("eager", "collect(0)", "collect(64)", "collect(4096)")


@pytest.mark.parametrize("mode", BLOCKED_MODES)
@pytest.mark.parametrize("kind", BLOCKED)
def test_a_float_sum_over_many_dense_groups_matches_a_plain_fold(kind, mode):
    _check_blocked(kind, mode)


_ALL_ROUTES = """
import sys
sys.path.insert(0, {here!r})
import test_group_route_cuts as t
cases = [(r, k) for r in ("lanes", "prefix", "filter", "blocks") for k in t.ALL]
cases += [("text", f"{{a}}:{{w}}") for a in t.LAYOUTS for w in t.WIDTHS]
for route, kind in cases:
    for mode in t.MODES:
        t._check_route(route, kind, mode)
for kind in t.BLOCKED:
    for mode in t.BLOCKED_MODES:
        t._check_blocked(kind, mode)
print("ROUTES_OK", len(cases))
"""


@pytest.mark.skipif(UNDER_VALGRIND, reason="Valgrind runs cap a pool at 2 threads")
def test_every_route_matches_a_plain_fold_on_each_pool_size():
    # The routes size their partitions and windows from the pool's threads.
    # The pools run side by side, one process each.
    here = os.path.dirname(os.path.abspath(__file__))
    runs = {
        threads: subprocess.Popen(
            [sys.executable, "-c", _ALL_ROUTES.format(here=here)],
            env=dict(os.environ, DFTRACER_UTILS_THREADS=threads),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for threads in ("1", "2", "8")
    }
    for threads, run in runs.items():
        out, err = run.communicate()
        assert run.returncode == 0, (threads, err[-2000:])
        assert out.strip().splitlines()[-1].startswith("ROUTES_OK"), threads
