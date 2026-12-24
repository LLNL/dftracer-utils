#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Wall-clock of the dataframe engine against pandas, polars and DuckDB on
the same data and the same ops. Two tables: a generic one (filter,
group-by, sort, join, rolling mean, a string predicate, a prefix scan, a
filter + group-by) and a trace-shaped one (ts, dur, pid,
tid, name, cat) with the analyses a trace tool runs: time bucketing, the
slowest calls, per-process and per-call statistics, a category filter with
a duration bound, a session-like gap detection.

Every engine is handed the same Arrow table, so the build cost is outside
the timing; each op runs `--repeat` times and the best is reported, with
the ratio to ours (a ratio above 1 means we are faster). `ours` is spelled
exactly as the pandas column (the same code runs on both); `lazy` is the
same op as a plan on our LazyFrame, collected. DuckDB runs one
SQL statement per op over the table registered as a view and materializes
the result to Arrow. After the timing each engine's result is checked
against ours: the same row count, and column by column the same sorted
values (floats within a tolerance), so a fast wrong answer shows as
`differs`, and how many cores each engine kept busy (its CPU time over
the wall time of one run). `--memory` instead runs every (op, engine) in
its own process and reports how far that process's resident set rose
above its level before the op, sampled continuously from the parent (an
op that holds the GIL cannot hide its peak from an outside sampler);
the tables reach the child as memory-mapped Arrow files and the
allocator's free pages are returned to the kernel before the op, so an
engine can hide little of its footprint in pages left behind by building
its frame (pandas, which copies Arrow into blocks, keeps some).
Each case also names its target: ours and lazy must beat pandas, polars
and DuckDB, and the run prints WIN or the engines that are faster. A
result that differs from ours, or an op of ours that fails, makes the run
exit 1, so a speed fix cannot change an answer unseen. `--only REGEX` runs
the matching cases and `--json FILE` writes the timings, cores and checks.
Run from a venv holding pandas, polars, duckdb and the extension:

    python benchmarks/dataframe_vs_pandas_polars.py --rows 10_000_000
    python benchmarks/dataframe_vs_pandas_polars.py --rows 10_000_000 --memory
    python benchmarks/dataframe_vs_pandas_polars.py --only 'group_by|filter' --json out.json
    python benchmarks/dataframe_vs_pandas_polars.py --threads 1 --only filter
    python benchmarks/dataframe_vs_pandas_polars.py --rows 100_000_000 --repeat 1

`--threads N` caps every engine at N threads (ours, polars and DuckDB; pandas
runs on one), so the work each engine does per thread is compared. The
100M-row run needs about 40 GB: each engine holds its own copy of the inputs.
"""

from __future__ import annotations

import argparse
import gc
import json
import os
import re
import resource
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple


def _threads_flag(argv: Sequence[str]) -> Optional[int]:
    """The `--threads N` value, read before the engines load, since each one
    fixes its pool size when it is imported."""
    for i, a in enumerate(argv):
        if a == "--threads" and i + 1 < len(argv):
            return int(argv[i + 1])
        if a.startswith("--threads="):
            return int(a.split("=", 1)[1])
    return None


THREADS = _threads_flag(sys.argv)
if THREADS is not None:
    os.environ["DFTRACER_UTILS_THREADS"] = str(THREADS)
    os.environ["POLARS_MAX_THREADS"] = str(THREADS)

import duckdb
import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa

import dftracer.utils as dfu
from dftracer.utils import DataFrame, Series, col


def make_table(rows: int, groups: int, seed: int) -> pa.Table:
    rng = np.random.default_rng(seed)
    words = np.array([f"path/to/file_{i:04d}.dat" for i in range(1000)])
    return pa.table(
        {
            "k": rng.integers(0, groups, rows, dtype=np.int64),
            "v": rng.random(rows),
            "n": rng.integers(0, 1_000_000, rows, dtype=np.int64),
            "s": pa.array(words[rng.integers(0, len(words), rows)]),
        }
    )


def make_trace(rows: int, seed: int) -> pa.Table:
    """Events as a trace holds them: ts in microseconds, monotone with
    jitter; dur skewed; a few hundred call names; five categories; 64
    processes with 8 threads each."""
    rng = np.random.default_rng(seed + 2)
    ts = np.cumsum(rng.integers(1, 200, rows, dtype=np.int64))
    dur = (rng.pareto(2.0, rows) * 50 + 1).astype(np.int64)
    names = np.array([f"call_{i:03d}" for i in range(300)])
    cats = np.array(["POSIX", "STDIO", "MPI", "HDF5", "CUDA"])
    return pa.table(
        {
            "ts": ts,
            "dur": dur,
            "pid": rng.integers(0, 64, rows, dtype=np.int64),
            "tid": rng.integers(0, 8, rows, dtype=np.int64),
            "name": pa.array(names[rng.integers(0, len(names), rows)]),
            "cat": pa.array(cats[rng.integers(0, len(cats), rows)]),
        }
    )


def make_right(groups: int, seed: int) -> pa.Table:
    rng = np.random.default_rng(seed + 1)
    return pa.table(
        {
            "k": np.arange(groups, dtype=np.int64),
            "w": rng.random(groups),
        }
    )


def make_names(seed: int) -> pa.Table:
    """One row per trace call name with a weight: the right side of a
    string-keyed join."""
    rng = np.random.default_rng(seed + 3)
    return pa.table(
        {
            "name": pa.array([f"call_{i:03d}" for i in range(0, 300, 2)]),
            "w": rng.random(150),
        }
    )


def make_h2o(rows: int, seed: int) -> pa.Table:
    """The groupby table of the H2O.ai db-benchmark (G1_<rows>_1e2_0_0), as
    its Python port in the polars repository builds it: id1, id2 of 100
    texts, id3 of rows / 100 texts, id4, id5 of 100 ints, id6 of rows / 100
    ints, v1 in [1, 5], v2 in [1, 15], v3 in [0, 100) to 6 digits.
    https://github.com/duckdblabs/db-benchmark (MPL-2.0)"""
    rng = np.random.default_rng(seed + 4)
    k = 100
    nk = max(rows // k, 1)
    small = np.array([f"id{i:03d}" for i in range(1, k + 1)])
    large = np.array([f"id{i:010d}" for i in range(1, nk + 1)])
    return pa.table(
        {
            "id1": pa.array(small[rng.integers(0, k, rows)]),
            "id2": pa.array(small[rng.integers(0, k, rows)]),
            "id3": pa.array(large[rng.integers(0, nk, rows)]),
            "id4": rng.integers(1, k + 1, rows, dtype=np.int64),
            "id5": rng.integers(1, k + 1, rows, dtype=np.int64),
            "id6": rng.integers(1, nk + 1, rows, dtype=np.int64),
            "v1": rng.integers(1, 6, rows, dtype=np.int64),
            "v2": rng.integers(1, 16, rows, dtype=np.int64),
            "v3": np.round(rng.random(rows) * 100, 6),
        }
    )


def make_h2o_join(rows: int, seed: int) -> Dict[str, pa.Table]:
    """The join tables of the db-benchmark (J1_<rows>_NA_0_0): a left table
    with keys id1, id2, id3 of rows / 1e6, rows / 1e3 and rows distinct
    values, the text key id5 of id2, and v1; right tables small, medium and
    big of that many rows. Nine in ten keys are on both sides, one in ten
    only left and one in ten only right, as the benchmark splits them."""
    rng = np.random.default_rng(seed + 5)

    def keys(m: int) -> tuple:
        m = max(m, 10)
        common = np.arange(1, m * 9 // 10 + 1, dtype=np.int64)
        left = np.arange(m * 9 // 10 + 1, m + 1, dtype=np.int64)
        right = np.arange(m + 1, m + m // 10 + 1, dtype=np.int64)
        return np.concatenate([common, left]), np.concatenate([common, right])

    l1, r1 = keys(rows // 1_000_000)
    l2, r2 = keys(rows // 1_000)
    l3, r3 = keys(rows)
    id2 = l2[rng.integers(0, len(l2), rows)]
    x = pa.table(
        {
            "id1": l1[rng.integers(0, len(l1), rows)],
            "id2": id2,
            "id3": l3[rng.integers(0, len(l3), rows)],
            "id5": pa.array(np.char.add("id", id2.astype(str))),
            "v1": np.round(rng.random(rows) * 100, 6),
        }
    )

    def side(r: np.ndarray, extra: Callable[[np.ndarray], Dict[str, Any]]) -> pa.Table:
        r = rng.permutation(r)
        return pa.table({**extra(r), "v2": np.round(rng.random(len(r)) * 100, 6)})

    return {
        "small": side(r1, lambda r: {"id1": r}),
        "medium": side(r2, lambda r: {"id2": r, "id5": pa.array(np.char.add("id", r.astype(str)))}),
        "big": side(r3, lambda r: {"id3": r}),
        "x": x,
    }


def best_of(fn: Callable[[], object], repeat: int) -> float:
    best = float("inf")
    for _ in range(repeat):
        gc.collect()
        t = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - t)
    return best


def _numpy(c: pd.Series) -> np.ndarray:
    if isinstance(c.dtype, pd.DatetimeTZDtype):
        return c.dt.tz_convert("UTC").dt.tz_localize(None).to_numpy()
    # A nullable integer column as Python ints and None, exact past 2**53.
    if pd.api.types.is_integer_dtype(c.dtype) and pd.api.types.is_extension_array_dtype(c.dtype):
        return c.to_numpy(dtype=object, na_value=None)
    return c.to_numpy()


def columns_of(x: Any) -> List[np.ndarray]:
    """A result of any engine as its columns, a scalar as one cell."""
    if isinstance(x, (DataFrame, Series)):
        x = x.to_pandas()
    elif isinstance(x, pl.DataFrame):
        x = x.to_arrow()
    if isinstance(x, pa.Table):
        x = x.to_pandas(integer_object_nulls=True)
    if isinstance(x, (pd.DataFrame, pd.Series)):
        # A group key lives in a named index; a filter's index is only the
        # surviving row positions.
        if x.index.names != [None]:
            x = x.reset_index()
        elif isinstance(x, pd.Series):
            return [_numpy(x)]
        return [_numpy(x[c]) for c in x.columns]
    return [np.asarray([x])]


def _is_null(c: Any) -> bool:
    return (
        c is None
        or c is pd.NA
        or c is pd.NaT
        or (isinstance(c, (float, np.floating)) and c != c)
        or (isinstance(c, (np.datetime64, np.timedelta64)) and np.isnat(c))
    )


def _plain_int(c: Any) -> bool:
    return isinstance(c, (int, np.integer)) and not isinstance(c, (bool, np.bool_, np.timedelta64))


def _column(v: np.ndarray) -> Tuple[str, np.ndarray, np.ndarray]:
    """A result column as its kind ("int", "float" or "text"), its values
    and its null mask; a null holds 0 (or "" for text) so that rows sort."""
    if v.dtype.kind in "biu":
        return "int", v, np.zeros(len(v), bool)
    if v.dtype.kind == "f":
        null = np.isnan(v)
        return "float", np.where(null, 0.0, v), null
    if v.dtype.kind in "mM":
        null = np.isnat(v)
        return "int", np.where(null, 0, v.view("i8")), null
    if v.dtype.kind == "c":
        v = v.astype(np.complex128)
    null = np.array([_is_null(c) for c in v], bool)
    cells = [c for c, n in zip(v, null) if not n]
    if v.dtype.kind == "O" and all(_plain_int(c) for c in cells):
        # A nullable integer column: exact, not through float; past 64 bits
        # it compares as text.
        ints = [0 if n else int(c) for c, n in zip(v, null)]
        for dt in (np.int64, np.uint64):
            try:
                return "int", np.array(ints, dtype=dt), null
            except OverflowError:
                pass
    elif v.dtype.kind == "O" and all(
        _plain_int(c) or isinstance(c, (float, np.floating)) for c in cells
    ):
        return "float", np.array([0.0 if n else float(c) for c, n in zip(v, null)]), null
    return "text", _as_text(v, null), null


def _as_text(v: np.ndarray, null: np.ndarray) -> np.ndarray:
    return np.array(["" if n else str(c) for c, n in zip(v, null)])


def _scaled(v: np.ndarray, unit: np.dtype) -> np.ndarray:
    """Times as Python ints in the finer `unit`, None for NaT."""
    step = int(
        np.timedelta64(1, np.datetime_data(v.dtype)[0])
        // np.timedelta64(1, np.datetime_data(unit)[0])
    )
    return np.array(
        [None if np.isnat(c) else int(c.astype(np.int64)) * step for c in v], dtype=object
    )


def _column_pair(x: np.ndarray, y: np.ndarray) -> Tuple[str, Tuple[np.ndarray, ...]]:
    """Both sides of one column under one kind: "int" when both are
    integers, "float" when both are numbers, else "text"."""
    if x.dtype.kind in "mM" and y.dtype.kind == x.dtype.kind:
        # The finer unit on both sides, so the same instant compares equal.
        unit = np.promote_types(x.dtype, y.dtype)
        try:
            x, y = x.astype(unit), y.astype(unit)
        except OverflowError:
            # Past the finer unit's range: exact Python ints in that unit.
            x, y = _scaled(x, unit), _scaled(y, unit)
    kx, vx, nx = _column(x)
    ky, vy, ny = _column(y)
    if kx == ky == "int":
        return "int", (vx, nx, vy, ny)
    if kx != "text" and ky != "text":
        return "float", (vx.astype(float), nx, vy.astype(float), ny)
    if kx != "text":
        vx = _as_text(x, nx)
    if ky != "text":
        vy = _as_text(y, ny)
    return "text", (vx, nx, vy, ny)


def _sig6(x: np.ndarray) -> np.ndarray:
    """Floats at 6 significant digits, so a last-bit difference does not
    reorder rows that tie on every other column."""
    with np.errstate(divide="ignore", invalid="ignore"):
        e = np.floor(np.log10(np.abs(x)))
        step = np.where(np.isfinite(e), 10.0 ** (e - 5), 1.0)
        return np.where(np.isfinite(x), np.round(x / step) * step, x)


ATOL = 1e-9
MATCH_ROWS = 20_000


def _near(x: np.ndarray, y: np.ndarray, rtol: float) -> np.ndarray:
    """Within tolerance of the larger magnitude, so the order of the two
    sides does not matter; an infinity matches only itself."""
    with np.errstate(invalid="ignore"):
        near = np.abs(x - y) <= ATOL + rtol * np.maximum(np.abs(x), np.abs(y))
        return (x == y) | (np.isfinite(x) & np.isfinite(y) & near)


def _match_rows(r: np.ndarray, cols: List[Tuple[np.ndarray, ...]], rtol: float) -> bool:
    """Whether rows `r` of the two sides pair up one to one, each pair close
    on every float column. A row's candidates come from a window on the first
    column; augmenting paths (Kuhn) find the pairing when one exists. Only
    short candidate lists are kept, so a group of near-equal rows costs
    time, not memory. The raw float order is tried first; past that, a group
    of more than MATCH_ROWS rows reports a difference."""

    def raw(side: int) -> np.ndarray:
        keys = [c[2 * side][r] for c in reversed(cols)] + [
            c[2 * side + 1][r] for c in reversed(cols)
        ]
        return r[np.lexsort(tuple(keys))]

    rx, ry = raw(0), raw(1)
    if all(
        ((nx[rx] == ny[ry]) & (nx[rx] | _near(vx[rx], vy[ry], rtol))).all()
        for vx, nx, vy, ny in cols
    ):
        return True
    if len(r) > MATCH_ROWS:
        return False
    vx0, nx0, vy0, ny0 = (a[r] for a in cols[0])
    order = np.lexsort((vy0, ny0))
    ys, yn = vy0[order], ny0[order]
    nulls = order[yn]
    live_ys, live = ys[~yn], order[~yn]

    def candidates(a: int) -> np.ndarray:
        if nx0[a]:
            cand = nulls
        else:
            v = vx0[a]
            if not np.isfinite(v):
                lo = np.searchsorted(live_ys, v, "left")
                hi = np.searchsorted(live_ys, v, "right")
            else:
                # Widened a little, so rounding never drops a pair _near
                # accepts; the check below keeps only real pairs.
                d = (ATOL + rtol * abs(v)) / (1 - rtol) if rtol < 1 else np.inf
                d = d * (1 + 1e-9) + abs(v) * 1e-15
                lo = np.searchsorted(live_ys, v - d, "left")
                hi = np.searchsorted(live_ys, v + d, "right")
            cand = live[lo:hi]
        keep = np.ones(len(cand), bool)
        for vx, nx, vy, ny in cols:
            px, nxa = vx[r[a]], nx[r[a]]
            py, nya = vy[r[cand]], ny[r[cand]]
            keep &= (nya == nxa) & (nxa | _near(np.full(len(cand), px), py, rtol))
        return cand[keep]

    n = len(r)
    match_x, match_y = [-1] * n, [-1] * n
    adj: Dict[int, np.ndarray] = {}
    for u in range(n):
        prev: Dict[int, int] = {}
        stack, found = [u], -1
        while stack and found < 0:
            a = stack.pop()
            cand = adj.get(a)
            if cand is None:
                cand = candidates(a)
                if len(cand) <= 64:
                    adj[a] = cand
            for b in cand:
                b = int(b)
                if b in prev:
                    continue
                prev[b] = a
                if match_y[b] < 0:
                    found = b
                    break
                stack.append(match_y[b])
        if found < 0:
            return False
        b = found
        while True:
            a = prev[b]
            old = match_x[a]
            match_x[a], match_y[b] = b, a
            if a == u:
                break
            b = old
    return True


def compare(ours: Any, theirs: Any, rtol: float, ordered: Optional[int]) -> str:
    """ "ok", or why the two results differ: the column and row counts, then
    the rows as a multiset (both sides sorted by the int and text columns,
    then the floats at 6 digits, then the floats as they are), ints and text
    equal, floats within rtol, nulls in the same rows; `ordered` names a
    column that must be nondecreasing in both. Rows tied on the int and text
    columns that sort apart are paired on their floats as a bipartite
    match."""
    a, b = columns_of(ours), columns_of(theirs)
    if len(a) != len(b):
        return f"differs: {len(a)} vs {len(b)} columns"
    if not a:
        return "ok"
    if len(a[0]) != len(b[0]):
        return f"differs: {len(a[0])} vs {len(b[0])} rows"
    pairs = [_column_pair(np.asarray(x), np.asarray(y)) for x, y in zip(a, b)]
    for i, (kind, (vx, nx, vy, ny)) in enumerate(pairs):
        if ordered == i and kind != "text":
            sx, sy = vx[~nx], vy[~ny]
            if np.any(sx[1:] < sx[:-1]) or np.any(sy[1:] < sy[:-1]):
                return f"differs: column {i} not sorted"
    exact = [i for i, p in enumerate(pairs) if p[0] != "float"]
    floats = [i for i, p in enumerate(pairs) if p[0] == "float"]

    def keys(side: int) -> List[np.ndarray]:
        # Most significant first; np.lexsort wants it last.
        out: List[np.ndarray] = []
        for i in exact:
            v = pairs[i][1]
            out += [v[2 * side + 1], v[2 * side]]
        for i in floats:
            v = pairs[i][1]
            out += [v[2 * side + 1], _sig6(v[2 * side])]
        for i in floats:
            out.append(pairs[i][1][2 * side])
        return out[::-1]

    ia, ib = np.lexsort(tuple(keys(0))), np.lexsort(tuple(keys(1)))
    cols = [(k, (vx[ia], nx[ia], vy[ib], ny[ib])) for k, (vx, nx, vy, ny) in pairs]
    for i in exact:
        vx, nx, vy, ny = cols[i][1]
        if not np.array_equal(nx, ny) or not np.array_equal(vx, vy):
            return f"differs: column {i} values"

    def close(i: int, rx: Any, ry: Any) -> np.ndarray:
        vx, nx, vy, ny = cols[i][1]
        return (nx[rx] == ny[ry]) & (nx[rx] | _near(vx[rx], vy[ry], rtol))

    rows = np.arange(len(ia))
    bad = np.zeros(len(ia), bool)
    for i in floats:
        bad |= ~close(i, rows, rows)
    if not bad.any():
        return "ok"
    # Rows that tie on the exact columns can sort apart when their floats
    # differ within rtol; such a group matches its rows as a bipartite graph.
    same = np.ones(len(ia), bool)
    for i in exact:
        vx, nx = cols[i][1][0], cols[i][1][1]
        same[1:] &= (vx[1:] == vx[:-1]) & (nx[1:] == nx[:-1])
    bounds = np.append(np.flatnonzero(~same | (rows == 0)), len(ia))
    for g in np.unique(np.searchsorted(bounds, np.flatnonzero(bad), side="right") - 1):
        r = np.arange(bounds[g], bounds[g + 1])
        if not _match_rows(r, [cols[i][1] for i in floats], rtol):
            return f"differs: float values in a group of {len(r)} tied rows"
    return "ok"


def cores_used(fn: Callable[[], object]) -> float:
    """CPU time over wall time for one run: how many cores the op kept busy."""
    gc.collect()
    r0 = resource.getrusage(resource.RUSAGE_SELF)
    t = time.perf_counter()
    fn()
    wall = time.perf_counter() - t
    r1 = resource.getrusage(resource.RUSAGE_SELF)
    cpu = (r1.ru_utime - r0.ru_utime) + (r1.ru_stime - r0.ru_stime)
    return cpu / wall if wall > 0 else 0.0


def peak_rss() -> int:
    """The process's peak resident set in bytes."""
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return r if sys.platform == "darwin" else r * 1024


def make_tables(args: argparse.Namespace) -> Dict[str, pa.Table]:
    return {
        "table": make_table(args.rows, args.groups, args.seed),
        "right": make_right(args.groups, args.seed),
        "trace": make_trace(args.rows, args.seed),
        "names": make_names(args.seed),
        "h2o": make_h2o(args.rows, args.seed),
        **{"h2o_" + k: v for k, v in make_h2o_join(args.rows, args.seed).items()},
    }


TABLES = ("table", "right", "trace", "names", "h2o", "h2o_x", "h2o_small", "h2o_medium", "h2o_big")


def mapped_tables(directory: str) -> Dict[str, pa.Table]:
    """The tables a parent wrote as Arrow IPC files, memory-mapped: no
    generation garbage in this process's heap for an op to reuse unseen."""
    out = {}
    for name in TABLES:
        source = pa.memory_map(os.path.join(directory, name + ".arrow"), "r")
        out[name] = pa.ipc.open_file(source).read_all()
    return out


def frame_set(
    ours: Callable[[], Any], pandas: Callable[[], Any], polars: Callable[[], Any]
) -> Dict[str, Callable[[], Any]]:
    """One table's frame per engine as thunks, so an engine that was not
    built is never read."""
    return {"ours": ours, "pandas": pandas, "polars": polars}


def join_case(
    left: Dict[str, Callable[[], Any]],
    right: Dict[str, Callable[[], Any]],
    on: str,
    duck: Callable[[], object],
    how: Optional[str] = None,
) -> Dict[str, Any]:
    kw = {} if how is None else {"how": how}
    return {
        "ours": lambda: left["ours"]().merge(right["ours"](), on=on, **kw),
        "lazy": lambda: left["ours"]().lazy().join(right["ours"]().lazy(), on=on, **kw).collect(),
        "pandas": lambda: left["pandas"]().merge(right["pandas"](), on=on, **kw),
        "polars": lambda: left["polars"]().join(right["polars"](), on=on, **kw),
        "duckdb": duck,
    }


def filter_case(
    frames: Dict[str, Callable[[], Any]],
    column: str,
    pred: Callable[[Any], Any],
    duck: Callable[[], object],
) -> Dict[str, Any]:
    """Rows where `pred(column)` holds; `pred` reads the same on a Series, a
    lazy col() and a polars expression."""
    return {
        "ours": lambda: frames["ours"]()[pred(frames["ours"]()[column])],
        "lazy": lambda: frames["ours"]().lazy().filter(pred(col(column))).collect(),
        "pandas": lambda: frames["pandas"]()[pred(frames["pandas"]()[column])],
        "polars": lambda: frames["polars"]().filter(pred(pl.col(column))),
        "duckdb": duck,
    }


def sort_case(
    frames: Dict[str, Callable[[], Any]],
    by: Any,
    duck: Callable[[], object],
    descending: bool = False,
) -> Dict[str, Any]:
    """Sort by one column name or a list of them."""
    keys = by if isinstance(by, list) else [by]
    asc = {"ascending": False} if descending else {}
    desc = {"descending": True} if descending else {}
    return {
        "ours": lambda: frames["ours"]().sort_values(by, **asc),
        "lazy": lambda: frames["ours"]().lazy().sort(by, **desc).collect(),
        "pandas": lambda: frames["pandas"]().sort_values(by, **asc),
        "polars": lambda: frames["polars"]().sort(*keys, **desc),
        "duckdb": duck,
    }


def reduce_case(
    frames: Dict[str, Callable[[], Any]],
    column: str,
    how: str,
    duck: Callable[[], object],
    **extra: Any,
) -> Dict[str, Any]:
    """One reduction of a column to a scalar."""
    return {
        **extra,
        "ours": lambda: getattr(frames["ours"]()[column], how)(),
        "lazy": lambda: getattr(frames["ours"]().lazy().select(column), how)().collect(),
        "pandas": lambda: getattr(frames["pandas"]()[column], how)(),
        "polars": lambda: getattr(frames["polars"]()[column], how)(),
        "duckdb": duck,
    }


def group_reduce_case(
    frames: Dict[str, Callable[[], Any]],
    key: str,
    column: str,
    how: str,
    duck: Callable[[], object],
    lazy: Optional[Callable[[], Any]] = None,
    **extra: Any,
) -> Dict[str, Any]:
    """`how` of `column` per `key`; `lazy` replaces the default plan."""
    return {
        **extra,
        "ours": lambda: getattr(frames["ours"]().groupby(key)[column], how)(),
        "lazy": lazy
        or (lambda: frames["ours"]().lazy().group_by(key, f"{how}:{column}").collect()),
        "pandas": lambda: getattr(frames["pandas"]().groupby(key)[column], how)(),
        "polars": lambda: frames["polars"]().group_by(key).agg(getattr(pl.col(column), how)()),
        "duckdb": duck,
    }


def per_pid_scan_case(
    frames: Dict[str, Callable[[], Any]],
    column: str,
    how: str,
    polars_how: str,
    duck: Callable[[], object],
) -> Dict[str, Any]:
    """A running op of `column` within each pid, in row order."""
    return {
        "ours": lambda: getattr(frames["ours"]().groupby("pid")[column], how)(),
        "pandas": lambda: getattr(frames["pandas"]().groupby("pid")[column], how)(),
        "polars": lambda: frames["polars"]().select(
            getattr(pl.col(column), polars_how)().over("pid")
        ),
        "duckdb": duck,
    }


def h2o_group_case(
    frames: Dict[str, Callable[[], Any]],
    keys: Any,
    aggs: Dict[str, str],
    duck: Callable[[], object],
) -> Dict[str, Any]:
    """The h2o group-by of `keys` with one aggregate (column -> op) per column."""
    names = keys if isinstance(keys, list) else [keys]
    return {
        "ours": lambda: frames["ours"]().groupby(keys, sort=False).agg(aggs),
        "lazy": lambda: (
            frames["ours"]()
            .lazy()
            .group_by(keys, *[f"{op}:{c}" for c, op in aggs.items()])
            .collect()
        ),
        "pandas": lambda: frames["pandas"]().groupby(keys, sort=False, observed=True).agg(aggs),
        "polars": lambda: (
            frames["polars"]().group_by(*names).agg(*[getattr(pl, op)(c) for c, op in aggs.items()])
        ),
        "duckdb": duck,
    }


def build_cases(
    args: argparse.Namespace, engines: Sequence[str], tables: Optional[Dict[str, pa.Table]] = None
) -> Dict[str, Dict[str, Any]]:
    """The ops per engine over the same Arrow tables, only the named
    engines' frames built. Each case also carries `rtol` (the tolerance for
    its float columns) and `ordered` (a column the result must be sorted
    by) for the correctness check."""
    tables = tables or make_tables(args)
    table, right, trace = tables["table"], tables["right"], tables["trace"]
    names = tables["names"]
    h2o = {k: tables[k] for k in TABLES if k.startswith("h2o")}
    some = [f"call_{i:03d}" for i in range(0, 300, 30)]
    some_sql = ", ".join(f"'{x}'" for x in some)
    lo, hi = (
        int(trace["ts"][len(trace) * 2 // 5].as_py()),
        int(trace["ts"][len(trace) * 3 // 5].as_py()),
    )

    if "ours" in engines or "lazy" in engines:
        ours = DataFrame.from_arrow(table)
        ours_r = DataFrame.from_arrow(right)
        ours_t = DataFrame.from_arrow(trace)
        ours_n = DataFrame.from_arrow(names)
        oh = {k: DataFrame.from_arrow(v) for k, v in h2o.items()}
    if "pandas" in engines:
        pdf = table.to_pandas()
        pdf_r = right.to_pandas()
        pdf_t = trace.to_pandas()
        pdf_n = names.to_pandas()
        ph = {k: v.to_pandas() for k, v in h2o.items()}
    if "polars" in engines:
        plf = pl.from_arrow(table)
        plf_r = pl.from_arrow(right)
        plf_t = pl.from_arrow(trace)
        plf_n = pl.from_arrow(names)
        qh = {k: pl.from_arrow(v) for k, v in h2o.items()}
        assert isinstance(plf, pl.DataFrame) and isinstance(plf_r, pl.DataFrame)
        assert isinstance(plf_t, pl.DataFrame)
    if "duckdb" in engines:
        con = duckdb.connect()
        if THREADS is not None:
            con.execute(f"SET threads = {THREADS}")
        con.register("t", table)
        con.register("r", right)
        con.register("tr", trace)
        con.register("nm", names)
        for k, v in h2o.items():
            con.register(k, v)

    def sql(q: str) -> Callable[[], object]:
        return lambda: con.sql(q).to_arrow_table()

    main_f = frame_set(lambda: ours, lambda: pdf, lambda: plf)
    right_f = frame_set(lambda: ours_r, lambda: pdf_r, lambda: plf_r)
    trace_f = frame_set(lambda: ours_t, lambda: pdf_t, lambda: plf_t)
    names_f = frame_set(lambda: ours_n, lambda: pdf_n, lambda: plf_n)

    def h2o_f(key: str) -> Dict[str, Callable[[], Any]]:
        return frame_set(lambda: oh[key], lambda: ph[key], lambda: qh[key])

    cases: Dict[str, Dict[str, Any]] = {
        "filter v > 0.5": filter_case(
            main_f, "v", lambda c: c > 0.5, sql("SELECT * FROM t WHERE v > 0.5")
        ),
        "group_by k: sum v, mean v": {
            "ours": lambda: ours.groupby("k")["v"].agg(["sum", "mean"]),
            "lazy": lambda: ours.lazy().group_by("k", "sum:v", "mean:v").collect(),
            "pandas": lambda: pdf.groupby("k")["v"].agg(["sum", "mean"]),
            "polars": lambda: plf.group_by("k").agg(
                pl.col("v").sum().alias("sum_v"), pl.col("v").mean().alias("mean_v")
            ),
            "duckdb": sql("SELECT k, sum(v), avg(v) FROM t GROUP BY k"),
        },
        "sort by v": {
            "ordered": 1,
            "ours": lambda: ours.sort_values("v"),
            "lazy": lambda: ours.lazy().sort_by("v").collect(),
            "pandas": lambda: pdf.sort_values("v"),
            "polars": lambda: plf.sort("v"),
            "duckdb": sql("SELECT * FROM t ORDER BY v"),
        },
        "join on k (inner)": join_case(
            main_f,
            right_f,
            "k",
            sql("SELECT * FROM t JOIN r USING (k)"),
            how="inner",
        ),
        "rolling(100).mean of v": {
            "ours": lambda: ours["v"].rolling(100).mean(),
            "lazy": lambda: ours.lazy().select(col("v").rolling_mean(100).alias("v")).collect(),
            "pandas": lambda: pdf["v"].rolling(100).mean(),
            "polars": lambda: plf.select(pl.col("v").rolling_mean(100)),
            "duckdb": sql(
                "SELECT CASE WHEN row_number() OVER () >= 100 THEN "
                "avg(v) OVER (ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) END FROM t"
            ),
        },
        "s contains 'file_00'": {
            "ours": lambda: ours["s"].str.contains("file_00", regex=False),
            "lazy": lambda: (
                ours.lazy().select(col("s").str.contains("file_00").alias("s")).collect()
            ),
            "pandas": lambda: pdf["s"].str.contains("file_00", regex=False),
            "polars": lambda: plf.select(pl.col("s").str.contains("file_00", literal=True)),
            "duckdb": sql("SELECT contains(s, 'file_00') FROM t"),
        },
        "cumsum of n": {
            "ours": lambda: ours["n"].cumsum(),
            "lazy": lambda: ours.lazy().select(col("n").cum_sum().alias("n")).collect(),
            "pandas": lambda: pdf["n"].cumsum(),
            "polars": lambda: plf.select(pl.col("n").cum_sum()),
            "duckdb": sql("SELECT sum(n) OVER (ROWS UNBOUNDED PRECEDING) FROM t"),
        },
        "filter then group_by": {
            "ours": lambda: ours[ours["v"] > 0.5].groupby("k")["v"].sum(),
            "lazy": lambda: ours.lazy().filter(col("v") > 0.5).group_by("k", "sum:v").collect(),
            "pandas": lambda: pdf[pdf["v"] > 0.5].groupby("k")["v"].sum(),
            "polars": lambda: (
                plf.lazy().filter(pl.col("v") > 0.5).group_by("k").agg(pl.col("v").sum()).collect()
            ),
            "duckdb": sql("SELECT k, sum(v) FROM t WHERE v > 0.5 GROUP BY k"),
        },
        # ---- trace analyses ------------------------------------------------
        "trace: 1s time buckets, count + sum dur": {
            "ours": lambda: ours_t.groupby(ours_t["ts"] // 1_000_000 * 1_000_000)["dur"].agg(
                ["count", "sum"]
            ),
            "lazy": lambda: (
                ours_t.lazy().group_by_dynamic("ts", 1_000_000, aggs=["count", "sum:dur"]).collect()
            ),
            "pandas": lambda: pdf_t.groupby(pdf_t["ts"] // 1_000_000 * 1_000_000)["dur"].agg(
                ["count", "sum"]
            ),
            "polars": lambda: plf_t.group_by(
                (pl.col("ts") // 1_000_000 * 1_000_000).alias("b")
            ).agg(pl.len(), pl.col("dur").sum()),
            "duckdb": sql(
                "SELECT ts // 1000000 * 1000000 AS b, count(*), sum(dur) FROM tr GROUP BY b"
            ),
        },
        "trace: slowest 100 calls": {
            "ours": lambda: ours_t.nlargest(100, "dur"),
            "lazy": lambda: ours_t.lazy().topk("dur", 100).collect(),
            "pandas": lambda: pdf_t.nlargest(100, "dur"),
            "polars": lambda: plf_t.top_k(100, by="dur"),
            "duckdb": sql("SELECT * FROM tr ORDER BY dur DESC LIMIT 100"),
        },
        "trace: per (pid, name) mean/max dur": {
            "ours": lambda: ours_t.groupby(["pid", "name"])["dur"].agg(["mean", "max"]),
            "lazy": lambda: (
                ours_t.lazy().group_by(["pid", "name"], "mean:dur", "max:dur").collect()
            ),
            "pandas": lambda: pdf_t.groupby(["pid", "name"])["dur"].agg(["mean", "max"]),
            "polars": lambda: plf_t.group_by("pid", "name").agg(
                pl.col("dur").mean().alias("m"), pl.col("dur").max().alias("x")
            ),
            "duckdb": sql("SELECT pid, name, avg(dur), max(dur) FROM tr GROUP BY pid, name"),
        },
        "trace: POSIX calls over 100us, per name count": {
            "ours": lambda: (
                ours_t[(ours_t["cat"] == "POSIX") & (ours_t["dur"] > 100)].groupby("name").size()
            ),
            "lazy": lambda: (
                ours_t.lazy()
                .filter((col("cat") == "POSIX") & (col("dur") > 100))
                .group_by("name", "count")
                .collect()
            ),
            "pandas": lambda: (
                pdf_t[(pdf_t["cat"] == "POSIX") & (pdf_t["dur"] > 100)].groupby("name").size()
            ),
            "polars": lambda: (
                plf_t.lazy()
                .filter((pl.col("cat") == "POSIX") & (pl.col("dur") > 100))
                .group_by("name")
                .agg(pl.len())
                .collect()
            ),
            "duckdb": sql(
                "SELECT name, count(*) FROM tr WHERE cat = 'POSIX' AND dur > 100 GROUP BY name"
            ),
        },
        "trace: per-pid busy time (sum dur)": group_reduce_case(
            trace_f, "pid", "dur", "sum", sql("SELECT pid, sum(dur) FROM tr GROUP BY pid")
        ),
        "trace: gaps between calls (ts diff), p99": {
            "rtol": 1e-2,
            "ours": lambda: ours_t["ts"].diff().quantile(0.99),
            # The plan's quantile is the streaming sketch, exact to about 1e-3.
            "lazy": lambda: (
                ours_t.lazy()
                .select(col("ts").diff().alias("d"))
                .select(col("d").quantile(0.99))
                .collect()
            ),
            "pandas": lambda: pdf_t["ts"].diff().quantile(0.99),
            "polars": lambda: plf_t.select(pl.col("ts").diff().quantile(0.99)),
            "duckdb": sql(
                "SELECT quantile_cont(d, 0.99) FROM (SELECT ts - lag(ts) OVER () AS d FROM tr)"
            ),
        },
        # ---- directed cases: one hot op each on the trace table ----------
        "filter pid == 7": filter_case(
            trace_f, "pid", lambda c: c == 7, sql("SELECT * FROM tr WHERE pid = 7")
        ),
        "filter cat == 'POSIX'": filter_case(
            trace_f,
            "cat",
            lambda c: c == "POSIX",
            sql("SELECT * FROM tr WHERE cat = 'POSIX'"),
        ),
        "filter name in 10 names": {
            "ours": lambda: ours_t[ours_t["name"].isin(some)],
            "lazy": lambda: ours_t.lazy().filter(col("name").is_in(some)).collect(),
            "pandas": lambda: pdf_t[pdf_t["name"].isin(some)],
            "polars": lambda: plf_t.filter(pl.col("name").is_in(some)),
            "duckdb": sql(f"SELECT * FROM tr WHERE name IN ({some_sql})"),
        },
        "filter ts in a window (20% of rows)": {
            "ours": lambda: ours_t[(ours_t["ts"] >= lo) & (ours_t["ts"] < hi)],
            "lazy": lambda: ours_t.lazy().filter((col("ts") >= lo) & (col("ts") < hi)).collect(),
            "pandas": lambda: pdf_t[(pdf_t["ts"] >= lo) & (pdf_t["ts"] < hi)],
            "polars": lambda: plf_t.filter((pl.col("ts") >= lo) & (pl.col("ts") < hi)),
            "duckdb": sql(f"SELECT * FROM tr WHERE ts >= {lo} AND ts < {hi}"),
        },
        "filter dur > 1000, project ts, dur": {
            "ours": lambda: ours_t[ours_t["dur"] > 1000][["ts", "dur"]],
            "lazy": lambda: ours_t.lazy().filter(col("dur") > 1000).select("ts", "dur").collect(),
            "pandas": lambda: pdf_t[pdf_t["dur"] > 1000][["ts", "dur"]],
            "polars": lambda: (
                plf_t.lazy().filter(pl.col("dur") > 1000).select("ts", "dur").collect()
            ),
            "duckdb": sql("SELECT ts, dur FROM tr WHERE dur > 1000"),
        },
        "end = ts + dur": {
            "ours": lambda: ours_t["ts"] + ours_t["dur"],
            "lazy": lambda: ours_t.lazy().select((col("ts") + col("dur")).alias("end")).collect(),
            "pandas": lambda: pdf_t["ts"] + pdf_t["dur"],
            "polars": lambda: plf_t.select((pl.col("ts") + pl.col("dur")).alias("end")),
            "duckdb": sql("SELECT ts + dur AS e FROM tr"),
        },
        "dur in seconds (dur * 1e-6)": {
            "ours": lambda: ours_t["dur"] * 1e-6,
            "lazy": lambda: ours_t.lazy().select((col("dur") * 1e-6).alias("d")).collect(),
            "pandas": lambda: pdf_t["dur"] * 1e-6,
            "polars": lambda: plf_t.select(pl.col("dur") * 1e-6),
            "duckdb": sql("SELECT dur * 1e-6 FROM tr"),
        },
        "sum of dur": reduce_case(trace_f, "dur", "sum", sql("SELECT sum(dur) FROM tr")),
        "std of dur": reduce_case(
            trace_f, "dur", "std", sql("SELECT stddev_samp(dur) FROM tr"), rtol=1e-6
        ),
        "p99 of dur": {
            # The plan's quantile is the streaming sketch, exact to about 1e-3.
            "rtol": 1e-2,
            "ours": lambda: ours_t["dur"].quantile(0.99),
            "lazy": lambda: ours_t.lazy().select(col("dur").quantile(0.99)).collect(),
            "pandas": lambda: pdf_t["dur"].quantile(0.99),
            "polars": lambda: plf_t["dur"].quantile(0.99, interpolation="linear"),
            "duckdb": sql("SELECT quantile_cont(dur, 0.99) FROM tr"),
        },
        "distinct names (nunique)": {
            "ours": lambda: ours_t["name"].nunique(),
            "lazy": lambda: ours_t.lazy().select(col("name").n_unique()).collect(),
            "pandas": lambda: pdf_t["name"].nunique(),
            "polars": lambda: plf_t["name"].n_unique(),
            "duckdb": sql("SELECT count(DISTINCT name) FROM tr"),
        },
        "value_counts of name": {
            "ours": lambda: ours_t["name"].value_counts(),
            "lazy": lambda: ours_t.lazy().group_by("name", "count").collect(),
            "pandas": lambda: pdf_t["name"].value_counts(),
            "polars": lambda: plf_t["name"].value_counts(),
            "duckdb": sql("SELECT name, count(*) FROM tr GROUP BY name"),
        },
        "group_by cat: count, sum, mean, min, max dur": {
            "rtol": 1e-9,
            "ours": lambda: ours_t.groupby("cat")["dur"].agg(
                ["count", "sum", "mean", "min", "max"]
            ),
            "lazy": lambda: (
                ours_t.lazy()
                .group_by("cat", "count:dur", "sum:dur", "mean:dur", "min:dur", "max:dur")
                .collect()
            ),
            "pandas": lambda: pdf_t.groupby("cat")["dur"].agg(
                ["count", "sum", "mean", "min", "max"]
            ),
            "polars": lambda: plf_t.group_by("cat").agg(
                pl.col("dur").count().alias("c"),
                pl.col("dur").sum().alias("s"),
                pl.col("dur").mean().alias("m"),
                pl.col("dur").min().alias("lo"),
                pl.col("dur").max().alias("hi"),
            ),
            "duckdb": sql(
                "SELECT cat, count(dur), sum(dur), avg(dur), min(dur), max(dur) FROM tr GROUP BY cat"
            ),
        },
        "group_by name: std dur": group_reduce_case(
            trace_f,
            "name",
            "dur",
            "std",
            sql("SELECT name, stddev_samp(dur) FROM tr GROUP BY name"),
            rtol=1e-6,
        ),
        "group_by name: median dur": group_reduce_case(
            trace_f,
            "name",
            "dur",
            "median",
            sql("SELECT name, median(dur) FROM tr GROUP BY name"),
            lazy=lambda: ours_t.lazy().select("name", "dur").group_by("name").median().collect(),
        ),
        "group_by (pid, tid): count": {
            "ours": lambda: ours_t.groupby(["pid", "tid"]).size(),
            "lazy": lambda: ours_t.lazy().group_by(["pid", "tid"], "count").collect(),
            "pandas": lambda: pdf_t.groupby(["pid", "tid"]).size(),
            "polars": lambda: plf_t.group_by("pid", "tid").agg(pl.len()),
            "duckdb": sql("SELECT pid, tid, count(*) FROM tr GROUP BY pid, tid"),
        },
        "group_by pid: nunique name": {
            "ours": lambda: ours_t.groupby("pid")["name"].nunique(),
            "lazy": lambda: ours_t.lazy().group_by("pid").agg(col("name").n_unique()).collect(),
            "pandas": lambda: pdf_t.groupby("pid")["name"].nunique(),
            "polars": lambda: plf_t.group_by("pid").agg(pl.col("name").n_unique()),
            "duckdb": sql("SELECT pid, count(DISTINCT name) FROM tr GROUP BY pid"),
        },
        "group_by (cat, 1s bucket): sum dur": {
            "ours": lambda: ours_t.groupby([ours_t["cat"], ours_t["ts"] // 1_000_000])["dur"].sum(),
            "pandas": lambda: pdf_t.groupby([pdf_t["cat"], pdf_t["ts"] // 1_000_000])["dur"].sum(),
            "polars": lambda: plf_t.group_by("cat", (pl.col("ts") // 1_000_000).alias("b")).agg(
                pl.col("dur").sum()
            ),
            "duckdb": sql("SELECT cat, ts // 1000000 AS b, sum(dur) FROM tr GROUP BY cat, b"),
        },
        "sort by dur descending": sort_case(
            trace_f, "dur", sql("SELECT * FROM tr ORDER BY dur DESC"), descending=True
        ),
        "sort by (pid, ts)": sort_case(
            trace_f, ["pid", "ts"], sql("SELECT * FROM tr ORDER BY pid, ts")
        ),
        "sort by name (string)": sort_case(trace_f, "name", sql("SELECT * FROM tr ORDER BY name")),
        "drop_duplicates (pid, tid)": {
            "ours": lambda: ours_t[["pid", "tid"]].drop_duplicates(),
            "lazy": lambda: ours_t.lazy().select("pid", "tid").unique().collect(),
            "pandas": lambda: pdf_t[["pid", "tid"]].drop_duplicates(),
            "polars": lambda: plf_t.select("pid", "tid").unique(),
            "duckdb": sql("SELECT DISTINCT pid, tid FROM tr"),
        },
        "join on name (string key, inner)": join_case(
            trace_f,
            names_f,
            "name",
            sql("SELECT * FROM tr JOIN nm USING (name)"),
            how="inner",
        ),
        "join on name (string key, left)": join_case(
            trace_f,
            names_f,
            "name",
            sql("SELECT * FROM tr LEFT JOIN nm USING (name)"),
            how="left",
        ),
        "per-pid cumsum of dur": per_pid_scan_case(
            trace_f,
            "dur",
            "cumsum",
            "cum_sum",
            sql(
                "SELECT sum(dur) OVER (PARTITION BY pid ORDER BY ts ROWS UNBOUNDED PRECEDING) FROM tr"
            ),
        ),
        "per-pid ts diff": per_pid_scan_case(
            trace_f,
            "ts",
            "diff",
            "diff",
            sql("SELECT ts - lag(ts) OVER (PARTITION BY pid ORDER BY ts) FROM tr"),
        ),
        "shift(1) of ts": {
            "ours": lambda: ours_t["ts"].shift(1),
            "lazy": lambda: ours_t.lazy().select(col("ts").shift(1).alias("ts")).collect(),
            "pandas": lambda: pdf_t["ts"].shift(1),
            "polars": lambda: plf_t.select(pl.col("ts").shift(1)),
            "duckdb": sql("SELECT lag(ts) OVER (ORDER BY ts) FROM tr"),
        },
        "rolling(100).sum of dur": {
            "ours": lambda: ours_t["dur"].rolling(100).sum(),
            "lazy": lambda: (
                ours_t.lazy().select(col("dur").rolling_sum(100).alias("dur")).collect()
            ),
            "pandas": lambda: pdf_t["dur"].rolling(100).sum(),
            "polars": lambda: plf_t.select(pl.col("dur").rolling_sum(100)),
            "duckdb": sql(
                "SELECT CASE WHEN row_number() OVER (ORDER BY ts) >= 100 THEN "
                "sum(dur) OVER (ORDER BY ts ROWS BETWEEN 99 PRECEDING AND CURRENT ROW)::DOUBLE END FROM tr"
            ),
        },
        "name startswith 'call_1'": {
            "ours": lambda: ours_t["name"].str.startswith("call_1"),
            "lazy": lambda: (
                ours_t.lazy().select(col("name").str.starts_with("call_1").alias("b")).collect()
            ),
            "pandas": lambda: pdf_t["name"].str.startswith("call_1"),
            "polars": lambda: plf_t.select(pl.col("name").str.starts_with("call_1")),
            "duckdb": sql("SELECT starts_with(name, 'call_1') FROM tr"),
        },
        "name upper": {
            "ours": lambda: ours_t["name"].str.upper(),
            "lazy": lambda: (
                ours_t.lazy().select(col("name").str.to_uppercase().alias("n")).collect()
            ),
            "pandas": lambda: pdf_t["name"].str.upper(),
            "polars": lambda: plf_t.select(pl.col("name").str.to_uppercase()),
            "duckdb": sql("SELECT upper(name) FROM tr"),
        },
        "concat trace with itself": {
            "ours": lambda: dfu.concat([ours_t, ours_t]).collect(),
            "lazy": lambda: ours_t.lazy().concat(ours_t.lazy()).collect(),
            "pandas": lambda: pd.concat([pdf_t, pdf_t]),
            "polars": lambda: pl.concat([plf_t, plf_t]),
            "duckdb": sql("SELECT * FROM tr UNION ALL SELECT * FROM tr"),
        },
        "pipeline: end > ts filter, per-pid max end": {
            "ours": lambda: (
                ours_t.assign(end=ours_t["ts"] + ours_t["dur"])
                .query("dur > 50")
                .groupby("pid")["end"]
                .max()
            ),
            "lazy": lambda: (
                ours_t.lazy()
                .with_column("end", col("ts") + col("dur"))
                .filter(col("dur") > 50)
                .group_by("pid", "max:end")
                .collect()
            ),
            "pandas": lambda: (
                pdf_t.assign(end=pdf_t["ts"] + pdf_t["dur"])
                .query("dur > 50")
                .groupby("pid")["end"]
                .max()
            ),
            "polars": lambda: (
                plf_t.lazy()
                .with_columns((pl.col("ts") + pl.col("dur")).alias("end"))
                .filter(pl.col("dur") > 50)
                .group_by("pid")
                .agg(pl.col("end").max())
                .collect()
            ),
            "duckdb": sql("SELECT pid, max(ts + dur) FROM tr WHERE dur > 50 GROUP BY pid"),
        },
        # ---- the H2O.ai db-benchmark questions (groupby q1-q10, join q1-q5) ----
        "h2o groupby q1: sum v1 by id1": h2o_group_case(
            h2o_f("h2o"),
            "id1",
            {"v1": "sum"},
            sql("SELECT id1, sum(v1) AS v1 FROM h2o GROUP BY id1"),
        ),
        "h2o groupby q2: sum v1 by id1:id2": h2o_group_case(
            h2o_f("h2o"),
            ["id1", "id2"],
            {"v1": "sum"},
            sql("SELECT id1, id2, sum(v1) AS v1 FROM h2o GROUP BY id1, id2"),
        ),
        "h2o groupby q3: sum v1 mean v3 by id3": h2o_group_case(
            h2o_f("h2o"),
            "id3",
            {"v1": "sum", "v3": "mean"},
            sql("SELECT id3, sum(v1) AS v1, avg(v3) AS v3 FROM h2o GROUP BY id3"),
        ),
        "h2o groupby q4: mean v1:v3 by id4": h2o_group_case(
            h2o_f("h2o"),
            "id4",
            {"v1": "mean", "v2": "mean", "v3": "mean"},
            sql("SELECT id4, avg(v1), avg(v2), avg(v3) FROM h2o GROUP BY id4"),
        ),
        "h2o groupby q5: sum v1:v3 by id6": h2o_group_case(
            h2o_f("h2o"),
            "id6",
            {"v1": "sum", "v2": "sum", "v3": "sum"},
            sql("SELECT id6, sum(v1), sum(v2), sum(v3) FROM h2o GROUP BY id6"),
        ),
        "h2o groupby q6: median, sd v3 by id4 id5": {
            "rtol": 1e-6,
            "ours": lambda: (
                oh["h2o"].groupby(["id4", "id5"], sort=False).agg({"v3": ["median", "std"]})
            ),
            "lazy": lambda: (
                oh["h2o"]
                .lazy()
                .group_by(["id4", "id5"])
                .agg(col("v3").median().alias("m"), col("v3").std().alias("s"))
                .collect()
            ),
            "pandas": lambda: (
                ph["h2o"]
                .groupby(["id4", "id5"], sort=False, observed=True)
                .agg({"v3": ["median", "std"]})
            ),
            "polars": lambda: (
                qh["h2o"]
                .group_by("id4", "id5")
                .agg(pl.median("v3").alias("m"), pl.std("v3").alias("s"))
            ),
            "duckdb": sql(
                "SELECT id4, id5, quantile_cont(v3, 0.5), stddev(v3) FROM h2o GROUP BY id4, id5"
            ),
        },
        "h2o groupby q7: max v1 - min v2 by id3": {
            "ours": lambda: (lambda g: g["v1"] - g["v2"])(
                oh["h2o"].groupby("id3", sort=False).agg({"v1": "max", "v2": "min"})
            ),
            "lazy": lambda: (
                oh["h2o"]
                .lazy()
                .group_by("id3")
                .agg((col("v1").max() - col("v2").min()).alias("r"))
                .collect()
            ),
            "pandas": lambda: (lambda g: g["v1"] - g["v2"])(
                ph["h2o"].groupby("id3", sort=False, observed=True).agg({"v1": "max", "v2": "min"})
            ),
            "polars": lambda: (
                qh["h2o"].group_by("id3").agg((pl.max("v1") - pl.min("v2")).alias("r"))
            ),
            "duckdb": sql("SELECT id3, max(v1) - min(v2) FROM h2o GROUP BY id3"),
        },
        "h2o groupby q8: largest two v3 by id6": {
            "ours": lambda: (
                oh["h2o"][["id6", "v3"]]
                .sort_values("v3", ascending=False)
                .groupby("id6", sort=False)
                .head(2)
            ),
            "lazy": lambda: (
                oh["h2o"]
                .lazy()
                .select("id6", "v3")
                .sort("v3", descending=True)
                .head_by("id6", 2)
                .collect()
            ),
            "pandas": lambda: (
                ph["h2o"][["id6", "v3"]]
                .sort_values("v3", ascending=False)
                .groupby("id6", sort=False, observed=True)
                .head(2)
            ),
            "polars": lambda: qh["h2o"].group_by("id6").agg(pl.col("v3").top_k(2)).explode("v3"),
            "duckdb": sql("SELECT id6, unnest(max(v3, 2)) FROM h2o GROUP BY id6"),
        },
        "h2o groupby q9: r2 of v1 v2 by id2 id4": {
            "rtol": 1e-6,
            "ours": lambda: (
                oh["h2o"]
                .lazy()
                .group_by(["id2", "id4"])
                .agg((col("v1").corr(col("v2")) ** 2).alias("r2"))
                .collect()
            ),
            "pandas": lambda: (
                ph["h2o"][["id2", "id4", "v1", "v2"]]
                .groupby(["id2", "id4"], sort=False, observed=True)
                .apply(lambda x: x["v1"].corr(x["v2"]) ** 2, include_groups=False)
            ),
            "polars": lambda: (
                qh["h2o"].group_by("id2", "id4").agg((pl.corr("v1", "v2") ** 2).alias("r2"))
            ),
            "duckdb": sql("SELECT id2, id4, pow(corr(v1, v2), 2) FROM h2o GROUP BY id2, id4"),
        },
        "h2o groupby q10: sum v3, count by id1:id6": {
            "ours": lambda: (
                oh["h2o"]
                .groupby(["id1", "id2", "id3", "id4", "id5", "id6"], sort=False)
                .agg({"v3": "sum", "v1": "size"})
            ),
            "lazy": lambda: (
                oh["h2o"]
                .lazy()
                .group_by(["id1", "id2", "id3", "id4", "id5", "id6"], "sum:v3", "count")
                .collect()
            ),
            "pandas": lambda: (
                ph["h2o"]
                .groupby(["id1", "id2", "id3", "id4", "id5", "id6"], sort=False, observed=True)
                .agg({"v3": "sum", "v1": "size"})
            ),
            "polars": lambda: (
                qh["h2o"]
                .group_by("id1", "id2", "id3", "id4", "id5", "id6")
                .agg(pl.sum("v3"), pl.len())
            ),
            "duckdb": sql(
                "SELECT id1, id2, id3, id4, id5, id6, sum(v3), count(*) FROM h2o "
                "GROUP BY id1, id2, id3, id4, id5, id6"
            ),
        },
        "h2o join q1: small inner on int": join_case(
            h2o_f("h2o_x"),
            h2o_f("h2o_small"),
            "id1",
            sql("SELECT * FROM h2o_x JOIN h2o_small USING (id1)"),
        ),
        "h2o join q2: medium inner on int": join_case(
            h2o_f("h2o_x"),
            h2o_f("h2o_medium"),
            "id2",
            sql("SELECT x.*, m.id5 AS id5_right, m.v2 FROM h2o_x x JOIN h2o_medium m USING (id2)"),
        ),
        "h2o join q3: medium left on int": join_case(
            h2o_f("h2o_x"),
            h2o_f("h2o_medium"),
            "id2",
            sql(
                "SELECT x.*, m.id5 AS id5_right, m.v2 FROM h2o_x x LEFT JOIN h2o_medium m USING (id2)"
            ),
            how="left",
        ),
        "h2o join q4: medium inner on text": join_case(
            h2o_f("h2o_x"),
            h2o_f("h2o_medium"),
            "id5",
            sql("SELECT x.*, m.id2 AS id2_right, m.v2 FROM h2o_x x JOIN h2o_medium m USING (id5)"),
        ),
        "h2o join q5: big inner on int": join_case(
            h2o_f("h2o_x"),
            h2o_f("h2o_big"),
            "id3",
            sql("SELECT * FROM h2o_x JOIN h2o_big USING (id3)"),
        ),
    }
    return cases


LIBS = ["ours", "lazy", "pandas", "polars", "duckdb"]
ENGINES = LIBS[2:]


def selected(args: argparse.Namespace, cases: Dict[str, Dict[str, Any]]) -> List[str]:
    pattern = re.compile(args.only) if args.only else None
    return [n for n in cases if pattern is None or pattern.search(n)]


def verdict(times: Dict[str, Optional[float]], mine: str) -> str:
    """WIN when `mine` beats every other engine that ran, else the
    engines that beat it."""
    t = times.get(mine)
    if t is None:
        return "-"
    lost = [lib for lib in ENGINES if times.get(lib) is not None and times[lib] < t]
    return "WIN" if not lost else "LOSS to " + ",".join(lost)


def run_timing(args: argparse.Namespace) -> int:
    """Times, cores and correctness per case; returns 1 when any engine's
    result differs from ours or ours fails, since a fast wrong answer is
    a failure."""
    cases = build_cases(args, LIBS)
    names = selected(args, cases)
    print(f"rows={args.rows:,} groups={args.groups:,} repeat={args.repeat} (best of)")
    print(
        f"{'op':44s} "
        + " ".join(f"{lib:>10s}" for lib in LIBS)
        + "   "
        + " ".join(f"{lib + '/ours':>11s}" for lib in LIBS[1:])
    )
    checks: List[str] = []
    cores: List[str] = []
    verdicts_out: List[str] = []
    records: List[Dict[str, Any]] = []
    failed = False
    for name in names:
        case = cases[name]
        times: Dict[str, Optional[float]] = {}
        for lib in LIBS:
            if lib not in case:
                times[lib] = None
                continue
            try:
                times[lib] = best_of(case[lib], args.repeat)
            except Exception as e:  # noqa: BLE001 - report, keep going
                print(f"{name}: {lib} failed: {e}")
                times[lib] = None
                if lib in ("ours", "lazy"):
                    failed = True
        cells = " ".join(
            f"{times[lib] * 1000:9.1f}ms"
            if times[lib] is not None
            else f"{'fail' if lib in case else '-':>11s}"
            for lib in LIBS
        )
        o = times["ours"]
        ratios = " ".join(
            f"{times[lib] / o:10.2f}x" if o and times[lib] else f"{'-':>11s}" for lib in LIBS[1:]
        )
        print(f"{name:44s} {cells} {ratios}", flush=True)
        used: Dict[str, Optional[float]] = {}
        for lib in LIBS:
            try:
                used[lib] = cores_used(case[lib]) if times[lib] is not None else None
            except Exception:  # noqa: BLE001
                used[lib] = None
        cores.append(
            f"{name:44s} "
            + " ".join(
                f"{used[lib]:10.1f}" if used[lib] is not None else f"{'-':>10s}" for lib in LIBS
            )
        )
        verdicts: Dict[str, str] = {}
        try:
            mine = case["ours"]()
        except Exception as e:  # noqa: BLE001
            mine = None
            failed = True
            verdicts = {lib: f"ours failed: {e}" for lib in LIBS[1:]}
        if mine is not None:
            for lib in LIBS[1:]:
                if times[lib] is None:
                    verdicts[lib] = "-"
                    continue
                try:
                    verdicts[lib] = compare(
                        mine, case[lib](), case.get("rtol", 1e-9), case.get("ordered")
                    )
                except Exception as e:  # noqa: BLE001
                    verdicts[lib] = f"check failed: {e}"
                if verdicts[lib] != "ok":
                    failed = True
        checks.append(f"{name:44s} " + " ".join(f"{lib}: {v}" for lib, v in verdicts.items()))
        verdicts_out.append(
            f"{name:44s} ours: {verdict(times, 'ours'):28s} lazy: {verdict(times, 'lazy')}"
        )
        records.append(
            {
                "case": name,
                "ms": {k: v * 1000 if v is not None else None for k, v in times.items()},
                "cores": used,
                "check": verdicts,
            }
        )
    print()
    print(f"cores kept busy during the op (cpu time / wall, {os.cpu_count()} on this machine):")
    print(f"{'op':44s} " + " ".join(f"{lib:>10s}" for lib in LIBS))
    for line in cores:
        print(line)
    print()
    print(f"target: beat {', '.join(ENGINES)} (WIN, or the engines that are faster):")
    for line in verdicts_out:
        print(line)
    print()
    print("correctness against ours (row count, rows as a multiset):")
    for line in checks:
        print(line)
    if args.json:
        with open(args.json, "w") as f:
            json.dump({"rows": args.rows, "repeat": args.repeat, "cases": records}, f, indent=1)
    if failed:
        print("\nFAILED: a result differs from ours or ours failed", file=sys.stderr)
    return 1 if failed else 0


def run_memory_one(args: argparse.Namespace) -> None:
    """Child of --memory: one (op, engine). Builds, says READY, waits for
    a line, runs the op and says DONE; the parent samples this process's
    resident set in between, from outside, so an op that holds the GIL
    cannot hide its peak from the sampler. After DONE it prints its own
    lower bound: the resident set with the result still held, or the
    kernel's high-water mark, whichever rose more."""
    import psutil

    tables = mapped_tables(args.memory_input)
    case = build_cases(args, [args.memory_engine], tables)[args.memory_case]
    gc.collect()
    release_free_heap()
    me = psutil.Process()
    print("READY", flush=True)
    sys.stdin.readline()
    base = me.memory_info().rss
    before = peak_rss()
    result = case[args.memory_engine]()
    grown = max(peak_rss() - before, me.memory_info().rss - base)
    del result
    print("DONE", flush=True)
    print(grown, flush=True)


def release_free_heap() -> None:
    """Hand the allocator's free pages back to the kernel, so the resident
    set before the op is what the frames take and not what building them
    left behind (which the op would otherwise reuse unseen)."""
    import ctypes

    try:
        libc = ctypes.CDLL(None)
        if sys.platform == "darwin":
            libc.malloc_zone_pressure_relief(None, 0)
        else:
            libc.malloc_trim(0)
    except (OSError, AttributeError):
        pass


def memory_of(cmd: List[str]) -> Optional[int]:
    """Run a --memory-one child and return its op's peak resident growth
    in bytes: the largest sample while it runs minus its level at READY."""
    import psutil

    child = subprocess.Popen(
        cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True
    )
    assert child.stdin is not None and child.stdout is not None
    proc = psutil.Process(child.pid)
    line = child.stdout.readline()
    while line and line.strip() != "READY":
        line = child.stdout.readline()
    if not line:
        child.wait()
        return None
    base = proc.memory_info().rss
    peak = [base]
    done = threading.Event()

    def sample() -> None:
        while not done.is_set():
            try:
                peak[0] = max(peak[0], proc.memory_info().rss)
            except psutil.Error:
                return

    t = threading.Thread(target=sample, daemon=True)
    t.start()
    child.stdin.write("go\n")
    child.stdin.flush()
    line = child.stdout.readline()
    while line and line.strip() != "DONE":
        line = child.stdout.readline()
    done.set()
    t.join()
    grown = child.stdout.readline().strip()
    child.wait()
    if not line:
        return None
    return max(peak[0] - base, int(grown) if grown.isdigit() else 0)


def run_memory(args: argparse.Namespace) -> None:
    tables = make_tables(args)
    all_cases = build_cases(args, [], tables)
    names = selected(args, all_cases)
    print(f"rows={args.rows:,} groups={args.groups:,}: peak RSS growth during the op, MB")
    print(f"{'op':44s} " + " ".join(f"{lib:>10s}" for lib in LIBS))
    with tempfile.TemporaryDirectory() as directory:
        for name, t in tables.items():
            with pa.OSFile(os.path.join(directory, name + ".arrow"), "wb") as sink:
                with pa.ipc.new_file(sink, t.schema) as writer:
                    writer.write_table(t)
        del tables
        for name in names:
            cells = []
            for lib in LIBS:
                if lib not in all_cases[name]:
                    cells.append(f"{'-':>10s}")
                    continue
                cmd = [
                    sys.executable,
                    __file__,
                    "--rows",
                    str(args.rows),
                    "--groups",
                    str(args.groups),
                    "--seed",
                    str(args.seed),
                    "--memory-one",
                    name,
                    lib,
                    "--memory-input",
                    directory,
                ]
                grown = memory_of(cmd)
                cells.append(f"{grown / 2**20:10.1f}" if grown is not None else f"{'fail':>10s}")
            print(f"{name:44s} " + " ".join(cells))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=10_000_000)
    ap.add_argument("--groups", type=int, default=10_000)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--threads", type=int, help="cap every engine at this many threads")
    ap.add_argument("--memory", action="store_true", help="peak RSS growth per (op, engine)")
    ap.add_argument("--only", help="run only the cases whose name matches this regex")
    ap.add_argument("--json", help="also write the timings, cores and checks to this file")
    ap.add_argument("--memory-one", nargs=2, metavar=("CASE", "ENGINE"), help=argparse.SUPPRESS)
    ap.add_argument("--memory-input", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.memory_one:
        args.memory_case, args.memory_engine = args.memory_one
        run_memory_one(args)
    elif args.memory:
        run_memory(args)
    else:
        sys.exit(run_timing(args))


if __name__ == "__main__":
    main()
