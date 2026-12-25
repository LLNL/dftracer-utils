# SPDX-License-Identifier: MIT
"""A compiled plugin's buffers come from the host heap, and a refused one fails
the run with out of memory: it never changes a result. Each test refuses every
host allocation of a run in turn, the first, then the second and so on, so no
order of threads decides which one fails."""

import ctypes
import os
import sys
from dataclasses import dataclass

import pytest

from dftracer.utils import errors, jit
from dftracer.utils.jit._package import compile_plugin
from dftracer.utils.jit._plugin import JitPlugin
from dftracer.utils.plugins import Plugins
from dftracer.utils.store import Store

from .jit_common import STD_PIDS, requires_cxx, trace_dir, write_trace

pa = pytest.importorskip("pyarrow")

pytestmark = requires_cxx

# The host alloc helper as the plugin source has it, and in its place one that
# counts the calls and refuses the one the test names.
_ALLOC = "    return m ? m->alloc(host->h, (uint64_t)bytes, 16u) : NULL;"
_REFUSING_ALLOC = (
    "    const unsigned long _call = dftu_test_calls.fetch_add(1) + 1;\n"
    "    if (_call == dftu_test_refuse_at.load()) return NULL;\n" + _ALLOC
)
_COUNTERS = """#include <atomic>
static std::atomic<unsigned long> dftu_test_calls{0};
static std::atomic<unsigned long> dftu_test_refuse_at{0};
static std::atomic<unsigned long> dftu_test_effects[3];
static void dftu_test_note(int kind) { dftu_test_effects[kind].fetch_add(1); }
extern "C" void dftu_test_refuse(unsigned long at) {
    dftu_test_calls.store(0);
    dftu_test_refuse_at.store(at);
    for (auto& e : dftu_test_effects) e.store(0);
}
extern "C" unsigned long dftu_test_alloc_calls(void) { return dftu_test_calls.load(); }
extern "C" unsigned long dftu_test_effect(int kind) { return dftu_test_effects[kind].load(); }
"""

# Each host side effect of a batch, counted where the plugin makes it: a port
# publish, an accumulator update and a store commit.
_EFFECTS = (
    ("_ports->publish(host->h,", "dftu_test_note(0), _ports->publish(host->h,"),
    (
        "_agg->agg_accumulate(ctx, host->h,",
        "(dftu_test_note(1), _agg)->agg_accumulate(ctx, host->h,",
    ),
    (
        "s->e->commit_group(s->ctx, s->h, group, n);",
        "(dftu_test_note(2), s->e)->commit_group(s->ctx, s->h, group, n);",
    ),
)


def _expose_dataframe_abi() -> None:
    """On Linux the dataframe library that the extension pulled in sits in its
    local scope, so a plugin opened here, before the host opens it, would not
    find the dataframe ABI. Promote it as the host does before its dlopen."""
    if not sys.platform.startswith("linux"):
        return
    with open("/proc/self/maps") as maps:
        paths = {line.split()[-1] for line in maps if "libdftracer_utils_dataframe" in line}
    for path in paths:
        ctypes.CDLL(path, mode=os.RTLD_NOLOAD | os.RTLD_GLOBAL)


class _Refusing:
    """``cls`` built with the refusing helper, and the knob of its library."""

    def __init__(self, cls: type) -> None:
        spec: JitPlugin = cls._jit_plugin  # ty: ignore[unresolved-attribute]
        assert spec.source.count(_ALLOC) == 1
        source = _COUNTERS + spec.source.replace(_ALLOC, _REFUSING_ALLOC)
        for old, new in _EFFECTS:
            source = source.replace(old, new)
        clone = JitPlugin(
            spec.name, source, spec.renames, spec.result_names, spec.shippable, spec.lowering
        )
        self.source = source
        # Same name, so a config keyed by the class name still finds it.
        self.cls = type(cls.__name__, (cls,), {"_jit_plugin": clone})
        # The host opens the same library, so the knob reaches its counters.
        _expose_dataframe_abi()
        self.lib = ctypes.CDLL(compile_plugin(clone))
        self.lib.dftu_test_refuse.argtypes = [ctypes.c_ulong]
        self.lib.dftu_test_alloc_calls.restype = ctypes.c_ulong
        self.lib.dftu_test_effect.argtypes = [ctypes.c_int]
        self.lib.dftu_test_effect.restype = ctypes.c_ulong

    def run(self, at: int, traces: str, config: dict | None, index_dir: str | None = None):
        self.lib.dftu_test_refuse(at)
        return Plugins([self.cls], config=config).run(traces, index_dir=index_dir)

    def calls(self) -> int:
        return int(self.lib.dftu_test_alloc_calls())

    def effects(self) -> tuple[int, int, int]:
        """Publishes, accumulator updates and store commits since the last run."""
        e = self.lib.dftu_test_effect
        return (int(e(0)), int(e(1)), int(e(2)))


def _rows(run) -> dict:
    out = {}
    for name, value in run.results.items():
        if isinstance(value, bytes):
            out[name] = value
            continue
        table = pa.table(value).to_pydict()
        cols = sorted(table)
        out[name] = sorted(zip(*(table[c] for c in cols)), key=repr)
    return out


def _check_each_refusal(cls: type, traces: str, config: dict | None = None) -> int:
    expected = _rows(Plugins([cls], config=config).run(traces))
    refusing = _Refusing(cls)
    assert _rows(refusing.run(0, traces, config)) == expected
    total = refusing.calls()
    assert total > 0
    for at in range(1, total + 1):
        with pytest.raises(MemoryError, match="out of memory"):
            refusing.run(at, traces, config)
    # Past the last allocation nothing is refused.
    assert _rows(refusing.run(total + 1, traces, config)) == expected
    return total


@jit.plugin
class GuardedProduct:
    by_name = jit.map(key=(jit.str_,), value=jit.count())
    m = jit.map(key=(jit.i64,), value=dict(cnt=jit.count(), lo=jit.min()))

    @jit.each_event
    def step(self, e):
        if e.dur > 20:
            self.by_name[(e.name,)] += 1
            self.m[(e.pid,)].cnt += 1
            self.m[(e.pid,)].lo.observe(e.dur)


def test_each_refused_buffer_of_a_guarded_product_fails_the_run():
    src = _Refusing(GuardedProduct).source
    # The run makes a selection, string columns, a product bitmap and rows.
    assert "uint32_t* _sel = (uint32_t*)dftu_jit_alloc(host" in src
    assert "dftu_jit_bitmap(host" in src
    assert "dftu_jit_str_col(host" in src
    assert "_k0_by_name = (dftu_str*)dftu_jit_alloc(host" in src
    traces = trace_dir(write_trace, 40, STD_PIDS, ["fileA", "fileB"])
    assert _check_each_refusal(GuardedProduct, traces) >= 8


@dataclass(frozen=True)
class _Cfg:
    path: str = ""


@jit.plugin
class LoopRows:
    config: _Cfg
    lines = jit.map(key=(jit.str_,), value=jit.count())

    @jit.each_event
    def step(self, e):
        with jit.open(self.config.path) as f:
            for line in f:
                self.lines[(line,)] += 1


def test_each_refused_growth_of_loop_rows_fails_the_run(tmp_path):
    lines = tmp_path / "lines.txt"
    lines.write_text("".join(f"line{i}\n" for i in range(300)), encoding="utf-8")
    config = {"LoopRows": {"path": str(lines)}}
    # The rows outgrow the batch, so the buffers grow on the host heap.
    assert "int _gok = 1;" in _Refusing(LoopRows).source
    traces = trace_dir(write_trace, 3, STD_PIDS, ["fileA"])
    assert _check_each_refusal(LoopRows, traces, config) >= 4


@jit.plugin
class OneBatchTxn:
    runs: jit.Store[int, int]
    sig = jit.publish(of=jit.u64)
    first = jit.map(key=(jit.i64,), value=jit.count())
    second = jit.map(key=(jit.str_,), value=jit.count())

    @jit.each_event
    def step(self, e):
        self.first[(e.pid,)] += 1
        self.second[(e.name,)] += 1
        self.sig += 1
        self.runs.put(e.pid, 1)


def test_a_refused_buffer_leaves_no_effect_of_its_batch(tmp_path):
    refusing = _Refusing(OneBatchTxn)
    # A later map's string column comes after the first map's frame.
    assert "dftu_jit_str_col(host" in refusing.source
    traces = trace_dir(write_trace, 12, STD_PIDS, ["fileA"])
    idx = str(tmp_path / "idx")
    refusing.run(0, traces, None, idx)
    total = refusing.calls()
    # One batch: one publish, both maps fold once, one store commit.
    assert refusing.effects() == (1, 2, 1)
    for at in range(1, total + 1):
        with pytest.raises(MemoryError, match="out of memory"):
            refusing.run(at, traces, None, idx)
        assert refusing.effects() == (0, 0, 0), at
    refusing.run(total + 1, traces, None, idx)
    assert refusing.effects() == (1, 2, 1)


@jit.plugin
class TwoStores:
    first: jit.Store[int, int]
    second: jit.Store[int, int]

    @jit.each_event
    def step(self, e):
        self.first.put(e.pid, 1)
        self.second.put(e.pid, 2)


# The host commit of the group of a batch, and in its place one that refuses it
# as a host I/O error does: every batch is consumed.
_COMMIT = "s->e->commit_group(s->ctx, s->h, group, n)"
_REFUSED_COMMIT = """[&]() -> dftu_status {
                for (uint64_t i = 0; i < n; ++i) s->e->batch_free(group[i]);
                return DFTU_E_IO;
            }()"""


def _two_stores_name() -> str:
    spec: JitPlugin = TwoStores._jit_plugin  # ty: ignore[unresolved-attribute]
    return spec.name


def _two_stores_hold(store: Store, value: int | None) -> list[bool]:
    """If each namespace of ``TwoStores`` holds ``value`` at every pid."""
    snap = store.snapshot()
    held: list[bool] = []
    for attr in ("first", "second"):
        ns = store.namespace(f"plugin.{_two_stores_name()}.{attr}", 1, durable=True, shared=True)
        held.append([snap.get(ns, None, pid) for pid in STD_PIDS] == [value] * len(STD_PIDS))
    return held


def test_a_failed_commit_names_every_store_of_its_batch(tmp_path):
    spec: JitPlugin = TwoStores._jit_plugin  # ty: ignore[unresolved-attribute]
    # One call commits both namespaces.
    assert spec.source.count(_COMMIT) == 1
    clone = JitPlugin(
        spec.name,
        spec.source.replace(_COMMIT, _REFUSED_COMMIT),
        spec.renames,
        spec.result_names,
        spec.shippable,
        spec.lowering,
    )
    refusing = type(TwoStores.__name__, (TwoStores,), {"_jit_plugin": clone})
    traces = trace_dir(write_trace, 12, STD_PIDS, ["fileA"])
    idx = str(tmp_path / "idx")
    with pytest.raises(errors.DFTUtilsIOError, match="stores first, second: the commit failed"):
        Plugins([refusing]).run(traces, index_dir=idx)
    store = Store.open(os.path.join(idx, ".dftindex", "store"))
    assert _two_stores_hold(store, None) == [True, True]


def test_a_store_that_refuses_the_second_namespace_keeps_the_first_out(tmp_path):
    traces = trace_dir(write_trace, 12, STD_PIDS, ["fileA"])
    idx = str(tmp_path / "idx")
    store = Store.open(os.path.join(idx, ".dftindex", "store"))
    second = store.namespace(f"plugin.{_two_stores_name()}.second", 1, durable=True, shared=True)
    # The copy of the scope that this process holds has other parameters than
    # the plugin's batch, so the store refuses that batch.
    with store.batch(second, None, params_hash=7) as batch:
        for pid in STD_PIDS:
            batch.put(pid, 5)
    store.flush()
    with pytest.raises(errors.DFTUtilsError, match="stores first, second: the commit failed"):
        Plugins([TwoStores]).run(traces, index_dir=idx)
    store.flush()
    store.refresh()
    assert _two_stores_hold(store, None) == [True, False]
    assert _two_stores_hold(store, 5) == [False, True]
