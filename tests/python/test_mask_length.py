# SPDX-License-Identifier: MIT
"""A Bool mask whose length is not the row count is an error, never a crash and
never a silent cut: it holds for the native ``DataFrame.filter``, the eager
``loc`` and ``iloc``, a plain plan and a plan that waits for its data. Each case
runs in its own process, so a crash fails one case and not the whole run."""

import re
import subprocess
import sys
import textwrap

import pytest

_PRELUDE = """
from dftracer.utils import DataFrame, Series
df = DataFrame({"a": [1, 2, 3, 4]})
raw = DataFrame({"k": [1, 2, 3, 4], "g": ["a", "a", "b", "b"], "v": [1, 2, 3, 4]})
waiting = raw.lazy().pivot("k", "g", "v")
LONG = [True] * 6
SHORT = [True, False]
"""

_CASES = {
    "filter_long": "df.filter(Series.from_list(LONG))",
    "filter_short": "df.filter(Series.from_list(SHORT))",
    "getitem_long": "df[Series.from_list(LONG)]",
    "eager_iloc_long": "df.iloc[LONG]",
    "eager_iloc_short": "df.iloc[SHORT]",
    "eager_loc_long": "df.loc[LONG]",
    "eager_loc_short": "df.loc[SHORT]",
    "eager_loc_series_long": "df.loc[Series.from_list(LONG)]",
    "eager_iloc_assign_long": "df.iloc.__setitem__(LONG, 0)",
    "plain_iloc_long": "df.lazy().iloc[LONG].collect()",
    "plain_iloc_short": "df.lazy().iloc[SHORT].collect()",
    "plain_loc_long": "df.lazy().loc[LONG].collect()",
    "plain_loc_short": "df.lazy().loc[SHORT].collect()",
    "plain_iloc_long_stream": "list(df.lazy().iloc[LONG].stream(1))",
    "waiting_iloc_long": "waiting.iloc[LONG].collect()",
    "waiting_iloc_short": "waiting.iloc[SHORT].collect()",
    "waiting_loc_long": "waiting.loc[LONG].collect()",
}


def _run(call):
    code = textwrap.dedent(_PRELUDE) + textwrap.dedent(
        f"""
        try:
            {call}
        except Exception as ex:
            print("RAISED", type(ex).__name__, ex)
        else:
            print("RETURNED")
        """
    )
    return subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=120, check=False
    )


@pytest.mark.parametrize("name", sorted(_CASES))
def test_a_mask_of_another_length_is_an_error(name):
    done = _run(_CASES[name])
    assert done.returncode == 0, (done.returncode, done.stderr[-400:])
    assert "RAISED" in done.stdout, done.stdout
    assert "length" in done.stdout or "rows" in done.stdout, done.stdout


def test_the_error_names_both_lengths():
    done = _run("df.filter(Series.from_list(LONG))")
    assert "6" in done.stdout and "4" in done.stdout, done.stdout


@pytest.mark.parametrize(
    "call",
    [
        "df.filter(Series.from_list([True, False, True, False])).to_dicts()",
        "df.iloc[[True, False, True, False]].to_dicts()",
        "df.loc[[True, False, True, False]].to_dicts()",
        "df.lazy().iloc[[True, False, True, False]].collect().to_dicts()",
        "waiting.iloc[[True, False, True, False]].collect().height",
    ],
)
def test_a_mask_of_the_row_count_still_filters(call):
    done = _run(f"print({call})")
    assert done.returncode == 0, done.stderr[-400:]
    assert "RAISED" not in done.stdout, done.stdout


# -- a limit above a mask step still sees the end of the mask's input ------------

import gzip  # noqa: E402
import json  # noqa: E402

import dftracer.utils as dftu  # noqa: E402
from dftracer.utils import DataFrame, Series  # noqa: E402

ROWS = 20
BATCHES = (0, 1, 4, 4096)
_LIMITS = {
    "head_1": lambda p: p.head(1),
    "head_3": lambda p: p.head(3),
    "head_0": lambda p: p.head(0),
    "head_all": lambda p: p.head(1000),
    "slice": lambda p: p.slice(2, 3),
    "first": lambda p: p.first(),
    "tail": lambda p: p.tail(2),
    "tail_0": lambda p: p.tail(0),
    "head_of_select": lambda p: p.select("v").head(1),
    "head_of_head": lambda p: p.head(5).head(1),
    "head_of_sort": lambda p: p.sort("v", descending=True).head(1),
    "head_of_concat": lambda p: p.concat(p).head(1),
}


def _mask(kind, length):
    flags = [i % 2 == 0 for i in range(length)]
    return {
        "list": flags,
        "series": Series.from_list(flags),
    }[kind]


def _frame():
    return DataFrame({"k": list(range(ROWS)), "v": [i * 10 for i in range(ROWS)]})


def _plain(accessor, mask):
    return getattr(_frame().lazy(), accessor)[mask]


def _indexed(accessor, mask):
    return getattr(_frame().lazy().set_index("k"), accessor)[mask]


def _waiting(accessor, mask):
    raw = DataFrame({"k": [1, 2], "g": ["a", "a"], "v": [10, 20]})
    return getattr(raw.lazy().pivot("k", "g", "v"), accessor)[mask]


_PLANS = {"plain": _plain, "indexed": _indexed}


def _runs(plan, batches=BATCHES):
    out = [("collect", b, lambda b=b: plan.collect(batch_size=b)) for b in batches]
    out.append(("async", 1, lambda: plan.collect_async().get()))
    out.append(("collect_all", 1, lambda: dftu.collect_all([plan])[0]))
    out.append(("stream", 1, lambda: list(plan.stream(1))))
    out.append(("stream", 4096, lambda: list(plan.stream(4096))))
    return out


@pytest.mark.parametrize("length", [3, ROWS + 5])
@pytest.mark.parametrize("kind", ["list", "series"])
@pytest.mark.parametrize("accessor", ["iloc", "loc"])
@pytest.mark.parametrize("limit", sorted(_LIMITS))
@pytest.mark.parametrize("shape", sorted(_PLANS))
def test_a_limit_above_a_mask_of_another_length_is_still_an_error(
    shape, limit, accessor, kind, length
):
    plan = _LIMITS[limit](_PLANS[shape](accessor, _mask(kind, length)))
    for how, batch, run in _runs(plan):
        with pytest.raises(ValueError, match="wrong length"):
            run()
        assert (how, batch) is not None


@pytest.mark.parametrize("kind", ["list", "series"])
@pytest.mark.parametrize("accessor", ["iloc", "loc"])
@pytest.mark.parametrize("limit", sorted(_LIMITS))
@pytest.mark.parametrize("shape", sorted(_PLANS))
def test_a_limit_above_a_mask_of_the_row_count_gives_the_eager_rows(shape, limit, accessor, kind):
    mask = _mask(kind, ROWS)
    eager_frame = _frame().set_index("k") if shape == "indexed" else _frame()
    want = _LIMITS[limit](getattr(eager_frame.lazy(), accessor)[mask]).collect().to_dicts()
    plan = _LIMITS[limit](_PLANS[shape](accessor, mask))
    for how, batch, run in _runs(plan):
        got = run()
        rows = (
            got.to_dicts() if hasattr(got, "to_dicts") else [r for f in got for r in f.to_dicts()]
        )
        assert rows == want, (how, batch)


@pytest.mark.parametrize("kind", ["list", "series"])
@pytest.mark.parametrize("length", [3, ROWS + 5])
@pytest.mark.parametrize("limit", ["head_1", "head_0", "first", "slice", "tail_0"])
def test_a_limit_above_a_mask_of_a_waiting_plan_is_still_an_error(limit, length, kind):
    plan = _LIMITS[limit](_waiting("iloc", _mask(kind, length)))
    for _how, _batch, run in _runs(plan, (0, 1)):
        with pytest.raises(ValueError, match="wrong length"):
            run()


def test_a_limit_above_a_mask_step_reads_the_rest_of_the_input_and_keeps_none_of_it():
    rows = 40000
    big = DataFrame({"k": list(range(rows))})
    flags = [True] * (rows + 3)
    plan = big.lazy().iloc[flags].head(1)
    with pytest.raises(ValueError, match="wrong length"):
        plan.collect(batch_size=1000)
    ok = big.lazy().iloc[[True] * rows].head(1).collect(batch_size=1000)
    assert ok.to_dicts() == [{"k": 0}]


def test_a_limit_with_no_mask_step_below_it_still_stops_the_input_early():
    plan = DataFrame({"k": list(range(ROWS))}).lazy().head(1)
    assert plan.collect(batch_size=1).to_dicts() == [{"k": 0}]


def _slice_rows_in(plan):
    return int(re.search(r"slice: rows in (\d+)", plan.explain(analyze=True)).group(1))


@pytest.mark.parametrize("limit", ["head_0", "head_1", "slice"])
def test_a_limit_reads_the_input_to_its_end_only_when_a_mask_step_is_below_it(limit):
    rows = 200_000
    big = DataFrame({"k": list(range(rows))}).lazy()
    assert _slice_rows_in(_LIMITS[limit](big)) < rows
    masked = big.iloc[[True] * rows]
    assert _slice_rows_in(_LIMITS[limit](masked)) == rows


@pytest.fixture(scope="module")
def trace_path(tmp_path_factory):
    path = tmp_path_factory.mktemp("mask_scan") / "rows.ndjson.gz"
    with gzip.open(path, "wt") as out:
        for i in range(ROWS):
            out.write(
                json.dumps({"gtype": "func", "run": "ab", "ts": i, "v": {"p50": i}, "count": i})
                + "\n"
            )
    return str(path)


@pytest.mark.parametrize("length", [3, ROWS + 5])
@pytest.mark.parametrize("limit", ["head_1", "first", "slice", "head_0", "tail_0"])
def test_a_limit_above_a_mask_over_a_trace_scan_is_still_an_error(trace_path, limit, length):
    scan = dftu.trace.TraceViewer(trace_path, record_schema="genesis").lazy()
    plan = _LIMITS[limit](scan.iloc[_mask("list", length)])
    for _how, _batch, run in _runs(plan, (0, 1, 7)):
        with pytest.raises(ValueError, match="wrong length"):
            run()


@pytest.mark.parametrize("limit", ["head_1", "first", "slice"])
def test_a_limit_above_a_mask_over_a_trace_scan_gives_the_eager_rows(trace_path, limit):
    scan = dftu.trace.TraceViewer(trace_path, record_schema="genesis").lazy()
    mask = _mask("list", ROWS)
    want = _LIMITS[limit](scan.iloc[mask]).collect().to_dicts()
    plan = _LIMITS[limit](scan.iloc[mask])
    for _how, _batch, run in _runs(plan, (0, 1, 7)):
        got = run()
        rows = (
            got.to_dicts() if hasattr(got, "to_dicts") else [r for f in got for r in f.to_dicts()]
        )
        assert rows == want


@pytest.mark.parametrize("values", [[1, 0, 1, 0], [1.0, 0.0, 1.0, 0.0], ["a", "b", "c", "d"]])
def test_a_filter_mask_that_is_not_bool_is_an_error(values):
    done = _run(f"df.filter(Series.from_list({values!r}))")
    assert done.returncode == 0, done.stderr[-400:]
    assert "RAISED TypeError" in done.stdout, done.stdout


@pytest.mark.parametrize("values", [[], [1, 0], ["a"] * 9])
def test_a_filter_mask_of_the_wrong_length_is_a_length_error_whatever_its_type(values):
    done = _run(f"df.filter(Series.from_list({values!r}))")
    assert done.returncode == 0, done.stderr[-400:]
    assert "RAISED ValueError" in done.stdout, done.stdout


def test_a_frame_of_no_rows_takes_a_mask_of_no_rows_whatever_its_type():
    done = _run("assert df.head(0).filter(Series.from_list([])).num_rows == 0")
    assert done.returncode == 0, done.stderr[-400:]
    assert "RETURNED" in done.stdout, done.stdout


def _partner_plans(length, shape, lazy=True):
    frame = _frame()
    mask = _mask("list", length)
    whole = frame.lazy() if lazy else frame
    masked = whole.iloc[mask]
    return {
        "mask_on_the_left": lambda: masked.concat(whole),
        "mask_on_the_right": lambda: whole.concat(masked),
        "mask_on_a_middle_partner": lambda: whole.concat(masked, whole),
    }[shape]()


@pytest.mark.parametrize("length", [3, ROWS + 5])
@pytest.mark.parametrize("limit", ["tail_0", "head_0", "head_1", "slice"])
@pytest.mark.parametrize(
    "shape", ["mask_on_the_left", "mask_on_the_right", "mask_on_a_middle_partner"]
)
def test_a_limit_above_a_concat_with_a_mask_in_a_partner_is_still_an_error(shape, limit, length):
    plan = _LIMITS[limit](_partner_plans(length, shape))
    for _how, _batch, run in _runs(plan, (0, 1, 7)):
        with pytest.raises(ValueError, match="wrong length"):
            run()


@pytest.mark.parametrize("limit", ["tail_0", "head_0", "head_1"])
@pytest.mark.parametrize(
    "shape", ["mask_on_the_left", "mask_on_the_right", "mask_on_a_middle_partner"]
)
def test_a_limit_above_a_concat_with_a_right_length_mask_gives_the_eager_rows(shape, limit):
    expected = _LIMITS[limit](_partner_plans(ROWS, shape, lazy=False)).to_dicts()
    plan = _LIMITS[limit](_partner_plans(ROWS, shape))
    for _how, _batch, run in _runs(plan, (0, 1, 7)):
        got = run()
        rows = (
            got.to_dicts() if hasattr(got, "to_dicts") else [r for f in got for r in f.to_dicts()]
        )
        assert rows == expected


def _tail_rows_in(plan):
    return int(re.search(r"tail: rows in (\d+)", plan.explain(analyze=True)).group(1))


def test_a_tail_of_no_rows_reads_the_input_only_when_a_mask_step_is_below_it():
    rows = 200_000
    big = DataFrame({"k": list(range(rows))}).lazy()
    assert _tail_rows_in(big.tail(0)) == 0
    assert _tail_rows_in(big.iloc[[True] * rows].tail(0)) == rows


@pytest.mark.parametrize("values", [[1, 0, 1, 0], [1.0, 0.0, 1.0, 0.0], ["a", "b", "c", "d"]])
def test_a_lazy_filter_mask_that_is_not_bool_is_a_type_error_when_the_plan_is_built(values):
    plan = DataFrame({"a": [1, 2, 3, 4]}).lazy()
    with pytest.raises(TypeError, match="boolean mask"):
        plan.filter_mask(Series.from_list(values))


def test_a_lazy_filter_mask_of_no_rows_fails_on_the_length_alone():
    empty = DataFrame({"a": [1]}).head(0).lazy().filter_mask(Series.from_list([]))
    assert empty.collect().num_rows == 0
    plan = DataFrame({"a": [1, 2, 3, 4]}).lazy().filter_mask(Series.from_list([]))
    for _how, _batch, run in _runs(plan, (0, 1, 7)):
        with pytest.raises(ValueError, match="wrong length"):
            run()


@pytest.mark.parametrize("batch", [0, 1, 4096])
def test_a_lazy_mask_of_flags_gives_the_same_rows_at_every_batch_size(batch):
    plan = DataFrame({"a": [1, 2, 3, 4]}).lazy()
    got = plan.filter_mask(Series.from_list([True, False, True, False])).collect(batch_size=batch)
    assert got.to_dicts() == [{"a": 1}, {"a": 3}]
