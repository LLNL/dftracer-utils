# SPDX-License-Identifier: MIT
"""A plan types a time zone op as the op runs: a Timestamp in the zone of any
length that the zone database holds, and no type for what the op refuses.

==========================  ==========================================================
what                        test
==========================  ==========================================================
a zone of any length        test_a_zone_of_any_length_is_typed_as_the_eager_frame_types_it
a zoned column, localized   test_tz_localize_of_a_column_with_a_zone_is_refused_in_every_run
a zoned column, no zone     test_tz_localize_with_no_zone_turns_a_zoned_column_into_wall_times
an option out of range      test_tz_localize_with_an_option_the_op_refuses_is_refused_in_every_run
a shift, not a whole tick   test_tz_localize_with_a_shift_that_is_not_a_whole_tick_is_refused_in_every_run
an option that is valid     test_tz_localize_with_a_valid_option_is_typed_as_the_eager_frame_types_it
a zoned column, converted   test_with_timezone_of_a_column_with_a_zone_is_typed_as_the_eager_frame_types_it
a name longer than a path   test_a_zone_name_longer_than_any_path_is_refused_with_a_short_error
a name of any size          test_a_zone_name_of_any_size_gives_the_error_class_of_a_short_name
a lost zone, read           test_an_op_that_reads_the_zone_of_a_column_the_database_lacks_is_refused_in_every_run
a lost zone, converted      test_with_timezone_of_a_column_the_database_lacks_is_typed_as_the_eager_frame_types_it
==========================  ==========================================================

Each plan is read at batch 0, 1 and 4096, with collect_async, collect_all and
stream, over no row; a refused op also over its rows.
"""

import datetime
import os
import shutil
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")

from dftracer.utils import DataFrame, Series, col, collect_all  # noqa: E402

from .test_empty_keyless import _typed_runs  # noqa: E402
from .test_owned_arguments import _agree, _snap_frame  # noqa: E402

UNITS = ["s", "ms", "us", "ns"]
LOCALIZE = "dftu.series.tz_localize"
CONVERT = "dftu.series.with_timezone"


def _frame(unit="us", zone=None):
    days = [datetime.datetime(2024, 1, d) for d in (1, 2, 3)]
    return DataFrame.from_arrow(pa.table({"t": pa.array(days, pa.timestamp(unit, tz=zone))}))


def _plan(frame, op, zone, a=0):
    return frame.lazy()._column_op("t", op, text=zone, a=a)


def _zone_of(plan):
    return [f[3] for f in plan.output_schema()]


def _no_column(got):
    return got[0] == "err" or "t" not in (got[1] or [])


def _agree_with_rows(plan, zone):
    """Every run of the plan over no row gives what the same plan gives over
    its rows, read for no row, with its Timestamp in `zone`."""
    want = _snap_frame(lambda: plan.collect(0).head(0))
    assert want[0] == "ok", want
    empty = plan.head(0)
    for how, got in _typed_runs(empty):
        assert _agree(got, want), (how, got, want)
    frames = {f"collect({b})": empty.collect(b) for b in (0, 1, 4096)}
    frames["async"] = empty.collect_async().get()
    frames["collect_all"] = collect_all([empty])[0]
    for b in (1, 4096):
        for frame in empty.stream(b):
            frames[f"stream({b})"] = frame
            break
    for how, frame in frames.items():
        assert _zone_of(frame.lazy()) == [zone], how
    return want


def _refused_in_every_run(plan):
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    assert _zone_of(plan) == [""], plan.output_schema()
    for how, got in _typed_runs(plan):
        assert got == want, (how, got, want)
    for how, got in _typed_runs(plan.head(0)):
        assert _no_column(got), (how, got)
    return want


LENGTHS = {
    "one name": "Zed",
    "one part of 255": "w" * 255,
    "two parts of 128": "x" * 128 + "/" + "y" * 128,
    "six parts of 100": "/".join("v" * 100 for _ in range(6)),
}


@pytest.fixture
def long_zones(tmp_path):
    tzdata = pytest.importorskip("tzdata")
    from dftracer.utils import _tz
    from dftracer.utils import dftracer_utils_ext as ext

    source = Path(next(iter(tzdata.__path__))) / "zoneinfo" / "America" / "New_York"
    for name in LENGTHS.values():
        dest = tmp_path / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, dest)
    ext._tz_set_search_path(str(tmp_path))
    try:
        yield dict(LENGTHS)
    finally:
        _tz.install_search_path()


@pytest.mark.parametrize("op", [CONVERT, LOCALIZE])
@pytest.mark.parametrize("length", sorted(LENGTHS))
def test_a_zone_of_any_length_is_typed_as_the_eager_frame_types_it(long_zones, op, length):
    zone = long_zones[length]
    plan = _plan(_frame(), op, zone)
    assert _zone_of(plan) == [zone]
    want = _agree_with_rows(plan, zone)
    assert want[1] == ["t"], want


ZONED = ["America/New_York", "UTC", "+05:30"]


@pytest.mark.parametrize("unit", UNITS)
@pytest.mark.parametrize("zone", ZONED)
def test_tz_localize_of_a_column_with_a_zone_is_refused_in_every_run(unit, zone):
    plan = _plan(_frame(unit, "Europe/Paris"), LOCALIZE, zone)
    want = _refused_in_every_run(plan)
    assert "already has a timezone" in want[2][0], want


@pytest.mark.parametrize("unit", UNITS)
def test_tz_localize_with_no_zone_turns_a_zoned_column_into_wall_times(unit):
    plan = _plan(_frame(unit, "Europe/Paris"), LOCALIZE, "")
    assert _zone_of(plan) == [""]
    want = _agree_with_rows(plan, "")
    assert want[1] == ["t"], want


OUT_OF_RANGE = {
    "ambiguous 5": 5,
    "ambiguous 255": 255,
    "nonexistent 5": 5 << 8,
    "nonexistent 255": 255 << 8,
}
NOT_A_TICK = {
    "s": (4 << 8) | (1_000_000 << 16),
    "ms": (4 << 8) | (1_000 << 16),
    "us": (4 << 8) | (1 << 16),
}


@pytest.mark.parametrize("zone", ["America/New_York", ""])
@pytest.mark.parametrize("unit", UNITS)
@pytest.mark.parametrize("option", sorted(OUT_OF_RANGE))
def test_tz_localize_with_an_option_the_op_refuses_is_refused_in_every_run(option, unit, zone):
    plan = _plan(_frame(unit), LOCALIZE, zone, OUT_OF_RANGE[option])
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    for how, got in _typed_runs(plan):
        assert got == want, (how, got, want)
    for how, got in _typed_runs(plan.head(0)):
        assert _no_column(got), (how, got)


@pytest.mark.parametrize("zone", ["America/New_York", ""])
@pytest.mark.parametrize("unit", sorted(NOT_A_TICK))
def test_tz_localize_with_a_shift_that_is_not_a_whole_tick_is_refused_in_every_run(unit, zone):
    plan = _plan(_frame(unit), LOCALIZE, zone, NOT_A_TICK[unit])
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    assert "whole number" in want[2][0], want
    for how, got in _typed_runs(plan):
        assert got == want, (how, got, want)
    for how, got in _typed_runs(plan.head(0)):
        assert _no_column(got), (how, got)


@pytest.mark.parametrize("unit", UNITS)
@pytest.mark.parametrize("option", ["ambiguous 4", "nonexistent 3", "shift of an hour"])
def test_tz_localize_with_a_valid_option_is_typed_as_the_eager_frame_types_it(option, unit):
    a = {
        "ambiguous 4": 4,
        "nonexistent 3": 3 << 8,
        "shift of an hour": (4 << 8) | (3_600_000_000_000 << 16),
    }[option]
    plan = _plan(_frame(unit), LOCALIZE, "America/New_York", a)
    assert _zone_of(plan) == ["America/New_York"]
    want = _agree_with_rows(plan, "America/New_York")
    assert want[1] == ["t"], want


@pytest.mark.parametrize("unit", UNITS)
@pytest.mark.parametrize("zone", ZONED)
def test_with_timezone_of_a_column_with_a_zone_is_typed_as_the_eager_frame_types_it(unit, zone):
    plan = _plan(_frame(unit, "Europe/Paris"), CONVERT, zone)
    assert _zone_of(plan) == [zone]
    want = _agree_with_rows(plan, zone)
    assert want[1] == ["t"], want


@pytest.mark.parametrize("op", [CONVERT, LOCALIZE])
@pytest.mark.parametrize("size", [100_000, 3_000_000])
def test_a_zone_name_longer_than_any_path_is_refused_with_a_short_error(op, size):
    plan = _plan(_frame(), op, "Q" * size)
    assert _zone_of(plan) == [""]
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    assert len(want[2][0]) < 300, len(want[2][0])
    for how, got in _typed_runs(plan):
        assert got == want, how


PATH_MAX = os.pathconf("/", "PC_PATH_MAX")
SIZES = [10, 300, PATH_MAX - 1, PATH_MAX, PATH_MAX + 1, 100_000]
STAMP = datetime.datetime(2024, 1, 2)
# A name that no directory holds, and a name with a fault in it.
FILLS = {"unknown": "Q", "invalid": "!"}
NAME_PATHS = {
    "series with_timezone": lambda n: Series([STAMP]).with_timezone(n),
    "series tz_localize": lambda n: Series([STAMP]).dt.tz_localize(n),
    "expression tz_convert": lambda n: DataFrame({"t": [STAMP]}).with_column(
        "u", col("t").dt.tz_convert(n)
    ),
    "expression tz_localize": lambda n: DataFrame({"t": [STAMP]}).with_column(
        "u", col("t").dt.tz_localize(n)
    ),
    "plan with_timezone": lambda n: _plan(_frame(), CONVERT, n).collect(0),
    "plan tz_localize": lambda n: _plan(_frame(), LOCALIZE, n).collect(0),
}


def _raised(thunk):
    try:
        thunk()
    except Exception as exc:  # noqa: BLE001
        return type(exc), len(str(exc))
    return None, 0


@pytest.mark.parametrize("path", sorted(NAME_PATHS))
@pytest.mark.parametrize("fill", sorted(FILLS))
@pytest.mark.parametrize("size", SIZES)
def test_a_zone_name_of_any_size_gives_the_error_class_of_a_short_name(size, fill, path):
    """A name of a path's length is refused at a cost that does not grow with
    it, and as the same kind of name of a few bytes: KeyError where no
    directory holds it, ValueError where it is malformed."""
    run = NAME_PATHS[path]
    want = _raised(lambda: run(FILLS[fill] * 10))
    assert want[0] is not None, want
    got = _raised(lambda: run(FILLS[fill] * size))
    assert got[0] is want[0], (got, want)
    if size >= PATH_MAX:
        assert got[1] < 400, got


@pytest.mark.parametrize("path", sorted(NAME_PATHS))
@pytest.mark.parametrize("size", [10, PATH_MAX - 2, PATH_MAX - 1, PATH_MAX, 1100, 100_000])
def test_a_zone_name_that_ends_in_a_slash_is_malformed_at_any_size(size, path):
    """A trailing slash is a fault of the whole name, found without a read of
    its bytes: the error class of a malformed short name at any size."""
    run = NAME_PATHS[path]
    want = _raised(lambda: run("!" * 10))
    assert want[0] is not None, want
    got = _raised(lambda: run("a" * size + "/"))
    assert got[0] is want[0], (got, want)
    try:
        run("a" * size + "/")
    except Exception as exc:  # noqa: BLE001
        assert "invalid time zone name" in str(exc), str(exc)[:200]
    if size + 1 >= PATH_MAX:
        assert got[1] < 400, got


ZONE_READERS = {
    "year": lambda e: e.dt.year(),
    "date": lambda e: e.dt.date(),
    "time": lambda e: e.dt.time(),
    "strftime": lambda e: e.dt.strftime("%Y"),
    "round": lambda e: e.dt.round("1h"),
}


@pytest.mark.parametrize("unit", UNITS)
@pytest.mark.parametrize("reader", sorted(ZONE_READERS))
def test_an_op_that_reads_the_zone_of_a_column_the_database_lacks_is_refused_in_every_run(
    reader, unit
):
    """A column that comes with a zone that the zone database does not hold:
    the ops that read the zone raise for it, so no plan types their column."""
    frame = _frame(unit, "No/SuchZone")
    make = ZONE_READERS[reader]
    plan = frame.lazy().with_column("u", make(col("t")))
    want = _snap_frame(lambda: plan.collect(0))
    assert want[0] == "err", want
    assert "No/SuchZone" in want[2][0], want
    assert _snap_frame(lambda: frame.with_column("u", make(col("t"))))[0] == "err"
    for how, got in _typed_runs(plan):
        assert got == want, (how, got, want)
    for how, got in _typed_runs(plan.head(0)):
        assert got[0] == "err" or "u" not in (got[1] or []), (how, got)


def test_a_failed_series_op_does_not_raise_the_zone_error_of_an_earlier_call():
    with pytest.raises(ValueError):
        _frame("us", "No/SuchZone").with_column("u", col("t").dt.year())
    with pytest.raises(ValueError, match="null column"):
        Series.from_list([1, None, 3]).fill_null("z")


@pytest.mark.parametrize("unit", UNITS)
def test_with_timezone_of_a_column_the_database_lacks_is_typed_as_the_eager_frame_types_it(unit):
    plan = _plan(_frame(unit, "No/SuchZone"), CONVERT, "UTC")
    assert _zone_of(plan) == ["UTC"]
    want = _agree_with_rows(plan, "UTC")
    assert want[1] == ["t"], want
