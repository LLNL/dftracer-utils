# SPDX-License-Identifier: MIT
"""A number spelled with an exponent, a fraction or a sign: a filter compares
its value, with no index, with an index and its blooms and through a lazy
filter."""

import gzip
import json

import pytest

import dftracer.utils as dftu

ROWS = 3000
ODD = list(range(1500, 1505))
CHUNK = 64 * 1024


def _write(path, field, text, rows=range(ROWS), mode="wt", head="[\n"):
    with gzip.open(path, mode) as f:
        f.write(head)
        for i in rows:
            plain = {"pid": 1 + i % 5, "tid": 1, "ts": i, "dur": 1, "n": 5 + i % 50}
            spelled = {k: json.dumps(v) for k, v in plain.items()}
            if i in ODD:
                spelled[field] = text
            f.write(
                '{"id":%d,"name":"read","cat":"POSIX","pid":%s,"tid":%s,"ts":%s,'
                '"dur":%s,"ph":"X","args":{"n":%s,"k":%d}}\n'
                % (
                    i,
                    spelled["pid"],
                    spelled["tid"],
                    spelled["ts"],
                    spelled["dur"],
                    spelled["n"],
                    i,
                )
            )


def _index(path, index):
    index.mkdir(exist_ok=True)
    bloom = dftu.index.BloomConfig(fields=["n"])
    with dftu.index.Indexer(
        [str(path)], index_dir=str(index), require_bloom=bloom, checkpoint_size=CHUNK
    ) as indexer:
        indexer.build()
        assert indexer.status().needs_work == []


def _rows(viewer, where):
    frame = viewer.duql(f"where {where} | select `args.k`").collect()
    return sorted(frame["args.k"].to_list()) if frame.height else []


CASES = [
    ("n", "1e2", "`args.n` == 100"),
    ("n", "1E2", "`args.n` == 100"),
    ("n", "1e+2", "`args.n` in [100, 777]"),
    ("n", "1.00e2", "`args.n` in [100, 101, 102, 103, 104]"),
    ("n", "1.5e2", "`args.n` == 150"),
    ("n", "1e2", "`args.n` == 100 or pid == 99"),
    ("n", "1e2", "`args.n` >= 100"),
    ("pid", "7.7e1", "pid == 77"),
    ("pid", "77.0", "pid in [77, 99]"),
    ("pid", "77.5", "pid > 77"),
    ("pid", "-5", "pid < 0"),
    ("tid", "7.7e1", "tid == 77"),
    ("ts", "9.9e9", "ts > 9000000000"),
    ("ts", "9900000000.5", "ts > 9000000000"),
    ("dur", "5e6", "dur == 5000000"),
    ("dur", "5000000.5", "dur > 1000000"),
    ("dur", "100.000000000000000", "dur == 100"),
    # A double holds this fraction as 100.
    ("n", "99.99999999999999999", "`args.n` == 100"),
    ("n", "99.99999999999999999", "`args.n` in [100, 777]"),
    ("n", "-99.99999999999999999", "`args.n` == -100"),
    # JSON may put any of its four spaces before a value.
    ("n", "\r105", "`args.n` in [%s]" % ", ".join(str(v) for v in range(100, 117))),
    ("n", " \t\r105", "`args.n` in [%s]" % ", ".join(str(v) for v in range(100, 117))),
    ("n", "\r105", "`args.n` > 100"),
]


@pytest.mark.parametrize(("field", "text", "where"), CASES)
def test_a_filter_keeps_a_number_in_any_spelling(tmp_path, field, text, where):
    path = tmp_path / "odd.pfw.gz"
    _write(path, field, text)
    assert _rows(dftu.trace.TraceViewer(str(path)), where) == ODD
    index = tmp_path / "idx"
    _index(path, index)
    with dftu.index.Indexer([str(path)], index_dir=str(index)) as indexer:
        some = indexer.explain("`args.k` < 10")[0]["read"]
        assert 0 < len(some) < len(indexer.explain("`args.k` >= 0")[0]["read"])
    assert _rows(dftu.trace.TraceViewer(str(path), index_dir=str(index)), where) == ODD


@pytest.mark.parametrize(
    ("field", "text", "expr"),
    [
        ("n", "1e2", lambda: dftu.col("args.n") == 100),
        ("pid", "7.7e1", lambda: dftu.col("pid") == 77),
        ("ts", "9.9e9", lambda: dftu.col("ts") > 9000000000),
    ],
)
def test_a_lazy_filter_keeps_a_number_in_any_spelling(tmp_path, field, text, expr):
    path = tmp_path / "odd.pfw.gz"
    _write(path, field, text)
    index = tmp_path / "idx"
    _index(path, index)
    # A scan with no index lists only the fixed columns before it reads.
    lazies = [dftu.scan_file(str(path), str(index))]
    if field != "n":
        lazies.append(dftu.scan_file(str(path)))
    for lazy in lazies:
        assert lazy.filter(expr()).collect().height == len(ODD)


def test_a_loose_pid_keeps_its_rows_after_an_append(tmp_path):
    path = tmp_path / "grow.pfw.gz"
    _write(path, "pid", "7.7e1", rows=range(ROWS // 2, ROWS // 2 + 100))
    index = tmp_path / "idx"
    _index(path, index)
    _write(path, "pid", "7.7e1", rows=range(ROWS // 2 + 100, ROWS), mode="at", head="")
    _index(path, index)
    viewer = dftu.trace.TraceViewer(str(path), index_dir=str(index))
    assert _rows(viewer, "pid == 77") == ODD


# Spellings of 7000 that a double holds exactly, and values that are no
# unsigned integer. No plain row holds 7000.
EXACT = ["7000", "7000.0", "7e3", "7E+3", "700000e-2", "7000.000000000000000000"]
LOOSE = ["7000.5", "-7000", "1e400", "-0.5"]


def _column(viewer, field):
    frame = viewer.duql(
        f"where `args.k` >= {ODD[0]} and `args.k` <= {ODD[-1]} | select {field}"
    ).collect()
    return frame[field].to_list()


def _odd_rows(viewer, where):
    return [k for k in _rows(viewer, where) if k in ODD]


@pytest.mark.parametrize("field", ["pid", "tid", "ts", "dur"])
@pytest.mark.parametrize("text", EXACT + LOOSE)
def test_a_fixed_field_reads_as_the_filter_compares(tmp_path, field, text):
    exact = text in EXACT
    path = tmp_path / "odd.pfw.gz"
    _write(path, field, text)
    index = tmp_path / "idx"
    index.mkdir()
    bloom = dftu.index.BloomConfig(fields=["pid", "tid", "n"])
    with dftu.index.Indexer(
        [str(path)], index_dir=str(index), require_bloom=bloom, checkpoint_size=CHUNK
    ) as indexer:
        indexer.build()
    viewers = [
        dftu.trace.TraceViewer(str(path)),
        dftu.trace.TraceViewer(str(path), index_dir=str(index)),
    ]
    for viewer in viewers:
        # A loose dur reads null; a loose pid, tid or ts reads 0.
        loose = None if field == "dur" else 0
        assert _column(viewer, field) == ([7000] if exact else [loose]) * len(ODD)
        assert _odd_rows(viewer, f"{field} == 7000") == (ODD if exact else [])
        assert _odd_rows(viewer, f"{field} in [7000, 1]") == (ODD if exact else [])
    lazies = [dftu.scan_file(str(path), str(index)), dftu.scan_file(str(path))]
    for lazy in lazies:
        kept = lazy.filter(dftu.col(field) == 7000).collect().height
        assert kept == (len(ODD) if exact else 0)


# Spellings a double does not hold: the digits decide. An integer in range
# reads as itself, and any other value is loose, even when a double rounds it
# to an integer.
DIGITS = [
    ("9007199254740993.0", 9007199254740993),
    ("90071992547409930e-1", 9007199254740993),
    ("18446744073709551615.0", 18446744073709551615),
    ("1.8446744073709551615e19", 18446744073709551615),
    ("7000.00000000000000001", None),
    ("6999.9999999999999999", None),
    ("99.999999999999999", None),
    ("99.99999999999999999", None),
    ("9007199254740992.5", None),
    ("18446744073709551616.0", None),
]


@pytest.mark.parametrize("field", ["pid", "tid", "ts", "dur"])
@pytest.mark.parametrize(("text", "value"), DIGITS)
def test_a_fixed_field_reads_its_digits_exactly(tmp_path, field, text, value):
    path = tmp_path / "odd.pfw.gz"
    _write(path, field, text)
    index = tmp_path / "idx"
    index.mkdir()
    bloom = dftu.index.BloomConfig(fields=["pid", "tid", "n"])
    with dftu.index.Indexer(
        [str(path)], index_dir=str(index), require_bloom=bloom, checkpoint_size=CHUNK
    ) as indexer:
        indexer.build()
    # The integer a double reads the text as, which no row must match unless
    # it is the text's own value.
    rounded = int(float(text))
    viewers = [
        dftu.trace.TraceViewer(str(path)),
        dftu.trace.TraceViewer(str(path), index_dir=str(index)),
    ]
    loose = None if field == "dur" else 0
    for viewer in viewers:
        assert _column(viewer, field) == [loose if value is None else value] * len(ODD)
        # A duql integer literal is an int64.
        if value is not None and value < 2**63:
            assert _odd_rows(viewer, f"{field} == {value}") == ODD
            assert _odd_rows(viewer, f"{field} in [{value}, 1]") == ODD
        elif value is not None:
            assert _odd_rows(viewer, f"{field} > {2**63 - 1}") == ODD
        if rounded != value and rounded < 2**63:
            assert _odd_rows(viewer, f"{field} == {rounded}") == []
    lazies = [dftu.scan_file(str(path), str(index)), dftu.scan_file(str(path))]
    for lazy in lazies:
        if value is not None:
            assert lazy.filter(dftu.col(field) == value).collect().height == len(ODD)
        if rounded != value and rounded < 2**64:
            # A plain row may hold the rounded value (ts 100).
            odd = (dftu.col("args.k") >= ODD[0]) & (dftu.col("args.k") <= ODD[-1])
            assert lazy.filter((dftu.col(field) == rounded) & odd).collect().height == 0


@pytest.mark.parametrize("escape", [True, False])
@pytest.mark.parametrize("field", ["pid", "tid"])
@pytest.mark.parametrize("first", ["42.0", "4.2e1", "42"])
def test_a_key_before_its_twin_wins_on_every_route(tmp_path, first, field, escape):
    # Of two "pid" members, spelled the same or one escaped, the first wins,
    # as the parse reads it, on a cold scan, in the index and its blooms and
    # through a lazy filter.
    path = tmp_path / "twin.pfw.gz"
    spelled = field[0] + "\\u%04x" % ord(field[1]) + field[2:] if escape else field
    twin = '"%s":%s,"%s":8000' % (spelled, first, field)
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i in range(ROWS):
            plain = {"pid": '"pid":%d' % (1 + i % 5), "tid": '"tid":1'}
            if i in ODD:
                plain[field] = twin
            f.write(
                '{"id":%d,"name":"read","cat":"POSIX",%s,%s,"ts":%d,'
                '"dur":1,"ph":"X","args":{"n":5,"k":%d}}\n' % (i, plain["pid"], plain["tid"], i, i)
            )
    index = tmp_path / "idx"
    index.mkdir()
    bloom = dftu.index.BloomConfig(fields=["pid", "tid", "n"])
    viewers = [dftu.trace.TraceViewer(str(path))]
    with dftu.index.Indexer(
        [str(path)], index_dir=str(index), require_bloom=bloom, checkpoint_size=CHUNK
    ) as indexer:
        indexer.build()
    viewers.append(dftu.trace.TraceViewer(str(path), index_dir=str(index)))
    for viewer in viewers:
        assert _column(viewer, field) == [42] * len(ODD)
        assert _odd_rows(viewer, f"{field} == 42") == ODD
        assert _odd_rows(viewer, f"{field} == 8000") == []
    for lazy in [dftu.scan_file(str(path), str(index)), dftu.scan_file(str(path))]:
        assert lazy.filter(dftu.col(field) == 42).collect().height == len(ODD)
        assert lazy.filter(dftu.col(field) == 8000).collect().height == 0
