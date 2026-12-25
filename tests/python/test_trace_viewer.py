#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Tests for the arrow-first TraceViewer."""

import gzip
import json
import os

import pytest

import dftracer.utils as dftu_utils
from dftracer.utils import DType
from dftracer.utils.trace import TraceViewer

from .common import Environment


def _indexed(env):
    gz = env.create_test_gzip_file()
    with dftu_utils.index.Indexer(files=[gz]) as indexer:
        indexer.ensure()
    return gz


def test_saved_records_keep_the_runtime():
    with Environment(lines=5) as env, dftu_utils.runtime.Runtime(threads=1) as runtime:
        viewer = TraceViewer(env.create_test_gzip_file(), runtime=runtime)
        assert viewer.saved_records()._runtime is runtime


def _concat(chunks):
    """Concatenate native DataFrame stream chunks (each its own schema) into one."""
    chunks = list(chunks)
    df = chunks[0] if len(chunks) == 1 else chunks[0].concat(*chunks[1:], how="diagonal")
    return df


def _make_trace(env, name, rows):
    import os

    path = os.path.join(env.temp_dir, name)
    with gzip.open(path, "wt") as f:
        f.write("\n".join(json.dumps(r) for r in rows) + "\n")
    with dftu_utils.index.Indexer(files=[path]) as indexer:
        indexer.ensure()
    return path


def _meta_row(name, label, value):
    return {
        "ph": 4,
        "name": name,
        "pid": 1,
        "tid": 1,
        "ts": 0,
        "args": {"name": label, "value": value},
    }


def _nested_rows(spans, pid=1, cat="posix"):
    return [
        {"ph": 1, "name": n, "cat": cat, "pid": pid, "tid": 1, "ts": t, "dur": d}
        for n, t, d in spans
    ]


def _write_ranked_trace(gz, tmp_path, second_line):
    """Two PR lines, three POSIX reads on pid 100, two lines of `second_line`."""
    pr = (
        '{"ph":4,"name":"PR","cat":"dftracer","pid":%d,"tid":0,'
        '"args":{"name":"rank","value":"%d"}}\n'
    )
    with gzip.open(gz, "wt") as f:
        f.write(pr % (100, 0))
        f.write(pr % (200, 1))
        for i in range(3):
            f.write(
                '{"ph":1,"name":"read","cat":"POSIX","pid":100,"tid":1,'
                '"ts":%d,"dur":5,"args":{}}\n' % (1000 + i)
            )
        for i in range(2):
            f.write(second_line % (2000 + i))
    with dftu_utils.index.Indexer(files=[gz], index_dir=str(tmp_path)) as ix:
        ix.ensure()


def _write_read_sizes(gz, tmp_path, arg_name, scale):
    with gzip.open(gz, "wt") as f:
        for i in range(100):
            f.write(
                '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,'
                '"ts":%d,"dur":%d,"args":{"%s":%d}}\n'
                % (1000 + i, 10 + i, arg_name, scale * (i + 1))
            )
    with dftu_utils.index.Indexer(files=[gz], index_dir=str(tmp_path)) as ix:
        ix.ensure()


class TestTraceViewer:
    def test_collect_group_by_agg_returns_arrow(self):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            tbl = TraceViewer(gz).group_by("cat").agg("count", "mean:dur", "std:dur").collect()
            df = tbl.to_pandas()
            assert set(["cat", "count", "mean_dur", "std_dur"]).issubset(df.columns)
            # Every event lands in exactly one cat group.
            assert int(df["count"].sum()) == 200
            assert set(df["cat"]) <= {"posix", "stdio"}  # group value lowercases cat

    def test_agg_set_union_distinct_values(self):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            df = TraceViewer(gz).agg("set_union:cat").collect().to_pandas()
            assert df.shape[0] == 1
            # One string column of the distinct cat values, joined by \x1e.
            assert set(df["set_cat"].iloc[0].split("\x1e")) == {"POSIX", "STDIO"}

    def test_time_metric_reads_cm_record(self):
        with Environment(lines=1) as env:
            rows = [
                {
                    "name": "CM",
                    "ph": 4,
                    "cat": "dftracer",
                    "pid": 0,
                    "tid": 0,
                    "args": {"name": "time_metric", "value": "NS"},
                },
            ]
            for i in range(10):
                rows.append(
                    {
                        "ph": 1,
                        "name": "read",
                        "cat": "POSIX",
                        "pid": 1,
                        "tid": 10,
                        "ts": 1000 + i * 100,
                        "dur": 5,
                        "args": {},
                    }
                )
            gz = _make_trace(env, "time_metric.pfw.gz", rows)
            assert TraceViewer(gz).time_metric() == "ns"

    def test_phase_metadata_row_query_returns_filtered_rows(self):
        # A phase("metadata") row query (no group_by/agg) must return the
        # metadata records as rows, args flattened, and honor the query filter.
        from dftracer.utils import col

        with Environment(lines=1) as env:
            rows = [
                {
                    "name": "CM",
                    "ph": 4,
                    "pid": 0,
                    "tid": 0,
                    "ts": 0,
                    "args": {"name": "time_metric", "value": "NS"},
                },
            ] + [
                {
                    "ph": 1,
                    "name": "read",
                    "cat": "POSIX",
                    "pid": 1,
                    "tid": 1,
                    "ts": 1000 + i,
                    "dur": 5,
                    "args": {},
                }
                for i in range(5)
            ]
            gz = _make_trace(env, "meta_rows.pfw.gz", rows)

            meta = TraceViewer(gz).phase("metadata").collect()
            assert meta.height >= 1
            assert "args.name" in meta.columns
            assert "args.value" in meta.columns
            d = meta.to_dict()
            assert "CM" in d["name"]
            assert "time_metric" in d["args.name"]

            filtered = (
                TraceViewer(gz)
                .phase("metadata")
                .filter(col("args.name") == "time_metric")
                .collect()
            )
            assert filtered.height == 1
            assert filtered.to_dict()["args.value"][0] == "NS"

            # A non-matching filter proves the query really runs on metadata.
            none = TraceViewer(gz).phase("metadata").filter(col("args.name") == "nope").collect()
            assert none.height == 0

            # A normal event row query never includes the metadata record.
            events = TraceViewer(gz).phase("events").collect()
            assert events.height == 5
            assert "CM" not in events.to_dict()["name"]

    @pytest.mark.parametrize("sep", [",\n", "\n,", "\n , "])
    def test_time_metric_reads_each_comma_layout(self, tmp_path, sep):
        event = '{"name":"e","cat":"c","pid":1,"tid":1,"ts":1,"dur":1,"ph":1,"args":{}}'
        metric = '{"name":"CM","cat":"c","pid":1,"tid":1,"ts":0,"ph":4,"args":{"name":"time_metric","value":"NS"}}'
        path = tmp_path / "layout.pfw.gz"
        with gzip.open(path, "wt") as f:
            f.write("[\n" + event + sep + metric + "\n]\n")
        assert TraceViewer(str(path)).time_metric() == "ns"

    def test_time_metric_defaults_to_us(self):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            assert TraceViewer(gz).time_metric() == "us"

    def test_time_bucket_normalize_alignment(self):
        with Environment(lines=1) as env:
            # Events start at ts=5000 (arbitrary absolute time); width 700 does
            # not divide 5000, so alignment changes the first bucket.
            rows = [
                {
                    "ph": 1,
                    "name": "read",
                    "cat": "posix",
                    "pid": 1,
                    "tid": 1,
                    "ts": 5000 + 100 * i,
                    "dur": 5,
                    "args": {},
                }
                for i in range(20)
            ]
            gz = _make_trace(env, "aligned.pfw.gz", rows)

            def first_bucket(normalize_to):
                tbl = (
                    TraceViewer(gz)
                    .group_by("cat")
                    .time_bucket(700, normalize_to)
                    .agg("count")
                    .collect()
                )
                buckets = tbl["time_bucket"].to_list()
                return min(int(b) for b in buckets)

            assert first_bucket(None) == 4900  # floor(5000/700)*700
            assert first_bucket("min") == 5000  # aligned to the trace min ts
            assert first_bucket(5000) == 5000  # explicit origin

    def test_phase_selects_aggregated_events(self):
        with Environment(lines=1) as env:
            rows = (
                [
                    {
                        "ph": 1,
                        "name": "read",
                        "cat": "posix",
                        "pid": 1,
                        "tid": 1,
                        "ts": 1000 + i,
                        "dur": 5,
                        "args": {},
                    }
                    for i in range(5)
                ]
                + [
                    {
                        "ph": 2,
                        "name": "cpu",
                        "cat": "sys",
                        "pid": 1,
                        "tid": 1,
                        "ts": 2000 + i,
                        "args": {"user_pct": 50},
                    }
                    for i in range(3)
                ]
                + [
                    {
                        "ph": 3,
                        "name": "agg",
                        "cat": "posix",
                        "pid": 1,
                        "tid": 1,
                        "ts": 3000 + i,
                        "dur": 9,
                        "args": {},
                    }
                    for i in range(4)
                ]
                + [
                    {
                        "ph": 4,
                        "name": "process_name",
                        "pid": 1,
                        "tid": 1,
                        "ts": 0,
                        "args": {"value": "proc%d" % i},
                    }
                    for i in range(2)
                ]
            )
            gz = _make_trace(env, "phases.pfw.gz", rows)

            def count(ph):
                t = TraceViewer(gz).phase(ph).agg("count").collect().to_dict()
                return int(t["count"][0]) if t["count"] else 0

            assert count("events") == 5
            assert count("counters") == 3
            assert count("aggregated") == 4  # ph=3 folded events, newly selectable
            assert count("metadata") == 2  # ph=4 metadata, aggregated only when selected

    def test_legacy_letter_phase_reads_like_integer_phase(self):
        # Legacy traces write ph as a letter (X, C, A, M); the reader gives the
        # same per-phase result as for the integer form (1, 2, 3, 4).
        letters = {"events": "X", "counters": "C", "aggregated": "A", "metadata": "M"}
        numbers = {"events": 1, "counters": 2, "aggregated": 3, "metadata": 4}
        sizes = {"events": 5, "counters": 3, "aggregated": 4, "metadata": 2}

        def rows(ph):
            out = []
            for phase, n in sizes.items():
                for i in range(n):
                    out.append(
                        {
                            "ph": ph[phase],
                            "name": "n_%s" % phase,
                            "cat": "posix",
                            "pid": 1,
                            "tid": 1,
                            "ts": 1000 + i,
                            "dur": 5,
                            "args": {},
                        }
                    )
            return out

        with Environment(lines=1) as env:
            counts = {}
            for form, ph in (("letter", letters), ("number", numbers)):
                gz = _make_trace(env, "legacy_%s.pfw.gz" % form, rows(ph))
                counts[form] = {}
                for phase in sizes:
                    t = TraceViewer(gz).phase(phase).agg("count").collect().to_dict()
                    counts[form][phase] = int(t["count"][0]) if t["count"] else 0
            assert counts["number"] == sizes
            assert counts["letter"] == counts["number"]

    def test_arrows_resolve_hashes_through_row_sets(self):
        # An arrow reads a hash field's row in a row set of the source, as a
        # per-event column and as a group key.
        with Environment(lines=1) as env:
            rows = [
                _meta_row("FH", "/data/f.dat", "fa"),
                _meta_row("HH", "node01", "h1"),
                _meta_row("SH", "/opt/laghos", "e1"),
                {
                    "ph": 1,
                    "name": "start",
                    "cat": "dftracer",
                    "pid": 1,
                    "tid": 1,
                    "ts": 900,
                    "dur": 0,
                    "args": {"exec_hash": "e1"},
                },
            ] + [
                {
                    "ph": 1,
                    "name": "read",
                    "cat": "posix",
                    "pid": 1,
                    "tid": 1,
                    "ts": 1000 + i,
                    "dur": 5,
                    "args": {"ret": i, "fhash": "fa", "hhash": "h1"},
                }
                for i in range(3)
            ]
            gz = _make_trace(env, "arrows.pfw.gz", rows)

            def rows_of(text):
                return TraceViewer(gz).duql(text).collect().to_dict()

            d = rows_of(
                'where name == "read" | derive path = fhash -> files.path,'
                " host = hhash -> hosts.name | select name, path, host"
            )
            assert d["path"] == ["/data/f.dat"] * 3
            assert d["host"] == ["node01"] * 3

            gf = rows_of(
                'where name == "read" | derive path = fhash -> files.path'
                " | group path { count = count() }"
            )
            assert gf["path"] == ["/data/f.dat"]
            assert gf["count"] == [3]

            ge = rows_of(
                'where exec_hash -> strings(shash).value like "%laghos%"'
                " | derive exe = exec_hash -> strings(shash).value"
                " | group exe { count = count() }"
            )
            assert ge["exe"] == ["/opt/laghos"]
            assert ge["count"] == [1]

            with pytest.raises(dftu_utils.errors.DFTUtilsValueError, match="arrow"):
                TraceViewer(gz).duql('where resolved.fhash.path == "/data/f.dat"').collect()

    def test_collect_resolves_fhash_hhash_per_event(self):
        # fhash/hhash are parsed into dedicated fields (not generic args); the
        # raw row builder must resolve them to their string, matching group_by.
        with Environment(lines=1) as env:
            rows = [
                {
                    "ph": 1,
                    "name": "read",
                    "cat": "posix",
                    "pid": 1,
                    "tid": 1,
                    "ts": 1000 + i,
                    "dur": 5,
                    "args": {"ret": i, "fhash": "fa", "hhash": "h1"},
                }
                for i in range(4)
            ]
            gz = _make_trace(env, "hash.pfw.gz", rows)

            sel = TraceViewer(gz).select("name", "fhash", "hhash").collect().to_dict()
            assert sel["fhash"] == ["fa"] * 4
            assert sel["hhash"] == ["h1"] * 4

            # The all-columns collect includes them too.
            allc = TraceViewer(gz).collect().to_dict()
            assert allc["fhash"] == ["fa"] * 4
            assert allc["hhash"] == ["h1"] * 4

            # And they still resolve as group_by keys (the pre-existing path).
            g = TraceViewer(gz).group_by("fhash").agg("count").collect().to_dict()
            assert g["fhash"] == ["fa"]

    def test_view_var_std_match_dataframe_engine(self):
        # The View and the dataframe engine must agree on var/std/mean (both the
        # sample convention over the field-present count, matching pandas).
        with Environment(lines=1) as env:
            rows = [
                {
                    "ph": 1,
                    "name": "read",
                    "cat": "posix",
                    "pid": 1,
                    "tid": 1,
                    "ts": 1000 + i,
                    "dur": 10 + (i * 7) % 50,
                }
                for i in range(60)
            ]
            gz = _make_trace(env, "parity.pfw.gz", rows)
            tv = TraceViewer(gz)
            view = tv.group_by("cat").agg("var:dur", "std:dur", "mean:dur").collect()
            view = view.to_dict()
            eng = (
                tv.phase("events")
                .collect()
                .group_by("cat", "var:dur", "std:dur", "mean:dur")
                .to_dict()
            )
            for col in ("var_dur", "std_dur", "mean_dur"):
                assert abs(view[col][0] - eng[col][0]) < 1e-9, col

    def test_collect_row_query_returns_events(self):
        with Environment(lines=1) as env:
            rows = [
                {
                    "ph": 1,
                    "name": "read",
                    "cat": "posix",
                    "pid": 1,
                    "tid": 1,
                    "ts": 1000 + i,
                    "dur": 5,
                    "args": {"ret": 100 + i, "path": "/f%d" % i},
                }
                for i in range(5)
            ]
            gz = _make_trace(env, "events.pfw.gz", rows)

            # A plain collect() (no group_by/agg) returns the matching events
            # with every column - top-level plus a union of the args, each
            # flattened arg prefixed "args." so it can't collide with a
            # top-level column of the same bare name.
            d = TraceViewer(gz).collect().to_dict()
            assert {"name", "cat", "pid", "tid", "ts", "dur", "ph", "args.ret", "args.path"} <= set(
                d
            )
            assert d["args.ret"] == [100, 101, 102, 103, 104]
            assert d["name"] == ["read"] * 5
            assert d["args.path"][0] == "/f0"

            # select projects a subset (top-level + arg names); a bare arg name
            # still resolves, but the output column is canonicalized to
            # "args.<key>".
            sel = TraceViewer(gz).select("name", "ts", "ret").collect().to_dict()
            assert set(sel) == {"name", "ts", "args.ret"}

            # filter narrows the event rows (duql still resolves the bare
            # arg name).
            assert TraceViewer(gz).filter("ret > 102").collect().height == 2

    def test_call_tree_and_flamegraph(self):
        # One (pid,tid) lane, nested: A[0,100) > B[10,40) > C[15,25).
        with Environment(lines=1) as env:
            rows = _nested_rows([("A", 0, 100), ("B", 10, 30), ("C", 15, 10)])
            gz = _make_trace(env, "tree.pfw.gz", rows)

            ct = TraceViewer(gz).call_tree().collect().to_dict()
            order = {n: i for i, n in enumerate(ct["name"])}
            assert ct["level"][order["A"]] == 0
            assert ct["parent_id"][order["A"]] == -1
            assert ct["level"][order["B"]] == 1
            assert ct["parent_id"][order["B"]] == order["A"]
            assert ct["level"][order["C"]] == 2
            assert ct["parent_id"][order["C"]] == order["B"]

            fg = TraceViewer(gz).flamegraph().collect().to_dict()
            node = {n: i for i, n in enumerate(fg["name"])}
            assert fg["total"][node["A"]] == 100 and fg["self"][node["A"]] == 70
            assert fg["total"][node["B"]] == 30 and fg["self"][node["B"]] == 20
            assert fg["total"][node["C"]] == 10 and fg["self"][node["C"]] == 10
            assert fg["parent"][node["A"]] == node["all"]

            # Composes with builder ops: filter drops B, so the tree recomputes
            # and C folds directly under A (self 70 -> 90).
            fg2 = TraceViewer(gz).filter('name != "B"').flamegraph().collect().to_dict()
            n2 = {n: i for i, n in enumerate(fg2["name"])}
            assert "B" not in n2
            assert fg2["self"][n2["A"]] == 90
            assert fg2["parent"][n2["C"]] == n2["A"]

    def test_containment_single_fold_both_outputs(self):
        with Environment(lines=1) as env:
            rows = _nested_rows([("A", 0, 100), ("B", 10, 30), ("C", 15, 10)])
            gz = _make_trace(env, "both.pfw.gz", rows)

            # Standalone: one scan, both frames.
            c = TraceViewer(gz).containment().collect()
            ct = c.call_tree.to_dict()
            fg = c.flamegraph.to_dict()
            order = {n: i for i, n in enumerate(ct["name"])}
            assert ct["parent_id"][order["B"]] == order["A"]
            node = {n: i for i, n in enumerate(fg["name"])}
            assert fg["self"][node["A"]] == 70

            # Session single branch: one fold feeds both.
            tv = TraceViewer(gz)
            with tv.session() as s:
                h = s.collect(tv.containment())
            cc = h.result()
            ct2 = cc.call_tree.to_dict()
            fg2 = cc.flamegraph.to_dict()
            assert set(ct2["name"]) == {"A", "B", "C"}
            n2 = {n: i for i, n in enumerate(fg2["name"])}
            assert fg2["total"][n2["A"]] == 100

    def test_flamegraph_distributed_partials(self):
        # Two "ranks" own disjoint files; each folds a serialized arena partial,
        # rank 0 merges them. Result must equal a single pass over both files.
        with Environment(lines=1) as env:
            r1 = [
                {"ph": 1, "name": n, "cat": "c", "pid": 1, "tid": 1, "ts": t, "dur": d}
                for n, t, d in [("A", 0, 100), ("B", 10, 30)]
            ]
            r2 = [
                {"ph": 1, "name": n, "cat": "c", "pid": 2, "tid": 1, "ts": t, "dur": d}
                for n, t, d in [("A", 0, 50), ("C", 5, 20)]
            ]
            g1 = _make_trace(env, "rank1.pfw.gz", r1)
            g2 = _make_trace(env, "rank2.pfw.gz", r2)
            p1 = TraceViewer(g1).flamegraph_partial().collect()
            p2 = TraceViewer(g2).flamegraph_partial().collect()
            assert isinstance(p1, bytes) and len(p1) > 0
            merged = TraceViewer.merge_flamegraph_partials([p1, p2]).to_dict()
            single = TraceViewer([g1, g2]).flamegraph().collect().to_dict()

            def totals(d):
                return {n: d["total"][i] for i, n in enumerate(d["name"])}

            assert totals(merged) == totals(single)
            # A folds across both ranks: 100 + 50.
            assert totals(merged)["A"] == 150

    def test_session_fuses_flamegraph_with_agg(self):
        # One scan feeds a group_by agg AND a flamegraph branch.
        with Environment(lines=1) as env:
            rows = _nested_rows([("A", 0, 100), ("B", 10, 30), ("C", 15, 10)])
            gz = _make_trace(env, "sess_tree.pfw.gz", rows)
            tv = TraceViewer(gz)
            with tv.session() as s:
                agg = s.collect(tv.group_by("cat").agg("count"))
                fg = s.collect(tv.flamegraph())
                ct = s.collect(tv.call_tree())
            adict = agg.result().to_dict()
            assert int(adict["count"][0]) == 3
            fdict = fg.result().to_dict()
            node = {n: i for i, n in enumerate(fdict["name"])}
            assert fdict["total"][node["A"]] == 100 and fdict["self"][node["A"]] == 70
            assert fdict["total"][node["B"]] == 30
            cdict = ct.result().to_dict()
            order = {n: i for i, n in enumerate(cdict["name"])}
            assert cdict["parent_id"][order["B"]] == order["A"]
            assert cdict["level"][order["C"]] == 2

    def test_session_metadata_branch_matches_standalone(self):
        # Every branch of a fused scan returns the rows it returns alone,
        # whether the metadata records come from all(), phase("metadata") or
        # the default phase.
        with Environment(lines=1) as env:
            meta = [
                {
                    "name": n,
                    "cat": "dftracer",
                    "type": 1,
                    "pid": 1,
                    "tid": 1,
                    "ph": 4,
                    "args": {"hhash": "ab"},
                }
                for n in ("EH", "EH", "ET")
            ]
            events = [
                {
                    "name": "w",
                    "cat": "PROV",
                    "pid": 1,
                    "tid": 1,
                    "ts": 10 + i,
                    "dur": 2,
                    "ph": 1,
                    "args": {"hhash": "ab"},
                }
                for i in range(3)
            ]
            gz = _make_trace(env, "sess_meta.pfw.gz", meta + events)
            bases = {
                "all": lambda: TraceViewer(gz).phase("any"),
                "metadata": lambda: TraceViewer(gz).phase("metadata"),
            }
            for name, base in bases.items():
                view = base()
                with view.session() as s:
                    eh = s.collect(view.filter('name == "EH"'))
                    et = s.collect(view.filter('name == "ET"'))
                    prov = s.collect(view.filter('cat == "PROV"'))
                    agg = s.collect(view.group_by("cat").agg("count"))
                alone = [
                    len(base().filter(q).collect())
                    for q in ('name == "EH"', 'name == "ET"', 'cat == "PROV"')
                ]
                got = [len(eh.result()), len(et.result()), len(prov.result())]
                assert got == alone, name
                assert alone[:2] == [2, 1]
                assert (
                    agg.result().to_dict()
                    == base().group_by("cat").agg("count").collect().to_dict()
                )

            view = TraceViewer(gz).phase("any")
            assert len(view.duql('name == "EH"').collect()) == 2
            assert len(view.duql("name == $n", n="ET").collect()) == 1
            plan_text = view.explain_duql("name == $n", n="ET")
            assert isinstance(plan_text, str) and plan_text

            view = TraceViewer(gz)
            with view.session() as s:
                eh = s.collect(view.phase("metadata").filter('name == "EH"'))
                prov = s.collect(view.filter('cat == "PROV"'))
            assert len(eh.result()) == 2 and len(prov.result()) == 3

    def test_containment_schemaless_arg_field(self):
        # Lanes and interval come from arg fields, not the schema: partition by
        # arg "rank", interval from arg "begin"/"span".
        with Environment(lines=1) as env:
            rows = [
                {
                    "ph": 1,
                    "name": n,
                    "cat": "c",
                    "pid": 1,
                    "tid": 1,
                    "ts": 0,
                    "dur": 1,
                    "args": {"rank": r, "begin": b, "span": s},
                }
                for n, r, b, s in [("A", 0, 0, 100), ("B", 0, 10, 30), ("X", 1, 0, 100)]
            ]
            gz = _make_trace(env, "argtree.pfw.gz", rows)
            ct = (
                TraceViewer(gz)
                .call_tree(partition=["rank"], ts="begin", dur="span")
                .collect()
                .to_dict()
            )
            order = {n: i for i, n in enumerate(ct["name"])}
            # B nests under A (same rank lane); X is a root in its own rank lane.
            assert ct["parent_id"][order["B"]] == order["A"]
            assert ct["level"][order["B"]] == 1
            assert ct["parent_id"][order["X"]] == -1

    def test_statistics_summary(self):
        with Environment(lines=150) as env:
            gz = _indexed(env)
            stats = TraceViewer(gz).statistics()
            assert stats["duration_count"] == 150
            assert stats["duration_stddev_us"] >= 0.0
            assert stats["max_timestamp_us"] >= stats["min_timestamp_us"]

    def test_filter_narrows_events(self):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            full = TraceViewer(gz).statistics()["duration_count"]
            stdio = TraceViewer(gz).filter('cat == "STDIO"').statistics()["duration_count"]
            assert 0 < stdio < full

    def test_materialize_row_view_and_reuse(self, tmp_path):
        import os

        with Environment(lines=200) as env:
            gz = _indexed(env)
            mv_root = str(tmp_path / "mv")

            def stdio_view():
                return TraceViewer(gz).filter('cat == "STDIO"').views_root(mv_root)

            def stdio_count():
                v = stdio_view()
                return sum(c.height for c in v.stream(batch_size=128))

            base = stdio_count()
            base_stats = stdio_view().statistics()
            assert base > 0
            assert stdio_view().mv_source() == []  # nothing materialized yet

            # Build the filtered-trace MV with a progress callback.
            ticks = []
            stdio_view().materialize(progress=lambda done, total: ticks.append((done, total)))
            parts = [
                f
                for _root, _dirs, files in os.walk(mv_root)
                for f in files
                if f.endswith(".pfw.gz")
            ]
            assert parts, "materialize should write at least one part file"
            assert ticks and ticks[-1][0] == ticks[-1][1]  # progress reached 100%

            # Observability: a matching query now reports the MV as its source.
            assert stdio_view().mv_source(), "query should be served from the MV"

            # A matching stream and statistics() both stay correct off the MV.
            assert stdio_count() == base
            assert stdio_view().statistics()["duration_count"] == base_stats["duration_count"]

    def test_stream_yields_all_events_as_dataframes(self):
        with Environment(lines=500) as env:
            gz = _indexed(env)
            chunks = list(TraceViewer(gz).stream(batch_size=128))
            assert chunks, "stream produced no chunks"
            # Each chunk is a native DataFrame; concat natively.
            tbl = _concat(chunks)
            assert tbl.height == 500
            assert {"name", "cat", "ts", "dur"}.issubset(tbl.columns)

    def test_stream_respects_filter(self):
        with Environment(lines=400) as env:
            gz = _indexed(env)
            tbl = _concat(TraceViewer(gz).filter('cat == "STDIO"').stream())
            assert 0 < tbl.height < 400
            assert set(tbl["cat"].to_list()) == {"STDIO"}

    def test_sink_events_gzip_reindexes(self, tmp_path):
        with Environment(lines=300) as env:
            gz = _indexed(env)
            out = str(tmp_path / "events.pfw.gz")
            summary = TraceViewer(gz).filter('cat == "STDIO"').sink_trace(out)
            assert summary.kind == "events" and 0 < summary.rows < 300
            # The written trace is a valid trace with an index beside it.
            with dftu_utils.index.Indexer(files=[out], index_dir=str(tmp_path)) as ix:
                ix.ensure()
            reread = TraceViewer(out, index_dir=str(tmp_path)).statistics()
            assert reread["duration_count"] == summary.rows

    def test_sink_aggregation_gzip(self, tmp_path):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            out = str(tmp_path / "agg.pfw.gz")
            agg = TraceViewer(gz).group_by("cat").time_bucket(1000).agg("count")
            summary = agg.sink_table(out)
            assert summary.kind == "records"
            with gzip.open(out, "rt") as fh:
                records = [json.loads(line) for line in fh if line.strip()]
            assert records[0]["ph"] == 4 and all(r["ph"] == 3 for r in records[1:])
            assert len(records) == agg.collect().height + 1

    def test_sink_aggregation_gzip_matches_plain(self, tmp_path):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            agg = TraceViewer(gz).group_by("cat").time_bucket(1000).agg("count")
            packed = str(tmp_path / "agg.pfw.gz")
            plain = str(tmp_path / "agg.pfw")
            agg.sink_table(packed)
            agg.sink_table(plain)
            with gzip.open(packed, "rb") as fh:
                assert fh.read() == open(plain, "rb").read()

    def test_sink_plain_ndjson(self, tmp_path):
        with Environment(lines=100) as env:
            gz = _indexed(env)
            out = str(tmp_path / "plain.pfw")
            TraceViewer(gz).sink_trace(out)
            lines = [line for line in open(out) if line.strip()]
            assert len(lines) == 100

    def test_stream_select_pushdown(self):
        with Environment(lines=300) as env:
            gz = _indexed(env)
            tbl = _concat(TraceViewer(gz).select("ts", "dur").stream())
            assert set(tbl.columns) == {"ts", "dur"}
            assert tbl.height == 300

    def test_stream_small_batches_cover_all_rows(self):
        with Environment(lines=600) as env:
            gz = _indexed(env)
            # Small batches split the scan into several chunks; every row is
            # covered exactly once across them.
            chunks = list(TraceViewer(gz).stream(batch_size=64))
            assert len(chunks) > 1
            assert sum(c.height for c in chunks) == 600
            tbl = _concat(chunks)
            assert tbl.schema["cat"] == DType.STRING

    def test_aggregate_partial_merge_matches_collect(self):
        """Distributed partial+merge equals a single collect (incl. mean/std)."""
        with Environment(lines=300) as env:
            files = [
                env.create_test_gzip_file(os.path.join(f"f{k}", f"t{k}.pfw.gz")) for k in range(3)
            ]
            with dftu_utils.index.Indexer(files=files, index_dir=env.temp_dir) as ix:
                ix.ensure()

            def view(fs):
                return (
                    dftu_utils.trace.TraceViewer(fs, index_dir=env.temp_dir)
                    .group_by("cat")
                    .agg("count", "mean:dur", "std:dur")
                )

            whole = view(files).collect().sort_by("cat")
            partials = [view([f]).aggregate_partial().collect() for f in files]
            for b in partials:
                assert isinstance(b, bytes) and b
            merged = view([]).merge_partials(partials).sort_by("cat")

            assert whole["count"].to_list() == merged["count"].to_list()
            for col in ("mean_dur", "std_dur"):
                for a, b in zip(whole[col].to_list(), merged[col].to_list()):
                    assert abs(a - b) < 1e-6

    def test_materialize_rollup_then_collect_reads_it(self):
        with Environment(lines=300) as env:
            gz = _indexed(env)
            order = ["cat", "time_bucket"]

            def view():
                return (
                    TraceViewer(gz)
                    .rollup_root(os.path.join(env.temp_dir, "vc"))
                    .group_by("cat")
                    .time_bucket(1000)
                    .agg("count", "mean:dur")
                )

            fresh = view().collect().sort(order)
            assert view().reconstruct_if_cached() is None  # cold
            view().materialize()  # build the rollup
            warm = view().reconstruct_if_cached()
            assert warm is not None
            # reconstruct and a plain collect (auto-reads the rollup) both match.
            assert warm.sort(order).to_pandas().round(6).equals(fresh.to_pandas().round(6))
            assert (
                view().collect().sort(order).to_pandas().round(6).equals(fresh.to_pandas().round(6))
            )

    def test_cache_terminals_gated_to_aggregation(self):
        """The cache terminals need a group_by or agg: on a raw viewer they
        raise, and group_by/agg keep the TraceViewer type that carries them."""
        import pytest

        from dftracer.utils.errors import DFTUtilsValueError

        with Environment(lines=100) as env:
            gz = _indexed(env)
            base = TraceViewer(gz)
            with pytest.raises(DFTUtilsValueError, match="group_by or agg"):
                base.materialize_partials([])
            with pytest.raises(DFTUtilsValueError, match="group_by or agg"):
                base.filter('cat == "POSIX"').reconstruct_if_cached()
            assert isinstance(base.group_by("cat"), TraceViewer)
            assert isinstance(base.agg("count"), TraceViewer)
            agg = base.group_by("cat").time_bucket(1000)
            assert isinstance(agg, TraceViewer)
            assert agg.rollup_root(os.path.join(env.temp_dir, "vc")).reconstruct_if_cached() is None
            with pytest.raises(TypeError):
                base.collect(cache=True)

    def test_io_cat_group_and_sumsq(self, tmp_path):
        """group_by io_cat classifies by function; sumsq:dur == sum of dur^2."""
        gz = str(tmp_path / "io.pfw.gz")
        specs = [("read", 2, 10), ("write", 3, 20), ("open", 1, 5)]  # io_cat 1,2,3
        with gzip.open(gz, "wt") as f:
            for name, n, dur in specs:
                for i in range(n):
                    f.write(
                        '{"ph":1,"name":"%s","cat":"POSIX","pid":1,"tid":1,'
                        '"ts":%d,"dur":%d,"args":{}}\n' % (name, 1000 + i, dur)
                    )
        with dftu_utils.index.Indexer(files=[gz], index_dir=str(tmp_path)) as ix:
            ix.ensure()
        df = (
            (
                dftu_utils.trace.TraceViewer(gz, index_dir=str(tmp_path))
                .group_by("io_cat")
                .agg("count", "sumsq:dur")
                .collect()
            )
            .to_pandas()
            .set_index("io_cat")
        )
        # io_cat comes back as the stringified IOCategory int (read=1/write=2/meta=3).
        assert df.loc["1", "count"] == 2 and df.loc["1", "sumsq_dur"] == 2 * 10**2
        assert df.loc["2", "count"] == 3 and df.loc["2", "sumsq_dur"] == 3 * 20**2
        assert df.loc["3", "count"] == 1 and df.loc["3", "sumsq_dur"] == 1 * 5**2

    def test_session_fuses_branches_with_parity(self, tmp_path):
        """A session runs several aggregation branches over one scan; each branch
        matches its standalone collect(), and per-branch filters/rank work."""
        gz = str(tmp_path / "sess.pfw.gz")
        _write_ranked_trace(
            gz,
            tmp_path,
            '{"ph":1,"name":"write","cat":"STDIO","pid":200,"tid":1,"ts":%d,"dur":7,"args":{}}\n',
        )
        out = str(tmp_path / "posix.pfw.gz")
        tv = dftu_utils.trace.TraceViewer(gz, index_dir=str(tmp_path))
        with tv.session() as s:
            by_cat = s.collect(tv.group_by("cat").agg("count", "mean:dur"))
            by_rank = s.collect(tv.group_by("rank").agg("count"))
            posix = s.collect(tv.filter('cat == "POSIX"').group_by("cat").agg("count"))
            exported = s.sink_trace(tv.filter('cat == "POSIX"'), out)

        cat = by_cat.result().to_pandas().set_index("cat")
        rank = by_rank.result().to_pandas().set_index("rank")
        pox = posix.result().to_pandas().set_index("cat")

        assert cat.loc["posix", "count"] == 3 and cat.loc["stdio", "count"] == 2
        # rank resolves the pid groups via the PR metadata harvested in the scan.
        assert rank.loc["0", "count"] == 3 and rank.loc["1", "count"] == 2
        # per-plan filter is independent of the other plans.
        assert list(pox.index) == ["posix"] and pox.loc["posix", "count"] == 3
        # the sink streamed just its matching events over the same scan.
        assert exported.result().rows == 3
        with gzip.open(out, "rt") as fh:
            lines = [json.loads(line) for line in fh if line.strip()]
        assert len(lines) == 3 and all(e["cat"] == "POSIX" for e in lines)

        # per-plan sort_by/limit apply to that plan only.
        with tv.session() as s2:
            top = s2.collect(tv.group_by("cat").agg("count").sort_by("count", True).head(1))
        top_df = top.result().to_pandas()
        assert len(top_df) == 1 and top_df.iloc[0]["cat"] == "posix"

        # a statistics plan matches the standalone TraceViewer.statistics().
        with tv.session() as s3:
            allst = s3.collect(tv.statistics(lazy=True))
            poxst = s3.collect(tv.filter('cat == "POSIX"').statistics(lazy=True))
        assert allst.result() == tv.statistics()
        assert poxst.result()["duration_count"] == 3

        # a join of two plans and a compare, all over the one scan.
        all_cat = tv.group_by("cat").agg("count")
        pox_cat = tv.filter('cat == "POSIX"').group_by("cat").agg("count")
        with tv.session() as s5:
            j = s5.collect(all_cat.join(pox_cat, on="cat", how="left"))
            c = s5.collect(all_cat.compare(tv.filter('cat == "POSIX"')))
        jdf = j.result().to_pandas().set_index("cat")
        assert sorted(jdf.columns) == ["count", "count_right"]
        assert jdf.loc["posix", "count"] == 3 and jdf.loc["posix", "count_right"] == 3
        cdf = c.result().to_pandas().set_index("cat")
        assert {"l_count", "r_count", "delta_count", "pct_count"} <= set(cdf.columns)
        assert cdf["r_count"].isna().loc["stdio"]  # stdio absent in variant

        # default (inner) join drops stdio (absent on the posix-filtered side).
        with tv.session() as s7:
            ji = s7.collect(all_cat.join(pox_cat, on="cat"))
        assert list(ji.result().to_pandas()["cat"]) == ["posix"]

        # aggregate_partial: a raw serialized partial that merges back to the
        # same table a direct collect produces.
        with tv.session() as s6:
            p = s6.collect(tv.group_by("cat").agg("count").aggregate_partial())
        part = p.result()
        assert isinstance(part, bytes) and len(part) > 0
        merged = tv.group_by("cat").agg("count").merge_partials([part]).to_pandas().set_index("cat")
        assert merged["count"].to_dict() == {"posix": 3, "stdio": 2}

        # raw event plans fuse with the rest of the session.
        with tv.session() as s4:
            ev = s4.collect(tv)
            evp = s4.collect(tv.filter('cat == "POSIX"').select("cat", "dur"))
        edf = ev.result().to_pandas()
        assert len(edf) == 5 and "ts" in edf.columns
        pdf = evp.result().to_pandas()
        assert len(pdf) == 3 and sorted(pdf.columns) == ["cat", "dur"]
        assert (pdf["cat"] == "POSIX").all()
        chunks = list(tv.stream(batch_size=2))
        assert [c.height for c in chunks] == [2, 2, 1]

        # Parity: the fused branch equals the standalone aggregation.
        standalone = (
            tv.group_by("cat")
            .agg("count", "mean:dur")
            .collect()
            .to_pandas()
            .set_index("cat")
            .sort_index()
        )
        assert standalone["count"].to_dict() == cat.sort_index()["count"].to_dict()

    def test_session_result_triggers_lazy_execute(self, tmp_path):
        """Reading a Handle before an explicit execute() runs the shared scan."""
        gz = str(tmp_path / "e.pfw.gz")
        with gzip.open(gz, "wt") as f:
            f.write(
                '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":5,"args":{}}\n'
            )
        with dftu_utils.index.Indexer(files=[gz], index_dir=str(tmp_path)) as ix:
            ix.ensure()
        tv = dftu_utils.trace.TraceViewer(gz, index_dir=str(tmp_path))
        s = tv.session()
        h = s.collect(tv.group_by("cat").agg("count"))
        # no explicit execute(): the first result() triggers the shared scan.
        assert h.result().height == 1

    def test_group_by_rank_resolves_pid_via_pr_metadata(self, tmp_path):
        """group_by("rank") harvests pid -> rank from PR metadata at query time."""
        gz = str(tmp_path / "rank.pfw.gz")
        _write_ranked_trace(
            gz,
            tmp_path,
            '{"ph":1,"name":"read","cat":"POSIX","pid":200,"tid":1,"ts":%d,"dur":5,"args":{}}\n',
        )
        df = (
            (
                dftu_utils.trace.TraceViewer(gz, index_dir=str(tmp_path))
                .group_by("rank")
                .agg("count")
                .collect()
            )
            .to_pandas()
            .set_index("rank")
        )
        assert df.loc["0", "count"] == 3
        assert df.loc["1", "count"] == 2

    def test_size_derived_from_ret_for_io(self, tmp_path):
        """For POSIX read/write, ret is the byte count, so size == sum(ret)."""
        gz = str(tmp_path / "io.pfw.gz")
        _write_read_sizes(gz, tmp_path, "ret", 10)
        tbl = (
            dftu_utils.trace.TraceViewer(gz, index_dir=str(tmp_path))
            .group_by("cat")
            .agg("sum:size")
            .collect()
        )
        assert tbl["sum_size"].to_list()[0] == 10 * (100 * 101 // 2)

    def test_auto_numeric_args_surfaces_size(self, tmp_path):
        gz = str(tmp_path / "sz.pfw.gz")
        _write_read_sizes(gz, tmp_path, "size", 100)
        tbl = (
            dftu_utils.trace.TraceViewer(gz, index_dir=str(tmp_path))
            .group_by("cat")
            .agg("count")
            .agg_numeric_args()
            .collect()
        )
        assert "size" in tbl.columns

    def test_enums_compose_with_builder(self):
        from dftracer.utils import AggOp, GroupKey
        from dftracer.utils.trace import Phase

        assert Phase.EVENTS == "events"
        assert GroupKey.CAT == "cat"
        assert GroupKey.arg("epoch") == "arg:epoch"
        assert AggOp.STD.of("dur") == "std:dur"
        assert AggOp.ARGMAX.of("name", by="dur") == "argmax:name:dur"
        assert AggOp.COUNT.of("") == "count"
        with Environment(lines=100) as env:
            gz = _indexed(env)
            tbl = (
                dftu_utils.trace.TraceViewer(gz)
                .phase(Phase.EVENTS)
                .group_by(GroupKey.CAT)
                .agg(AggOp.COUNT.of(""), AggOp.MEAN.of("dur"))
                .collect()
            )
            assert {"cat", "count", "mean_dur"}.issubset(tbl.columns)

    def test_time_unit_normalizes_from_source(self, tmp_path):
        """A trace declared in SEC normalizes ts/dur to the target unit."""
        from dftracer.utils import TimeUnit

        gz = str(tmp_path / "sec.pfw.gz")
        with gzip.open(gz, "wt") as f:
            f.write(
                '{"ph":4,"name":"CM","pid":0,"tid":0,"args":{"name":"time_metric","value":"SEC"}}\n'
            )
            for i in range(50):
                f.write(
                    '{"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,'
                    '"ts":%d,"dur":2,"args":{}}\n' % (100 + i)
                )
        with dftu_utils.index.Indexer(files=[gz], index_dir=str(tmp_path)) as ix:
            ix.ensure()

        tv = dftu_utils.trace.TraceViewer(gz, index_dir=str(tmp_path))
        native = tv.group_by("cat").agg("mean:dur").collect()
        assert native["mean_dur"].to_list()[0] == 2.0  # seconds

        us = tv.time_unit(TimeUnit.US).group_by("cat").agg("mean:dur").collect()
        assert us["mean_dur"].to_list()[0] == 2_000_000.0  # 2 s in us

        strm = _concat(tv.time_unit("us").select("ts", "dur").stream())
        durs = [x for x in strm["dur"].to_list() if x is not None]
        assert set(durs) == {2_000_000} and len(durs) == 50

    def test_builder_ops_are_immutable(self):
        with Environment(lines=50) as env:
            gz = _indexed(env)
            base = TraceViewer(gz)
            narrowed = base.filter('cat == "STDIO"')
            # base is unchanged by the derived view's filter.
            assert base.statistics()["duration_count"] == 50
            assert narrowed.statistics()["duration_count"] < 50

    def test_group_by_resolves_any_field_and_nested_paths(self):
        with Environment(lines=1) as env:
            rows = [
                {
                    "ph": 1,
                    "name": "op",
                    "cat": "POSIX",
                    "type": typ,
                    "pid": 1,
                    "tid": 1,
                    "ts": ts,
                    "dur": 10,
                    "args": {"meta": {"host": host}, "tags": [tag0, "y"], "n": {"v": v}},
                }
                for typ, host, tag0, v, ts in [
                    ("c_app", "A", "x", 7, 1000),
                    ("c_app", "A", "x", 7, 1100),
                    ("posix", "B", "z", 9, 1200),
                    ("posix", "B", "z", 9, 1300),
                ]
            ]
            gz = _make_trace(env, "schemaless.pfw.gz", rows)

            def counts(col, key):
                t = TraceViewer(gz).group_by(key).agg("count").collect()
                return {k: int(v) for k, v in zip(t[col].to_list(), t["count"].to_list())}

            # Top-level "type" (not a POD scalar) and nested/indexed args resolve
            # the same way filter and select do.
            assert counts("type", "type") == {"c_app": 2, "posix": 2}
            assert counts("args.meta.host", "args.meta.host") == {"A": 2, "B": 2}
            assert counts("args.tags[0]", "args.tags[0]") == {"x": 2, "z": 2}
            assert counts("args.tags.0", "args.tags.0") == {"x": 2, "z": 2}

            t = TraceViewer(gz).group_by("args.meta.host").agg("mean:args.n.v").collect()
            m = {
                k: v
                for k, v in zip(
                    t["args.meta.host"].to_list(),
                    t["mean_args.n.v"].to_list(),
                )
            }
            assert m["A"] == 7.0 and m["B"] == 9.0

    def test_top_level_field_is_not_shadowed_by_same_named_arg(self):
        with Environment(lines=1) as env:
            rows = [
                {
                    "ph": 1,
                    "name": "kv",
                    "cat": "MPI",
                    "type": "mpi",  # top-level schema field
                    "pid": 1,
                    "tid": 1,
                    "ts": 1000 + i,
                    "dur": 5,
                    "args": {"type": i + 1},  # unrelated same-named param
                }
                for i in range(4)
            ] + [
                {
                    "ph": 1,
                    "name": "send",
                    "cat": "MPI",
                    "type": "mpi",
                    "pid": 1,
                    "tid": 1,
                    "ts": 2000 + i,
                    "dur": 5,
                    "args": {"count": 10},
                }
                for i in range(6)
            ]
            gz = _make_trace(env, "shadow.pfw.gz", rows)

            def counts(col, key):
                t = TraceViewer(gz).group_by(key).agg("count").collect()
                return {k: int(v) for k, v in zip(t[col].to_list(), t["count"].to_list())}

            # Bare "type" is the top-level field, never the args param.
            by_type = counts("type", "type")
            assert by_type == {"mpi": 10}
            # The param is still reachable through the explicit args path.
            assert counts("args.type", "args.type") == {"1": 1, "2": 1, "3": 1, "4": 1, None: 6}

    def test_occupancy_invariants_and_cell_knob(self):
        with Environment(lines=1) as env:
            rows = [
                {
                    "ph": 1,
                    "name": name,
                    "cat": "POSIX",
                    "pid": 1,
                    "tid": 1,
                    "ts": ts,
                    "dur": dur,
                    "args": {},
                }
                for name, ts, dur in [
                    ("overlap", 1000, 100),  # union 150 < sum 200
                    ("overlap", 1050, 100),
                    ("serial", 1000, 100),  # disjoint, union 200
                    ("serial", 2000, 100),
                ]
            ]
            gz = _make_trace(env, "occ.pfw.gz", rows)
            t = (
                TraceViewer(gz)
                .time_range(900, 2200)
                .resolution(5)
                .group_by("name")
                .agg("count", "sum:dur", "busy", "concurrency", "utilization")
                .collect()
            )
            assert "busy_cell_us" in t.columns
            cols = {c: t[c].to_list() for c in t.columns}
            row = {name: i for i, name in enumerate(cols["name"])}

            def g(name, col):
                return cols[col][row[name]]

            assert int(g("overlap", "busy_cell_us")) == 5
            # overlap: busy is the union (150); serial: sum(dur). Utilization
            # divides by the window, [900, 2200).
            assert int(g("overlap", "sum_dur")) == 200
            assert int(g("overlap", "busy")) == 150
            assert abs(g("overlap", "concurrency") - 200 / 150) < 1e-9
            assert abs(g("overlap", "utilization") - 150 / 1300) < 1e-9
            assert int(g("serial", "busy")) == 200
            assert abs(g("serial", "concurrency") - 1.0) < 1e-9
            # Invariants hold for every group.
            for i in range(t.height):
                assert cols["busy"][i] <= cols["sum_dur"][i]
                assert cols["concurrency"][i] >= 1.0 - 1e-9
                assert cols["utilization"][i] <= 1.0 + 1e-9


class TestTraceViewerSchema:
    """columns() / schema() read the harvested column set from the index with
    no trace scan, schemaless over arbitrarily nested args."""

    def _rows(self):
        return [
            {
                "ph": 1,
                "name": "read",
                "cat": "POSIX",
                "pid": 1,
                "tid": 2,
                "ts": 100,
                "dur": 5,
                "args": {
                    "hostname": "h1",
                    "size": 1024,
                    "rate": 3.5,
                    "pos": {"x": 1, "y": 2},
                    "tags": ["a", "b"],
                    "fhash": "fh1",
                    "hhash": "hh1",
                },
            },
            # A second event name carries size as a float, so the type folds
            # (int64 + float64 -> float64) across names.
            {
                "ph": 1,
                "name": "write",
                "cat": "POSIX",
                "pid": 1,
                "tid": 2,
                "ts": 200,
                "dur": 6,
                "args": {"size": 2.5},
            },
        ]

    def test_columns_lists_base_args_and_nested_leaves(self):
        with Environment() as env:
            path = _make_trace(env, "schema.pfw.gz", self._rows())
            cols = set(TraceViewer(path).column_info())
            for c in [
                "pid",
                "tid",
                "ts",
                "dur",  # base axis
                "name",
                "cat",  # top-level
                "hostname",
                "size",
                "rate",  # flat args
                "pos.x",
                "pos.y",
                "tags.0",
                "tags.1",  # nested object + every array element
                "fhash",
                "hhash",  # lifted hashes
            ]:
                assert c in cols, c
            assert not any(c.startswith("resolved.") for c in cols)

    def test_columns_and_schema_raise_on_mixed_record_schemas(self):
        with Environment() as env:
            generic = _make_trace(env, "g.ndjson.gz", [{"a": i, "b": "x"} for i in range(5)])
            events = _make_trace(
                env,
                "f.pfw.gz",
                [
                    {"ph": 1, "name": "r", "cat": "POSIX", "pid": 1, "tid": 1, "ts": i, "dur": 1}
                    for i in range(5)
                ],
            )
            tv = TraceViewer([generic, events])
            with pytest.raises(Exception, match="one record schema"):
                tv.columns
            with pytest.raises(Exception, match="one record schema"):
                tv.schema
            generic_only = TraceViewer([generic, events], record_schema="generic")
            assert "a" in generic_only.columns
            assert "dur" not in generic_only.columns

    def test_schema_reports_types(self):
        with Environment() as env:
            path = _make_trace(env, "schema.pfw.gz", self._rows())
            sch = TraceViewer(path).column_info()
            assert sch["pid"] == "int64"
            assert sch["ts"] == "int64"
            assert sch["hostname"] == "string"
            assert sch["rate"] == "float64"
            assert sch["pos.x"] == "int64"
            assert sch["tags.0"] == "string"
            assert sch["tags.1"] == "string"
            assert sch["size"] == "float64"  # int in read, float in write


class TestTraceViewerNestedArgs:
    """Nested object and array args are flattened into args.<dotted path>
    columns, and a short name resolves to args in select as in filter."""

    def _rows(self):
        def ev(name, ts, dur, args):
            return {
                "ph": 1,
                "name": name,
                "cat": "APP",
                "pid": 1,
                "tid": 1,
                "ts": ts,
                "dur": dur,
                "args": args,
            }

        return [
            ev("hot", 100, 42, {"dur": {"p99": 7000}, "counters": {"C": {"p50": 3}}}),
            ev("cold", 200, 43, {"dur": {"p99": 500}}),
            ev("flat", 300, 44, {"run": 1}),
            {
                "ph": 4,
                "name": "RUN",
                "cat": "meta",
                "pid": 0,
                "tid": 0,
                "ts": 0,
                "args": {"hosts": ["a", "b"]},
            },
        ]

    def test_nested_leaf_in_default_columns(self):
        with Environment() as env:
            path = _make_trace(env, "nested.pfw.gz", self._rows())
            tv = TraceViewer(path)
            d = tv.collect().to_dict()
            by_name = dict(zip(d["name"], d["args.dur.p99"]))
            assert by_name == {"hot": 7000, "cold": 500, "flat": None}
            assert dict(zip(d["name"], d["args.counters.C.p50"]))["hot"] == 3
            assert dict(zip(d["name"], d["args.run"]))["flat"] == 1
            for c in ("args.dur.p99", "args.counters.C.p50", "args.run"):
                assert c in tv.columns, c
                assert c in tv.schema, c

    def test_array_elements_under_metadata(self):
        with Environment() as env:
            path = _make_trace(env, "nested.pfw.gz", self._rows())
            tv = TraceViewer(path).phase("metadata")
            d = tv.collect().to_dict()
            assert d["args.hosts.0"] == ["a"]
            assert d["args.hosts.1"] == ["b"]

    def test_short_name_in_select_equals_args_name(self):
        with Environment() as env:
            path = _make_trace(env, "nested.pfw.gz", self._rows())
            short = TraceViewer(path).select("name", "dur.p99").collect()
            full = TraceViewer(path).select("name", "args.dur.p99").collect()
            assert short.columns == ["name", "args.dur.p99"]
            assert short.to_dict() == full.to_dict()
            assert dict(zip(*short.to_dict().values()))["hot"] == 7000

    def test_short_name_in_filter_and_select_agree(self):
        from dftracer.utils import col

        with Environment() as env:
            path = _make_trace(env, "nested.pfw.gz", self._rows())
            for tv in (
                TraceViewer(path).filter(col("dur.p99") > 1000),
                TraceViewer(path).filter("dur.p99 > 1000"),
            ):
                d = tv.select("name", "dur.p99").collect().to_dict()
                assert d["name"] == ["hot"]
                assert all(v is not None and v > 1000 for v in d["args.dur.p99"])

    def test_envelope_dur_unaffected(self):
        with Environment() as env:
            path = _make_trace(env, "nested.pfw.gz", self._rows())
            d = TraceViewer(path).select("name", "dur").collect().to_dict()
            assert dict(zip(d["name"], d["dur"])) == {"hot": 42, "cold": 43, "flat": 44}


class TestFlamegraphGroup:
    """flamegraph(group=...) roots the tree by an arbitrary field over the raw
    events (not just pid), distinct from the aggregation group_by."""

    def _rows(self):
        return [
            {
                "ph": 1,
                "name": "read",
                "cat": "POSIX",
                "pid": 1,
                "tid": 1,
                "ts": 0,
                "dur": 10,
                "args": {},
            },
            {
                "ph": 1,
                "name": "write",
                "cat": "STDIO",
                "pid": 2,
                "tid": 1,
                "ts": 20,
                "dur": 10,
                "args": {},
            },
        ]

    def test_group_by_cat_roots_by_cat(self):
        with Environment() as env:
            path = _make_trace(env, "fg.pfw.gz", self._rows())
            fg = TraceViewer(path).flamegraph(group=["cat"]).collect().to_pandas()
            names = set(fg["name"])
            # cat-valued root nodes appear...
            assert "POSIX" in names
            assert "STDIO" in names

    def test_ungrouped_has_no_cat_nodes(self):
        with Environment() as env:
            path = _make_trace(env, "fg.pfw.gz", self._rows())
            fg = TraceViewer(path).flamegraph().collect().to_pandas()
            names = set(fg["name"])
            assert "POSIX" not in names  # no group rooting -> only call names
            assert "read" in names and "write" in names


class TestSessionPerBranchPhase:
    """A fused session must honor each branch's phase(): an events() branch and
    an aggregated() branch ride one scan, each filtered to its own phase. Aggregated
    (ph=3) events must be reachable this way (they were dropped before)."""

    def _rows(self):
        rows = [
            {
                "ph": 1,
                "name": "read",
                "cat": "POSIX",
                "pid": 1,
                "tid": 1,
                "ts": 100 + i,
                "dur": 10,
                "args": {},
            }
            for i in range(3)
        ]
        rows += [
            {
                "name": "write",
                "cat": "POSIX",
                "ts": 1000 + i,
                "ph": 3,
                "type": 3,
                "pid": 1,
                "tid": 1,
                "args": {"hhash": "h1", "dur": 250},
            }
            for i in range(4)
        ]
        return rows

    def _ph(self, df):
        return list(df.to_dict().get("ph"))

    def test_per_branch_phase_in_one_session(self):
        with Environment() as env:
            path = _make_trace(env, "mixed_phase.pfw.gz", self._rows())
            tv = TraceViewer(path)
            with tv.session() as s:
                a = s.collect(tv.phase("events"))
                b = s.collect(tv.phase("aggregated"))
                c = s.collect(tv)
            assert self._ph(a.result()) == [1, 1, 1]  # complete only
            assert self._ph(b.result()) == [3, 3, 3, 3]  # aggregated only
            assert sorted(self._ph(c.result())) == [1, 1, 1, 3, 3, 3, 3]  # all


class TestTimeBucketGroupByDedup:
    """Listing "time_bucket" in group_by after time_bucket() must not double the
    auto-added bucket key (which used to emit an empty column)."""

    def _rows(self):
        return [
            {
                "ph": 1,
                "name": "read",
                "cat": "POSIX",
                "pid": 1,
                "tid": 1,
                "ts": 1000 + t,
                "dur": 5,
                "args": {},
            }
            for t in (0, 50, 130)
        ]

    def test_time_bucket_in_group_by_is_deduped(self):
        with Environment() as env:
            path = _make_trace(env, "tb.pfw.gz", self._rows())
            base = TraceViewer(path).time_bucket(100, normalize_to=1000)
            with_key = base.group_by("pid", "time_bucket").agg("count").collect().to_dict()
            without = base.group_by("pid").agg("count").collect().to_dict()
            # same result either way, and the bucket column has real values
            assert with_key == without
            assert all(v != "" for v in with_key["time_bucket"])
            assert sorted(with_key["time_bucket"]) == ["1000", "1100"]


class TestCollectAll:
    def test_matches_collecting_each_plan(self):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            tv = TraceViewer(gz)
            plans = [
                tv.group_by("cat").agg("count").sort_by("cat"),
                tv.filter('cat == "POSIX"'),
                tv.group_by("name").agg("sum:dur").sort_by("name"),
            ]
            together = dftu_utils.collect_all(plans)
            assert len(together) == len(plans)
            for got, plan in zip(together, plans):
                want = plan.collect()
                assert got.schema == want.schema and got.to_dict() == want.to_dict()

    def test_keeps_input_order_across_sources(self):
        with Environment(lines=200) as env:
            gz = _indexed(env)
            small = dftu_utils.DataFrame.from_dict({"a": [1, 2, 3]}).lazy()
            out = dftu_utils.collect_all(
                [
                    TraceViewer(gz),
                    small,
                    TraceViewer(gz).filter('cat == "POSIX"'),
                ]
            )
            assert out[0].height == 200
            assert out[1].height == 3
            assert 0 < out[2].height < 200

    def test_empty_list(self):
        assert dftu_utils.collect_all([]) == []


def test_rewritten_trace_reads_its_new_content(tmp_path):
    path = tmp_path / "t.pfw.gz"

    def write(cat, n):
        with gzip.open(path, "wt") as f:
            f.write("[\n")
            for i in range(n):
                event = {"id": i, "name": "read", "cat": cat, "pid": 1, "tid": 1}
                event.update({"ts": 1000 + i, "dur": 5, "ph": 1})
                f.write(json.dumps(event) + "\n")

    def rows(query):
        return len(TraceViewer(str(path)).duql(query).collect())

    write("A", 20000)
    assert rows('cat == "A"') == 20000
    assert rows('cat == "B"') == 0
    stat = path.stat()
    write("B", 15000)
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 2_000_000_000))
    assert rows('cat == "B"') == 15000
    assert rows('cat == "A"') == 0


@pytest.mark.parametrize(
    "query",
    [
        "window name { r = row_number() }",
        "derive x = dur + 1",
        "derive x = dur + 1 | window name { r = row_number() } | where r > 0",
    ],
)
def test_first_query_keeps_the_column_order_of_later_ones(tmp_path, query):
    # The first query on a trace reads its args before the index exists.
    path = tmp_path / "t.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("[\n")
        for i in range(4):
            event = {"id": i, "name": "read", "cat": "POSIX", "pid": 1, "tid": 2}
            event.update({"ts": 100 + i, "dur": 5, "ph": "X"})
            event["args"] = {"zz": i, "aa": "f", "mm": 1.5, "fhash": "h"}
            f.write(json.dumps(event) + "\n")
    viewer = TraceViewer(str(path))
    first = viewer.duql(query).collect()
    second = viewer.duql(query).collect()
    assert first.columns == second.columns
    assert first.columns.index("args.zz") < first.columns.index("x" if "derive" in query else "r")


@pytest.mark.parametrize("indexed", [False, True])
def test_a_root_value_and_an_arg_of_one_name_read_apart(tmp_path, indexed):
    base = {"ph": 1, "name": "r", "cat": "c", "pid": 1, "tid": 1, "dur": 5}
    events = [
        {**base, "ts": 1, "args": {"z": 1}},
        {**base, "ts": 10, "b": 5, "id": 9, "args": {"b": 1, "id": 3}},
        {**base, "ts": 20, "args": {"b": 2}},
    ]
    path = tmp_path / "t.pfw.gz"
    with gzip.open(path, "wt") as f:
        f.write("".join(json.dumps(e) + "\n" for e in events))
    if indexed:
        dftu_utils.index.Indexer(str(tmp_path)).ensure()
    viewer = TraceViewer(str(path))

    def cells(plan):
        return list(plan.collect().to_dict().values())

    # A leading `where` reads the record, so it may name both.
    assert cells(viewer.duql("where b == 5 and args.b == 1 | select ts")) == [[10]]
    assert viewer.duql("where b == 1 or args.b == 5").collect().num_rows == 0
    assert cells(viewer.duql("where args.id == 3 | select id")) == [[9]]
    assert cells(viewer.duql("derive y = 1 | where args.b == 1 | select ts")) == [[10]]
    both = [viewer.duql(f"derive x = {name} | select x") for name in ("b", "args.b")]
    assert [f["x"].to_list() for f in dftu_utils.collect_all(both)] == [[None, 5, 2], [None, 1, 2]]
    joined = viewer.select("ts", "b").join(viewer.select("ts", "args.b"), on="ts").sort_by("ts")
    assert cells(joined) == [[1, 10, 20], [None, 5, 2], [None, 1, 2]]
    # A plan that keeps every column keeps the arg under its own name.
    kept = viewer.duql("derive x = b, y = id").collect().to_dict()
    assert [kept[n] for n in ("x", "y")] == [[None, 5, 2], [None, 9, None]]
    assert [kept[n] for n in ("args.b", "args.id")] == [[None, 1, 2], [None, 3, None]]
    fields = {"name", "cat", "pid", "tid", "ts", "dur", "ph"}
    assert {n for n in kept if not n.startswith("args.")} <= fields | {"x", "y"}
    # A later stage reads each name and adds no column of its own.
    picked = viewer.duql("derive y = args.b | distinct | select ts, b | sort ts")
    assert cells(picked) == [[1, 10, 20], [None, 5, 2]]
    side = 'let t = where ts == 10 | select ts, b = "tag"; '
    rows = viewer.duql(side + "derive x = b, y = args.b | union t | derive z = b").collect()
    assert rows["z"].to_list() == [None, None, None, "tag"]
    assert rows["args.b"].to_list() == [None, 1, 2, None]
    assert "c" not in viewer.duql("derive x = b, y = args.b | rename c = b").collect().columns
    # A file that such a plan writes keeps the arg too.
    out = tmp_path / "out.pfw.gz"
    viewer.duql(f'derive x = b, y = id | sink table "{out}"').collect()
    written = TraceViewer(str(out)).collect().to_dict()
    assert {n: written[n] for n in sorted(written)} == {n: kept[n] for n in sorted(kept)}
