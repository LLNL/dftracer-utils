# SPDX-License-Identifier: MIT
"""Record schemas: registration, classes, loading, detection and explain."""

import gzip
import json
import os
import subprocess
import sys
import textwrap
from typing import Optional

import pytest

import dftracer.utils as dftu
from dftracer.utils import schemas
from dftracer.utils.schemas import Json, RecordSchema, field

RECORDS = 3000
MEMBER_RECORDS = 100


def _nginx(path):
    # Many small gzip members, so `upstream` runs of 300 records land in
    # separate chunks.
    with open(path, "wb") as out:
        for start in range(0, RECORDS, MEMBER_RECORDS):
            lines = "".join(
                json.dumps(
                    {
                        "remote_addr": f"10.0.0.{i % 7}",
                        "status": 404 if i % 11 == 0 else 200,
                        "request_time": (i % 13) + 0.25,
                        "upstream": f"u{i // 300}",
                    }
                )
                + "\n"
                for i in range(start, start + MEMBER_RECORDS)
            )
            out.write(gzip.compress(lines.encode()))
    return path


def _run(code, env_extra):
    env = dict(os.environ, **env_extra)
    out = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        env=env,
        capture_output=True,
        text=True,
    )
    return out.returncode, out.stdout + out.stderr


# A registered schema lasts for the process, so a schema here must need a field that
# the records of no other test file have.
def test_register_list_and_conflicts():
    sid = schemas.register(
        {
            "id": "py_nginx",
            "fields": {"status": {"type": "int"}, "request_time": {"type": "float"}},
        },
        source="first.json",
    )
    assert sid == "py_nginx"
    ids = [s["id"] for s in schemas.list()]
    assert ids[:2] == ["dftracer", "generic"]
    got = next(s for s in schemas.list() if s["id"] == "py_nginx")
    assert got["decoder"] == "path"
    assert got["require"] == ["status", "request_time"]
    assert [f["type"] for f in got["fields"]] == ["int", "float"]
    assert got["path_budget"] is None
    assert got["stats_share"] is None

    # The same definition again is fine; another one is not.
    schemas.register(
        {"id": "py_nginx", "fields": {"status": {"type": "int"}, "request_time": {"type": "float"}}}
    )
    with pytest.raises(dftu.errors.DFTUtilsValueError, match="first.json"):
        schemas.register(
            {"id": "py_nginx", "fields": {"status": {"type": "string"}}}, source="second.json"
        )
    with pytest.raises(dftu.errors.DFTUtilsValueError, match="detect"):
        schemas.register("id: py_bad\ndetect: {require: [x]}\n")


def test_a_class_registers_the_same_schema_as_a_spec():
    class PyClassNginx(RecordSchema, id="py_class_nginx"):
        status: int
        request_time: float = field(role="duration", unit="s")
        host: Optional[str] = field(path="meta.host")
        upstream: str = field(always_index=True)
        service: str = field(role="name")

    assert PyClassNginx.id == "py_class_nginx"
    got = next(s for s in schemas.list() if s["id"] == "py_class_nginx")
    assert got["require"] == ["status", "request_time", "upstream", "service"]
    by_name = {f["name"]: f for f in got["fields"]}
    assert by_name["host"]["path"] == "meta.host" and by_name["host"]["optional"]
    assert by_name["request_time"]["role"] == "duration"
    assert by_name["request_time"]["unit"] == "s"
    assert by_name["upstream"]["always_index"]
    assert by_name["service"]["role"] == "name"
    # The equivalent YAML spec is the same definition.
    schemas.register(
        "id: py_class_nginx\n"
        "fields:\n"
        "  upstream: {type: string, always_index: true}\n"
        "  host: {type: string, path: meta.host, optional: true}\n"
        "  request_time: {type: float, role: duration, unit: s}\n"
        "  status: {type: int}\n"
        "  service: {type: string, role: name}\n"
    )


def test_a_spec_lists_never_indexed_paths():
    schemas.register(
        "id: py_never_index\n"
        "fields:\n"
        "  zz_py_status: {type: int}\n"
        "index: {never_index: [zz_py_blob]}\n"
    )
    got = next(s for s in schemas.list() if s["id"] == "py_never_index")
    assert got["never_index"] == ["zz_py_blob"]
    genesis = next(s for s in schemas.list() if s["id"] == "genesis")
    assert genesis["never_index"] == ["dur.sketch", "v.sketch"]
    with pytest.raises(Exception, match="list of paths"):
        schemas.register("id: py_never_bad\nindex: {never_index: abc}\n")


def test_a_class_source_row_set_runs_from(tmp_path):
    class PyWeb(RecordSchema, id="py_web"):
        web_status: int
        source = "errors = where web_status >= 500"

    path = str(tmp_path / "web.ndjson.gz")
    with gzip.open(path, "wt") as f:
        for status in (200, 503, 404, 500):
            f.write(json.dumps({"web_status": status}) + "\n")
    tv = dftu.trace.TraceViewer(path, record_schema=PyWeb)
    got = tv.duql("from errors | select web_status").collect().to_dict()
    assert sorted(got["web_status"]) == [500, 503]


def test_a_json_field_reads_canonical_text(tmp_path):
    class PyTagged(RecordSchema, id="py_tagged"):
        tagged_kind: str
        tags: Optional[Json]

    path = tmp_path / "tagged.ndjson.gz"
    lines = [
        '{"tagged_kind":"x","tags":[ "a" , "b" ]}',
        '{"tagged_kind":"x","tags":{"b":1,"a":2.0}}',
        '{"tagged_kind":"x"}',
    ]
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    tv = dftu.trace.TraceViewer(str(path), record_schema=PyTagged)
    tags = tv.select("tags").collect()["tags"]._to_pylist()
    assert tags == ['["a","b"]', '{"a":2,"b":1}', None]
    assert len(tv.duql('json(tags) == \'{"a":2,"b":1}\'').collect()) == 1
    assert len(tv.duql('tags == \'{"a":2,"b":1}\'').collect()) == 0
    got = next(s for s in schemas.list() if s["id"] == "py_tagged")
    assert [f["type"] for f in got["fields"]] == ["string", "json"]
    with pytest.raises(dftu.errors.DFTUtilsValueError, match="json"):

        class PyDftJson(schemas.DFTracer, id="py_dft_json"):
            blob: Json = field(path="args.blob")


def _mixed_retry_viewer(tmp_path):
    path = tmp_path / "mixed.ndjson.gz"
    lines = [json.dumps({"k": i, "retry": [0, 1, 2.5, "3", 3][i % 5]}) for i in range(10)]
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    return dftu.trace.TraceViewer(str(path))


def test_a_field_of_mixed_types_is_a_json_column(tmp_path):
    tv = _mixed_retry_viewer(tmp_path)
    retry = tv.duql("sort k | take 5 | select retry").collect()["retry"]
    assert retry.is_json
    assert retry.to_list() == [0, 1, 2.5, "3", 3]
    assert not tv.duql("select k").collect()["k"].is_json


def test_a_json_column_round_trips_through_arrow(tmp_path):
    pa = pytest.importorskip("pyarrow")
    tv = _mixed_retry_viewer(tmp_path)
    retry = tv.duql("sort k | take 5 | select retry").collect()["retry"]
    arrow = retry.to_arrow()
    assert arrow.to_pylist() == ["0", "1", "2.5", '"3"', "3"]
    field = pa.table(tv.duql("sort k | take 5 | select retry").collect()).schema.field("retry")
    assert (field.metadata or {}).get(b"ARROW:extension:name") == b"arrow.json" or str(
        field.type
    ).startswith("extension<arrow.json")
    back = dftu.DataFrame.from_arrow(pa.table(tv.duql("select retry").collect()))["retry"]
    assert back.is_json


def test_schema_tree_nests_paths(tmp_path):
    class PyTree(RecordSchema, id="py_tree"):
        tree_op: str
        off: int = field(path="io.off")
        host: Optional[str] = field(path="meta.host")

    path = tmp_path / "tree.ndjson.gz"
    lines = ['{"tree_op":"read","io":{"off":4096}}', '{"tree_op":"write","io":{"off":0}}']
    path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    with dftu.index.Indexer(files=[str(path)], schema=PyTree) as ix:
        ix.ensure()
    tree = dftu.trace.TraceViewer(str(path)).schema_tree()
    assert tree["tree_op"] == {
        "type": "string",
        "count": 2,
        "field": "tree_op",
        "declared_type": "string",
    }
    assert tree["io"]["children"]["off"]["count"] == 2
    assert tree["io"]["children"]["off"]["declared_type"] == "int"
    assert tree["meta"]["children"]["host"] == {
        "count": 0,
        "field": "host",
        "declared_type": "string",
    }


def test_a_class_extends_by_inheritance():
    class PyMyTrace(schemas.DFTracer, id="py_my_dft"):
        step: int = field(path="args.my_step")

    class PyChild(PyMyTrace, id="py_my_dft_child"):
        epoch: Optional[int] = field(path="args.epoch")

    got = {s["id"]: s for s in schemas.list()}
    assert got["py_my_dft"]["decoder"] == "dftracer"
    assert got["py_my_dft"]["require"] == ["ph", "name", "ts", "args.my_step"]
    assert got["py_my_dft_child"]["require"] == ["ph", "name", "ts", "args.my_step"]
    assert PyChild.id == "py_my_dft_child"


def test_bad_classes_raise_at_definition():
    with pytest.raises(dftu.errors.DFTUtilsValueError, match="tags"):

        class BadType(RecordSchema, id="py_bad_type"):
            tags: list

    with pytest.raises(dftu.errors.DFTUtilsValueError, match="needs an id"):

        class NoId(RecordSchema):
            x: int

    with pytest.raises(dftu.errors.DFTUtilsValueError, match="unit"):

        class BadUnit(RecordSchema, id="py_bad_unit"):
            x: int = field(unit="ms")

    with pytest.raises(dftu.errors.DFTUtilsValueError, match="PyConflict"):

        class PyConflict(RecordSchema, id="py_nginx"):
            other: str

    assert "py_bad_type" not in {s["id"] for s in schemas.list()}


def test_load_a_directory_detect_and_explain(tmp_path):
    specs = tmp_path / "specs"
    specs.mkdir()
    (specs / "nginx.yaml").write_text(
        "id: py_dir_nginx\n"
        "fields:\n"
        "  remote_addr: {type: string}\n"
        "  status: {type: int}\n"
        "  request_time: {type: float}\n"
    )
    loaded = [s["id"] for s in schemas.load(specs)]
    assert "py_dir_nginx" in loaded
    trace = _nginx(str(tmp_path / "access.ndjson.gz"))
    assert schemas.detect(trace) == "py_dir_nginx"
    why = schemas.explain(trace)
    assert why["chosen"] == "py_dir_nginx"
    assert why["records"] == why["objects"] > 0
    score = next(s for s in why["scores"] if s["id"] == "py_dir_nginx")
    assert score["required"] == 3 and score["share"] == 1.0


def test_schemas_next_to_the_index_are_used(tmp_path):
    trace = _nginx(str(tmp_path / "access.ndjson.gz"))
    index_dir = tmp_path / "idx"
    (index_dir / "schemas").mkdir(parents=True)
    (index_dir / "schemas" / "nginx.yaml").write_text(
        "id: py_idx_nginx\n"
        "fields:\n"
        "  remote_addr: {type: string}\n"
        "  status: {type: int}\n"
        "  request_time: {type: float}\n"
        "  upstream: {type: string, always_index: true}\n"
        "index: {path_budget: 0}\n"
    )
    with dftu.index.Indexer(files=[trace], index_dir=str(index_dir)) as ix:
        ix.ensure()
        explained = ix.explain('upstream == "u2"')[0]
    assert len(explained["read"]) < explained["chunks"]
    viewer = dftu.trace.TraceViewer(trace, index_dir=str(index_dir / ".dftindex"))
    rows = viewer.duql('upstream == "u2"').collect()
    assert len(rows) == 300


@pytest.mark.parametrize("key", ["zz", "q]", "w\\x"])
def test_an_always_indexed_schema_path_is_a_raw_key(tmp_path, key):
    trace = tmp_path / "rec.ndjson.gz"
    with gzip.open(trace, "wt") as f:
        for i in range(50):
            f.write(json.dumps({"pid": 1, "a": 1, "b": 2, key: i}) + "\n")
    index_dir = tmp_path / "idx"
    (index_dir / "schemas").mkdir(parents=True)
    (index_dir / "schemas" / "rec.yaml").write_text(
        f"id: py_idx_key_{key.encode().hex()}\n"
        "fields:\n"
        "  pid: {type: int}\n"
        "  a: {type: int}\n"
        "  b: {type: int}\n"
        f"  k: {{type: int, path: {json.dumps(key)}, always_index: true}}\n"
        "index: {path_budget: 1}\n"
    )
    with dftu.index.Indexer(files=[str(trace)], index_dir=str(index_dir)) as ix:
        ix.ensure()
        explained = ix.explain(f"`{key}` == 999999")[0]
    assert explained["read"] == []


def test_trace_viewer_record_schema_override(tmp_path):
    trace = _nginx(str(tmp_path / "access.ndjson.gz"))
    t = dftu.trace.TraceViewer(trace, record_schema=schemas.Generic).collect()
    assert {"status", "upstream"} <= set(t.columns)
    with pytest.raises(dftu.errors.DFTUtilsValueError, match="no_such_schema"):
        dftu.trace.TraceViewer(trace, record_schema="no_such_schema")


def test_schema_path_environment_and_spec_edits(tmp_path):
    trace = _nginx(str(tmp_path / "access.ndjson.gz"))
    index_dir = str(tmp_path / "idx")
    spec_dir = tmp_path / "env_specs"
    spec_dir.mkdir()
    spec = spec_dir / "nginx.yaml"
    spec.write_text("id: env_nginx\nfields: {remote_addr: {type: string}, status: {type: int}}\n")
    env = {"DFTRACER_UTILS_SCHEMA_PATH": str(spec_dir)}
    build = f"""
        import dftracer.utils as d
        with d.index.Indexer(files=[{trace!r}], index_dir={index_dir!r}) as ix:
            print("needs", len(ix.status().needs_work))
            ix.ensure()
        print("ids", [s["id"] for s in d.schemas.list()])
    """
    code, out = _run(build, env)
    assert code == 0, out
    assert "needs 1" in out and "env_nginx" in out

    # Built again with the same spec: nothing to do.
    code, out = _run(build, env)
    assert code == 0, out
    assert "needs 0" in out

    # An edited spec rebuilds the file.
    spec.write_text(
        "id: env_nginx\n"
        "fields: {remote_addr: {type: string}, status: {type: int},\n"
        "  upstream: {type: string, always_index: true}}\n"
    )
    code, out = _run(build, env)
    assert code == 0, out
    assert "needs 1" in out

    # Read without the schema registered: an error that says where to load it.
    read = f"""
        import dftracer.utils as d
        d.trace.TraceViewer({trace!r}, index_dir={os.path.join(index_dir, ".dftindex")!r}).collect()
    """
    code, out = _run(read, {"DFTRACER_UTILS_SCHEMA_PATH": ""})
    assert code == 1, out
    assert "Traceback" in out
    assert "env_nginx" in out and "DFTRACER_UTILS_SCHEMA_PATH" in out

    # A changed trace is not re-indexed under another schema either.
    stat = os.stat(trace)
    os.utime(trace, ns=(stat.st_atime_ns, stat.st_mtime_ns + 2_000_000_000))
    code, out = _run(read, {"DFTRACER_UTILS_SCHEMA_PATH": ""})
    assert code == 1, out
    assert "Traceback" in out
    assert "env_nginx" in out and "DFTRACER_UTILS_SCHEMA_PATH" in out


@pytest.mark.parametrize(
    "source",
    [
        "def f(x) = x + 1; data = where f(a) > 2",
        "data = where a in (from all | where a > 1)",
    ],
)
def test_data_condition_detection_cannot_evaluate_is_rejected(source):
    with pytest.raises(dftu.errors.DFTUtilsValueError, match="data row set"):
        schemas.register(
            {
                "id": "py_bad_data",
                "fields": {"a": {"type": "int"}},
                "source": source,
            }
        )
    assert "py_bad_data" not in [s["id"] for s in schemas.list()]


def test_failed_schema_path_load_is_reported_and_retried(tmp_path):
    trace = _nginx(str(tmp_path / "access.ndjson.gz"))
    spec_dir = tmp_path / "env_specs"
    spec_dir.mkdir()
    spec = spec_dir / "broken.yaml"
    spec.write_text("id: env_broken\nbogus: 1\n")
    code = f"""
        import dftracer.utils as d
        for call in (d.schemas.list, lambda: d.schemas.detect({trace!r}),
                     lambda: d.schemas.explain({trace!r})):
            try:
                call()
            except d.errors.DFTUtilsValueError as e:
                assert "bogus" in str(e), e
            else:
                raise SystemExit("no error")
        open({str(spec)!r}, "w").write("id: env_fixed\\nfields: {{status: {{type: int}}}}\\n")
        assert "env_fixed" in [s["id"] for s in d.schemas.list()]
        d.schemas.detect({trace!r})
        print("retried")
    """
    code, out = _run(code, {"DFTRACER_UTILS_SCHEMA_PATH": str(spec_dir)})
    assert code == 0, out
    assert "retried" in out


def test_old_locations_are_not_read(tmp_path):
    trace = _nginx(str(tmp_path / "access.ndjson.gz"))
    old = tmp_path / "old"
    old.mkdir()
    (old / "nginx.yaml").write_text(
        "id: old_nginx\nfields: {remote_addr: {type: string}, status: {type: int}}\n"
    )
    index_dir = tmp_path / "idx"
    (index_dir / "profiles").mkdir(parents=True)
    (index_dir / "profiles" / "nginx.yaml").write_text((old / "nginx.yaml").read_text())
    code, out = _run(
        f"""
        import dftracer.utils as d
        with d.index.Indexer(files=[{trace!r}], index_dir={str(index_dir)!r}) as ix:
            ix.ensure()
        print("ids", [s["id"] for s in d.schemas.list()])
        print("detected", d.schemas.detect({trace!r}))
        """,
        {"DFTRACER_UTILS_PROFILE_PATH": str(old), "DFTRACER_UTILS_SCHEMA_PATH": ""},
    )
    assert code == 0, out
    assert "old_nginx" not in out
    assert "detected generic" in out


def test_schema_stats_share_is_listed_and_validated():
    schemas.register(
        "id: py_share\nfields: {zz_probe_c: {type: int}}\nindex: {stats_share: 0.2, path_budget: 50}\n",
        source="share.yaml",
    )
    got = next(s for s in schemas.list() if s["id"] == "py_share")
    assert got["stats_share"] == pytest.approx(0.2)
    assert got["path_budget"] == 50
    for bad in ("0", "1.5"):
        with pytest.raises(dftu.errors.DFTUtilsValueError, match="index.stats_share"):
            schemas.register(
                f"id: py_share_bad\nindex: {{stats_share: {bad}}}\n", source="bad.yaml"
            )
