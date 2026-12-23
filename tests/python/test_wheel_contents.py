#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Guard the wheel payload: C++ development artifacts belong to `make install`.

Skipped unless a wheel is available. Point DFTRACER_UTILS_WHEEL at it, or leave
it in wheelhouse/ or dist/ at the repo root. A release is a pair of wheels, so
the variable takes a path list (os.pathsep) and the checks read them as one.
"""

import os
import re
import zipfile
from glob import glob
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

# Everything CMake installs must land under one of these; the rest is packaging.
ALLOWED_TOP_LEVEL = ("dftracer/", "dftracer_utils_native/")
ALLOWED_TOP_LEVEL_SUFFIXES = (".dist-info", ".data")

# "native/" stands for the folder that holds lib/, bin/ and include/.
FORBIDDEN_PREFIXES = (
    "native/lib/cmake/",
    "native/lib/pkgconfig/",
    "native/bin/examples/",
    "share/",
)
FORBIDDEN_SUFFIXES = (".a",)

REQUIRED_PATTERNS = (
    "dftracer/utils/__init__.py",
    "dftracer/utils/dftracer_utils_ext",
    "native/lib/libdftracer_utils_memory",
    "native/lib/libdftracer_utils_dstd",
    "native/lib/libdftracer_utils_common",
    "native/lib/libdftracer_utils_coro",
    "native/lib/libdftracer_utils_runtime",
    "native/lib/libdftracer_utils_comm",
    "native/lib/libdftracer_utils_store",
    "native/lib/libdftracer_utils_fileio",
    "native/lib/libdftracer_utils_json",
    "native/lib/libdftracer_utils_yaml",
    "native/lib/libdftracer_utils_duql",
    "native/lib/libdftracer_utils_dataframe",
    "native/lib/libdftracer_utils_trace",
    "native/lib/libdftracer_utils_plugins",
    "native/lib/libdftracer_utils_domains",
    "native/bin/dftracer_index",
    # Plugin headers a pip-installed wheel needs to compile JIT plugins and the
    # dftracer_plugin CLI scaffold: prims.h is included by jit-generated code,
    # plugin.h by the CLI scaffold, abi.h by both.
    "native/include/dftracer/utils/plugins/abi.h",
    "native/include/dftracer/utils/plugins/prims.h",
    "native/include/dftracer/utils/plugins/plugin.h",
    # The whole include/dftracer/utils tree ships (not a hand-picked subset) so
    # any public C/C++ ABI header compiles standalone from the wheel: spot
    # check headers from directories that were NOT part of the old subset.
    "native/include/dftracer/utils/common/c_api.h",
    "native/include/dftracer/utils/store/c_api.h",
    "native/include/dftracer/utils/runtime/c_api.h",
    "native/include/dftracer/utils/dataframe/c_api.h",
    "native/include/dftracer/utils/duql/c_api.h",
    "native/include/dftracer/utils/trace/index/indexer.h",
    "native/include/dftracer/utils/trace/index/c_api.h",
)

# Index build internals stay private; Indexer (index/indexer.h) replaces them.
PRIVATE_HEADERS = (
    "index/build/resolve_and_build.h",
    "index/build/batch_builder.h",
    "index/build/resolver.h",
    "index/store/shard_manifest.h",
    "index/store/layout.h",
    "index/schemas/dft/agg/aggregation_drain.h",
)


def _include_tree_names(names):
    prefix = "native/include/dftracer/utils/"
    return {n for n in names if n.startswith(prefix) and n.endswith(".h")}


def _source_tree_headers(repo_root):
    include_root = repo_root / "include" / "dftracer" / "utils"
    return {str(p.relative_to(include_root)) for p in include_root.rglob("*.h")}


def _find_wheels():
    explicit = os.environ.get("DFTRACER_UTILS_WHEEL")
    if explicit:
        return explicit.split(os.pathsep)
    for pattern in ("wheelhouse/*.whl", "dist/*.whl"):
        found = sorted(glob(str(REPO_ROOT / pattern)))
        native = [w for w in found if Path(w).name.startswith("dftracer_utils_native-")]
        main = [w for w in found if w not in native]
        if main:
            return main[-1:] + native[-1:]
    return []


WHEELS = _find_wheels()
pytestmark = pytest.mark.skipif(
    not WHEELS, reason="no wheel found (set DFTRACER_UTILS_WHEEL or build into wheelhouse/)"
)


def _namelist(wheel):
    with zipfile.ZipFile(wheel) as zf:
        return zf.namelist()


@pytest.fixture(scope="module")
def wheel_names():
    names = [name for wheel in WHEELS for name in _namelist(wheel)]
    prefix = "dftracer_utils_native/"
    if not any(name.startswith(prefix) for name in names):
        prefix = r"dftracer/(?=(?:lib|bin|include)/)"
    return " + ".join(Path(w).name for w in WHEELS), [
        re.sub(f"^{prefix}", "native/", n) for n in names
    ]


def test_the_two_wheels_share_no_file():
    names = [name for wheel in WHEELS for name in _namelist(wheel)]
    assert len(names) == len(set(names))


@pytest.mark.parametrize("wheel", WHEELS)
def test_no_library_ships_twice(wheel):
    with zipfile.ZipFile(wheel) as zf:
        seen = {}
        for info in zf.infolist():
            if re.search(r"/lib/[^/]+$", info.filename):
                name = re.match(r"(?:lib)?([^.]+)", Path(info.filename).name).group(1)
                seen.setdefault(name, []).append(info.filename)
    twice = [files for files in seen.values() if len(files) > 1]
    assert not twice, f"{Path(wheel).name} holds a library more than once: {twice}"


def test_no_development_artifacts(wheel_names):
    wheel, names = wheel_names
    leaked = [
        n for n in names if n.startswith(FORBIDDEN_PREFIXES) or n.endswith(FORBIDDEN_SUFFIXES)
    ]
    assert not leaked, f"{wheel} ships development artifacts: {leaked[:10]}"


def test_no_stray_top_level_entries(wheel_names):
    wheel, names = wheel_names
    stray = set()
    for name in names:
        top = name.split("/", 1)[0]
        if name.startswith((*ALLOWED_TOP_LEVEL, "native/")) or top.endswith(
            ALLOWED_TOP_LEVEL_SUFFIXES
        ):
            continue
        stray.add(top)
    assert not stray, f"{wheel} has unexpected top-level entries: {sorted(stray)}"


@pytest.mark.parametrize("required", REQUIRED_PATTERNS)
def test_runtime_payload_present(wheel_names, required):
    wheel, names = wheel_names
    assert any(n.startswith(required) for n in names), f"{wheel} is missing {required}"


def test_full_include_tree_bundled(wheel_names):
    """The wheel ships the complete include/dftracer/utils tree, not a
    hand-picked subset: every source header must have a matching wheel
    entry."""
    wheel, names = wheel_names
    shipped = {n[len("native/include/dftracer/utils/") :] for n in _include_tree_names(names)}
    expected = _source_tree_headers(REPO_ROOT)
    missing = expected - shipped
    assert not missing, f"{wheel} is missing headers: {sorted(missing)[:20]}"


@pytest.mark.parametrize("wheel", WHEELS)
def test_record_matches_contents(wheel):
    """PyPI rejects wheels whose files differ from RECORD."""
    import base64
    import csv
    import hashlib
    import io

    with zipfile.ZipFile(wheel) as zf:
        record = next(n for n in zf.namelist() if n.endswith(".dist-info/RECORD"))
        rows = {r[0]: r for r in csv.reader(io.StringIO(zf.read(record).decode())) if r}
        files = {n for n in zf.namelist() if not n.endswith("/")}
        assert files == set(rows), f"RECORD/file mismatch: {sorted(files ^ set(rows))[:10]}"
        for name in files - {record}:
            data = zf.read(name)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
            assert rows[name][1:] == [f"sha256={digest}", str(len(data))], f"bad RECORD: {name}"


def test_private_headers_not_shipped(wheel_names):
    wheel, names = wheel_names
    shipped = {n[len("native/include/dftracer/utils/") :] for n in _include_tree_names(names)}
    leaked = shipped & set(PRIVATE_HEADERS)
    assert not leaked, f"{wheel} ships private headers: {sorted(leaked)}"
