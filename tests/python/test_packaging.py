# SPDX-License-Identifier: MIT
"""scripts/ci/packaging.py: one full wheel becomes two that install side by side."""

import base64
import csv
import hashlib
import importlib.util
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci" / "packaging.py"
if not SCRIPT.is_file():
    pytest.skip("not a source checkout", allow_module_level=True)

_spec = importlib.util.spec_from_file_location("packaging_script", SCRIPT)
packaging = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(packaging)

INFO = "dftracer_utils-1.2.4.dist-info"
METADATA = """Metadata-Version: 2.1
Name: dftracer-utils
Version: 1.2.4
Summary: Python binding
License: MIT
Requires-Python: >=3.10
Requires-Dist: typing_extensions; python_version < "3.11"
Provides-Extra: dev
Requires-Dist: ruff; extra == "dev"
Description-Content-Type: text/markdown

Provides-Extra: this line is text
"""
FILES = {
    "dftracer/utils/__init__.py": "",
    "dftracer/utils/dftracer_utils_ext.cpython-312-x86_64-linux-gnu.so": "extension",
    "dftracer_utils_native/lib/libdftracer_utils_json.so.0.0.0": "library",
    "dftracer_utils_native/bin/dftracer_view": "tool",
    "dftracer_utils-1.2.4.data/scripts/dftracer_view": "wrapper",
    f"{INFO}/METADATA": METADATA,
    f"{INFO}/WHEEL": "Wheel-Version: 1.0\nTag: cp312-cp312-manylinux_2_28_x86_64\n",
    f"{INFO}/licenses/LICENSE": "MIT",
    f"{INFO}/RECORD": "",
}


def _full_wheel(folder, files):
    path = folder / "dftracer_utils-1.2.4-cp312-cp312-manylinux_2_28_x86_64.whl"
    with zipfile.ZipFile(path, "w") as out:
        for name, text in files.items():
            info = zipfile.ZipInfo(name)
            info.external_attr = (0o755 if "/bin/" in name or "/scripts/" in name else 0o644) << 16
            out.writestr(info, text)
    return path


def _contents(path):
    with zipfile.ZipFile(path) as wheel:
        return {
            info.filename: (wheel.read(info), info.external_attr >> 16) for info in wheel.infolist()
        }


@pytest.fixture
def wheels(tmp_path):
    full = _full_wheel(tmp_path, FILES)
    main, native = packaging.split(full, "1.2.3", tmp_path / "out")
    return _contents(full), main, native


def test_split_puts_each_payload_file_in_one_wheel_unchanged(wheels):
    full, main, native = wheels
    main_files, native_files = _contents(main), _contents(native)
    assert not set(main_files) & set(native_files)
    payload = {name: data for name, data in full.items() if ".dist-info/" not in name}
    both = {**main_files, **native_files}
    assert {name: both.get(name) for name in payload} == payload
    assert {mode for name, (_, mode) in both.items() if name.endswith("/RECORD")} == {0o644}
    assert all(
        n.startswith(("dftracer_utils_native/", "dftracer_utils_native-1.2.3.dist-info/"))
        for n in native_files
    )


def test_split_pins_the_native_version_and_drops_the_python_tag(wheels):
    _, main, native = wheels
    assert native.name == "dftracer_utils_native-1.2.3-py3-none-manylinux_2_28_x86_64.whl"
    head, _, body = _contents(main)[f"{INFO}/METADATA"][0].decode().partition("\n\n")
    assert head.splitlines().count("Requires-Dist: dftracer-utils-native==1.2.3") == 1
    assert head.index("dftracer-utils-native") < head.index("Provides-Extra")
    assert body == "Provides-Extra: this line is text\n"
    files = _contents(native)
    info = "dftracer_utils_native-1.2.3.dist-info"
    metadata = files[f"{info}/METADATA"][0].decode()
    assert "Name: dftracer-utils-native\nVersion: 1.2.3\n" in metadata
    assert "Requires-Dist" not in metadata
    assert b"Tag: py3-none-manylinux_2_28_x86_64\n" in files[f"{info}/WHEEL"][0]
    assert files[f"{info}/licenses/LICENSE"][0] == b"MIT"


def test_split_writes_a_record_of_every_file(wheels):
    for path in wheels[1:]:
        files = {name: data for name, (data, _) in _contents(path).items()}
        record = next(name for name in files if name.endswith("/RECORD"))
        rows = {row[0]: row[1:] for row in csv.reader(files[record].decode().splitlines())}
        assert set(rows) == set(files)
        for name in set(files) - {record}:
            digest = base64.urlsafe_b64encode(hashlib.sha256(files[name]).digest()).rstrip(b"=")
            assert rows[name] == [f"sha256={digest.decode()}", str(len(files[name]))]


def test_split_refuses_a_self_contained_wheel(tmp_path):
    files = {n.replace("dftracer_utils_native/", "dftracer/"): t for n, t in FILES.items()}
    with pytest.raises(SystemExit, match="has no dftracer_utils_native/lib"):
        packaging.split(_full_wheel(tmp_path, files), "1.2.3", tmp_path / "out")


def test_sdist_projects_differ_only_where_they_must():
    tomllib = pytest.importorskip("tomllib")
    text = (ROOT / "pyproject.toml").read_text()
    base = tomllib.loads(text)
    main = tomllib.loads(packaging.main_pyproject(text, "1.2.3"))
    native = tomllib.loads(packaging.native_pyproject(text))

    layout = "-DDFTRACER_UTILS_NATIVE_DIR=dftracer_utils_native"
    assert main["project"].pop("dependencies") == [
        "dftracer-utils-native==1.2.3",
        *base["project"].pop("dependencies"),
    ]
    assert main["project"] == base["project"]
    assert "dftracer_utils_native/**" in main["tool"]["scikit-build"]["wheel"]["exclude"]
    assert layout in main["tool"]["scikit-build"]["cmake"]["args"]

    assert native["project"]["name"] == "dftracer-utils-native"
    assert native["project"]["requires-python"] == base["project"]["requires-python"]
    assert not {"dependencies", "scripts", "optional-dependencies"} & set(native["project"])
    build = native["tool"]["scikit-build"]
    assert build["wheel"]["packages"] == [] and build["wheel"]["py-api"] == "py3"
    assert {layout, "-DDFTRACER_UTILS_BUILD_PYTHON=OFF"} <= set(build["cmake"]["args"])


def test_an_edited_pyproject_is_refused():
    edited = packaging.main_pyproject((ROOT / "pyproject.toml").read_text(), "1.2.3")
    with pytest.raises(SystemExit, match="already edited"):
        packaging.native_pyproject(edited)


def test_a_partial_or_yanked_native_version_is_an_error():
    names = [f"n-1-py3-none-{tag}.whl" for tag in ("manylinux_2_28_x86_64", "macosx_11_0_arm64")]
    names += ["n-1-py3-none-manylinux_2_28_aarch64.whl", "n-1.tar.gz"]
    files = [{"filename": name, "yanked": False} for name in names]
    assert packaging.state([]) == "absent"
    assert packaging.state(files) == "complete"
    with pytest.raises(SystemExit, match="only a part"):
        packaging.state(files[1:])
    with pytest.raises(SystemExit, match="only a part"):
        packaging.state([{**files[0], "yanked": True}, *files[1:]])


def test_a_native_version_is_complete_only_with_every_platform_and_the_sdist():
    files = [
        "dftracer_utils_native-1.2.3.tar.gz",
        "dftracer_utils_native-1.2.3-py3-none-manylinux_2_27_x86_64.manylinux_2_28_x86_64.whl",
        "dftracer_utils_native-1.2.3-py3-none-manylinux_2_28_aarch64.whl",
        "dftracer_utils_native-1.2.3-py3-none-macosx_11_0_arm64.whl",
    ]
    assert packaging.is_complete(files)
    for missing in files:
        assert not packaging.is_complete([name for name in files if name != missing])


def test_a_linux_only_version_has_both_linux_wheels_and_nothing_else():
    linux = ["n-1-py3-none-manylinux_2_28_x86_64.whl", "n-1-py3-none-manylinux_2_28_aarch64.whl"]
    assert packaging.is_complete(linux, linux_only=True)
    assert not packaging.is_complete(linux)
    assert not packaging.is_complete(linux[:1], linux_only=True)
    for extra in ("n-1.tar.gz", "n-1-py3-none-macosx_11_0_arm64.whl"):
        assert not packaging.is_complete([*linux, extra], linux_only=True)
