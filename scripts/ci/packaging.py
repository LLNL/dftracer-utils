#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Make the dftracer-utils and dftracer-utils-native files from one source tree.

A wheel built with DFTRACER_UTILS_NATIVE_DIR=dftracer_utils_native holds both
packages. ``split`` sorts its files into two wheels and changes no binary.
``sdist`` edits pyproject.toml in a CI checkout for one of the two projects.
``check`` compares the metadata of the files of one version, as uv expects it to match.
``published`` prints whether PyPI has a native version, and fails on a partial one.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import subprocess
import sys
import tarfile
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

MAIN = "dftracer-utils"
NATIVE = "dftracer-utils-native"
NATIVE_DIR = "dftracer_utils_native"
SUMMARY = "Libraries, tools and headers of dftracer-utils"
README = "Install `dftracer-utils`. It needs one exact version of this package."
PLATFORMS = ("manylinux.*_x86_64", "manylinux.*_aarch64", "macosx_.*_arm64")


def pin(version: str) -> str:
    return f"{NATIVE}=={version}"


def _headers(metadata: str) -> tuple[list[str], str]:
    head, _, body = metadata.partition("\n\n")
    return head.splitlines(), body


def main_metadata(metadata: str, native_version: str) -> str:
    head, body = _headers(metadata)
    if any(line.startswith(f"Requires-Dist: {NATIVE}") for line in head):
        raise SystemExit("packaging.py: the wheel already names the native package")
    at = next(
        i for i, line in enumerate(head) if line.startswith(("Provides-Extra:", "Description-"))
    )
    head.insert(at, f"Requires-Dist: {pin(native_version)}")
    return "\n".join(head) + "\n\n" + body


def native_metadata(metadata: str, native_version: str) -> str:
    keep = ("Metadata-Version:", "Author", "License", "Requires-Python:")
    head = [line for line in _headers(metadata)[0] if line.startswith(keep)]
    head[1:1] = [f"Name: {NATIVE}", f"Version: {native_version}", f"Summary: {SUMMARY}"]
    head.append("Description-Content-Type: text/markdown")
    return "\n".join(head) + "\n\n" + README + "\n"


def _write_wheel(
    source: zipfile.ZipFile, path: Path, entries: list[tuple[zipfile.ZipInfo, str, bytes | None]]
) -> None:
    """Write ``entries`` (source entry, name, new content or None to copy) and RECORD."""
    rows = []
    record = zipfile.ZipInfo()
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as out:
        for info, name, content in entries:
            new = zipfile.ZipInfo(name, info.date_time)
            new.external_attr = info.external_attr
            new.compress_type = zipfile.ZIP_DEFLATED
            if name.endswith(".dist-info/RECORD"):
                record = new
                continue
            data = source.read(info) if content is None else content
            out.writestr(new, data)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
            rows.append(f"{name},sha256={digest},{len(data)}\n")
        out.writestr(record, "".join(rows) + f"{record.filename},,\n")


def split(wheel: Path, native_version: str, out: Path) -> tuple[Path, Path]:
    """Split a full wheel into the main wheel and the native wheel in ``out``."""
    name, version, python, abi, platform = wheel.stem.split("-")
    dist_info = f"{name}-{version}.dist-info/"
    native_info = f"{NATIVE_DIR}-{native_version}.dist-info/"
    main_files: list[tuple[zipfile.ZipInfo, str, bytes | None]] = []
    native_files: list[tuple[zipfile.ZipInfo, str, bytes | None]] = []
    out.mkdir(parents=True, exist_ok=True)
    main_path = out / wheel.name
    native_path = out / f"{NATIVE_DIR}-{native_version}-py3-none-{platform}.whl"
    with zipfile.ZipFile(wheel) as source:
        for info in source.infolist():
            path = info.filename
            if info.is_dir():
                continue
            if path.startswith(f"{NATIVE_DIR}/"):
                native_files.append((info, path, None))
                continue
            if not path.startswith(dist_info):
                main_files.append((info, path, None))
                continue
            part = path[len(dist_info) :]
            text = source.read(info).decode() if part in ("METADATA", "WHEEL") else ""
            if part == "METADATA":
                main_files.append((info, path, main_metadata(text, native_version).encode()))
                native = native_metadata(text, native_version).encode()
                native_files.append((info, native_info + part, native))
            elif part == "WHEEL":
                main_files.append((info, path, None))
                tags = re.sub(rf"(?m)^Tag: {python}-{abi}-", "Tag: py3-none-", text)
                native_files.append((info, native_info + part, tags.encode()))
            else:
                main_files.append((info, path, None))
                if part == "RECORD" or part.startswith("licenses/"):
                    native_files.append((info, native_info + part, None))
        if not any(name.startswith(f"{NATIVE_DIR}/lib/") for _, name, _ in native_files):
            raise SystemExit(f"packaging.py: {wheel.name} has no {NATIVE_DIR}/lib")
        _write_wheel(source, main_path, main_files)
        _write_wheel(source, native_path, native_files)
    return main_path, native_path


def _replace(text: str, old: str, new: str) -> str:
    if text.count(old) != 1:
        raise SystemExit(f"packaging.py: pyproject.toml does not hold {old!r} exactly once")
    return text.replace(old, new)


def main_pyproject(text: str, native_version: str) -> str:
    text = _replace(
        text, "\ndependencies = [\n", f'\ndependencies = [\n  "{pin(native_version)}",\n'
    )
    text = _replace(text, "\nwheel.exclude = [\n", f'\nwheel.exclude = [\n  "{NATIVE_DIR}/**",\n')
    return _native_layout(text)


def native_pyproject(text: str) -> str:
    start, end = text.index("[project]\n"), text.index("[build-system]\n")
    python = re.search(r"(?m)^requires-python = .*$", text[start:end])
    if python is None:
        raise SystemExit("packaging.py: pyproject.toml has no requires-python")
    project = f"""[project]
name = "{NATIVE}"
dynamic = ["version"]
description = "{SUMMARY}"
readme = {{ text = "{README}", content-type = "text/markdown" }}
{python.group()}
license = {{ text = "MIT" }}

"""
    text = text[:start] + project + text[end:]
    text = _replace(
        text, 'wheel.packages = ["python/dftracer"]', 'wheel.packages = []\nwheel.py-api = "py3"'
    )
    text = _replace(text, "-DDFTRACER_UTILS_BUILD_PYTHON=ON", "-DDFTRACER_UTILS_BUILD_PYTHON=OFF")
    return _native_layout(text)


def _native_layout(text: str) -> str:
    if "-DDFTRACER_UTILS_NATIVE_DIR=" in text:
        raise SystemExit(
            "packaging.py: pyproject.toml is already edited, start from a clean checkout"
        )
    return _replace(
        text,
        "\ncmake.args = [\n",
        f'\ncmake.args = [\n  "-DDFTRACER_UTILS_NATIVE_DIR={NATIVE_DIR}",\n',
    )


def is_complete(filenames: list[str], linux_only: bool = False) -> bool:
    """True when ``filenames`` has the sdist and a wheel for each platform.

    A Linux-only version has no sdist, or pip would build it on macOS in place of
    taking the last version with a macOS wheel.
    """
    sdist = any(name.endswith(".tar.gz") for name in filenames)
    found = [
        platform
        for platform in PLATFORMS
        if any(re.search(rf"-{platform}\.whl$", name) for name in filenames)
    ]
    if linux_only:
        return not sdist and found == [p for p in PLATFORMS if p.startswith("manylinux")]
    return sdist and found == list(PLATFORMS)


def state(files: list[dict], linux_only: bool = False) -> str:
    """``absent`` or ``complete`` from the PyPI file list; anything between is an error."""
    if not files:
        return "absent"
    if is_complete([file["filename"] for file in files if not file["yanked"]], linux_only):
        return "complete"
    raise SystemExit(
        "packaging.py: PyPI has only a part of this native version, or a yanked file. "
        "Rerun the failed jobs of the run that uploaded it, which still has the same files. "
        "For a yanked file, or when that run's files have expired, change a native file, "
        "which makes a new version."
    )


def published(version: str, linux_only: bool = False) -> str:
    try:
        with urllib.request.urlopen(
            f"https://pypi.org/pypi/{NATIVE}/{version}/json", timeout=60
        ) as reply:
            return state(json.load(reply)["urls"], linux_only)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return "absent"
        raise


def _dependencies(path: Path) -> tuple[str, ...]:
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as wheel:
            name = next(n for n in wheel.namelist() if n.endswith(".dist-info/METADATA"))
            text = wheel.read(name).decode()
    else:
        with tarfile.open(path) as sdist:
            member = sdist.extractfile(f"{path.name.removesuffix('.tar.gz')}/PKG-INFO")
            assert member is not None
            text = member.read().decode()
    keys = ("Name:", "Version:", "Requires-Dist:", "Requires-Python:", "Provides-Extra:")
    return tuple(sorted(line for line in _headers(text)[0] if line.startswith(keys)))


def check(folder: Path, linux_only: bool = False) -> None:
    """Fail unless ``folder`` holds every file of one version, all with the same dependencies."""
    files = sorted(folder.iterdir())
    if not is_complete([file.name for file in files], linux_only):
        raise SystemExit(
            f"packaging.py: a file is missing or extra: {[file.name for file in files]}"
        )
    found = {_dependencies(file): file.name for file in files}
    if len(found) != 1:
        raise SystemExit(f"packaging.py: the metadata differs between {sorted(found.values())}")


def check_sdist(sdist: Path) -> None:
    """Fail unless ``sdist`` holds each tracked file and built web page that a build reads."""
    tracked = subprocess.run(
        ["git", "ls-files", "CMakeLists.txt", "VERSION", "cmake", "include", "python", "src"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    with tarfile.open(sdist) as archive:
        packed = {name.partition("/")[2] for name in archive.getnames()}
    web = ["web/dist/index.html", "web/dist/api.html"] if Path("web/dist").is_dir() else []
    missing = sorted({*tracked, *web} - packed)
    if missing:
        raise SystemExit(f"packaging.py: {sdist.name} lacks {len(missing)} files: {missing[:20]}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("split")
    command.add_argument("wheel", type=Path)
    command.add_argument("--native-version", required=True)
    command.add_argument("--out", type=Path, required=True)
    command = commands.add_parser("sdist")
    command.add_argument("project", choices=("main", "native"))
    command.add_argument("--native-version", required=True)
    command = commands.add_parser("check")
    command.add_argument("folder", type=Path)
    command.add_argument("--linux-only", action="store_true")
    command = commands.add_parser("check-sdist")
    command.add_argument("sdist", type=Path)
    command = commands.add_parser("published")
    command.add_argument("version")
    command.add_argument("--linux-only", action="store_true")
    args = parser.parse_args()

    if args.command == "split":
        for path in split(args.wheel, args.native_version, args.out):
            print(f"{path} {path.stat().st_size / 1e6:.1f} MB")
    elif args.command == "sdist":
        path = Path("pyproject.toml")
        text = path.read_text()
        path.write_text(
            main_pyproject(text, args.native_version)
            if args.project == "main"
            else native_pyproject(text)
        )
    elif args.command == "check":
        check(args.folder, args.linux_only)
    elif args.command == "check-sdist":
        check_sdist(args.sdist)
    else:
        print(published(args.version, args.linux_only))
    return 0


if __name__ == "__main__":
    sys.exit(main())
