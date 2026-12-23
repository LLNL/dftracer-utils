# SPDX-License-Identifier: MIT
"""The text the native library writes before it aborts reaches the output of
the pytest run it ends, though pytest captures stderr."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("dftracer.utils.dftracer_utils_ext")

_INNER = """
import os
import resource
import subprocess
import sys
from dftracer.utils import dftracer_utils_ext as ext

def test_writes():
    os.write(2, b"native noise")

def test_child_dies():
    code = "import os; os.write(2, b'the ' + b'reason'); os._exit(3)"
    subprocess.run([sys.executable, "-c", code], capture_output=True, check=True)

def test_dies():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    ext.scan_file("x" * (64 << 20))
"""


def _run(tmp_path, target, *args):
    if "-n" in args:
        pytest.importorskip("xdist")
    inner = tmp_path / "tests" / "python"
    inner.mkdir(parents=True)
    shutil.copy(Path(__file__).with_name("conftest.py"), inner)
    (inner / "test_inner.py").write_text(_INNER)
    command = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", *args, target]
    env = dict(os.environ, DFTRACER_UTILS_MEM_HARD_LIMIT=str(16 << 20))
    # A file, not a pipe: text that comes after pytest ends is lost in CI.
    with open(tmp_path / "log", "w+") as log:
        done = subprocess.run(command, cwd=tmp_path, env=env, stdout=log, stderr=log, timeout=300)
        log.seek(0)
        return done.returncode, log.read()


# pytest loads the conftest.py before it starts from tests/python and only
# while it collects from tests, and CI uses both.
@pytest.mark.parametrize("target", ["tests/python", "tests"])
@pytest.mark.parametrize("workers", [(), ("-n", "1")], ids=["plain", "xdist"])
def test_only_a_fatal_message_is_in_the_output(tmp_path, target, workers):
    code, log = _run(tmp_path / "dies", target, *workers)
    assert code != 0
    assert log.count("dftracer-utils memory: out of memory allocating 67108") == 1, log
    assert "native noise" not in log
    code, log = _run(tmp_path / "ends", target, "-k", "test_writes", *workers)
    assert code == 0, log
    assert "native noise" not in log


def test_the_stderr_of_a_failed_subprocess_is_in_the_output(tmp_path):
    code, log = _run(tmp_path, "tests/python", "-k", "test_child_dies")
    assert code != 0
    assert "the reason" in log
