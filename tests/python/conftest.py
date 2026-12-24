# SPDX-License-Identifier: MIT
"""Pytest configuration for dftracer-utils tests."""

import os
import subprocess
import tempfile

import pytest

# Force an eager default runtime so tests are deterministic (the extension reads
# this when it lazily builds the default runtime). Set before importing the ext.
os.environ.setdefault("DFTRACER_UTILS_ELASTIC", "0")


def pytest_configure(config):
    # Capture is off here, so descriptor 2 is still the real stderr.
    try:
        from dftracer.utils.dftracer_utils_ext import _set_fatal_fd
    except ImportError:
        pass
    else:
        _set_fatal_fd(os.dup(2))
    config.addinivalue_line(
        "markers",
        "valgrind: representative case exercising a native path; the Valgrind "
        "run executes only these in files that mark any.",
    )
    config.addinivalue_line(
        "markers",
        "serial: runs while no other test runs, also under pytest-xdist; for a "
        "test that measures peak memory, threads or time.",
    )


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_protocol(item):
    run_id = getattr(item.config, "workerinput", {}).get("testrunuid")
    if run_id is None:
        return (yield)
    import fcntl

    base = os.path.join(tempfile.gettempdir(), f"dftu-pytest-{run_id}")
    with open(base + ".gate", "w") as gate, open(base + ".run", "w") as run:
        # A serial test holds the gate while it waits, so no new test starts.
        fcntl.flock(gate, fcntl.LOCK_EX)
        fcntl.flock(run, fcntl.LOCK_EX if item.get_closest_marker("serial") else fcntl.LOCK_SH)
        fcntl.flock(gate, fcntl.LOCK_UN)
        return (yield)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item, call):
    report = yield
    # The text of this error names only the command and the exit code.
    error = call.excinfo.value if call.excinfo else None
    if (
        isinstance(error, subprocess.CalledProcessError | subprocess.TimeoutExpired)
        and error.stderr
    ):
        text = error.stderr
        if isinstance(text, bytes):
            text = text.decode(errors="replace")
        report.sections.append(("Captured stderr of the subprocess", text))
    return report


def pytest_collection_modifyitems(config, items):
    if not os.environ.get("DFTRACER_UTILS_VALGRIND"):
        return

    by_file = {}
    for item in items:
        by_file.setdefault(item.nodeid.split("::", 1)[0], []).append(item)

    selected = []
    deselected = []
    for file_items in by_file.values():
        marked = [it for it in file_items if it.get_closest_marker("valgrind")]
        if marked:
            selected.extend(marked)
            deselected.extend(it for it in file_items if it not in marked)
        else:
            selected.extend(file_items)

    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected
