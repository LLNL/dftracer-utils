# SPDX-License-Identifier: MIT
"""A staged batch build installs its store and never removes a store that
another process put at the destination first."""

import gzip
import os
import subprocess
import sys

from dftracer.utils import dftracer_utils_ext as ext

# Builds one trace into an index without staging, in a process of its own.
_WINNER = """
import sys
from dftracer.utils import dftracer_utils_ext as ext
ext.build_index_batch(files=[sys.argv[1]], index_dir=sys.argv[2])
"""


def _write_trace(path, pid, count=40):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt") as out:
        for i in range(count):
            out.write(
                f'{{"name":"read","cat":"POSIX","pid":{pid},"tid":1,'
                f'"ts":{1000000 + i * 1000},"dur":{100 + i},"ph":1,'
                f'"args":{{"ret":{i}}}}}\n'
            )


def test_a_staged_build_that_loses_the_install_builds_into_the_winner(tmp_path, monkeypatch):
    first = tmp_path / "traces" / "first.pfw.gz"
    second = tmp_path / "traces" / "second.pfw.gz"
    _write_trace(str(first), 1)
    _write_trace(str(second), 2)
    index_dir = tmp_path / "idx"
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setenv("DFTRACER_UTILS_INDEX_STAGE", "always")
    monkeypatch.setenv("DFTRACER_UTILS_INDEX_SCRATCH", str(scratch))
    winner_env = dict(
        os.environ,
        DFTRACER_UTILS_INDEX_STAGE="never",
        DFTRACER_UTILS_MEMORY_EXIT_CHECK="1",
    )
    runs = []

    # While this build stages on scratch, another process puts a whole index
    # at the destination.
    def progress(done, total):
        if runs:
            return
        runs.append(
            subprocess.run(
                [sys.executable, "-c", _WINNER, str(second), str(index_dir)],
                env=winner_env,
                capture_output=True,
                text=True,
                timeout=300,
                check=False,
            )
        )

    ext.build_index_batch(files=[str(first)], index_dir=str(index_dir), progress=progress)
    assert runs, "the build reported no progress"
    assert runs[0].returncode == 0, runs[0].stderr
    stale = ext.Index(str(index_dir)).find_stale_files([str(first), str(second)])
    assert stale["added"] == []
    assert stale["stale"] is False
