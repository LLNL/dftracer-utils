# SPDX-License-Identifier: MIT
"""A staged batch build installs its store and never removes a store that
another process put at the destination first."""

import gzip
import os
import shutil
import subprocess
import sys

import pytest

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


def _stage_on(tmp_path, monkeypatch):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setenv("DFTRACER_UTILS_INDEX_STAGE", "always")
    monkeypatch.setenv("DFTRACER_UTILS_INDEX_SCRATCH", str(scratch))
    return scratch


def test_a_staged_build_makes_the_folders_of_its_index(tmp_path, monkeypatch):
    trace = tmp_path / "traces" / "a.pfw.gz"
    _write_trace(str(trace), 1)
    scratch = _stage_on(tmp_path, monkeypatch)
    index_dir = tmp_path / "shared" / "run-december" / ".dftindex"
    staged = []

    def progress(done, total):
        staged.append((any(scratch.iterdir()), index_dir.parent.exists()))

    ext.build_index_batch(files=[str(trace)], index_dir=str(index_dir), progress=progress)
    assert staged and set(staged) == {(True, False)}
    stale = ext.Index(str(index_dir)).find_stale_files([str(trace)])
    assert stale["added"] == []


def test_a_staged_task_does_not_make_its_ended_run_again(tmp_path, monkeypatch):
    pytest.importorskip("dask")
    from dftracer.utils.dask import _index

    trace = tmp_path / "traces" / "a.pfw.gz"
    _write_trace(str(trace), 1)
    scratch = _stage_on(tmp_path, monkeypatch)
    root = str(tmp_path / ".dftindex")
    run, lock = ext._start_shard_run(root)
    os.close(lock)
    staged = []

    # A cleanup of the shared folder takes the run while the build is on scratch.
    def progress(done, total):
        staged.append(any(scratch.iterdir()))
        shutil.rmtree(run, ignore_errors=True)

    def build(*args, **kwargs):
        ext.build_index_batch(*args, **{**kwargs, "progress": progress})

    monkeypatch.setattr(_index, "build_index_batch", build)
    with pytest.raises(Exception, match="run-"):
        _index._build_index_task(
            [str(trace)], "w", os.path.join(run, "0"), 1 << 20, None, False, 1, run_dir=run
        )
    assert staged and all(staged)
    assert not os.path.exists(run)


def test_a_staged_build_that_loses_the_install_builds_into_the_winner(tmp_path, monkeypatch):
    first = tmp_path / "traces" / "first.pfw.gz"
    second = tmp_path / "traces" / "second.pfw.gz"
    _write_trace(str(first), 1)
    _write_trace(str(second), 2)
    index_dir = tmp_path / "idx"
    _stage_on(tmp_path, monkeypatch)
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
