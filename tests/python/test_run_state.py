# SPDX-License-Identifier: MIT
"""scripts/ci/run_state.py: which failed runs get a restart or a Linux-only build."""

import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "ci" / "run_state.py"
if not SCRIPT.is_file():
    pytest.skip("not a source checkout", allow_module_level=True)

_spec = importlib.util.spec_from_file_location("run_state_script", SCRIPT)
run_state = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(run_state)

LAST = run_state.MAX_ATTEMPTS


def _job(conclusion, os="ubuntu-22.04", runner="GitHub Actions 1", annotations=()):
    return {
        "conclusion": conclusion,
        "labels": [os],
        "runner_name": runner,
        "annotations": list(annotations),
    }


def _no_machine(os):
    lost = "The job was not acquired by Runner of type hosted even after multiple attempts"
    return _job("cancelled", os, "", ["macOS may experience longer queue times.", lost])


GOOD = [_job("success"), _job("skipped", "macos-15", ""), _job(None)]


def test_a_run_with_no_bad_job_is_green():
    assert run_state.state(GOOD, 1) == "green"


def test_missing_machines_restart_until_the_attempts_are_used_up():
    jobs = [*GOOD, _no_machine("macos-15"), _no_machine("macos-latest")]
    assert [run_state.state(jobs, n) for n in range(1, LAST + 1)] == [
        *["restart"] * (LAST - 1),
        "linux-only",
    ]


def test_a_missing_linux_machine_never_gives_a_linux_only_build():
    jobs = [_no_machine("macos-15"), _no_machine("ubuntu-22.04-arm")]
    assert run_state.state(jobs, 1) == "restart"
    assert run_state.state(jobs, LAST) == "failed"


@pytest.mark.parametrize(
    "bad",
    [
        _job("failure", "macos-15"),
        _job("failure"),
        _job("timed_out", "macos-15"),
        # A person cancelled it, before or after it got a machine.
        _job("cancelled", "macos-15", ""),
        _job("cancelled", "macos-15"),
    ],
)
@pytest.mark.parametrize("attempt", [1, LAST])
def test_any_other_failure_wins_over_a_missing_machine(bad, attempt):
    assert run_state.state([_no_machine("macos-15"), bad], attempt) == "failed"
